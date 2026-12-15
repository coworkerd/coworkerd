#include "local-partner.h"
#include "../durable-log.h"

namespace coworkerd::data {

LocalPartner::LocalPartner(DurableLog& log, kj::TaskSet& commands, Check check)
    : PartnerDisk(log.partnerQueue(), GrowthLimits{}.recordLimit), log(log), commands(commands),
      check(std::move(check)),
      marks(log.store.value()), partner(log.settings.nodeId, *this, log.settings.config.segmentIntervalMs,
          GrowthLimits{}.encodedSmallLogLimit, ltx::codec()) {}

kj::Promise<bool> LocalPartner::facetDeleted(Database db) {
  auto auth = active.at(db.object.namespaceId).authority;
  KJ_REQUIRE(current(auth));
  auto marked = co_await marks.deleted(db);
  KJ_REQUIRE(current(auth));
  co_return marked;
}

kj::Promise<PartnerListingPage> LocalPartner::listDatabase(Database db, std::string cursor) {
  auto& scope = active.at(db.object.namespaceId);
  KJ_REQUIRE(current(scope.authority));
  auto prefix = databasePrefix(db);
  Scan scan{prefix, {}, {}};
  if (!cursor.empty()) {
    auto prior = scope.scans.extract(cursor);
    KJ_REQUIRE(!prior.empty() && prior.mapped().prefix == prefix, "unrelated partner listing");
    scan = std::move(prior.mapped());
  }
  auto page = co_await marks.objects.listPage(prefix, 1000, std::move(scan.token));
  KJ_REQUIRE(current(scope.authority) && page.commonPrefixes.empty());
  scan.progress.advance(page.nextToken);
  PartnerListingPage result;
  for (auto& object: page.objects) {
    KJ_REQUIRE(object.key.starts_with(prefix));
    result.names.push_back(object.key.substr(prefix.size()));
  }
  if (!page.nextToken.empty()) {
    // O6 passes this opaque handle back. Keep the S1 walk and real
    // continuation distinct even for concurrent reads of the same db.
    scan.token = std::move(page.nextToken);
    KJ_REQUIRE(sequence != UINT64_MAX);
    result.next = std::to_string(++sequence);
    KJ_REQUIRE(scope.scans.emplace(result.next, std::move(scan)).second);
  }
  co_return result;
}

bool LocalPartner::diskFull() const {
  return log.diskLimitBytes && log.diskUsedBytes >= log.diskLimitBytes;
}

bool LocalPartner::membershipValid() const {
  return !active.empty() && active.begin()->second.authority.start.current() &&
      log.holdsDataEpoch(active.begin()->second.authority.start.local.nodeEpoch);
}

bool LocalPartner::current(const PartnerAuthority& auth) const {
  return auth.start.current() && log.holdsDataEpoch(auth.start.local.nodeEpoch) &&
      !auth.revocations->isNamespaceDeleted(auth.registration.namespaceId);
}

PartnerNamespace LocalPartner::namespaceState(std::string_view id) const {
  auto found = active.find(id);
  if (found == active.end()) return {PartnerNamespace::UNVERIFIED};
  const auto& auth = found->second.authority;
  if (auth.revocations->isNamespaceDeleted(auth.registration.namespaceId))
    return {PartnerNamespace::MARKED_DELETED};
  if (!current(auth)) return {PartnerNamespace::UNVERIFIED};
  return {PartnerNamespace::REGISTERED, auth.registration.shards};
}

kj::Promise<PartnerPage> LocalPartner::finish(LocalFinish job) {
  const auto& auth = job.authority;
  KJ_REQUIRE(bool(auth.revocations) && auth.start.local.nodeId == log.settings.nodeId &&
      job.instance == log.settings.instance && job.shard.namespaceId == auth.registration.namespaceId &&
      job.shard.number < auth.registration.shards && job.limit && current(auth) && job.requested(),
      "unrelated local finish");
  co_await check(auth);
  KJ_REQUIRE(current(auth) && job.requested(), "withdrawn local finish");

  // A cancelled mailbox call can drop its reply. Keep the authorization
  // and the disk adapter alive for the accepted fence and all its uploads.
  job.authority.requester.reset();
  auto reply = kj::newPromiseAndFulfiller<PartnerPage>();
  commands.add(answer(std::move(job), kj::mv(reply.fulfiller)));
  co_return co_await reply.promise;
}

kj::Promise<void> LocalPartner::answer(LocalFinish job, kj::Own<kj::PromiseFulfiller<PartnerPage>> reply) {
  try {
    auto page = co_await accept(std::move(job));
    if (reply->isWaiting()) reply->fulfill(std::move(page));
  } catch (...) {
    if (reply->isWaiting()) reply->reject(kj::getCaughtExceptionAsKj());
  }
}

kj::Own<void> LocalPartner::hold(const PartnerAuthority& auth) {
  KJ_REQUIRE(current(auth), "expired partner scope");
  if (!active.empty()) {
    const auto& bound = active.begin()->second.authority;
    KJ_REQUIRE(bound.start.current() && bound.start.local == auth.start.local &&
        bound.start.expected == auth.start.expected && bound.revocations == auth.revocations,
        "old partner registration still draining");
  }
  auto [it, inserted] = active.try_emplace(auth.registration.namespaceId);
  auto& scope = it->second;
  auto release = kj::defer([this, it] { if (--it->second.users == 0) active.erase(it); });
  ++scope.users;
  if (inserted) {
    scope.authority = auth;
    scope.hints = makeHintStore(marks.objects, state::formatOnlyBody(auth.start.expected.format),
        [this, auth] { return current(auth); }, auth.registration.shards, auth.revocations);
  }
  KJ_REQUIRE(scope.authority.registration == auth.registration, "changed partner namespace");
  return kj::heap(kj::mv(release));
}

kj::Promise<PartnerPage> LocalPartner::accept(LocalFinish job) {
  auto& auth = job.authority;
  auto scope = hold(auth);
  auto page = co_await partner.finish(job.shard, job.previous, job.successor, std::move(job.cursor), job.limit);
  KJ_REQUIRE(current(auth), "expired partner finish");
  co_return page;
}

std::unique_ptr<LocalPartner::Publication> LocalPartner::writer(const Database& db, Term term) {
  auto& scope = active.at(db.object.namespaceId);
  const auto& auth = scope.authority;
  Shard shard{db.object.namespaceId, shardOf(db.object.objectId, auth.registration.shards)};
  Publication::Access access{
    [this, auth] { return check(auth); },
    [this, auth] { return current(auth); },
    [this, auth] { return namespaceState(auth.registration.namespaceId); }
  };
  return std::make_unique<Publication>(marks, *scope.hints, db, std::move(shard), term,
      GrowthLimits{}.encodedSmallLogLimit, std::move(access));
}

kj::Promise<void> LocalPartner::ensureHint(AlarmHint hint) {
  auto& pending = active.at(hint.shard.namespaceId).ready;
  auto key = std::pair(hint.objectId, hint.term);
  pending.erase(key);
  auto publication = writer({{hint.shard.namespaceId, hint.objectId}, 0}, hint.term);
  co_await publication->ensureHint(std::move(hint));
  pending.emplace(std::move(key), std::move(publication));
}

kj::Promise<void> LocalPartner::createSmallLog(FileKey file, std::string bytes) {
  auto& db = file.database;
  std::unique_ptr<Publication> publication;
  if (db.number) {
    publication = writer(db, file.file.term);
  } else {
    auto& pending = active.at(db.object.namespaceId).ready;
    auto proof = pending.extract({db.object.objectId, file.file.term});
    KJ_REQUIRE(!proof.empty(), "missing partner hint for this stream");
    publication = std::move(proof.mapped());
  }
  co_await publication->createSmallLog(std::move(file), std::move(bytes));
}

}  // namespace coworkerd::data
