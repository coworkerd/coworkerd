#include "local-partner.h"
#include "../disk-full.h"
#include "../durable-log.h"
#include "support.h"
#include "terms.h"

#include <kj/vector.h>
#include <exception>

namespace coworkerd::data {

LocalPartner::LocalPartner(DurableLog& log, kj::TaskSet& commands, Check check, Closed closed)
    : PartnerDisk(log.partnerQueue(), GrowthLimits{}.recordLimit), log(log), commands(commands),
      check(std::move(check)), closed(std::move(closed)),
      marks(log.store.value()), partner(log.settings.nodeId, *this, log.settings.config.segmentIntervalMs,
          GrowthLimits{}.encodedSmallLogLimit, ltx::codec()) {}

uint32_t LocalPartner::intervalMs() const {
  return log.settings.config.segmentIntervalMs;
}

void LocalPartner::pulse(SessionStart start, Lookup lookup) {
  commands.add(tick(std::move(start), std::move(lookup)));
}

kj::Promise<void> LocalPartner::inventory(const SessionStart& start, const Lookup& lookup,
    std::vector<kj::Own<void>>& scopes) {
  std::vector<std::string> names;
  {
    // Only the local cursor needs serialization. A pending CONTROL
    // lookup reserves its own namespace, never the next pass.
    scanning = true;
    KJ_DEFER(scanning = false);
    // This cursor is local and ordered by namespace. Include fully trimmed
    // rows so that a deletion found after a crash also retires the roster.
    // Once is enough for them in a registration: a later deletion comes with
    // a notice. Only records that are left to upload need the answer anew.
    if (liveIn.owner_before(start.epoch) || start.epoch.owner_before(liveIn)) live.clear();
    liveIn = start.epoch;
    std::string cursor;
    do {
      KJ_REQUIRE(start.current() && log.holdsDataEpoch(start.local.nodeEpoch));
      auto page = recover({}, cursor, INVENTORY_PAGE);
      KJ_REQUIRE(page.next.empty() || page.next > cursor, "stalled partner inventory");
      for (auto& row: page.positions) {
        auto& id = row.durable.database.object.namespaceId;
        if (!draining && !row.firstRetained && live.contains(id)) continue;
        if (names.empty() || names.back() != id) names.push_back(std::move(id));
      }
      cursor = std::move(page.next);
      if (!cursor.empty()) co_await kj::evalLater([] {});
    } while (!cursor.empty());
  }

  // One namespace usually covers many rows. Limit outstanding CONTROL
  // reads to a page, but let a free reader continue beyond a stalled id.
  size_t next = 0;
  std::exception_ptr failure;
  auto read = [&]() -> kj::Promise<void> {
    while (next < names.size() && checking.size() < INVENTORY_PAGE) {
      auto& id = names[next++];
      if (!checking.insert(id).second) continue;
      KJ_DEFER(checking.erase(id));
      KJ_REQUIRE(start.current() && log.holdsDataEpoch(start.local.nodeEpoch));
      try {
        auto registered = co_await lookup(start, id);
        KJ_REQUIRE(start.current() && log.holdsDataEpoch(start.local.nodeEpoch) && registered.revocations &&
            (!revocations || revocations == registered.revocations), "expired partner recovery");
        revocations = std::move(registered.revocations);
        if (revocations->isNamespaceDeleted(id)) {
          // Keep the deletion visible through the journal pass, including
          // the interval after CONTROL returned a missing registration.
          scopes.push_back(kj::heap(std::move(registered.watch)));
          continue;
        }
        KJ_REQUIRE(registered.record.has_value() && registered.record->namespaceId == id,
            "missing partner registration");
        scopes.push_back(hold({start, std::move(*registered.record), revocations}));
        live.insert(id);
      } catch (...) {
        if (!failure) failure = std::current_exception();
      }
    }
  };
  kj::Vector<kj::Promise<void>> reads;
  // Budget all overlapping rounds together. A reader either finishes
  // or owns exactly one entry while suspended. It takes its next entry
  // on the same loop turn that frees the previous one.
  auto available = INVENTORY_PAGE - checking.size();
  for (size_t i = 0; i < available && i < names.size(); ++i) reads.add(read());
  co_await kj::joinPromises(reads.releaseAsArray());
  if (failure) std::rethrow_exception(failure);
}

kj::Promise<void> LocalPartner::drainForDeparture(SessionStart start, Lookup lookup) {
  KJ_REQUIRE(admissionClosed() && !draining && !scanning && checking.empty(), "partner inventory still in use");
  draining = true;
  KJ_DEFER(draining = false);
  // A timer pass can skip a namespace whose reader is busy. Departure
  // must hold the verified namespaces through the entire forced upload.
  std::vector<kj::Own<void>> scopes;
  co_await inventory(start, lookup, scopes);
  KJ_REQUIRE(start.current() && log.holdsDataEpoch(start.local.nodeEpoch), "expired partner drain");
  co_await partner.leavePermanently();
  KJ_REQUIRE(start.current() && log.holdsDataEpoch(start.local.nodeEpoch) && admissionClosed(),
      "lost partner departure proof");
}

kj::Promise<void> LocalPartner::tick(SessionStart start, Lookup lookup) {
  if (!usable()) commands.add(reopenList());
  // A later timer can run the journal with the proofs already obtained
  // even if a different registration is still outstanding on CONTROL.
  std::vector<kj::Own<void>> scopes;
  std::exception_ptr failure;
  if (!draining && !scanning && checking.size() < INVENTORY_PAGE) {
    try {
      co_await inventory(start, lookup, scopes);
    } catch (...) {
      failure = std::current_exception();
    }
  }
  KJ_REQUIRE(start.current() && log.holdsDataEpoch(start.local.nodeEpoch));
  // Suspended metadata reads have their own bound. Counting those as
  // uploads could starve the last free reader of an independent retry.
  if (pulses > PartnerLimits{}.recoveryUploads) {
    // The journal owns accepted work. Drop only this redundant observer.
    co_await partner.tick(uint64_t(monotonicTimeMs())).exclusiveJoin(kj::evalLater([] {}));
    if (failure) std::rethrow_exception(failure);
    co_return;
  }
  ++pulses;
  KJ_DEFER(--pulses);
  try {
    co_await partner.tick(uint64_t(monotonicTimeMs()));
  } catch (...) {
    if (!failure) throw;
  }
  if (failure) std::rethrow_exception(failure);
}

kj::Promise<bool> LocalPartner::facetDeleted(Database db) {
  auto auth = active.at(db.object.namespaceId).authority;
  KJ_REQUIRE(current(auth));
  auto marked = co_await marks.deleted(db);
  KJ_REQUIRE(current(auth));
  co_return marked;
}

kj::Promise<bool> LocalPartner::hasSuccessor(Shard shard, Term term) {
  if (!validTerm(term + 1)) co_return false;
  auto auth = active.at(shard.namespaceId).authority;
  auto use = hold(auth);
  auto reply = co_await marks.objects.get(key(TermKey{shard, term + 1, TermKey::TERM}));
  KJ_REQUIRE(current(auth), "expired partner term check");
  if (reply.status == 404 && objectErrorCode(reply.bytes) == "NoSuchKey") co_return false;
  requireStorage(reply.status == 200, "cannot check next partner term");
  auto next = decodeTerm(reply.bytes, auth.start.expected.format);
  requireStorage(next && next->shard == shard && next->number == term + 1, "invalid next partner term");
  co_return true;
}

kj::Promise<PartnerListingPage> LocalPartner::listDatabase(Database db, std::string cursor) {
  auto& scope = active.at(db.object.namespaceId);
  auto use = hold(scope.authority);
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
    result.files.push_back({object.key.substr(prefix.size()), std::move(object.etag), object.size});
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

void LocalPartner::reportSettlement(const PartnerPosition& end, uint64_t first, const char* proof,
    bool conflict, const std::string& directory) {
  log.reportPartnerSettlement(end, first, proof, conflict, directory);
}

kj::Promise<void> LocalPartner::fenceAndFlush(Shard shard, Term term) {
  if (closed) closed(shard, term);
  return PartnerDisk::fenceAndFlush(std::move(shard), term);
}

kj::Promise<void> LocalPartner::appendAndFlush(const Commit& commit, bool prefix, uint64_t now) {
  try {
    co_await PartnerDisk::appendAndFlush(commit, prefix, now);
    full = false;
  } catch (const kj::Exception& error) {
    full = coworkerd::diskFull(error);
    if (full) log.reportFullDisk(log.settings.nodeId);
    if (!usable()) commands.add(reopenList());
    throw;
  }
}

kj::Promise<void> LocalPartner::reopenList() {
  if (reopening) co_return;
  reopening = true;
  KJ_DEFER(reopening = false);
  while (!usable()) {
    try {
      co_await reopen();
    } catch (const kj::Exception&) {
      // The failed write has said why.
    }
    if (!usable()) co_await log.timer.afterDelay(1 * kj::SECONDS);
  }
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
  if (found == active.end()) {
    if (revocations && revocations->isNamespaceDeleted(std::string(id))) return {PartnerNamespace::MARKED_DELETED};
    return {PartnerNamespace::UNVERIFIED};
  }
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
  KJ_REQUIRE(current(auth) && (!revocations || revocations == auth.revocations), "expired partner scope");
  revocations = auth.revocations;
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
    scope.hints = auth.revocations->makeHintStore(marks.objects, auth.registration.namespaceId,
        state::formatOnlyBody(auth.start.expected.format), [this, auth] { return current(auth); },
        auth.registration.shards);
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
  // Pressure and fence retries can outlive the request that started
  // them. Pin the local hint store through the entire asynchronous call.
  auto& scope = active.at(hint.shard.namespaceId);
  auto use = hold(scope.authority);
  auto& pending = scope.ready;
  auto key = std::pair(hint.objectId, hint.term);
  pending.erase(key);
  auto publication = writer({{hint.shard.namespaceId, hint.objectId}, 0}, hint.term);
  co_await publication->ensureHint(std::move(hint));
  pending.emplace(std::move(key), std::move(publication));
}

kj::Promise<void> LocalPartner::createSmallLog(FileKey file, std::string bytes) {
  auto& db = file.database;
  auto use = hold(active.at(db.object.namespaceId).authority);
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
