#include "inter-node-generation.h"
#include "support.h"
#include "active-root.h"
#include "node-partners.h"
#include "node-finish.h"
#include "node-inbound.h"
#include "local-partner.h"
#include "node-opening.h"
#include "owner-handover.h"
#include "departure-store.h"
#include "partner-files.h"
#include "writer-admission.h"
#include "writer-frames.h"
#include "writer-host.h"
#include "writer-quota.h"
#include "serving-opens.h"
#include "replay-job.h"
#include "facet-registry-owner.h"
#include "writer-channels.h"
#include "shard-routes.h"
#include "ox-write-probe.h"
#include "test-writer-timeouts.h"
#include "test-node-port.h"
#include "test-owner-recovery.h"
#include "bucket-members.h"
#include "../alarm-schedule.h"
#include "../durable-log-port.h"
#include "../durable-shards.h"
#include "../root-objects.h"
#include "state/fresh-bucket.h"

#include <cstdlib>
#include <fcntl.h>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/ioctl.h>
#include <iostream>
#include <sstream>
#include <thread>

namespace coworkerd::data {
void cancelServingOpen(DurableLogPort&, const std::string&);
namespace {

// As a file worker that has just started.
OwnerIndexReply runIndex(const std::filesystem::path& stack, const OwnerIndexJob& job) {
  OwnerReceiptNames names;
  return OwnerIndexReply::run(stack, job, names);
}
namespace xs = state::integration;
const Shard scope{std::string(64, 'a'), 3};
const Member self{"owner", 1};
const Shard otherScope{std::string(64, 'b'), scope.number};

struct Reader final: state::NamespaceReader {
  bool marked = false;
  FinishProbe probe;
  std::function<kj::Promise<void>()> beforeRegistration;
  ObjectStore* bucket = nullptr;
  state::NamespaceRegistration record{scope.namespaceId, "blue", state::NamespaceRegistration::CLASS, 1024, 1};
  std::optional<state::NamespaceRegistration> other;
  kj::Promise<std::optional<state::NamespaceRegistration>> registration(std::string id) override {
    KJ_REQUIRE(id == scope.namespaceId || (other && other->namespaceId == id));
    auto expected = id == scope.namespaceId ? record : *other;
    if (auto pause = std::exchange(beforeRegistration, {})) co_await pause();
    if (probe.beforeRegistration) co_await probe.beforeRegistration();
    if (!bucket) co_return expected;
    auto response = co_await bucket->get(state::key(state::NamespaceKey{id, false}));
    if (response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey") co_return std::nullopt;
    KJ_REQUIRE(response.status == 200 && state::decodeNamespaceRegistration(response.bytes) == expected);
    auto value = std::move(expected);
    if (probe.fault == FinishProbe::CHANGED) {
      ++value.createdUnixMs;
      probe.fault = FinishProbe::NONE;
    }
    co_return value;
  }
  kj::Promise<bool> deleted(std::string id) override {
    KJ_REQUIRE(id == scope.namespaceId || (other && other->namespaceId == id));
    if (probe.fault == FinishProbe::UNKNOWN) {
      probe.fault = FinishProbe::NONE;
      KJ_FAIL_REQUIRE("unknown namespace deletion");
    }
    if (marked || !bucket) co_return marked;
    auto response = co_await bucket->get(state::key(state::NamespaceKey{id, true}));
    if (response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey") co_return false;
    auto deletion = state::decodeNamespaceDeletion(response.bytes);
    KJ_REQUIRE(response.status == 200 && deletion && deletion->namespaceId == id);
    co_return true;
  }
};

struct Catalog final: catalog::TenantAccess {
  bool refusePin = false, unloaded = false;
  unsigned pins = 0;
  static catalog::Tenant load(const Shard& shard, std::string id) {
    auto loaded = std::make_shared<catalog::LoadedTenant>();
    auto& view = loaded->manifest;
    view.status = "active";
    view.tenantId = std::move(id);
    view.revision = 1;
    view.computation[0] = 1;
    auto& worker = view.workers["work"];
    worker.namespaces["Count"] = {shard.namespaceId, 1, "active", 1024};
    VersionDefinition version;
    version.versionId = "v1";
    version.compatibilityDate = "2025-01-01";
    version.mainModule = "entry.js";
    auto script = state::module(view.tenantId, "export class Count {}");
    auto directory = state::package(view.tenantId, {{{"entry.js", "esm", script.key.hash, script.bytes.size()}}, {}, 0});
    version.contentHash = directory.key.hash;
    version.declaredClasses = {"Count"};
    auto definition = state::definition(view.tenantId, "work", version);
    worker.versions[version.versionId] = {definition.key.hash, 1};
    worker.active = ManifestPointer{version.versionId, definition.key.hash, {}};
    loaded->content = std::make_shared<const std::vector<state::CodeObject>>(
        std::vector<state::CodeObject>{std::move(definition), std::move(directory), std::move(script)});
    return loaded;
  }
  catalog::Tenant loaded = load(scope, "blue"), other;
  unsigned otherPins = 0;
  void withdraw() { notifyWithdrawal("blue"); }
  void replace(catalog::Tenant next) {
    loaded = std::move(next);
    notifyReplacement(loaded->manifest);
  }
  std::function<kj::Promise<void>()> beforeLookup;
  kj::Promise<catalog::Lookup> byId(std::string id) override {
    if (other && id == other->manifest.tenantId) return catalog::Lookup{other};
    KJ_REQUIRE(id == "blue");
    if (beforeLookup) return beforeLookup().then([this] { return catalog::Lookup{loaded}; });
    return catalog::Lookup{loaded};
  }
  std::optional<Identity> identity(const std::string& id) const override {
    if (unloaded || (id != "blue" && !(other && id == other->manifest.tenantId))) return std::nullopt;
    const auto& manifest = (id == "blue" ? loaded : other)->manifest;
    return Identity{manifest.revision, manifest.computation};
  }
  bool isCurrent(const catalog::Tenant& tenant) const override {
    return tenant == loaded || (other && tenant == other);
  }
  void pin(const catalog::Tenant& tenant) override {
    KJ_REQUIRE(!std::exchange(refusePin, false), "lost adoption after OPEN");
    KJ_REQUIRE(isCurrent(tenant));
    ++(tenant == loaded ? pins : otherPins);
  }
  void unpin(std::string id) override {
    KJ_REQUIRE(id == "blue" || (other && id == other->manifest.tenantId));
    auto& n = id == "blue" ? pins : otherPins;
    KJ_REQUIRE(n);
    --n;
  }
};

void unreadPageClose(kj::AsyncIoContext& io) {
  int fd[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, fd));
  auto worker = io.lowLevelProvider->wrapInputFd(kj::OwnFd(fd[0]));
  kj::OwnFd receiver(fd[1]);
  kj::Canceler reads;
  auto pending = reads.wrap(kj::Promise<void>(kj::NEVER_DONE));
  auto closed = watchPageReceiver(*worker, reads);
  std::string page(4096, 'p');
  KJ_REQUIRE(::write(fd[0], page.data(), page.size()) == ssize_t(page.size()));
  receiver = kj::OwnFd();
  io.provider->getTimer().timeoutAfter(kj::SECONDS, kj::mv(closed)).wait(io.waitScope);
  KJ_REQUIRE(pending.poll(io.waitScope));
  KJ_REQUIRE(kj::runCatchingExceptions([&] { pending.wait(io.waitScope); }) != kj::none);
}

// A suspended work item models one in-progress replay. A missing
// fulfiller means that its last branch has gone away.
void openLimits(kj::WaitScope& wait) {
  struct Errors final: kj::TaskSet::ErrorHandler {
    void taskFailed(kj::Exception&&) override { KJ_UNREACHABLE; }
  } errors;
  Catalog catalog;
  kj::TimerImpl clock(kj::origin<kj::TimePoint>());
  kj::TaskSet tasks(errors);
  ServingOpens serving(catalog, tasks, clock);
  serving.started("child-1", 1);
  struct Route { ServingOpens::Open opening; };
  auto start = [&](const char* tenant) {
    auto work = kj::newPromiseAndFulfiller<void>();
    auto route = std::make_shared<Route>();
    serving.start(kj::mv(work.promise), route, tenant, "ns", "object", "child", 1);
    return std::pair{route, kj::mv(work.fulfiller)};
  };
  auto expire = [&] {
    clock.advanceTo(clock.now() + ServingOpens::GRACE);
    kj::evalLast([] {}).wait(wait);
  };
  auto a = start("blue"), b = start("blue"), c = start("red"), d = start("red");
  auto waiting = start("blue");
  auto request = waiting.first->opening.wait();
  for (auto* job: {&a, &b, &c, &d}) { auto left = job->first->opening.wait(); }
  expire();
  for (auto* job: {&a, &b, &c, &d, &waiting}) KJ_REQUIRE(job->second->isWaiting());
  auto e = start("green");
  { auto left = e.first->opening.wait(); }
  KJ_REQUIRE(e.second->isWaiting());
  expire();
  KJ_REQUIRE(!e.second->isWaiting() && waiting.second->isWaiting());
  auto joined = c.first->opening.wait();  // immediately returns a node place
  auto f = start("blue"), g = start("green");
  { auto left = f.first->opening.wait(); }
  { auto left = g.first->opening.wait(); }
  expire();
  KJ_REQUIRE(!f.second->isWaiting() && g.second->isWaiting());
  a.second->reject(KJ_EXCEPTION(FAILED, "store read failed"));
  for (auto* job: {&b, &c, &d, &g, &waiting}) job->second->fulfill();
  joined.wait(wait);
  request.wait(wait);
  tasks.onEmpty().wait(wait);
}

void rootInstallFailures(kj::TimePoint now) {
  RootInstallFailures failures;
  failures.failed("one", now);
  KJ_REQUIRE(!failures.blocked("one", now));
  failures.failed("one", now);
  KJ_REQUIRE(!failures.blocked("two", now));
  for (int i = 0; i < 10; ++i)
    KJ_REQUIRE(failures.blocked("one", now + i * 100 * kj::MILLISECONDS));
  now += kj::SECONDS;
  KJ_REQUIRE(!failures.blocked("one", now));
  failures.failed("one", now);
  KJ_REQUIRE(failures.blocked("one", now));
  failures.succeeded("one");
  KJ_REQUIRE(!failures.blocked("one", now));
}

void facetDispatch() {
  Object object{scope.namespaceId, std::string(64, 'e')};
  Term term{4};
  WriterDispatch target{"durable", 7, 1, {}};
  auto root = target.route({object, 0}, term);
  KJ_REQUIRE(!root.facet && !root.parent && root.name.empty());
  Database db{object, 41};
  target.facet = std::make_shared<const FacetHandle>(FacetHandle{db, term, 3, 2, FacetName{27, "page"}});
  auto child = target.route(db, term);
  KJ_REQUIRE(target.socketFacet("durable", 7, 3) == 41);
  KJ_REQUIRE(!target.socketFacet("durable", 7, 41) && !target.socketFacet("durable", 8, 3) &&
      !target.socketFacet("other", 7, 3));
  KJ_REQUIRE(child.objectName == root.objectName && child.uniqueKey == root.uniqueKey &&
      child.storageId == root.storageId && child.facet == 3 && child.parent == 2 && child.name == "page");
  KJ_REQUIRE(kj::runCatchingExceptions([&] { target.route({object, 3}, term); }) != kj::none);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { target.route(db, 5); }) != kj::none);
}

void writerQuotas() {
  Catalog catalog;
  WriterQuotas quotas(catalog);
  auto original = catalog.loaded;
  auto limit = quotas.bind(original, "blue");
  KJ_REQUIRE(limit->load() == original->manifest.quotas.durableObjectBytes && limit->load());
  auto next = std::make_shared<catalog::LoadedTenant>(*original);
  ++next->manifest.revision;
  next->manifest.quotas.durableObjectBytes = 4096;
  catalog.replace(next);
  KJ_REQUIRE(limit->load() == 4096 && quotas.bind(next, "blue") == limit);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { quotas.bind(original, "blue"); }) != kj::none);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { quotas.bind(next, "red"); }) != kj::none);
  KJ_REQUIRE(limit->load() == 4096);
}

void reportTenantBytes() {
  Database db{{scope.namespaceId, std::string(64, '1')}, 0};
  GrowthAccount account;
  account.bindNamespace(scope.namespaceId, "blue");
  account.setTenantQuota("blue", 16384);
  account.setDatabaseBytes(db, 4096);
  account.setDatabaseBytes({db.object, 1}, 4096);
  account.evictDatabase({db.object, 1});
  account.setRemoteTenantBytes("blue", 4096);
  auto hold = account.hold(db, 4096);
  KJ_REQUIRE(account.reservedTenantBytes("blue") == 4096 && !account.available(db).tenantBytesFree);
  auto row = account.tenantUsage().at("blue");
  KJ_REQUIRE(row.localBytes == 8192 && row.quotaBytes == 16384);
}

void databaseReadmission(kj::WaitScope& wait) {
  Reader reader;
  reader.record.kind = state::NamespaceRegistration::DATABASE;
  Catalog tenants;
  auto loaded = std::make_shared<catalog::LoadedTenant>();
  auto& m = loaded->manifest;
  m.tenantId = "blue";
  m.status = "active";
  m.revision = 1;
  m.databases["books"] = {{scope.namespaceId, 1, "active", 1024}, {}, {}, {}};
  tenants.loaded = loaded;
  NamespaceRevocations revocations;
  catalog::NamespaceDispatch dispatch(reader, tenants, revocations);
  Object root{scope.namespaceId, state::databaseRootId(scope.namespaceId)};
  Shard shard{root.namespaceId, shardOf(root.objectId, 1024)};
  Term term{1};
  auto owner = std::get<catalog::NamespaceOwner>(dispatch.adopt(shard, term,
      dispatch.beginGrant(shard, term), [] { return true; }).wait(wait));
  auto target = owner.deployment();
  auto allowed = [&] { return dispatch.forwarded(owner, shard, term, root, target, nullptr); };
  auto retry = [&] { return refreshedOpening(tenants, dispatch, owner, shard, term, root).wait(wait); };
  KJ_REQUIRE(allowed() && !retry());
  tenants.replace(std::make_shared<catalog::LoadedTenant>(*loaded));
  KJ_REQUIRE(!allowed());
  KJ_REQUIRE(retry() && allowed() && !retry());
  auto changed = std::make_shared<catalog::LoadedTenant>(*loaded);
  ++changed->manifest.revision;
  tenants.replace(changed);
  KJ_REQUIRE(!retry() && !allowed());
  dispatch.release(shard, term);
}

void idleShardListing(kj::WaitScope& wait) {
  struct Groups {
    kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t, std::string token, std::string delimiter) {
      KJ_REQUIRE(delimiter == "/");
      ObjectListingPage page;
      if (prefix == DATA_PREFIX) {
        KJ_REQUIRE(token.empty());
        page.commonPrefixes = {namespacePrefix(scope.namespaceId)};
      } else {
        KJ_REQUIRE(prefix == shardsPrefix(scope.namespaceId));
        if (token.empty()) {
          page.commonPrefixes = {prefix + "3/", prefix + "04/"};
          page.nextToken = "second";
        } else {
          KJ_REQUIRE(token == "second");
          page.commonPrefixes = {prefix + "8/", shardsPrefix(otherScope.namespaceId) + "9/"};
        }
      }
      co_return page;
    }
  } groups;
  std::vector<Shard> seen;
  visitShardGroups(groups, [] { return true; }, [&](std::vector<Shard> page) -> kj::Promise<void> {
    KJ_REQUIRE(page.size() == 1);
    seen.push_back(page.front());
    co_return;
  }).wait(wait);
  KJ_REQUIRE(seen.size() == 2 && seen.front() == scope &&
      seen.back().namespaceId == scope.namespaceId && seen.back().number == 8);
}

void restoreAdmission(kj::WaitScope& wait) {
  Reader reader;
  reader.record.kind = state::NamespaceRegistration::DATABASE;
  Catalog tenants;
  auto ticket = std::make_shared<catalog::LoadedTenant>();
  auto& m = ticket->manifest;
  m.status = "active";
  m.tenantId = "blue";
  m.revision = 3;
  auto id = scope.namespaceId;
  auto source = std::string(64, 'f');
  auto operation = std::string(16, 'b');
  state::RestoreIntent intent{operation, source, int64_t{90},
      {state::databaseRootId(source), 0, 1, uint64_t{1} << 63, std::string(64, 'd')}};
  m.databases["copy"] = {{id, 3, "restoring", 1024}, intent, {}, {}};
  tenants.loaded = ticket;
  struct Live final: catalog::CatalogSource {
    state::Manifest manifest;
    uint64_t monotonicMs() const override { return 1; }
    kj::Promise<std::optional<state::Manifest>> read(std::string tenant) override {
      KJ_REQUIRE(tenant == manifest.tenantId);
      return std::optional(manifest);
    }
    kj::Promise<std::optional<state::Claim>> latest(std::string) override { KJ_UNREACHABLE; }
    kj::Promise<std::optional<state::NamespaceRegistration>> registration(std::string) override { KJ_UNREACHABLE; }
    kj::Promise<std::vector<state::CodeObject>> content(const state::Manifest&) override { KJ_UNREACHABLE; }
    bool matchesDefinition(const state::Manifest&, const state::CodeObject&) const override { KJ_UNREACHABLE; }
    catalog::Tenant selectRoute(std::string_view, std::string_view,
        std::span<const catalog::Tenant>) const override { KJ_UNREACHABLE; }
  } live;
  live.manifest = m;
  auto grant = RestoreGrant::bind(reader, tenants, live, "blue", "copy", id, operation).wait(wait);
  unsigned sent = 0;
  auto send = [&]() -> kj::Promise<bool> { ++sent; co_return true; };
  KJ_REQUIRE(tenants.pins == 1 && grant->shard().number == shardOf(state::databaseRootId(id), 1024));
  tenants.replace(std::make_shared<catalog::LoadedTenant>(*ticket));
  KJ_REQUIRE(!tenants.isCurrent(ticket) && grant->current() && grant->create(send).wait(wait));
  auto& target = live.manifest.databases.at("copy");
  target.status = "active";
  target.restoreReceipt = std::exchange(target.restore, {});
  target.restoredAtUnixMs = 123;
  KJ_REQUIRE(!grant->create(send).wait(wait) && sent == 1);
  auto active = std::make_shared<catalog::LoadedTenant>();
  active->manifest = live.manifest;
  tenants.replace(active);
  KJ_REQUIRE(!grant->current() && grant->activated({active, reader.record, {}, "copy", {}}));
  tenants.replace(ticket);
  KJ_REQUIRE(!grant->current(), "a stale replacement restored a withdrawn grant");
  grant.reset();
  KJ_REQUIRE(!tenants.pins);
}

struct Exclusive final: xs::SetupExclusion<ObjectStore> {
  const ObjectStore* store = nullptr;
  bool heldFor(const ObjectStore& objects) const override { return store == &objects; }
};

struct NoPredecessor final: TermPartners {
  kj::Promise<void> finish(TermRecord, TermRecord, DatabaseSink, Answer) override {
    KJ_FAIL_REQUIRE("first term tried to finish a predecessor");
  }
};

struct Hold {
  kj::PromiseFulfillerPair<void> gate = kj::newPromiseAndFulfiller<void>();
  kj::PromiseFulfillerPair<void> entered = kj::newPromiseAndFulfiller<void>();
};

void beforeLocator(kj::WaitScope& wait, ObjectStore& objects, NodeGrant& grant, Hold& hold,
    kj::ForkedPromise<Takeover>& attempt, const TermRecord& candidate) {
  hold.entered.promise.exclusiveJoin(attempt.addBranch().then([](Takeover) -> void {
    KJ_FAIL_REQUIRE("opened without the locator");
  })).wait(wait);
  auto terms = grant.terms({});
  auto clue = objects.get(key(termLocator(candidate))).wait(wait);
  KJ_REQUIRE(clue.status == 404 && objectErrorCode(clue.bytes) == "NoSuchKey");
  KJ_REQUIRE(!attempt.addBranch().poll(wait) && terms.latest(scope).wait(wait) == candidate &&
      !terms.ended(scope, candidate.number).wait(wait));
}

// The isolated process has a dedicated receipt stream. Its caller owns
// the case and attempt, and releases only this exact operation.
struct Receipts {
  const state::Bucket& expected;
  unsigned sequence = 0;
  void wait(std::string_view operation) {
    auto id = std::to_string(++sequence);
    auto& ns = scope.namespaceId;
    std::cout << "ox-term " << "{\"operation\":\"" << operation << "\",\"receiptId\":\"" << id
        << "\",\"detail\":{\"namespaceId\":\"" << ns << "\",\"shard\":3,\"term\":\"1\""
        << ",\"clusterId\":\"" << expected.clusterId << "\""
        << ",\"registration\":\"" << state::key(state::NamespaceKey{ns, false})
        << "\",\"mark\":\"" << state::key(state::NamespaceKey{ns, true})
        << "\",\"key\":\"" << key(TermKey{scope, 1, TermKey::TERM})
        << "\",\"nonce\":\"" << std::string(32, 'b') << "\"}}" << std::endl;
    std::string answer;
    std::getline(std::cin, answer);
    KJ_REQUIRE(answer == id, "unrelated term receipt");
  }
};

// This entry point runs only on a new isolated bucket, with no other
// writers. Use the real term adapter, latest-term reads and alarm locator.
BucketMembers registerOwner(kj::WaitScope& wait, ObjectStore& objects, uint64_t format) {
  auto record = memberRecordJson({"owner", "127.0.0.1:1234", "active", "one", 1, 1, 1, 1, 0, INTER_NODE_GENERATION});
  KJ_REQUIRE(objects.createOnce(memberRegistrationKey("owner", 1), record).wait(wait).created);
  KJ_REQUIRE(objects.createOnce(memberHeartbeatKey("owner", 1), record).wait(wait).created);
  return BucketMembers(objects, format, self, 60, 1000, [] { return BucketMembers::Recovery{}; },
      [](const ObjectListing&) -> kj::Promise<void> { return kj::READY_NOW; });
}

void firstTerm(kj::WaitScope& wait, kj::Timer& timer, ObjectStore& objects, NodeGrant& grant, uint64_t format,
    std::shared_ptr<NamespaceRevocations> registry, Receipts* receipts) {
  auto members = registerOwner(wait, objects, format);
  TermRecord next{scope, 1, self, "one", std::string(32, 'b'), {}, 0};
  NodeClaim claim{registry, [&](const TermRecord& record) { return record != next; }};
  if (receipts) {
    claim.waitToDispatch = [&]() -> kj::Promise<void> {
      receipts->wait("term-create-before");
      return kj::READY_NOW;
    };
    claim.afterCreate = [&](const TermRecord& winner) -> kj::Promise<void> {
      KJ_REQUIRE(winner == next);
      receipts->wait("term-create-after");
      return kj::READY_NOW;
    };
  }
  Hold locator;
  bool observed = false;
  claim.beforeLocator = [&](const AlarmLocator& clue) -> kj::Promise<void> {
    KJ_REQUIRE(clue == termLocator(next) && !observed);
    observed = true;
    if (receipts) co_return;
    locator.entered.fulfiller->fulfill();
    co_await kj::mv(locator.gate.promise);
  };
  auto terms = grant.terms(claim.checks());
  NodeFinish finish{timer, 2 * kj::SECONDS,
    [](const std::string&) -> std::optional<PeerIdentity> { KJ_UNREACHABLE; }};
  auto open = [&] { return grant.acquire(members, claim, finish, next); };
  if (receipts) {
    bool opened = false;
    auto failed = kj::runCatchingExceptions([&] { opened = open().wait(wait).status == Takeover::OPEN; });
    if (registry->isNamespaceDeleted(scope.namespaceId)) {
      KJ_REQUIRE(!opened && !observed && !terms.ended(scope, 1).wait(wait));
      if (receipts->sequence == 1) {
        // Deletion while the pre-dispatch barrier was held must prevent the PUT.
        auto record = objects.get(key(TermKey{scope, 1, TermKey::TERM})).wait(wait);
        KJ_REQUIRE(record.status == 404 && objectErrorCode(record.bytes) == "NoSuchKey");
        KJ_REQUIRE(kj::runCatchingExceptions([&] { terms.latest(scope).wait(wait); }) != kj::none);
      } else {
        // After a completed conditional PUT the original term must remain,
        // but a deleted namespace has no serving tip.
        KJ_REQUIRE(receipts->sequence == 2 && terms.record(scope, 1).wait(wait) == next);
        KJ_REQUIRE(kj::runCatchingExceptions([&] { terms.latest(scope).wait(wait); }) != kj::none);
      }
      return;
    }
    KJ_IF_SOME(error, failed) { kj::throwRecoverableException(kj::mv(error)); }
    KJ_REQUIRE(opened && observed);
    return;
  }
  auto attempt = open().fork();
  beforeLocator(wait, objects, grant, locator, attempt, next);
  locator.gate.fulfiller->fulfill();
  KJ_REQUIRE(attempt.addBranch().wait(wait).status == Takeover::OPEN && observed &&
      terms.latest(scope).wait(wait) == next);
  KJ_REQUIRE(terms.latest(scope).wait(wait) == next && !terms.ended(scope, 1).wait(wait));
  observed = false;
  KJ_REQUIRE(open().wait(wait).status == Takeover::OPEN && !observed, "retry recreated a locator");
}

// No loop of these fixtures brings the node its control information. It is
// as fresh as it can be here, on a clock that stands still unless a test moves it.
std::shared_ptr<ControlRounds> freshRounds(ControlRounds::Clock clock = [] { return 0.0; }) {
  auto rounds = std::make_shared<ControlRounds>(std::move(clock));
  for (auto kind: ControlRounds::KINDS) rounds->applied(rounds->begin(kind));
  return rounds;
}

void bindFixture(DurableShards& shards, DurableLogPort& port, AlarmSchedule& alarms, DataHooks hooks) {
  if (!hooks.rounds) hooks.rounds = freshRounds();
  bindDataHooks(shards, port, alarms, std::move(hooks));
}

template <class T>
void refused(kj::Promise<T> call, kj::WaitScope& wait, kj::SourceLocation at = {}) {
  auto error = kj::runCatchingExceptions([&] { call.wait(wait); });
  KJ_REQUIRE(error != kj::none, "admitted an obsolete registration", at.lineNumber);
}

// Test-only rendezvous with the kernel process. Each turn is bound to
// one operation and attempt. The database bytes stay in the private slot.
void writeStep(std::string_view operation, uint64_t number, WriteAttempt attempt = {}, uint64_t sum = 0) {
  auto id = std::to_string(number) + "/" + std::to_string(attempt.open) + "/" +
      std::to_string(attempt.sequence) + "/" + std::string(operation);
  std::cout << "ox-write " << id << " " << sum << std::endl;
  std::string answer;
  std::getline(std::cin, answer);
  KJ_REQUIRE(answer == id, "unrelated write receipt");
}

struct IdleDrain: LeavingIO {
  NodeGrant& grant;
  const TermRecord& winner;
  std::function<bool()> writerCurrent;
  unsigned stops = 0, uploads = 0;
  IdleDrain(NodeGrant& grant, const TermRecord& winner, std::function<bool()> writerCurrent)
      : grant(grant), winner(winner), writerCurrent(std::move(writerCurrent)) {}
  IdleDrain(NodeGrant& grant, const NodeImage& initial)
      : IdleDrain(grant, initial.winner, initial.writerCurrent) {}
  bool leaseValid() const override { return grant.live(); }
  std::optional<Member> selfMember() const override { return self; }
  void stopConfirming(const TermRecord& old) override {
    KJ_REQUIRE(old == winner && !writerCurrent() && !stops);
    ++stops;
  }
  kj::Promise<void> uploadAll(TermRecord old) override {
    KJ_REQUIRE(stops == 1 && old == winner && !writerCurrent());
    ++uploads;
    co_return;
  }
  kj::Promise<void> notify(Member, rpc::Stopping::Reader) override { KJ_UNREACHABLE; }
  kj::Promise<bool> releaseIfHighest(Release) override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<TermRecord>> latest(Shard) override { KJ_UNREACHABLE; }
  kj::Promise<void> uploadPartnerRecords() override { KJ_UNREACHABLE; }
  kj::Promise<void> retire(Member) override { KJ_UNREACHABLE; }
};

// Stall the retained-log worker. It has no access to the attached
// stream. The shard must stop and upload that stream itself.
struct SwitchDrain final: IdleDrain {
  Hold& hold;
  SwitchDrain(NodeGrant& grant, const NodeImage& initial, Hold& hold)
      : IdleDrain(grant, initial), hold(hold) {}

  kj::Promise<void> uploadAll(TermRecord old) override {
    co_await IdleDrain::uploadAll(std::move(old));
    if (uploads == 1) {
      hold.entered.fulfiller->fulfill();
      co_await kj::mv(hold.gate.promise);
      KJ_FAIL_REQUIRE("interrupted terminal upload");
    }
  }
};

Term growPartners(kj::WaitScope& wait, ObjectStore& objects, NodeGrant& grant, NodeGrant& other,
    const NodeImage& initial, OwnerStream& stream, const SizeHistory& history,
    std::shared_ptr<NamespaceRevocations> registry) {
  const auto& old = initial.winner;
  const auto& db = history.current().database;
  const auto format = initial.expected.format;
  Term prior{1}, next{2};
  // Hold a second object's cut before dispatch. Its old waiter stays
  // alive across the switch and must not join or erase the next grant.
  const Database pending{{scope.namespaceId, "0000000000000003" + std::string(48, 'e')}, 0};
  const File sent{File::CUT, 1, 1, prior};
  unsigned attempts = 0, createdCuts = 0;
  auto paused = kj::newPromiseAndFulfiller<void>();
  auto resume = kj::newPromiseAndFulfiller<void>();
  auto retry = [&](Term grantTerm) {
    auto slot = std::make_shared<ProbeSlot>();
    slot->term = grantTerm;
    auto prepare = [&](NodeImage image, std::span<const ListedObject> listing) -> kj::Promise<void> {
      KJ_REQUIRE(image.holder == initial.holder && image.cut == sent && image.winner.number == next &&
          !image.image->history.plan().through && listing.empty());
      co_return;
    };
    auto observe = [&](OpenEvent event) -> kj::Promise<void> {
      if (event.operation == "cut-before") {
        KJ_REQUIRE(event.name == key(FileKey{pending, sent}));
        if (++attempts == 1) {
          paused.fulfiller->fulfill();
          co_await kj::mv(resume.promise);
        }
      }
      if (event.operation == "cut-after") ++createdCuts;
      co_return;
    };
    return NodeOpen{pending, grantTerm, 4096, slot, {}, prepare, observe};
  };
  auto delayed = other.openDatabase(retry(prior)).fork();
  paused.promise.exclusiveJoin(delayed.addBranch().then([] {
    KJ_FAIL_REQUIRE("old open escaped its hold");
  })).wait(wait);
  KJ_REQUIRE(attempts == 1 && !createdCuts && initial.holder->pendingCut(pending, prior) == sent);
  auto join = [&](std::string id) -> kj::Promise<void> {
    auto record = memberRecordJson({id, "127.0.0.1:1235", "active", id, 1, 1, 1, 1, 0, INTER_NODE_GENERATION});
    KJ_REQUIRE((co_await objects.createOnce(memberRegistrationKey(id, 1), record)).created);
    KJ_REQUIRE((co_await objects.createOnce(memberHeartbeatKey(id, 1), record)).created);
  };
  BucketMembers members(objects, format, self, 60, 1000, [] { return BucketMembers::Recovery{}; },
      [](const ObjectListing&) -> kj::Promise<void> { return kj::READY_NOW; });
  NodeClaim claim{registry, [&](const TermRecord& record) { return record.instance != old.instance; }};
  unsigned dispatches = 0, created = 0, observed = 0;
  Hold queued;
  claim.waitToDispatch = [&]() -> kj::Promise<void> {
    if (++dispatches == 1) co_await join("later");
    if (dispatches == 3) {
      queued.entered.fulfiller->fulfill();
      co_await kj::mv(queued.gate.promise);
    }
  };
  std::optional<std::string> inFlight;
  claim.sending = [&](const TermRecord& winner, bool sending) {
    // Model an outstanding request with neither a visible write nor a
    // definite refusal. The retry itself uses the real conditional store.
    KJ_REQUIRE(sending && !inFlight && dispatches == 2);
    inFlight = encodeTerm(winner, format);
    auto lost = KJ_EXCEPTION(DISCONNECTED, "indeterminate term dispatch");
    markWriteOutcomeUnknown(lost);
    kj::throwFatalException(kj::mv(lost));
  };
  claim.afterCreate = [&](const TermRecord& winner) -> kj::Promise<void> {
    KJ_REQUIRE(winner.nonce == std::string(32, 'd') && !created &&
        inFlight == encodeTerm(winner, format));
    ++created;
    KJ_FAIL_REQUIRE("lost second term reply");
  };
  Hold locator;
  claim.beforeLocator = [&](const AlarmLocator& clue) -> kj::Promise<void> {
    KJ_REQUIRE(clue.shardEpoch == next && clue.presence == std::string(32, 'd'));
    ++observed;
    locator.entered.fulfiller->fulfill();
    co_await kj::mv(locator.gate.promise);
  };
  Hold hold;
  SwitchDrain worker(grant, initial, hold);
  MemberTable table;
  table.grantedTtlSeconds = 60;
  table.livenessGraceMs = 1000;
  unsigned reconsidered = 0;
  PartnerLinks links(old, table, [] { return 5; }, [&] {
    // No asynchronous wake-up may race the synchronous decision.
    if (++reconsidered == 3) {
      KJ_REQUIRE(worker.stops == 1 && !initial.writerCurrent() && !stream.accepting());
    }
  });
  auto streams = [](const PartnerLinks::Refresh::Visit&) {};
  auto binding = NodePartners::bind(grant, members, claim, links, worker, streams);
  KJ_REQUIRE(kj::runCatchingExceptions([&] {
    NodePartners::bind(other, members, claim, links, worker, streams);
  }) != kj::none);
  // Observe both sides of the switch with the shared authority proofs.
  auto observer = claim;
  observer.candidate = registry->begin(scope, next);
  auto terms = other.terms(observer.checks(registry->begin(scope, prior)));
  binding->refresh().wait(wait);
  KJ_REQUIRE(!binding->reportFor(db) && !terms.fenced(old));
  join("peer").wait(wait);
  binding->refresh().wait(wait);
  auto shortfall = binding->reportFor(db);
  KJ_REQUIRE(shortfall.has_value() && shortfall->openTerm == 1 && shortfall->recorded == 0 &&
      shortfall->defaultPartners == 1 && shortfall->localFlushAlone &&
      shortfall->blocker == PartnerBlocker::ELIGIBILITY && initial.writerCurrent());
  KJ_REQUIRE(binding->reportFor(pending).has_value() &&
      !binding->reportFor({{std::string(64, 'f'), db.object.objectId}, 0}));
  // A grant outstanding at the synchronous fence cannot disappear
  // just because every confirmed log has been uploaded.
  auto granted = stream.owner().reserve(1);
  KJ_REQUIRE(std::holds_alternative<Ticket>(granted));
  links.connection({self, {"peer", 1}, 1, true}, true);
  shortfall = binding->reportFor(db);
  KJ_REQUIRE(shortfall.has_value() && !shortfall->localFlushAlone &&
      shortfall->blocker == PartnerBlocker::UPLOADING && worker.stops == 1 &&
      terms.fenced(old) && !initial.writerCurrent() && !stream.owner().drained());
  auto first = binding->propose(std::string(32, 'c'), 2);
  KJ_REQUIRE(first.has_value() && first->partners == std::vector<std::string>{"peer"} && first->confirmations == 1);
  auto changing = binding->change().fork();
  hold.entered.promise.exclusiveJoin(changing.addBranch().then([](Takeover) -> void {
    KJ_FAIL_REQUIRE("changed partners without waiting for the owner");
  })).wait(wait);
  KJ_REQUIRE(!changing.addBranch().poll(wait) && worker.uploads == 1);
  refused(binding->change(), wait);
  refused(other.openDatabase(retry(prior)), wait);
  KJ_REQUIRE(attempts == 1 && initial.holder->pendingCut(pending, prior) == sent);
  NoPredecessor none;
  refused(other.acquire(members, claim, none, *first, {}), wait);
  binding->refresh().wait(wait);
  KJ_REQUIRE(terms.latest(scope).wait(wait) == old && !terms.ended(scope, 1).wait(wait));
  hold.gate.fulfiller->fulfill();
  refused(changing.addBranch(), wait);
  shortfall = binding->reportFor(db);
  KJ_REQUIRE(shortfall.has_value() && shortfall->blocker == PartnerBlocker::UPLOAD_FAILED &&
      !shortfall->localFlushAlone && !stream.owner().drained() && !dispatches && !created);
  KJ_REQUIRE(binding->propose(std::string(32, 'f'), 3) == first);
  KJ_REQUIRE(binding->snapshot().value().shortfall.value().blocker == PartnerBlocker::UPLOAD_FAILED,
      "retry lost upload failure");
  refused(binding->change(), wait);
  KJ_REQUIRE(worker.uploads == 2 && !dispatches && !created &&
      stream.owner().unuploaded(0, 1).empty() && !stream.owner().drained());
  refused(initial.evictOwner(), wait);
  std::get<Ticket>(granted).reset();
  KJ_REQUIRE(stream.owner().drained());
  KJ_REQUIRE(binding->change().wait(wait).status == Takeover::INELIGIBLE &&
      dispatches == 1 && !created && !observed && stream.owner().drained() &&
      terms.latest(scope).wait(wait) == old);
  binding->refresh().wait(wait);
  shortfall = binding->reportFor(db);
  KJ_REQUIRE(shortfall.has_value() && shortfall->defaultPartners == 2 &&
      shortfall->blocker == PartnerBlocker::MEMBERSHIP && !shortfall->localFlushAlone);
  auto second = binding->propose(std::string(32, 'd'), 3);
  KJ_REQUIRE(second.has_value() && second->nonce != first->nonce && second->partners == first->partners);
  refused(binding->change(), wait);
  KJ_REQUIRE(inFlight == encodeTerm(*second, format) && dispatches == 2 && !created &&
      terms.latest(scope).wait(wait) == old && !initial.writerCurrent());
  // Losing the first reply and refusing its queued retry are different
  // outcomes. Even if the partner goes away while queued, a fresh nonce
  // cannot take the place of the unresolved conditional create.
  auto queuedRetry = binding->change().fork();
  queued.entered.promise.exclusiveJoin(queuedRetry.addBranch().then([](Takeover) {
    KJ_FAIL_REQUIRE("replayed without waiting for dispatch");
  })).wait(wait);
  links.connection({self, {"peer", 1}, 1, false});
  queued.gate.fulfiller->reject(KJ_EXCEPTION(OVERLOADED, "retry withdrawn before dispatch"));
  auto error = kj::runCatchingExceptions([&] { queuedRetry.addBranch().wait(wait); });
  KJ_REQUIRE(KJ_ASSERT_NONNULL(error).getType() == kj::Exception::Type::OVERLOADED &&
      dispatches == 3 && !created && !observed && terms.latest(scope).wait(wait) == old &&
      terms.fenced(old) && !initial.writerCurrent() && binding->active(),
      "queued refusal resolved the original partner change");
  KJ_REQUIRE(binding->propose(std::string(32, 'e'), 4) == second);
  refused(binding->change(), wait);
  KJ_REQUIRE(dispatches == 4 && created == 1 && !observed && terms.latest(scope).wait(wait) == second &&
      terms.ended(scope, 1).wait(wait) && !initial.writerCurrent());
  shortfall = binding->reportFor(db);
  KJ_REQUIRE(shortfall.has_value() && shortfall->blocker == PartnerBlocker::OPENING);
  join("after").wait(wait);
  binding->refresh().wait(wait);
  KJ_REQUIRE(binding->propose(std::string(32, 'e'), 4) == second);
  KJ_REQUIRE(binding->snapshot().value().shortfall.value().blocker == PartnerBlocker::OPENING,
      "retry lost opening progress");
  auto attempt = binding->change().fork();
  beforeLocator(wait, objects, grant, locator, attempt, *second);
  KJ_REQUIRE(binding->active() && !initial.writerCurrent() && initial.holder->owns(db, prior));
  locator.gate.fulfiller->fulfill();
  auto result = attempt.addBranch().wait(wait);
  KJ_REQUIRE(result.status == Takeover::OPEN && !binding->active() && dispatches == 4 &&
      worker.stops == 1 && worker.uploads == 3 && created == 1 && observed == 1, worker.uploads, dispatches, observed);
  // No refresh, I/O or connection event between adoption and this
  // inspection. The new binding must replay the complete four-member
  // view, even though its accepted proposal predates the last join.
  IdleDrain idle(grant, *second, [] { return false; });
  auto current = NodePartners::bind(grant, members, {registry, claim.fenced}, links, idle, [](const auto&) {});
  auto report = current->reportFor(db);
  auto state = current->snapshot();
  KJ_REQUIRE(!binding->snapshot() && state.has_value() && state->term == next && state->shortfall.has_value(),
      "only the new OPEN can supply state");
  KJ_REQUIRE(current->active() && report.has_value() && report->openTerm == 2 &&
      report->recorded == 1 && report->defaultPartners == 3 && !report->localFlushAlone &&
      report->blocker == PartnerBlocker::ELIGIBILITY && !idle.stops && !idle.uploads);
  KJ_REQUIRE(terms.ended(scope, 1).wait(wait) && !terms.ended(scope, 2).wait(wait) &&
      terms.latest(scope).wait(wait) == second && !terms.fenced(*second) && terms.fenced(old));
  KJ_REQUIRE(!binding->reportFor(db));
  other.release(prior);
  KJ_REQUIRE(initial.holder->pendingCut(pending, next) == sent);
  auto request = retry(next);
  auto slot = std::static_pointer_cast<ProbeSlot>(request.slot);
  auto firstOpen = other.openDatabase(request);
  auto joined = grant.openDatabase(request);
  resume.fulfiller->fulfill();
  refused(delayed.addBranch(), wait);
  kj::mv(joined).wait(wait);
  kj::mv(firstOpen).wait(wait);
  KJ_REQUIRE(attempts == 2 && createdCuts == 1 && slot->served && slot->answered == sent &&
      initial.holder->answeredCut(pending) == sent && !initial.holder->pendingCut(pending, next));
  refused(binding->refresh(), wait);
  refused(binding->change(), wait);
  KJ_REQUIRE(!initial.writerCurrent() && initial.holder->owns(db, next) &&
      initial.holder->answeredCut(db) == initial.cut && !initial.holder->owns(db, prior));
  return next;
}

// The reopened second term has no pending stream. Lose a third term
// either at its conditional create or while proving its locator.
void contest(kj::WaitScope& wait, ObjectStore& objects, NodeGrant& grant,
    const NodeImage& reopened, std::shared_ptr<NamespaceRevocations> registry, bool endAtLocator) {
  const auto& old = reopened.winner;
  const auto& db = reopened.image->history.database();
  const auto format = reopened.expected.format;
  BucketMembers members(objects, format, self, 60, 1000, [] { return BucketMembers::Recovery{}; },
      [](const ObjectListing&) -> kj::Promise<void> { return kj::READY_NOW; });
  IdleDrain worker(grant, reopened);
  MemberTable table;
  table.grantedTtlSeconds = 60;
  table.livenessGraceMs = 1000;
  PartnerLinks links(old, table, [] { return 6; }, [] {});
  std::optional<TermRecord> expected;
  auto checking = kj::newPromiseAndFulfiller<void>();
  NodeClaim claim{registry, [&](const TermRecord& record) {
    if (expected && record == *expected && checking.fulfiller->isWaiting()) checking.fulfiller->fulfill();
    return record.instance != old.instance;
  }};
  unsigned dispatches = 0;
  claim.waitToDispatch = [&]() -> kj::Promise<void> {
    ++dispatches;
    KJ_REQUIRE(dispatches == 1 && expected.has_value() && !checking.fulfiller->isWaiting());
    if (endAtLocator) co_return;
    auto rival = *expected;
    rival.owner = {"later", 1};
    rival.instance = "later";
    rival.nonce = std::string(32, 'a');
    rival.partners = {self.nodeId};
    rival.confirmations = 1;
    KJ_REQUIRE((co_await objects.createOnce(key(TermKey{scope, 3, TermKey::TERM}),
        encodeTerm(rival, format))).created);
    expected = std::move(rival);
  };
  Hold locator;
  claim.beforeLocator = [&](const AlarmLocator& clue) -> kj::Promise<void> {
    KJ_REQUIRE(endAtLocator && expected.has_value() && clue == termLocator(*expected));
    locator.entered.fulfiller->fulfill();
    co_await kj::mv(locator.gate.promise);
    KJ_FAIL_REQUIRE("interrupted locator proof");
  };
  auto binding = NodePartners::bind(grant, members, claim, links, worker, [](const auto&) {});
  auto terms = grant.terms(claim.checks());
  binding->refresh().wait(wait);
  auto report = binding->reportFor(db);
  KJ_REQUIRE(reopened.writerCurrent() && report.has_value() && report->openTerm == 2 &&
      report->recorded == 1 && report->defaultPartners == 3 && !worker.stops);
  links.connection({self, {"peer", 1}, 1, true});
  links.connection({self, {"later", 1}, 2, true}, true);
  auto stale = binding->propose(std::string(32, 'e'), 6);
  KJ_REQUIRE(worker.stops == 1 && !reopened.writerCurrent() && stale.has_value() &&
      stale->partners.size() == 2);
  links.connection({self, {"later", 1}, 2, false});
  KJ_REQUIRE(binding->change().wait(wait).status == Takeover::DRAINING && binding->active() &&
      !reopened.writerCurrent() && worker.stops == 1 &&
      reopened.holder->answeredCut(db) == reopened.cut && !dispatches && !worker.uploads);
  // A new eligible choice gets fresh bytes. The stale plan did not
  // transfer ownership or release the stopped term.
  links.connection({self, {"after", 1}, 3, true}, true);
  auto state = binding->snapshot();
  KJ_REQUIRE(state.has_value() && state->shortfall.has_value() &&
      state->shortfall->blocker == PartnerBlocker::RESELECT,
      "fenced term needs a fresh selection");
  expected = binding->propose(std::string(32, 'f'), 7);
  KJ_REQUIRE(expected.has_value() && expected->number == 3 && expected->nonce != stale->nonce &&
      expected->partners != stale->partners && !reopened.writerCurrent());
  KJ_REQUIRE(checking.fulfiller->isWaiting() &&
      binding->snapshot().value().shortfall.value().blocker == PartnerBlocker::CHECKING,
      "fresh proposal still waiting for selection");
  auto attempt = binding->change().fork();
  // Replaying an earlier change may yield before the fence check. Inspect
  // at that check while the first bucket LIST is still outstanding.
  checking.promise.exclusiveJoin(attempt.addBranch().then([](Takeover) -> void {
    KJ_FAIL_REQUIRE("change finished without checking the fresh proposal");
  })).wait(wait);
  state = binding->snapshot();
  KJ_REQUIRE(!checking.fulfiller->isWaiting() && !worker.uploads && !dispatches && state.has_value() &&
      state->shortfall.has_value() && state->shortfall->blocker == PartnerBlocker::CHECKING,
      "fresh selection is checking the latest term");
  KJ_REQUIRE(binding->propose(std::string(32, 'a'), 8) == expected);
  if (endAtLocator) {
    beforeLocator(wait, objects, grant, locator, attempt, *expected);
    KJ_REQUIRE(binding->active());
    KJ_REQUIRE(objects.createOnce(key(TermKey{scope, 3, TermKey::END}),
        encodeEnd({scope, 3, {"later", 1}, EndMark::TAKEN}, format)).wait(wait).created);
    locator.gate.fulfiller->fulfill();
  }
  KJ_REQUIRE(attempt.addBranch().wait(wait).status == Takeover::SUPERSEDED);
  KJ_REQUIRE(dispatches == 1 && worker.uploads == 1 && worker.stops == 1 &&
      !binding->active() && !binding->reportFor(db) && !reopened.writerCurrent() &&
      !reopened.holder->owns(db, 2) && !reopened.holder->answeredCut(db));
  refused(binding->change(), wait);
  refused(binding->refresh(), wait);
  auto bytes = objects.get(key(TermKey{scope, 3, TermKey::TERM})).wait(wait);
  KJ_REQUIRE(bytes.status == 200 && bytes.bytes == encodeTerm(*expected, format));
  KJ_REQUIRE(terms.latest(scope).wait(wait) == expected && terms.ended(scope, 2).wait(wait) &&
      terms.ended(scope, 3).wait(wait) == endAtLocator);
}

// The kernel proposes real SQLite commits starting at the empty image.
// Independent readers inspect the resulting log and replayed SQLite file.
std::string little(uint64_t value, size_t width) {
  std::string bytes(width, 0);
  for (size_t i = 0; i < width; ++i) bytes[i] = char(value >> (8 * i));
  return bytes;
}

void processExit(kj::AsyncIoContext& io) {
  auto& wait = io.waitScope;
  auto& timer = io.provider->getTimer();
  auto header = little(25, 4) + little(1, 1) + little(123, 4) + little(11, 8) + little(5, 4) + little(7, 8);
  for (size_t split: {0, 5, 13, 20, 28}) {
    int fd[2];
    KJ_SYSCALL(::socketpair(AF_UNIX, SOCK_STREAM, 0, fd));
    auto node = io.lowLevelProvider->wrapSocketFd(kj::OwnFd(fd[0]));
    kj::OwnFd extra(fd[1]);
    auto give = [&](std::string data) {
      KJ_REQUIRE(::write(fd[1], data.data(), data.size()) == ssize_t(data.size()));
    };
    ProcessWriters channel(123, 7);
    auto running = channel.run(*node, [] { return 10; }, [] { return kj::NEVER_DONE; }).eagerlyEvaluate(nullptr);
    if (split) give(header.substr(0, split));
    KJ_REQUIRE(!running.poll(wait));
    int left;
    KJ_SYSCALL(::ioctl(fd[0], FIONREAD, &left));
    KJ_REQUIRE(!left, "reader held up on a partial header");
    // The dead child wrote a full HELLO, then one partial message.
    // A second holder tries to complete it after the exit snapshot.
    give(header.substr(split) + header.substr(0, 14));
    channel.reaped();
    give(header.substr(14));
    timer.timeoutAfter(kj::SECONDS, kj::mv(running)).wait(wait);
    KJ_REQUIRE(!channel.ready());
    KJ_SYSCALL(::ioctl(fd[0], FIONREAD, &left));
    KJ_REQUIRE(size_t(left) == header.size() - 14, "consumed a late suffix");
  }
}

void processRegistration(DurableLogPort& port, kj::AsyncIoContext& io) {
  auto& wait = io.waitScope;
  auto& timer = io.provider->getTimer();
  DurableLog::ObjectIdentity object{scope.namespaceId, std::string(64, 'f'), "blue", 1, 1, scope.number};
  auto unbound = port.reserveObject(object, 1, "slot", 3, "v").wait(wait);
  KJ_REQUIRE(!unbound.ready && unbound.status == 503 && unbound.code == "STORAGE_UNAVAILABLE");
  KJ_REQUIRE(!port.authorizeSocketOpen(object, 3, 1).wait(wait));
  auto channel = writerChannels(port);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { writerChannels(port); }) != kj::none);
  for (uint64_t generation: {3, 4, 5}) {
    auto name = "slot-" + std::to_string(generation);
    auto previous = "slot-" + std::to_string(generation - 1);
    int fd[2];
    KJ_SYSCALL(::socketpair(AF_UNIX, SOCK_STREAM, 0, fd));
    auto caller = io.lowLevelProvider->wrapSocketFd(kj::OwnFd(fd[1]));
    auto version = channel.launch(name, generation, 123, kj::OwnFd(fd[0]));
    using Probe = ProcessPool::DurableChannel::WalProbe;
    Probe probe{version};
    KJ_REQUIRE(!probe.accepts(true) && probe.accepts(false));
    probe.observe("3");
    KJ_REQUIRE(probe.accepts(true) && !probe.accepts(false));
    probe.observe("3");
    KJ_REQUIRE(!probe.accepts(true));
    for (auto value: {"", "1", "2", "03", "3x"}) {
      Probe wrong{version};
      wrong.observe(value);
      KJ_REQUIRE(!wrong.accepts(true));
    }
    Probe noReceiver{""};
    noReceiver.observe("");
    KJ_REQUIRE(!noReceiver.accepts(true));
    auto place = [&] { return port.reserveObject(object, 1, "slot", generation, "v").wait(wait); };
    auto pending = place();
    KJ_REQUIRE(!pending.ready && pending.notReady && !pending.channelMissing);
    auto stale = port.reserveObject(object, 2, "slot", generation, "v").wait(wait);
    KJ_REQUIRE(!stale.ready && stale.code == "DO_SHARD_EPOCH_MISMATCH");
    // A late exit or drain for the preceding registration cannot close this one.
    channel.ended(previous).wait(wait);
    channel.drain(previous).wait(wait);
    KJ_REQUIRE(channel.current("slot", generation) && !channel.lost("slot", generation));
    auto greeting = little(25, 4) + little(1, 1) + little(generation == 3 ? 122 : 123, 4) +
        little(11, 8) + little(5, 4) + little(generation == 4 ? 3 : generation, 8);
    caller->write(kj::arrayPtr(greeting.data(), greeting.size()).asBytes()).wait(wait);
    char reply[17];
    auto read = caller->tryRead(reply, sizeof(reply), sizeof(reply));
    if (generation == 5) {
      KJ_REQUIRE(timer.timeoutAfter(kj::SECONDS, kj::mv(read)).wait(wait) == sizeof(reply) &&
          std::string_view(reply, sizeof(reply)) ==
          little(13, 4) + little(5, 1) + little(5, 4) + little(generation, 8));
      auto drained = channel.drain(name);
      KJ_REQUIRE(!channel.current("slot", generation) && !channel.lost("slot", generation));
      timer.timeoutAfter(kj::SECONDS, kj::mv(drained)).wait(wait);
      KJ_REQUIRE(place().notReady);
      channel.ended(name).wait(wait);
    } else {
      // Wrong pid or generation. The node must refuse all reservations
      // and cannot answer drain until actual process exit.
      KJ_REQUIRE(!timer.timeoutAfter(kj::SECONDS, kj::mv(read)).wait(wait));
      KJ_REQUIRE(place().channelMissing);
      auto drained = channel.drain(name);
      // Order a full LOG round trip after the drain command before
      // asking whether the failure was mistaken for a close receipt.
      KJ_REQUIRE(place().channelMissing);
      channel.ended(previous).wait(wait);
      KJ_REQUIRE(channel.lost("slot", generation) && !channel.lost("slot", generation + 1));
      KJ_REQUIRE(!drained.poll(wait));
      // The exit must complete even when the caller drops its answer.
      { auto ended = channel.ended(name); }
      timer.timeoutAfter(kj::SECONDS, kj::mv(drained)).wait(wait);
    }
    KJ_REQUIRE(place().channelMissing);
    // Recreating the same channel after exit would let a late end or
    // drain act on a different process with a recycled descriptor.
    KJ_SYSCALL(::socketpair(AF_UNIX, SOCK_STREAM, 0, fd));
    auto recycled = io.lowLevelProvider->wrapSocketFd(kj::OwnFd(fd[1]));
    channel.launch(name, generation, 124, kj::OwnFd(fd[0]));
    KJ_REQUIRE(place().channelMissing);
    KJ_REQUIRE(!timer.timeoutAfter(kj::SECONDS, recycled->tryRead(reply, 1, sizeof(reply))).wait(wait));
  }

  // Stop behind an exit in the same mailbox. A broken channel keeps its
  // drain pending until the exit has settled the reader.
  int fd[2];
  KJ_SYSCALL(::socketpair(AF_UNIX, SOCK_STREAM, 0, fd));
  channel.launch("slot-6", 6, 123, kj::OwnFd(fd[0]));
  { kj::OwnFd exited(fd[1]); }
  auto ended = channel.ended("slot-6");
  auto stopping = port.stop(0);
  KJ_REQUIRE(timer.timeoutAfter(kj::SECONDS, kj::mv(stopping)).wait(wait));
  ended.wait(wait);
}

void sessionDemand(kj::WaitScope& wait, const state::Bucket& bucket) {
  ControlPeers control(self.nodeId, bucket, []() -> kj::Promise<void> { return kj::READY_NOW; },
      [](uint64_t epoch) { return epoch == self.nodeEpoch; }, [](uint64_t) { return true; });
  KJ_REQUIRE(control.rotate(self.nodeEpoch));
  control.written(control.prepare(self.nodeEpoch).wait(wait).value());
  MemberTable view;
  for (std::string id: {"owner", "a", "b", "c", "d", "e"})
    view.members[id] = {id, id, "1", 1, "active", 0, 0, 1, id, 0, INTER_NODE_GENERATION};
  view.members.at("e").state = "draining";
  PeerRegistrations registrations;
  registrations.update(view);
  auto pair = registrations.pair("owner", "a");
  const std::set<std::string> partners{"a", "b", "c"};
  auto missing = [&] { return control.missing(self, view, partners, 3); };
  KJ_REQUIRE(missing() == partners);
  control.receive({{self, {"a", 1}, 7, true}, pair});
  KJ_REQUIRE(!missing().contains("a") && !missing().contains("d"));
  KJ_REQUIRE(control.missing(self, view, partners, 2) == (std::set<std::string>{"b", "c", "d"}));
  control.receive({{self, {"a", 1}, 6, false}, pair});
  KJ_REQUIRE(!missing().contains("a"));
  control.receive({{self, {"a", 1}, 7, false}, pair});
  KJ_REQUIRE(missing() == partners);
}

void processHello(kj::WaitScope& wait) {
  auto hello = little(1, 1) + little(123, 4) + little(11, 8) + little(5, 4) + little(7, 8);
  for (auto index: {0, 1, 13, 17, 24, 25}) {
    ProcessWriters process(123, 7);
    auto wrong = hello;
    if (index == 25) wrong.push_back(0);
    else wrong[index] ^= 1;
    KJ_REQUIRE(kj::runCatchingExceptions([&] { process.receive(wrong, 10).wait(wait); }) != kj::none);
    KJ_REQUIRE(!process.ready());
    KJ_REQUIRE(kj::runCatchingExceptions([&] { process.receive(hello, 10).wait(wait); }) != kj::none);
  }
  auto exchange = [&](uint32_t length, uint8_t type, bool valid) {
    ProcessWriters channel(123, 7);
    auto pipe = kj::newTwoWayPipe();
    auto running = channel.run(*pipe.ends[1], [] { return 10; }, [] { return kj::NEVER_DONE; }).eagerlyEvaluate(nullptr);
    auto command = little(hello.size(), 4) + hello;
    pipe.ends[0]->write(kj::arrayPtr(command.data(), command.size()).asBytes()).wait(wait);
    char reply[17];
    pipe.ends[0]->read(kj::arrayPtr(reply, sizeof(reply)).asBytes()).wait(wait);
    KJ_REQUIRE(std::string_view(reply, sizeof(reply)) ==
        little(13, 4) + little(5, 1) + little(5, 4) + little(7, 8));
    if (!valid) {
      // A length or unknown open must fail on the header alone, even
      // if the peer never closes its end or supplies the body.
      auto header = little(length, 4) + little(type, 1) + little(3, 8);
      pipe.ends[0]->write(kj::arrayPtr(header.data(), header.size()).asBytes()).wait(wait);
      KJ_REQUIRE(running.poll(wait));
      refused(kj::mv(running), wait);
    } else {
      KJ_REQUIRE(channel.cutForTest() == 123 && channel.failed());
      KJ_REQUIRE(!channel.cutForTest());
      KJ_REQUIRE(pipe.ends[0]->tryRead(reply, 1, 1).wait(wait) == 0);
      pipe.ends[0]->shutdownWrite();
      kj::mv(running).wait(wait);
    }
    KJ_REQUIRE(!channel.ready());
  };
  exchange(0, 0, true);
  exchange(8, 12, false);
  exchange(4 * (2 + UINT16_MAX) + 129, 12, false);
  exchange(1024, 2, false);
  ProcessWriters previous(123, 7);
  auto old = little(1, 1) + little(123, 4) + little(11, 8) + little(4, 4) + little(7, 8);
  refused(previous.receive(old, 10).ignoreResult(), wait);
  KJ_REQUIRE(!previous.ready());
  ProcessWriters process(123, 7);
  KJ_REQUIRE(process.receive(hello, 10).wait(wait) == little(5, 1) + little(5, 4) + little(7, 8));
  KJ_REQUIRE(process.ready());
  KJ_REQUIRE(kj::runCatchingExceptions([&] { process.receive(hello, 10).wait(wait); }) != kj::none);
  KJ_REQUIRE(!process.ready());
}

void wrongDispatch(kj::WaitScope& wait, const WriterRoute& route, NodeImage& image,
    probe::GuardedWrite& guard, OwnerStream& owner) {
  auto text = [](std::string_view value) { return little(value.size(), 2) + std::string(value); };
  for (auto change: {"missing", "namespace", "storage", "name", "parent", "repeat", "early", "unknown"}) {
    ProcessWriters process(123, 7);
    std::string_view test = change;
    if (test != "missing") process.registerWriter(route, image, guard.writes,
        guard.history, guard.sizes, owner.owner());
    auto hello = little(1, 1) + little(123, 4) + little(11, 8) + little(5, 4) + little(7, 8);
    KJ_REQUIRE(process.receive(hello, 10).wait(wait).size() == 13);
    auto registration = little(12, 1) + little(2, 8) + little(1, 8) + little(1, 1) +
        text(route.objectName) + text(test == "namespace" ? "foreign" : route.uniqueKey) +
        text(test == "storage" ? std::string(64, 'e') : route.storageId) +
        little(0, 4) + little(test == "parent", 4) + text(test == "name" ? "changed" : "");
    if (test == "repeat" || test == "early" || test == "unknown") {
      KJ_REQUIRE(process.receive(registration, 10).wait(wait).size() == 195);
      if (test == "early" || test == "unknown") {
        registration = little(12, 1) + little(3, 8) + little(test == "early" ? 1 : 2, 8) +
            little(test == "early" ? 4 : 3, 1) + (test == "early" ? little(4, 8) + little(0, 4) : "");
      }
    }
    KJ_REQUIRE(kj::runCatchingExceptions([&] { process.receive(registration, 10).wait(wait); }) != kj::none);
    KJ_REQUIRE(!process.ready() && !*image.writerBound && guard.writes.empty());
  }
}

// Single registered slot on the real threaded connection. Finish after
// the kernel exits and all its confirmed frames reach the owner.
kj::Promise<void> pumpWriter(ProcessWriters& process, kj::AsyncIoStream& socket) {
  KJ_DEFER(process.disconnect());
  unsigned records = 0;
  for (;;) {
    kj::byte size[4];
    auto n = co_await socket.tryRead(size, 4, 4);
    if (!n) break;
    KJ_REQUIRE(n == 4);
    uint32_t length = 0;
    for (unsigned i = 0; i < 4; ++i) length |= uint32_t(size[i]) << (8 * i);
    KJ_REQUIRE(length && length <= (512u << 10) + process.pendingBytes());
    std::string body(length, 0);
    co_await socket.read(kj::arrayPtr(body.data(), body.size()).asBytes());
    if (body[0] == 12 && body.size() >= 18 && body[17] == 9) ++records;
    auto reply = co_await process.receive(std::move(body), 1000);
    if (!reply.empty()) {
      std::string framed(4, 0);
      for (unsigned i = 0; i < 4; ++i) framed[i] = char(reply.size() >> (8 * i));
      framed += reply;
      co_await socket.write(kj::arrayPtr(framed.data(), framed.size()).asBytes());
    }
  }
  KJ_REQUIRE(process.ready() && records == 2 && !process.pendingBytes());
}

// A real LOG process channel, with the socket peer under fixture control.
// An empty root still owns a served slot and can hold a precommit ticket.
struct EmptyWriter {
  kj::AsyncIoContext& io;
  DurableLogPort& port;
  const ProcessPool::DurableChannel& channel;
  Shard shard{scope.namespaceId, 4};
  DurableLog::ObjectIdentity root{shard.namespaceId, "0000000000000004" + std::string(48, 'b'),
      "blue", 1, 1, shard.number};
  kj::Own<kj::AsyncIoStream> peer;

  std::string process = "empty";

  void launch(uint64_t generation) {
    int fd[2];
    KJ_SYSCALL(::socketpair(AF_UNIX, SOCK_STREAM, 0, fd));
    peer = io.lowLevelProvider->wrapSocketFd(kj::OwnFd(fd[1]));
    KJ_REQUIRE(channel.launch(process + "-" + std::to_string(generation), generation, 123, kj::OwnFd(fd[0])) == "3");
    auto hello = little(25, 4) + little(1, 1) + little(123, 4) + little(11, 8) +
        little(5, 4) + little(generation, 8);
    peer->write(kj::arrayPtr(hello.data(), hello.size()).asBytes()).wait(io.waitScope);
    char reply[17];
    peer->read(kj::arrayPtr(reply, sizeof(reply)).asBytes()).wait(io.waitScope);
    KJ_REQUIRE(std::string_view(reply, sizeof(reply)) ==
        little(13, 4) + little(5, 1) + little(5, 4) + little(generation, 8));
  }

  // Finish the empty open. Stop reading before the ATTACH reply, leaving
  // the next PROPOSE in the exit tail or behind a broken return channel.
  // Neither order can start the socket write for that grant.
  uint64_t firstOpen = 1;  // A process never uses a number twice.
  void attach(bool skipGrant, uint32_t facet = 0, std::function<void()> afterSelect = {},
      bool rejected = false, bool closeChannel = false, bool reload = false, bool lostClose = false,
      std::function<void()> beforeAttach = {}) {
    auto id = little(firstOpen + facet, 8);
    auto text = [](std::string_view v) { return little(v.size(), 2) + std::string(v); };
    auto frame = [](std::string v) { return little(v.size(), 4) + v; };
    auto write = [&](std::string bytes) {
      peer->write(kj::arrayPtr(bytes.data(), bytes.size()).asBytes()).wait(io.waitScope);
    };
    auto action = [&](uint8_t n, std::string payload) {
      return frame(little(12, 1) + little(n + facet * 10, 8) + id + little(n, 1) + payload);
    };
    auto ref = makeRootStorageRef(root.namespaceId, root.objectId, root.dataEpoch);
    auto name = durableHostName(root.namespaceId, root.objectId, root.dataEpoch);
    auto storage = text(ref.storageId) + little(facet, 4) + little(0, 4) + text(facet ? "room" : "");
    write(action(1, text(name) + text(ref.uniqueKey) + storage));
    if (afterSelect) afterSelect();
    if (closeChannel) {
      peer->shutdownWrite();
      return;
    }
    if (reload) {
      char close[4 + 9];
      peer->read(kj::arrayPtr(close, sizeof(close)).asBytes()).wait(io.waitScope);
      KJ_REQUIRE(std::string_view(close, sizeof(close)) == frame(little(11, 1) + little(firstOpen, 8)));
      if (!lostClose) write(frame(little(7, 1) + little(firstOpen, 8) + text(name + "/0") + std::string(16, 0)));
    }
    if (rejected) {
      char failure[4 + 19];
      peer->read(kj::arrayPtr(failure, sizeof(failure)).asBytes()).wait(io.waitScope);
      KJ_REQUIRE(failure[4 + 18]);
      return;
    }
    char selected[4 + 19 + 176];
    peer->read(kj::arrayPtr(selected, sizeof(selected)).asBytes()).wait(io.waitScope);
    KJ_REQUIRE(!selected[4 + 18]);
    if (afterSelect) return;
    auto page = std::string(selected + 4 + 19 + 128 + 4 + 16, 4);
    write(action(3, {}) + frame(little(3, 1) + id + text(name + "/" + std::to_string(facet)) +
        text(name) + storage + std::string(44, 0)));
    char replies[4 + 19 + 4 + 10];
    peer->read(kj::arrayPtr(replies, sizeof(replies)).asBytes()).wait(io.waitScope);
    KJ_REQUIRE(!replies[4 + 18] && !replies[sizeof(replies) - 1]);
    if (!skipGrant) {
      if (beforeAttach) beforeAttach();
      write(action(4, id + little(0, 4)));
      char attached[4 + 19];
      peer->read(kj::arrayPtr(attached, sizeof(attached)).asBytes()).wait(io.waitScope);
      KJ_REQUIRE(!attached[4 + 18]);
      return;
    }
    KJ_SYSCALL(::shutdown(KJ_ASSERT_NONNULL(peer->getFd()), SHUT_RD));
    write(action(4, little(1, 8) + little(0, 4)) +
        action(5, little(1, 8) + little(1, 8) + page + little(0, 4) + little(1, 4) +
            little(1, 4) + little(1, 4) + little(0, 1)));
  }

  // Commits one page of a one-page database, the first one in a fresh WAL.
  // Leaves the answer on the socket.
  struct Wal { uint32_t frames = 0, a = 0, b = 0; uint64_t attempts = 0; std::string header; };
  std::map<uint32_t, Wal> wals;
  static std::string pageAfter(uint32_t commits) { return std::string(4096, char(commits)); }
  // Without `finish` the write is admitted and stays open.
  void commit(uint32_t facet, uint64_t request, bool finish = true) {
    auto& wal = wals[facet];
    auto text = [](std::string_view v) { return little(v.size(), 2) + std::string(v); };
    auto be = [](uint32_t n) {
      auto bytes = little(n, 4);
      return std::string(bytes.rbegin(), bytes.rend());
    };
    auto sum = [&](std::string_view data) {
      auto word = [&](size_t at) {
        uint32_t n = 0;
        for (size_t i = 0; i < 4; ++i) n = n << 8 | uint8_t(data[at + i]);
        return n;
      };
      for (size_t at = 0; at < data.size(); at += 8) {
        wal.a += word(at) + wal.b;
        wal.b += word(at + 4) + wal.a;
      }
      return be(wal.a) + be(wal.b);
    };
    auto id = little(firstOpen + facet, 8);
    auto send = [&](std::string body) {
      auto data = little(body.size(), 4) + body;
      peer->write(kj::arrayPtr(data.data(), data.size()).asBytes()).wait(io.waitScope);
    };
    const uint32_t frame = ++wal.frames;
    auto action = [&](uint8_t n, std::string payload) {
      return little(12, 1) + little(n + facet * 100 + frame * 1000, 8) + id + little(n, 1) + payload;
    };
    auto attempt = id + little(++wal.attempts, 8);
    send(action(5, attempt + little(4096, 4) + little(frame > 1, 4) + little(1, 4) + little(frame, 4) +
        little(1, 4) + little(0, 1)));
    char granted[4 + 19];
    peer->read(kj::arrayPtr(granted, sizeof(granted)).asBytes()).wait(io.waitScope);
    KJ_REQUIRE(!granted[4 + 18], "commit not admitted");
    if (!finish) return;
    send(action(6, attempt));
    auto ref = makeRootStorageRef(root.namespaceId, root.objectId, root.dataEpoch);
    auto name = durableHostName(root.namespaceId, root.objectId, root.dataEpoch);
    std::string bytes;
    if (frame == 1) {
      bytes = be(0x377f0683) + be(3007000) + be(4096) + std::string(12, 0);
      bytes += sum(bytes);
      wal.header = bytes;
    }
    auto header = be(1) + be(1);
    auto page = pageAfter(frame);
    sum(header);
    bytes += header + std::string(8, 0) + sum(page) + page;
    send(little(2, 1) + id + little(request, 8) + text(name + "/" + std::to_string(facet)) + text(name) +
        text(ref.storageId) + little(facet, 4) + little(0, 4) + text(facet ? "room" : "") + little(1, 8) +
        little(0, 8) + little(4096, 4) + little(frame, 4) + little(1, 4) + little(1, 4) + std::string(24, 0) +
        little(frame == 1, 1) + bytes);
  }
  // SQLite closes the database. Its file stays, with everything in the WAL.
  kj::Promise<void> close(uint32_t facet) {
    auto name = durableHostName(root.namespaceId, root.objectId, root.dataEpoch) + "/" + std::to_string(facet);
    auto body = little(7, 1) + little(firstOpen + facet, 8) + little(name.size(), 2) + name + std::string(16, 0);
    body = little(body.size(), 4) + body;
    co_await peer->write(kj::arrayPtr(body.data(), body.size()).asBytes());
  }
  // Opens a database that is not new to the node. Returns the last commit in
  // the file that the node names.
  uint64_t reopen(uint32_t facet) {
    auto& wal = wals[facet];
    wal.attempts = 0;
    auto id = little(firstOpen + facet, 8);
    auto text = [](std::string_view v) { return little(v.size(), 2) + std::string(v); };
    auto exchange = [&](std::string body, size_t size) {
      body = little(body.size(), 4) + body;
      peer->write(kj::arrayPtr(body.data(), body.size()).asBytes()).wait(io.waitScope);
      std::string reply(4 + size, 0);
      peer->read(kj::arrayPtr(reply.data(), reply.size()).asBytes()).wait(io.waitScope);
      KJ_REQUIRE(!reply[size == 10 ? 4 + 9 : 4 + 18], "refused to open the database again");
      return reply;
    };
    auto action = [&](uint8_t n, std::string payload, size_t more = 0) {
      return exchange(little(12, 1) + little(n + facet * 10, 8) + id + little(n, 1) + payload, 19 + more);
    };
    auto ref = makeRootStorageRef(root.namespaceId, root.objectId, root.dataEpoch);
    auto name = durableHostName(root.namespaceId, root.objectId, root.dataEpoch);
    auto storage = text(ref.storageId) + little(facet, 4) + little(0, 4) + text(facet ? "room" : "");
    auto selected = action(1, text(name) + text(ref.uniqueKey) + storage, 176).substr(4 + 19 + 128 + 4 + 8);
    auto number = [&](size_t at) { return uint64_t(uint8_t(selected[at])); };
    auto through = number(0);
    KJ_REQUIRE(number(12) == 1, "another image", process.c_str(), facet, through, number(16));
    if (number(16) != wal.frames) return through;  // Not the file that the process has.
    action(2, little(1, 4) + pageAfter(wal.frames));
    action(3, {});
    exchange(little(3, 1) + id + text(name + "/" + std::to_string(facet)) + text(name) + storage +
        std::string(8, 0) + little(wal.frames, 4) + std::string(32, 0), 10);
    action(4, id + little(wal.frames, 4) + wal.header);
    return through;
  }
  // Answers by request, 0 for a confirmed one.
  std::map<uint8_t, uint8_t> outcomes(size_t count, kj::Duration within) {
    std::string bytes(count * 14, 0);
    io.provider->getTimer().timeoutAfter(within,
        peer->read(kj::arrayPtr(bytes.data(), bytes.size()).asBytes())).wait(io.waitScope);
    std::map<uint8_t, uint8_t> result;
    for (size_t at = 0; at < bytes.size(); at += 14) {
      KJ_REQUIRE(bytes.compare(at, 5, little(10, 4) + little(1, 1)) == 0, "unexpected writer reply");
      result[bytes[at + 5]] = bytes[at + 13];
    }
    return result;
  }

  auto reserve(uint64_t epoch, uint64_t generation) {
    KJ_REQUIRE(port.openObject(root, epoch).wait(io.waitScope).ready);
    auto place = port.reserveObject(root, epoch, process, generation, "v1").wait(io.waitScope);
    KJ_REQUIRE(place.ready, process.c_str(), place.code.c_str(), place.reason.c_str());
    return place;
  }
};

// Drive the same channel as a Worker that writes the root on every
// invocation. Each newly selected facet stalls on its first serving GET.
// A retry must join the installation outside the process, even when
// earlier siblings or ancestors have already attached.
void reloadFacets(EmptyWriter& writer, ObjectStore& objects, const state::Bucket& bucket,
    std::string_view scenario, const std::string& log, const std::function<void()>& signal,
    const std::function<void()>& retire = {}) {
  bool nested = scenario == "reload-nested";
  bool client = scenario == "reload-client";
  bool reset = scenario == "reload-reset";
  bool written = scenario == "reload-written";
  uint32_t count = written ? 3 : nested || scenario == "reload-siblings" ? 2 : 1;
  auto& wait = writer.io.waitScope;
  auto& root = writer.root;
  Object object{root.namespaceId, root.objectId};
  FacetRegistry<ObjectStore> registry(objects, object, bucket, [] { return true; });
  auto parent = [&](uint32_t n) -> uint32_t {
    return n == 2 && nested ? 1 : 0;
  };
  auto name = [](uint32_t n) { return n ? std::to_string(n) : std::string{}; };
  // The registry scan fences growth. The concurrent client replaces
  // an existing page while the sibling's size is being revalidated.
  for (uint32_t n = client ? 0 : 1; n <= count; ++n) {
    Database db{object, n};
    if (n) {
      KJ_REQUIRE(registry.resolve({parent(n), name(n)}, FacetAccess::CREATE).wait(wait) == db);
    }
    objects.put(key(FileKey{db, {File::CUT, 1, 1, Term{1}}}), state::formatOnlyBody(bucket.format)).wait(wait);
    objects.put(key(FileKey{db, {File::SMALL_LOG, 1, 1, Term{1}}}), log).wait(wait);
  }
  auto text = [](std::string_view s) { return little(s.size(), 2) + std::string(s); };
  auto send = [&](std::string body) {
    auto data = little(body.size(), 4) + body;
    writer.peer->write(kj::arrayPtr(data.data(), data.size()).asBytes()).wait(wait);
  };
  auto read = [&](std::string expected, size_t extra = 0) {
    auto prefix = little(expected.size() + extra, 4) + expected;
    std::string bytes(prefix.size() + extra, 0);
    writer.peer->read(kj::arrayPtr(bytes.data(), bytes.size()).asBytes()).wait(wait);
    KJ_REQUIRE(bytes.starts_with(prefix), "unexpected writer reply",
        unsigned(uint8_t(prefix.back())), unsigned(uint8_t(bytes[prefix.size() - 1])));
    return bytes.substr(prefix.size());
  };
  auto ref = makeRootStorageRef(root.namespaceId, root.objectId, root.dataEpoch);
  auto host = durableHostName(root.namespaceId, root.objectId, root.dataEpoch);
  auto slot = [](uint32_t n) { return n ? n + 6 : 0; };
  auto key = [&](uint32_t n) { return text(host + "/" + std::to_string(slot(n))); };
  auto storage = [&](uint32_t n) {
    return text(ref.storageId) + little(slot(n), 4) + little(slot(parent(n)), 4) + text(name(n));
  };
  uint64_t serial = 0;
  auto place = writer.reserve(1, 7);
  std::map<uint32_t, uint64_t> ends;  // Of the databases with frames in their WAL.
  for (uint32_t pass = 0; pass <= count; ++pass) {
    place.hold.sent();
    auto id = [&](uint32_t n) { return little(1 + pass * 256 + n, 8); };
    std::function<void()> whileStalled;
    auto action = [&](uint32_t n, uint8_t op, std::string data, bool refuse = false) {
      auto request = little(++serial, 8) + id(n) + little(op, 1);
      send(little(12, 1) + request + data);
      if (op == 6) return std::string{};
      if (refuse) {
        signal();
        if (whileStalled) whileStalled();
        read(little(11, 1) + id(0));
      }
      auto reply = read(little(9, 1) + request + little(refuse, 1), op == 1 && !refuse ? 176 : 0);
      if (refuse) {
        if (reset) {
          // A caught refusal can be followed by a growth proposal and
          // an actor reset before CLOSE. The proposal was never granted.
          auto write = little(++serial, 8) + id(0) + little(5, 1);
          send(little(12, 1) + write + id(0) + little(1, 8) + little(4096, 4) + little(0, 4) +
              little(1, 4) + little(1, 4) + little(1, 4) + little(0, 1));
          read(little(9, 1) + write + little(1, 1));
          send(little(11, 1) + id(0) + text(host) + text("DO_UNAVAILABLE"));
        }
        // The process folds each WAL into the main file before it closes.
        for (auto& [i, through]: std::exchange(ends, {})) {
          auto fold = little(++serial, 8) + id(i) + little(9, 1);
          send(little(12, 1) + fold + id(i) + little(through, 8) + little(4096, 4) + std::string(20, 0));
          read(little(9, 1) + fold + little(0, 1));
        }
        for (uint32_t i = n; i--;) send(little(7, 1) + id(i) + key(i) + std::string(16, 0));
      }
      return reply;
    };
    auto select = [&](uint32_t n, bool refuse = false) {
      return action(n, 1, text(host) + text(ref.uniqueKey) + storage(n), refuse);
    };
    auto attach = [&](uint32_t n) {
      auto selected = select(n);
      auto through = n ? 1u : (reset ? 0u : pass + client);
      if (n && written) through += pass - n;
      KJ_REQUIRE(selected.substr(140, 8) == little(through, 8), "lost confirmed prefix");
      if (through) action(n, 2, little(1, 4) + std::string(4096, (n && through == 1) || !pass ? 'p' : 0));
      action(n, 3, {});
      send(little(3, 1) + id(n) + key(n) + text(host) + storage(n) + std::string(44, 0));
      read(little(7, 1) + id(n) + little(0, 1));
      action(n, 4, id(n) + little(0, 4));
    };
    attach(0);
    auto commit = [&](uint32_t n) {
      // A fresh WAL with a single zero-filled page and SQLite's big-endian checksums.
      auto be = [](uint32_t n) {
        auto bytes = little(n, 4);
        return std::string(bytes.rbegin(), bytes.rend());
      };
      auto header = be(0x377f0683) + be(3007000) + be(4096) + std::string(12, 0) + be(0x1604e6d7) + be(0xbcddce90);
      auto frame = be(1) + be(1) + std::string(8, 0) + be(0x335e0a33) + be(0x50db0b2d) + std::string(4096, 0);
      auto attempt = id(n) + little(1, 8);
      action(n, 5, attempt + little(4096, 4) + little(n || pass || client, 4) + little(1, 4) + little(1, 4) +
          little(1, 4) + little(0, 1));
      action(n, 6, attempt);
      if (retire) retire();
      send(little(2, 1) + id(n) + little(1, 8) + key(n) + text(host) + storage(n) + little(1, 8) +
          little(0, 8) + little(4096, 4) + little(1, 4) + little(1, 4) + little(1, 4) +
          std::string(24, 0) + little(1, 1) + header + frame);
      if (retire) return;
      read(little(1, 1) + little(1, 8) + little(0, 1));
      ends[n] = 1 + (n ? 1 + (written ? pass - n : 0) : pass + client);
    };
    std::optional<DurableLogPort::ObjectReservation> other;
    if (!client && !reset) commit(0);
    if (retire) {
      // The write was granted. It may be refused, or closed over, or left
      // without an answer. It must not be confirmed.
      auto& timer = writer.io.provider->getTimer();
      const auto confirmed = little(1, 1) + little(1, 8) + little(0, 1);
      for (auto by = timer.now() + 500 * kj::MILLISECONDS;;) {
        auto frame = [&]() -> kj::Promise<std::string> {
          char size[4];
          if (co_await writer.peer->tryRead(size, 4, 4) != 4) co_return std::string{};
          std::string body(uint8_t(size[0]) | uint8_t(size[1]) << 8, 0);
          co_await writer.peer->read(kj::arrayPtr(body.data(), body.size()).asBytes());
          co_return body;
        };
        std::optional<std::string> body;
        if (kj::runCatchingExceptions([&] { body = timer.timeoutAt(by, frame()).wait(wait); }) != kj::none) break;
        if (body->empty()) break;
        KJ_REQUIRE(*body != confirmed, "a retired owner confirmed a write");
      }
      place.hold.finish();
      return;
    }
    if (client && !pass) {
      // Only the other request writes, during the blocked serving GET.
      other.emplace(writer.reserve(1, 7));
      other->hold.sent();
      whileStalled = [&] {
        commit(0);
        other->hold.finish();
      };
    }
    for (uint32_t n = 1; n <= pass; ++n) {
      attach(n);
      if (written) commit(n);
    }
    if (pass == count) break;
    auto next = pass + 1;
    std::cout << "stall " << next << std::endl;
    signal();
    select(next, true);
    place.hold.finish();
    auto joined = writer.port.reserveObject(root, 1, writer.process, 7, "v1");
    KJ_REQUIRE(!joined.poll(wait));
    std::cout << "release" << std::endl;
    place = joined.wait(wait);
    KJ_REQUIRE(place.ready, place.reason.c_str());
    if (reset) continue;  // Read from the store again, each facet at its use.
    for (uint32_t n = 1; n <= next; ++n)
      KJ_REQUIRE(writer.port.socketFacetDatabase(root, 1, writer.process, 7, slot(n)) == n);
  }
  place.hold.finish();
}

// A process ends in the middle of a commit. The next one opens the object
// with exactly the commits confirmed before, and can write again.
void deathInCommit(EmptyWriter& writer, ProcessPool::DurableChannel& channel, std::string_view scenario,
    const std::string& stack) {
  auto& wait = writer.io.waitScope;
  auto& timer = writer.io.provider->getTimer();
  auto& root = writer.root;
  auto text = [](std::string_view s) { return little(s.size(), 2) + std::string(s); };
  auto ref = makeRootStorageRef(root.namespaceId, root.objectId, root.dataEpoch);
  auto host = text(durableHostName(root.namespaceId, root.objectId, root.dataEpoch));
  auto storage = text(ref.storageId) + little(0, 8) + text("");
  auto route = text(durableHostName(root.namespaceId, root.objectId, root.dataEpoch) + "/0");
  // The files as a real process treats them. It lays the marker before it
  // proposes, with the length of the WAL that stays valid, then writes the
  // WAL under its grant and removes the marker before it reports.
  auto fs = kj::newDiskFilesystem();
  auto file = [&](const char* suffix) {
    return fs->getCurrentPath().evalNative(ref.databasePath(stack, 0, suffix).string().c_str());
  };
  auto exists = [&](const char* suffix) { return fs->getRoot().exists(file(suffix)); };
  auto lay = [&](uint64_t bytes) {
    auto prefix = little(bytes, 8) + little(~bytes, 8);
    fs->getRoot().openFile(file("-wal-pending"), kj::WriteMode::CREATE)
        ->writeAll(kj::arrayPtr(prefix.data(), prefix.size()).asBytes());
  };
  auto writeWal = [&] {
    fs->getRoot().openFile(file("-wal"), kj::WriteMode::CREATE | kj::WriteMode::MODIFY)->writeAll("frames");
    fs->getRoot().remove(file("-wal-pending"));
  };
  uint64_t serial = 0;
  std::string id;
  auto send = [&](EmptyWriter& child, std::string body) {
    auto data = little(body.size(), 4) + body;
    child.peer->write(kj::arrayPtr(data.data(), data.size()).asBytes()).wait(wait);
  };
  auto read = [&](EmptyWriter& child, std::string expected, size_t extra = 0) {
    auto prefix = little(expected.size() + extra, 4) + expected;
    std::string bytes(prefix.size() + extra, 0);
    timer.timeoutAfter(5 * kj::SECONDS,
        child.peer->read(kj::arrayPtr(bytes.data(), bytes.size()).asBytes())).wait(wait);
    KJ_REQUIRE(bytes.starts_with(prefix), "unexpected writer reply", unsigned(uint8_t(bytes[prefix.size() - 1])));
    return bytes.substr(prefix.size());
  };
  auto action = [&](EmptyWriter& child, uint8_t op, std::string data) {
    auto request = little(++serial, 8) + id + little(op, 1);
    send(child, little(12, 1) + request + data);
    if (op == 6) return std::string{};
    return read(child, little(9, 1) + request + little(0, 1), op == 1 ? 176 : 0);
  };
  auto open = [&](EmptyWriter& child, uint64_t number, uint64_t through) {
    id = little(number, 8);
    auto selected = action(child, 1, host + text(ref.uniqueKey) + storage);
    KJ_REQUIRE(exists("") == bool(through) && !exists("-wal") && !exists("-wal-pending"),
        "the process would refuse to open over what the last one left");
    KJ_REQUIRE(selected.substr(140, 16) == little(through, 8) + little(4096, 4) + little(through ? 1 : 0, 4),
        "opened another position than the confirmed one");
    if (through) action(child, 2, little(1, 4) + std::string(4096, 0));
    action(child, 3, {});
    send(child, little(3, 1) + id + route + host + storage + std::string(44, 0));
    read(child, little(7, 1) + id + little(0, 1));
    action(child, 4, id + little(0, 4));
  };
  auto attempt = [&](uint64_t n) { return id + little(n, 8); };
  // The page count before and after, then the first frame of a single one.
  auto grant = [&](EmptyWriter& child, uint64_t n, uint32_t before, uint32_t after, uint32_t first,
      std::string ticket = {}) {
    lay(first == 1 ? 0 : 32 + (first - 1) * (4096 + 24));
    action(child, ticket.empty() ? 5 : 12, attempt(n) + little(4096, 4) + little(before, 4) + little(after, 4) +
        little(first, 4) + little(1, 4) + little(0, 1) + ticket);
  };
  auto commit = [&](EmptyWriter& child, uint32_t before) {
    // A fresh WAL with a single zero-filled page and SQLite's big-endian checksums.
    auto be = [](uint32_t n) {
      auto bytes = little(n, 4);
      return std::string(bytes.rbegin(), bytes.rend());
    };
    auto header = be(0x377f0683) + be(3007000) + be(4096) + std::string(12, 0) + be(0x1604e6d7) + be(0xbcddce90);
    auto frame = be(1) + be(1) + std::string(8, 0) + be(0x335e0a33) + be(0x50db0b2d) + std::string(4096, 0);
    grant(child, 1, before, 1, 1);
    writeWal();
    action(child, 6, attempt(1));
    send(child, little(2, 1) + id + little(1, 8) + route + host + storage + little(1, 8) +
        little(0, 8) + little(4096, 4) + little(1, 4) + little(1, 4) + little(1, 4) +
        std::string(24, 0) + little(1, 1) + header + frame);
    read(child, little(1, 1) + little(1, 8) + little(0, 1));
  };
  auto request = writer.reserve(1, 7);
  request.hold.sent();
  open(writer, 1, 0);
  // SQLite writes a header page into a new file before its first commit.
  const uint32_t confirmed = scenario != "death-first";
  if (confirmed) commit(writer, 0);
  std::string ticket;
  if (scenario.starts_with("death-clear")) {
    ticket = little(++serial, 8);
    action(writer, 11, ticket);
  }
  if (scenario == "death-before") {
    lay(32 + 4096 + 24);  // Its proposal never leaves the process.
  } else if (scenario != "death-clear") {
    // The database grows, so a commit that stays counted is seen in its size.
    grant(writer, 2, 1, 1 + confirmed, 1 + confirmed, ticket);
    if (!scenario.ends_with("-granted")) {
      writeWal();
      action(writer, 6, attempt(2));
    }
  }
  writer.peer = nullptr;
  request.hold.finish();
  // Its channel is closed, but nobody has reaped the process yet.
  EmptyWriter next{writer.io, writer.port, writer.channel};
  next.root = root;
  next.launch(8);
  for (unsigned i = 0; i < 20; ++i) {
    auto early = writer.port.reserveObject(root, 1, "empty", 8, "v1").wait(wait);
    KJ_REQUIRE(!early.ready, "opened the object while its process could still write");
    timer.afterDelay(5 * kj::MILLISECONDS).wait(wait);
  }
  channel.ended("empty-7").wait(wait);
  auto place = next.reserve(1, 8);
  place.hold.sent();
  open(next, 2, confirmed);
  commit(next, confirmed);
  place.hold.finish();
  next.peer = nullptr;
  channel.ended("empty-8").wait(wait);
}

struct RouteProbe {
  unsigned scans = 0;
  bool unknown = false;
  unsigned protectAt = 0;
  uint64_t now = 0;
  std::function<kj::Promise<void>()> beforeDispatch;
  Hold* pause = nullptr;
  Member peer{"prior-2", 8};
  FinishProbe* afterDispatch = nullptr;
  unsigned failAt = 0;

  kj::Promise<void> observe(const ObjectListing& listing) {
    KJ_REQUIRE(listing.pages && listing.dateUnixMs && !unknown, "membership unavailable");
    ++scans;
    if (auto* gate = std::exchange(pause, nullptr)) {
      gate->entered.fulfiller->fulfill();
      co_await kj::mv(gate->gate.promise);
    }
    now = listing.dateUnixMs;
    if (protectAt == scans + 1) co_await beforeDispatch();
    if (failAt == scans) afterDispatch->fault = FinishProbe::UNKNOWN;
  }
};

void routeWriter(kj::WaitScope& wait, ObjectStore& objects, DurableShards& shards, NodeGrant& grant,
    RouteProbe& probe, coworkerd::MembershipView& membership, uint64_t format) {
  registerOwner(wait, objects, format);
  auto terms = grant.terms({});
  const auto& ns = scope.namespaceId;
  auto index = scope.number;
  auto request = [&] { return shards.route(ns, index); };
  auto accept = [&](uint64_t epoch) { return shards.accept(ns, index, epoch); };
  using Kind = ShardRoute::Kind;
  KJ_REQUIRE(accept(1).wait(wait).status == 409 && !probe.scans);
  probe.unknown = true;
  KJ_REQUIRE(request().wait(wait).kind == Kind::REFUSE && !terms.latest(scope).wait(wait));
  probe.unknown = false;
  membership.instance = "foreign";
  KJ_REQUIRE(request().wait(wait).kind == Kind::REFUSE && !terms.latest(scope).wait(wait));
  membership.instance = "one";

  // Keep a protected node with no heartbeat ahead of us in shard order.
  // For the next request it only appears at final dispatch.
  KJ_REQUIRE(BucketMembers::ordered(scope, std::array{self, probe.peer}).front() == probe.peer);
  auto id = probe.peer.nodeId;
  auto record = memberRecordJson({id, "127.0.0.1:4567", "active", "other", 8, 1, 1, 1, 0, INTER_NODE_GENERATION});
  KJ_REQUIRE(objects.createOnce(memberRegistrationKey(id, 8), record).wait(wait).created);
  membership.members[id] = {id, "127.0.0.1:4567", "8", 1, "active", 0, 0, 1, "other", 0, INTER_NODE_GENERATION};
  auto heartbeat = memberHeartbeatKey(id, 8);
  auto protect = [&]() -> kj::Promise<void> {
    KJ_REQUIRE((co_await objects.createOnce(heartbeat, record)).created);
  };
  auto reset = [&] {
    auto removed = objects.remove(heartbeat).wait(wait);
    KJ_REQUIRE(removed.status == 204 || removed.status == 200);
  };
  protect().wait(wait);
  KJ_REQUIRE(objects.list(MEMBERS_PREFIX, 1).wait(wait).pages > 1);
  membership.members[id].epoch = "9";
  KJ_REQUIRE(request().wait(wait).kind == Kind::REFUSE && !terms.latest(scope).wait(wait));
  membership.members[id].epoch = "8";
  auto forward = request().wait(wait);
  KJ_REQUIRE(forward.kind == Kind::FORWARD && forward.nodeId == id && forward.nodeEpoch == 8 &&
      !forward.epoch && !terms.latest(scope).wait(wait));
  KJ_REQUIRE(accept(0).wait(wait).status == 409, "forwarded a forwarded request");
  reset();
  KJ_REQUIRE(!objects.exists(heartbeat).wait(wait));
  probe.beforeDispatch = protect;
  probe.protectAt = probe.scans + 3;
  KJ_REQUIRE(request().wait(wait).kind == Kind::REFUSE && !terms.latest(scope).wait(wait) &&
      probe.scans == probe.protectAt, "sent after membership changed");
  reset();
  probe.beforeDispatch = {};
  membership.members.erase(id);

  Hold lost;
  probe.pause = &lost;
  auto late = request();
  lost.entered.promise.wait(wait);
  KJ_REQUIRE(!shards.dropAll("lost-while-selecting"));
  lost.gate.fulfiller->fulfill();
  KJ_REQUIRE(kj::mv(late).wait(wait).kind == Kind::REFUSE && !terms.latest(scope).wait(wait));

  // Lose the namespace read just after an actual term PUT. Even though
  // a protected member sorts first on retry, finish the original bytes.
  probe.failAt = probe.scans + 3;
  KJ_REQUIRE(request().wait(wait).kind == Kind::REFUSE && !shards.heldShardEpoch(ns, index));
  auto original = terms.latest(scope).wait(wait);
  KJ_REQUIRE(original.has_value() && original->owner == self && original->partners.empty() &&
      !terms.ended(scope, 1).wait(wait) && probe.afterDispatch->fault == FinishProbe::NONE);
  protect().wait(wait);
  Hold gate;
  probe.pause = &gate;
  auto before = probe.scans;
  std::optional<kj::Promise<ShardRoute>> cancelled(request());
  gate.entered.promise.wait(wait);
  auto local = request();
  auto designated = accept(0);
  KJ_REQUIRE(!local.poll(wait) && !designated.poll(wait) && !shards.heldShardEpoch(ns, index));
  cancelled.reset();
  auto idle = shards.route(ns, index);
  KJ_REQUIRE(!idle.poll(wait));
  gate.gate.fulfiller->fulfill();
  auto check = [&](ShardRoute route) {
    KJ_REQUIRE(route.kind == Kind::LOCAL && route.nodeId == self.nodeId && route.nodeEpoch == 1 &&
        route.epoch == 1 && route.dataEpoch == 1, route.code.c_str(), route.reason.c_str());
  };
  check(kj::mv(local).wait(wait));
  check(kj::mv(designated).wait(wait));
  check(kj::mv(idle).wait(wait));
  check(accept(1).wait(wait));
  check(request().wait(wait));
  KJ_REQUIRE(probe.scans == before + 1 && shards.heldShardEpoch(ns, index) == 1 &&
      accept(2).wait(wait).status == 409);
  auto winner = terms.latest(scope).wait(wait);
  KJ_REQUIRE(winner.has_value() && winner == original && winner->number == 1 && winner->owner == self &&
      winner->instance == "one" && winner->partners.empty() && !winner->confirmations &&
      !terms.ended(scope, 1).wait(wait) &&
      objects.get(key(termLocator(*winner))).wait(wait).status == 200);
  reset();
  std::cout << "ox-winner " << winner->nonce << std::endl;
}

// CONTROL deliberately waits on the isolated fixture's stdin while a
// threaded child uses LOG. The caller answers only after child exit.
// No event on the control loop can help a grant, flush, ACK or RECORD.
void logWriter(kj::WaitScope& wait, kj::Timer& timer, DurableLogPort& port, NodeGrant& grant,
    const ProcessPool::DurableChannel& channel, Reader& namespaces, Catalog& catalog,
    DurableShards& shards, const state::Bucket& bucket, const std::string& stack) {
  std::string line;
  std::getline(std::cin, line);
  auto pid = uint32_t(std::stoul(line));
  const Database db{{scope.namespaceId, "0000000000000003" + std::string(48, 'f')}, 0};
  const Term term{1};
  auto slot = std::make_shared<ProbeSlot>();
  slot->term = term;
  KJ_REQUIRE(bool(channel.spawned) && channel.ended && channel.drain && channel.current);
  KJ_REQUIRE(channel.launch("durable-7", 7, pid, kj::OwnFd(3)) == "3");
  std::cout << "ox-writer-started" << std::endl;
  std::getline(std::cin, line);
  bool maintenance = line == "namespace";
  bool marker = line == "reopen-blocked";
  bool erase = line == "reopen-clear";
  bool reopen = marker || erase || line == "reopen";
  bool pair = line == "pair";
  bool split = line == "split";
  bool clear = line == "alarm-clear";
  bool setter = clear || line == "alarm";
  KJ_REQUIRE(line == "ready" || line == "retry" || maintenance || reopen || pair || split || setter);
  const Database empty{{otherScope.namespaceId, db.object.objectId}, 0};
  DurableLog::ObjectIdentity red{otherScope.namespaceId, empty.object.objectId, "red", 1, 1, otherScope.number};
  std::unique_ptr<NodeGrant> other;
  if (pair) {
    // Only blue has a registered cold sibling. Root admission must
    // establish its cut and charge without opening a facet in the child.
    FacetRegistry<ObjectStore> registry(*namespaces.bucket, db.object, bucket, [&] { return grant.live(); });
    KJ_REQUIRE(registry.resolve({0, "cold"}, FacetAccess::CREATE).wait(wait) == (Database{db.object, 1}));
    catalog.other = Catalog::load(otherScope, red.tenant);
    auto& ns = namespaces.other.emplace(namespaces.record);
    ns.namespaceId = red.namespaceId;
    ns.tenantId = red.tenant;
    auto keyName = state::key(state::NamespaceKey{red.namespaceId, false});
    KJ_REQUIRE(namespaces.bucket->createOnce(keyName, state::encodeRegistration(ns)).wait(wait).created);
    auto route = shards.route(red.namespaceId, red.shard).wait(wait);
    KJ_REQUIRE(route.kind == ShardRoute::Kind::LOCAL && route.epoch == 1 && route.dataEpoch == 1);
    other = shards.dataGrant(otherScope).wait(wait);
    auto winner = other->terms({}).latest(otherScope).wait(wait);
    KJ_REQUIRE(winner.has_value() && winner->owner == self && winner->number == 1 && catalog.otherPins == 1);
    std::cout << "ox-second " << winner->nonce << std::endl;
  }
  auto storage = makeRootStorageRef(db.object.namespaceId, db.object.objectId, 1);
  constexpr std::string_view debris = "not a selected file";
  auto seedStale = [&](const char* suffix, uint32_t facet = 0) {
    auto path = storage.databasePath(stack, facet, suffix);
    auto fs = kj::newDiskFilesystem();
    auto file = fs->getRoot().openFile(fs->getCurrentPath().evalNative(path.string().c_str()),
        kj::WriteMode::CREATE | kj::WriteMode::MODIFY);
    file->writeAll(kj::arrayPtr(debris.data(), debris.size()).asBytes());
  };
  if (reopen) {
    std::filesystem::create_directories(storage.directory(stack));
    for (auto suffix: {"", "-wal", "-journal", "-shm"}) seedStale(suffix);
    seedStale("", 1);
  }
  auto spec = std::make_shared<const WriterDispatch>(WriterDispatch{"durable", 7, 1,
      {30000, 64, 32u << 20, 4u << 20, 300000, 0, 68u << 20}});
  auto request = NodeOpen{db, term, 4096, slot, {},
      [](NodeImage image, auto listing) -> kj::Promise<void> {
    KJ_REQUIRE(!image.attachOwner && !image.writerCurrent() && listing.empty());
    return kj::READY_NOW;
  }};
  request.process = spec;
  // One case loses a provisional registration after the LOG handoff.
  // The other starts directly at the same call site as a daemon request.
  if (line == "retry") {
    bool rejected = false;
    request.observe = [&](OpenEvent event) -> kj::Promise<void> {
      if (event.operation == "serve") {
        rejected = true;
        KJ_FAIL_REQUIRE("withdraw provisional process dispatch");
      }
      return kj::READY_NOW;
    };
    auto open = grant.openDatabase(request);
    auto duplicate = request;
    duplicate.process = std::make_shared<const WriterDispatch>(*spec);
    refused(grant.openDatabase(duplicate), wait);
    refused(kj::mv(open), wait);
    KJ_REQUIRE(rejected && !slot->served);
    request.observe = {};
  }
  DurableLog::ObjectIdentity object{scope.namespaceId, db.object.objectId, "blue", 1, 1, scope.number};
  bool reported = false, reset = false, emptyReported = false, emptyReset = false;
  auto resetEvent = kj::newPromiseAndFulfiller<void>();
  port.listen({.objectChanged = [&](const DurableLogPort::ObjectNews& news) {
    auto& source = news.object;
    if (pair && source.namespaceId == red.namespaceId) {
      KJ_REQUIRE(source.objectId == red.objectId && source.tenant == red.tenant &&
          source.dataEpoch == red.dataEpoch && source.shardEpoch == red.shardEpoch && source.shard == red.shard);
      if (news.alarmAtUnixMs) {
        KJ_REQUIRE(!reported && !emptyReported && *news.alarmAtUnixMs == 0);
        emptyReported = true;
      }
      if (news.reset) {
        KJ_REQUIRE(emptyReported && !emptyReset && *news.reset == "DO_CODE_UPDATED");
        emptyReset = true;
      }
      return;
    }
    KJ_REQUIRE(source.namespaceId == object.namespaceId && source.objectId == object.objectId &&
        source.tenant == object.tenant && source.dataEpoch == object.dataEpoch &&
        source.shardEpoch == object.shardEpoch && source.shard == object.shard);
    if (news.alarmAtUnixMs) {
      KJ_REQUIRE(*news.alarmAtUnixMs == 0 && (!pair || (emptyReported && emptyReset)));
      reported = true;
    }
    if (news.reset) {
      KJ_REQUIRE(!reset && *news.reset == "DO_CODE_UPDATED");
      reset = true;
      resetEvent.fulfiller->fulfill();
    }
  }});
  KJ_DEFER(port.listen({}));
  auto reserve = [&](DurableLog::ObjectIdentity target, uint64_t generation = 7, std::string code = "v1") {
    return port.reserveObject(std::move(target), 1, "durable", generation, std::move(code)).wait(wait);
  };
  KJ_REQUIRE(!port.openObject(object, 2).wait(wait).ready);
  KJ_REQUIRE(port.openObject(object, 1).wait(wait).ready);
  KJ_REQUIRE(reserve(object, 6).channelMissing);
  Hold installing;
  namespaces.beforeRegistration = [&]() -> kj::Promise<void> {
    installing.entered.fulfiller->fulfill();
    return kj::mv(installing.gate.promise);
  };
  auto firstRequest = port.reserveObject(object, 1, "durable", 7, "v1");
  installing.entered.promise.wait(wait);
  auto alarm = port.waitForAlarmRebuild(object);
  // Order a LOG reply behind any earlier question. Only the suspended
  // root installation can still hold this alarm on CONTROL.
  KJ_REQUIRE(!port.authorizeSocketOpen(object, 7, 1).wait(wait));
  KJ_REQUIRE(!alarm.poll(wait));
  for (auto change: {0, 1, 2}) {
    auto stale = object;
    if (!change) ++stale.shardEpoch;
    if (change == 1) ++stale.dataEpoch;
    if (change == 2) stale.tenant = "other";
    KJ_REQUIRE(port.waitForAlarmRebuild(stale).poll(wait));
  }
  auto secondRequest = port.reserveObject(object, 1, "durable", 7, "v1");
  KJ_REQUIRE(!secondRequest.poll(wait));
  installing.gate.fulfiller->fulfill();
  auto place = kj::mv(secondRequest).wait(wait);
  kj::mv(alarm).wait(wait);
  KJ_REQUIRE(place.ready, place.code.c_str(), place.reason.c_str(),
      place.channelMissing, place.notReady, place.generationMustClose);
  auto firstPlace = kj::mv(firstRequest).wait(wait);
  KJ_REQUIRE(firstPlace.ready && grant.live() && !slot->served);
  // Replacing another namespace changes the tenant revision but leaves
  // this writer, registration and OPEN untouched.
  auto refreshed = std::make_shared<catalog::LoadedTenant>(*catalog.loaded);
  ++refreshed->manifest.revision;
  refreshed->manifest.databases["other"] = {{std::string(64, 'd'), 1, "deleting", 1024}, {}, {}, {}};
  catalog.loaded = std::move(refreshed);
  KJ_REQUIRE(port.openObject(object, 1).wait(wait).ready);
  auto survivor = reserve(object);
  KJ_REQUIRE(survivor.ready);
  survivor.hold.neverSent();
  auto foreign = object;
  foreign.tenant = "red";
  KJ_REQUIRE(!port.openObject(foreign, 1).wait(wait).ready);
  if (reopen) {
    for (auto suffix: {"", "-wal", "-journal", "-shm"})
      KJ_REQUIRE(!std::filesystem::exists(storage.databasePath(stack, 0, suffix)));
    KJ_REQUIRE(std::filesystem::exists(storage.databasePath(stack, 1)));
  }
  place.hold.neverSent();
  firstPlace.hold.neverSent();
  refused(grant.openDatabase(request), wait);
  auto attached = grant.writerAttached(db, term);
  KJ_REQUIRE(!attached.poll(wait), "slot installation reported a child open");
  place = reserve(object, 7, "v2");
  auto drain = reserve(object);
  KJ_REQUIRE(place.ready && !drain.ready && drain.status == 503 &&
      drain.code == "DO_VERSION_DRAINING" && !drain.generationMustClose);
  // Neither request reached the child. The next reservation can still
  // use this generation, with no delayed close from the abandoned hold.
  place.hold.neverSent();
  place = reserve(object, 7, "v2");
  KJ_REQUIRE(place.ready);
  // A stale identity cannot request closure of the current generation
  // by naming an older code version. Reject it before checking code.
  for (auto change: {0, 1, 2, 3}) {
    auto wrong = object;
    if (change == 0) ++wrong.dataEpoch;
    if (change == 1) ++wrong.shardEpoch;
    if (change == 2) ++wrong.shard;
    if (change == 3) wrong.tenant = "other";
    KJ_REQUIRE(!port.openObject(wrong, 1).wait(wait).ready);
    auto stale = reserve(wrong);
    KJ_REQUIRE(!stale.ready && stale.status == 409 && !stale.generationMustClose);
  }
  DurableLogPort::ObjectReservation firstTenant;
  if (pair) {
    KJ_REQUIRE(port.openObject(red, 1).wait(wait).ready);
    firstTenant = reserve(red);
    KJ_REQUIRE(firstTenant.ready, firstTenant.code.c_str(), firstTenant.reason.c_str());
    firstTenant.hold.sent();
  }
  place.hold.sent();
  kj::Promise<void> rotating = kj::READY_NOW;
  if (!maintenance && !pair) {
    rotating = channel.drain("durable-7");
    KJ_REQUIRE(!rotating.poll(wait) && reserve(object, 7, "v2").notReady);
  }
  std::cout << "ox-control-held" << std::endl;
  std::getline(std::cin, line);
  bool graceful = line == "checkpointed";
  kj::mv(attached).wait(wait);
  if (graceful) timer.timeoutAfter(5 * kj::SECONDS, kj::mv(resetEvent.promise)).wait(wait);
  if (!reopen) place.hold.finish();
  if (pair) {
    other->writerAttached(empty, term).wait(wait);
    firstTenant.hold.finish();
  }
  auto fs = kj::newDiskFilesystem();
  auto root = fs->getRoot().openSubdir(fs->getCurrentPath().evalNative(stack.c_str()), kj::WriteMode::MODIFY);
  if (maintenance) {
    KJ_REQUIRE(graceful);
    auto other = object;
    ++other.shardEpoch;
    std::vector<std::string> otherNamespace{std::string(64, 'c')};
    KJ_REQUIRE(port.closeNamespaces(otherNamespace).wait(wait) == otherNamespace);
    auto active = reserve(object, 7, "v2");
    KJ_REQUIRE(active.ready);
    auto stale = port.holdConnection(object, "elsewhere", 7);
    auto relay = port.holdConnection(object, "durable", 7);
    auto close = [&] { return port.closeNamespaces({object.namespaceId}).wait(wait); };
    KJ_REQUIRE(close().empty() && !reserve(object, 7, "v2").ready);
    active.hold.neverSent();
    KJ_REQUIRE(close().empty());
    // CLOSED is ordered on LOG. Only the matching request for this
    // closed route may require recovery of the shared process.
    auto until = timer.now() + 10 * kj::SECONDS;
    for (;;) {
      auto current = reserve(object, 7, "v2");
      KJ_REQUIRE(!current.ready && timer.now() < until);
      if (current.generationMustClose) break;
      timer.afterDelay(5 * kj::MILLISECONDS).wait(wait);
    }
    auto obsolete = reserve(other, 7, "v2");
    KJ_REQUIRE(!obsolete.ready && obsolete.status == 409 && !obsolete.generationMustClose);
    timer.timeoutAfter(10 * kj::SECONDS, channel.drain("durable-7")).wait(wait);
    // CLOSED alone cannot release a root while its real relay is live.
    // A stray relay for another process must not keep it busy.
    KJ_REQUIRE(close().empty());
    relay = nullptr;
    KJ_REQUIRE(close() == std::vector{object.namespaceId});
  }
  if (graceful) {
    // Drain must finish while the process is alive, after the actual
    // SQLite close. It cannot use EOF as a substitute for CLOSED.
    if (!maintenance) timer.timeoutAfter(10 * kj::SECONDS, kj::mv(rotating)).wait(wait);
    KJ_REQUIRE(reserve(object, 7, "v2").notReady);
    std::cout << "ox-writer-closed" << std::endl;
    std::getline(std::cin, line);
  }
  KJ_REQUIRE(line == "exited");
  channel.ended("durable-7").wait(wait);
  if (!graceful) kj::mv(rotating).wait(wait);
  KJ_REQUIRE(reserve(object).channelMissing);
  KJ_REQUIRE(reported && reset == graceful && emptyReported == pair && emptyReset == pair);
  if (pair) {
    KJ_REQUIRE(other->drainWriter(empty, term).wait(wait) == 0);
    shards.fenceOwner(red.namespaceId, red.shard, 1);
    KJ_REQUIRE(!catalog.otherPins && catalog.pins == 1);
  }
  std::cout << "ox-writer-attached" << std::endl;

  auto records = root->openSubdir(kj::Path({"owner-records"}), kj::WriteMode::MODIFY);
  OwnerFiles disk(*records, db, term, scope.number);
  auto first = disk.read(1), second = disk.read(2);
  KJ_REQUIRE(first.has_value() && second.has_value() && first->preChecksum == 0 &&
      first->postChecksum == second->preChecksum && disk.evidence().exposed == 2 &&
      !disk.evidence().published, "missing owner records before upload");
  KJ_REQUIRE(first->payload.alarmDueUnixMs == (clear ? std::optional<uint64_t>(1234) : std::nullopt) &&
      second->payload.alarmDueUnixMs == (setter && !clear ? std::optional<uint64_t>(1234) : std::nullopt),
      "alarm metadata on the wrong journal entry");
  if (erase) {
    // A clear is an ordinary WAL commit at the next position. Check
    // the final page count directly in each retained commit marker.
    auto pages = [](const CommitFrames& entry) {
      auto width = size_t(entry.pageSize) + 24;
      KJ_REQUIRE(entry.frames.size() >= width && !(entry.frames.size() % width));
      uint32_t n = 0;
      auto offset = entry.frames.size() - width + 4;
      for (size_t i = 0; i < 4; ++i) n = n * 256 + uint8_t(entry.frames[offset + i]);
      return n;
    };
    KJ_REQUIRE(pages(first->payload) > 1 && pages(second->payload) == 1 &&
        first->postChecksum != second->postChecksum, "missing guarded shrink");
  }
  // Borrow the exact remaining node allowance. These holds account
  // bytes without allocating a record or writing to the fixture.
  auto budget = grant.uploadBudget();
  auto charge = ownerRecordBytes(first->payload.frames.size()) + ownerRecordBytes(second->payload.frames.size());
  auto room = (4ull << 30) - charge;
  KJ_REQUIRE(!budget->reserve(db, term, room + 1));
  KJ_REQUIRE(bool(budget->reserve(db, term, room)));
  if (reopen) {
    std::getline(std::cin, line);
    auto next = uint32_t(std::stoul(line));
    auto bytes = std::filesystem::file_size(storage.databasePath(stack, 0));
    KJ_REQUIRE(bytes > 0 && (!erase || bytes == second->payload.pageSize));
    KJ_REQUIRE(channel.launch("durable-8", 8, next, kj::OwnFd(4)) == "3");
    std::cout << "ox-restarting" << std::endl;
    std::getline(std::cin, line);
    KJ_REQUIRE(line == "ready");
    // A reaped child with a live request cannot be replaced. A wrong
    // tenant cannot provoke publication, even after that request ends.
    auto busy = reserve(object, 8);
    KJ_REQUIRE(!busy.ready && busy.notReady && !disk.evidence().published);
    place.hold.finish();
    auto wrong = object;
    wrong.tenant = "someone-else";
    KJ_REQUIRE(!reserve(wrong, 8).ready && !disk.evidence().published);
    KJ_REQUIRE(port.openObject(object, 1).wait(wait).ready);
    for (auto suffix: {"", "-wal", "-journal", "-shm"}) seedStale(suffix);
    // A process that ended inside a commit leaves its marker behind too.
    if (marker) seedStale("-wal-pending");
    // Reinstall on the same node. The evicted charge from the first
    // writer must agree with the recovered size, also after a clear.
    auto read = reserve(object, 8);
    KJ_REQUIRE(read.ready, read.code.c_str(), read.reason.c_str());
    KJ_REQUIRE(std::filesystem::file_size(storage.databasePath(stack, 0)) == bytes &&
        std::filesystem::file_size(storage.databasePath(stack, 1)) == debris.size());
    for (auto suffix: {"-wal", "-journal", "-shm", "-wal-pending"})
      KJ_REQUIRE(!std::filesystem::exists(storage.databasePath(stack, 0, suffix)));
    read.hold.sent();
    auto resumed = grant.writerAttached(db, term);
    KJ_REQUIRE(!resumed.poll(wait));
    std::cout << "ox-read-held" << std::endl;
    std::getline(std::cin, line);
    KJ_REQUIRE(line == "exited");
    kj::mv(resumed).wait(wait);
    read.hold.finish();
    channel.ended("durable-8").wait(wait);
  }
  KJ_REQUIRE(grant.drainWriter(db, term).wait(wait) == 2);
  KJ_REQUIRE(disk.evidence().published == 2 && !disk.read(1) && !disk.read(2));
  KJ_REQUIRE(bool(budget->reserve(db, term, 4ull << 30)));

  auto restored = std::make_shared<ProbeSlot>();
  restored->term = term;
  auto restore = [&](NodeImage image, auto listing) -> kj::Promise<void> {
    KJ_REQUIRE(image.image->history.plan().through == 2 && listing.size() == (split ? 2 : 1) &&
        image.image->history.checksum() == second->postChecksum);
    if (erase) {
      KJ_REQUIRE(image.image->history.boundary()->pageCount == 1 &&
          listing.front().key == key(FileKey{db, {File::SMALL_LOG, 1, 2, term}}) &&
          image.image->reader()->stat().size == image.image->history.boundary()->pageSize,
          "clear did not replay to a one-page database");
    }
    if (split) {
      KJ_REQUIRE(listing.front().key == key(FileKey{db, {File::SMALL_LOG, 1, 1, term}}) &&
          listing.back().key == key(FileKey{db, {File::SMALL_LOG, 2, 2, term}}) &&
          listing.front().size <= DEFAULT_ENCODED_SMALL_LOG_LIMIT &&
          listing.back().size <= DEFAULT_ENCODED_SMALL_LOG_LIMIT &&
          listing.front().size + listing.back().size > DEFAULT_ENCODED_SMALL_LOG_LIMIT);
    }
    auto copy = fs->getCurrent().openFile(kj::Path({"opened.sqlite"}), kj::WriteMode::CREATE);
    copy->writeAll(image.image->reader()->readAllBytes());
    copy->sync();
    return kj::READY_NOW;
  };
  grant.openDatabase({db, term, 4096, restored, {}, restore}).wait(wait);
  KJ_REQUIRE(restored->served && restored->recorded()->position.through == 2);
  std::cout << "ox-replayed " << second->postChecksum << std::endl;
}

void firstDatabase(kj::WaitScope& wait, ObjectStore& objects, DurableShards& shards, NodeGrant& grant,
    catalog::NamespaceDispatch& dispatch, kj::LowLevelAsyncIoProvider* writer,
    std::shared_ptr<NamespaceRevocations> rotate, std::string_view mode,
    const std::string& stack, kj::Timer& timer) {
  const Database db{{scope.namespaceId, "0000000000000003" + std::string(48, 'f')}, 0};
  const Term term{1};
  const File cut{File::CUT, 1, 1, term};
  Term serving = term;
  unsigned attempts = 0, preparations = 0, serves = 0;
  bool drop = true, revoke = false;
  auto records = [&] {
    auto fs = kj::newDiskFilesystem();
    return fs->getRoot().openSubdir(fs->getCurrentPath().evalNative(stack.c_str())
        .eval("owner-records"), kj::WriteMode::MODIFY);
  };
  auto observe = [&](OpenEvent event) -> kj::Promise<void> {
    if (event.operation == "cut-before") ++attempts;
    if (drop && event.operation == "cut-after") {
      drop = false;
      KJ_FAIL_REQUIRE("lost cut reply");
    }
    if (event.operation == "serve") {
      ++serves;
      if (revoke) {
        dispatch.noticeDeletion(scope.namespaceId);
      } else {
        auto base = OwnerFiles(*records(), db, serving, scope.number).evidence();
        KJ_REQUIRE(base.registered && !base.settled && base.published == (serves == 1 ? 0 : 2),
            "serving before the owner journal");
      }
    }
    co_return;
  };
  auto filesystem = kj::newDiskFilesystem();
  auto& directory = filesystem->getCurrent();
  auto slot = std::make_shared<ProbeSlot>();
  std::optional<NodeImage> initial, reopened;
  uint64_t published = 0;
  auto budget = grant.uploadBudget();
  UploadPolicy policy{30000, 64, 32u << 20, 4u << 20, 300000, 0, 68u << 20};
  kj::Maybe<kj::Own<kj::ReadableFile>> empty;
  auto flushed = kj::newPromiseAndFulfiller<void>();
  auto receipt = [&](OpenEvent event) -> kj::Promise<void> {
    auto dir = records();
    OwnerFiles disk(*dir, db, term, scope.number);
    auto proof = disk.evidence();
    auto entry = disk.read(event.through);
    KJ_REQUIRE(entry.has_value() && event.operation == "commit" && proof.registered &&
        !proof.published && proof.exposed >= event.through && !proof.settled &&
        entry->postChecksum == event.postChecksum && entry->preChecksum == event.preChecksum &&
        entry->payload.pageSize == event.pageSize, "flush without durable owner evidence");
    if (event.through == 2) flushed.fulfiller->fulfill();
    co_return;
  };
  std::shared_ptr<probe::Delivery> delivery;
  std::shared_ptr<OwnerStream> stream;
  auto prepare = [&](NodeImage opening, std::span<const ListedObject> listing) -> kj::Promise<void> {
    KJ_REQUIRE(!opening.writerCurrent());
    auto& result = opening.image;
    auto& meta = result->recovered.database;
    auto file = result->reader();
    KJ_REQUIRE(opening.cut == cut && opening.winner.number == serving && result->history.database() == db &&
        result->history.plan().through == meta.through && result->history.checksum() == meta.checksum &&
        result->recovered.sidecar.checksums.size() == meta.pageCount &&
        file->stat().size == uint64_t(meta.pageCount) * meta.pageSize);
    if (++preparations == 1) {
      KJ_REQUIRE(!meta.through && !meta.checksum && !meta.pageCount && meta.pageSize == 4096 && listing.empty());
      empty = kj::mv(file);
      delivery = std::make_shared<probe::Delivery>(*slot, directory, *KJ_ASSERT_NONNULL(empty), receipt,
          PublicationPoint{{db, term, 0, meta.pageSize, 0}, 0});
      auto attach = [&] {
        return opening.attachOwner(delivery, budget, defaultPendingLimits(1000), policy, {});
      };
      KJ_REQUIRE(kj::runCatchingExceptions([&] {
        (void)opening.attachOwner(delivery, makeNodeUploadBudget(), defaultPendingLimits(1000), policy, {});
      }) != kj::none, "admitted a private owner budget");
      stream = attach();
      KJ_REQUIRE(kj::runCatchingExceptions([&] { (void)attach(); }) != kj::none);
      KJ_REQUIRE(std::get<Refusal>(stream->owner().reserve(1)) == Refusal::TERM_INACTIVE);
      initial = std::move(opening);
    } else {
      KJ_REQUIRE(meta.through == 2 && meta.pageCount > 1 && meta.checksum == published &&
          listing.size() == 1 && listing.front().key == key(FileKey{db, result->history.plan().logs.at(0)}));
      if (writer && !revoke) std::cout << "ox-replayed " << meta.checksum << std::endl;
      if (!revoke) {
        auto copy = directory.openFile(kj::Path({"opened.sqlite"}), kj::WriteMode::CREATE);
        copy->writeAll(file->readAllBytes());
        copy->sync();
        // A verified prefix may still have a term 1 cut after the
        // holder has acquired term 2. Register the actual new stream.
        empty = kj::mv(file);
        delivery = std::make_shared<probe::Delivery>(*slot, directory, *KJ_ASSERT_NONNULL(empty),
            OpenObserve{}, PublicationPoint{{db, serving, 2, meta.pageSize, meta.pageCount}, meta.checksum});
        stream = opening.attachOwner(delivery, budget, defaultPendingLimits(1000), policy, {});
        auto& size = stream->sizes().current();
        KJ_REQUIRE(size.term == serving && size.answeredCut == 1 && size.through == 2 &&
            size.pageCount == meta.pageCount && !stream->sizes().writesPending());
        reopened = std::move(opening);
      }
    }
    co_return;
  };
  auto request = [&] {
    slot->term = serving;
    // Partner changes here exercise the holder and its inherited cut.
    // This fixture has no authenticated remote at the new term.
    return NodeOpen{db, serving, 4096, slot, {}, prepare, observe,
        [](const std::string&) -> std::optional<PeerIdentity> { return {}; }};
  };
  refused(grant.openDatabase(request()), wait);
  KJ_REQUIRE(!drop && attempts == 1 && !slot->served && !preparations && slot->intent == cut && !slot->answered);
  // Evict the local slot and look up a fresh grant. The shard retains
  // the exact cut, even when the original caller no longer exists.
  slot = std::make_shared<ProbeSlot>();
  auto second = shards.dataGrant(scope).wait(wait);
  KJ_REQUIRE(bool(budget) && second->uploadBudget() == budget && grant.retainedOwners()->streams.empty());
  auto cold = [&] {
    auto r = request();
    r.prepare = {};
    r.peer = {};
    return r;
  };
  auto first = grant.openDatabase(request());
  auto joined = second->openDatabase(request());
  auto measuring = second->measureDatabase(cold());
  kj::mv(joined).wait(wait);
  auto emptySize = kj::mv(measuring).wait(wait);
  KJ_REQUIRE(emptySize.cut == cut && emptySize.position == LocalPosition{} &&
      !emptySize.pageSize && !emptySize.pageCount, "cold sibling did not join the opening");
  kj::mv(first).wait(wait);
  KJ_REQUIRE(slot->served && slot->position.has_value() && !slot->recorded() && slot->position->term == Term{} &&
      preparations == 1 && serves == 1 && attempts == 1);

  KJ_REQUIRE(initial->writerCurrent() && initial->ownsWriter(stream->sizes(), stream->owner()));
  SizeHistory copy(stream->sizes().current());
  KJ_REQUIRE(!initial->ownsWriter(copy, stream->owner()));
  refused(second->openDatabase(request()), wait);
  KJ_REQUIRE(preparations == 1 && serves == 1);
  KJ_REQUIRE(kj::runCatchingExceptions([&] {
    (void)initial->attachOwner(delivery, budget, defaultPendingLimits(1000), policy, {});
  }) != kj::none);
  if (writer) {
    // The threaded writer uses a single inherited socket. Direct
    // shipper fixtures isolate the control and frames streams.
    auto admission = writer->wrapSocketFd(kj::OwnFd(3));

    Database sibling{db.object, 1};
    auto siblingSlot = std::make_shared<ProbeSlot>();
    siblingSlot->term = term;
    unsigned visits = 0;
    if (mode == "data-port-cold") {
      FacetRegistry<ObjectStore> registry(objects, db.object, initial->expected, initial->writerCurrent);
      KJ_REQUIRE(registry.resolve({0, "child"}, FacetAccess::CREATE).wait(wait) == sibling);
    }
    auto bind = [&](ObjectSizeHooks hooks) {
      return grant.sizeHooks(*initial, std::move(hooks), [&](const Database& other) {
        KJ_REQUIRE(other == sibling && mode == "data-port-cold");
        ++visits;
        return siblingSlot;
      }, 4096);
    };
    probe::GuardedWrite guard(initial->image->history, {db, cut}, *initial->holder, *stream, policy, wait,
        grant.registration().tenantId, false, bind);
    if (mode == "data-port-cold") {
      KJ_REQUIRE(visits == 1 && siblingSlot->answered == cut && !siblingSlot->served &&
          !siblingSlot->position && guard.sizes.prepared(sibling) &&
          guard.growth.databaseBytes(sibling) == 0 && guard.sizes.siblingReserve(db) == 0);
      guard.sizes.prepare().wait(wait);
      KJ_REQUIRE(visits == 1);
    } else {
      KJ_REQUIRE(!visits);
    }
    if (mode == "data-port-process") {
      std::string pid;
      std::getline(std::cin, pid);
      ProcessWriters process(std::stoul(pid), 7);
      auto root = makeRootStorageRef(db.object.namespaceId, db.object.objectId, 1);
      WriterRoute route{durableHostName(root.namespaceId, root.objectId, 1), root.uniqueKey, root.storageId};
      wrongDispatch(wait, route, *initial, guard, *stream);
      process.registerWriter(route, *initial, guard.writes, guard.history, guard.sizes, stream->owner());
      pumpWriter(process, *admission).wait(wait);
      KJ_REQUIRE(delivery->number == 2 && guard.writes.empty() && !guard.writes.fenced() &&
          *initial->writerBound && !guard.history.writesPending() && guard.history.current().through == 2);
    } else {
      auto shipper = writer->wrapSocketFd(kj::OwnFd(4));
      auto channel = serveWriter(*initial, {23, db, "obj", db.object.objectId, {}}, guard.writes,
          guard.history, guard.sizes, stream->owner(), kj::mv(admission), kj::mv(shipper),
          [&] {
        if (mode == "data-port-fenced") {
          // The entire batch is present. Both local settlements have
          // landed, but the log has not consumed either reservation.
          KJ_REQUIRE(guard.history.current().through == 2 && !delivery->number &&
              !guard.writes.empty() && initial->writerCurrent());
          stream->stop();
          KJ_REQUIRE(!initial->writerCurrent() && initial->ownerCurrent());
        }
        return 1000;
      });
      if (mode == "data-port-fenced") {
        refused(kj::mv(channel), wait);
        timer.timeoutAfter(10 * kj::SECONDS, kj::mv(flushed.promise)).wait(wait);
        KJ_REQUIRE(guard.writes.empty() && guard.history.writesPending() && delivery->number == 2);
        kj::evalLater([] {}).wait(wait);
        auto tail = stream->owner().unuploaded(0, 2);
        auto pending = stream->owner().pending();
        KJ_REQUIRE(tail.size() == 2 && pending.count == 2 &&
            pending.bytes == tail[0].payload.frames.size() + tail[1].payload.frames.size() + 2 * 237,
            "pending batch lost owner framing");
        refused(stream->publish({db, {File::SMALL_LOG, 1, 2, term}}), wait);
        initial->evictOwner().wait(wait);
        KJ_REQUIRE(!guard.history.writesPending() && !initial->ownerCurrent());
      } else {
        KJ_REQUIRE(kj::mv(channel).wait(wait) == 2 && delivery->number == 2);
      }
    }
    if (rotate) {
      serving = growPartners(wait, objects, grant, *second, *initial, *stream, guard.history, rotate);
    }
    auto expired = kj::newTwoWayPipe();
    auto duplicate = kj::newTwoWayPipe();
    expired.ends[1]->shutdownWrite();
    duplicate.ends[1]->shutdownWrite();
    refused(serveWriter(*initial, {23, db, "obj", db.object.objectId, {}}, guard.writes,
        guard.history, guard.sizes, stream->owner(), kj::mv(expired.ends[0]), kj::mv(duplicate.ends[0]),
        [] { return 1000; }), wait);
  } else {
    std::optional<probe::GuardedWrite> guard;
    for (uint64_t number: {1, 2}) {
      writeStep("offer", number);
      if (!guard) {
        guard.emplace(initial->image->history, FileKey{db, cut}, *initial->holder, *stream, policy, wait,
            grant.registration().tenantId);
      } else {
        guard->readOffer(db);
      }
      auto& offer = guard->request;
      KJ_REQUIRE(grant.live());
      auto refusal = guard->writes.propose(offer);
      KJ_REQUIRE(!refusal, "refused kernel proposal", int(*refusal), number, offer.pageSize,
          offer.previousPageCount, offer.finalPageCount, offer.firstFrame, offer.frameCount,
          guard->sizes.prepared(db), guard->growth.databaseBytes(db));
      writeStep("grant", number, offer.attempt);
      KJ_REQUIRE(grant.live() && guard->writes.live(offer.attempt));
      writeStep("live", number, offer.attempt);
      guard->settle();
      auto bytes = directory.openFile(kj::Path({"next.frames"}))->readAllBytes();
      CommitFrames payload{int64_t(1000 * number), offer.pageSize, std::string(bytes.asChars().begin(), bytes.size())};
      auto ticket = guard->writes.take(offer.attempt, offer.firstFrame, payload.pageSize, payload.frames);
      auto answer = stream->owner().append(std::move(ticket), std::move(payload), 1000).wait(wait);
      KJ_REQUIRE(answer == Confirmation::CONFIRMED && delivery->number == number &&
          guard->history.confirmed(db, term, number));
      guard->sizes.sizeChanged(guard->history);
      writeStep("confirmed", number, offer.attempt, delivery->after);
    }
    KJ_REQUIRE(guard->writes.empty());
  }
  if (!rotate && mode != "data-port-fenced") {
    stream->publish({db, {File::SMALL_LOG, 1, 2, term}}).wait(wait);
    auto ticket = stream->owner().reserve(1);
    KJ_REQUIRE(std::holds_alternative<Ticket>(ticket));
    refused(initial->evictOwner(), wait);
    KJ_REQUIRE(!initial->writerCurrent() && !stream->owner().drained());
    refused(second->openDatabase(request()), wait);
    std::get<Ticket>(ticket).reset();
    initial->evictOwner().wait(wait);
  }
  refused(initial->evictOwner(), wait);
  KJ_REQUIRE(!stream->accepting() && !initial->writerCurrent());
  KJ_REQUIRE(stream->owner().unuploaded(0, 1).empty());
  {
    auto dir = records();
    OwnerFiles disk(*dir, db, term, scope.number);
    auto saved = disk.evidence();
    KJ_REQUIRE(saved.exposed == 2 && saved.published == 2 && !saved.settled &&
        !disk.read(1) && !disk.read(2), "owner proof or trim missing on retirement");
  }
  published = delivery->after;
  stream.reset();
  delivery.reset();
  slot = std::make_shared<ProbeSlot>();
  KJ_REQUIRE(!initial->writerCurrent());
  // A cold measurement alone does not install SQLite or an uploader.
  auto measured = second->measureDatabase(cold()).wait(wait);
  KJ_REQUIRE(measured.cut == cut && measured.position.term == term && measured.position.through == 2 &&
      measured.position.checksum == published && measured.pageSize == 4096 && measured.pageCount > 1 &&
      !slot->served && !slot->recorded() && !slot->position && preparations == 1 && serves == 1);
  // Serving requests queued behind a cold walk share one following
  // installation, even across grants. They must never publish the walk.
  auto walk = second->measureDatabase(cold());
  auto warm = grant.openDatabase(request());
  auto again = second->openDatabase(request());
  KJ_REQUIRE(kj::mv(walk).wait(wait).position == measured.position);
  kj::mv(warm).wait(wait);
  kj::mv(again).wait(wait);
  auto saved = slot->recorded();
  KJ_REQUIRE(saved.has_value() && saved->position == measured.position && saved->endpoint &&
      saved->endpoint->key.database == db && saved->endpoint->key.file.term == term &&
      saved->endpoint->key.file.end == 2 && saved->endpoint->checksum == published &&
      saved->endpoint->pageSize == measured.pageSize && saved->endpoint->pageCount == measured.pageCount &&
      saved->endpoint->bytes && !saved->endpoint->etag.empty());
  KJ_REQUIRE(slot->served && slot->position->through == 2 && slot->position->term == term &&
      slot->term == serving && preparations == 2 && serves == 2 && attempts == 1);

  KJ_REQUIRE(reopened.has_value() && stream->accepting() && reopened->writerCurrent());
  if (mode == "data-port-cold") {
    // The original writer has exited and its account is gone. Seed the
    // cold sibling with the same two real commits under its answered cut.
    // A fresh account must count both images without opening sibling SQL.
    Database sibling{db.object, 1};
    auto log = File{File::SMALL_LOG, 1, 2, term};
    auto copy = objects.get(key(FileKey{db, log})).wait(wait);
    KJ_REQUIRE(copy.status == 200 && objects.createOnce(key(FileKey{sibling, log}), copy.bytes).wait(wait).created);
    auto coldSlot = std::make_shared<ProbeSlot>();
    coldSlot->term = term;
    unsigned visits = 0;
    probe::GuardedWrite rebuilt(reopened->image->history, {db, cut}, *reopened->holder,
        *stream, policy, wait, grant.registration().tenantId, false, [&](ObjectSizeHooks hooks) {
      return grant.sizeHooks(*reopened, std::move(hooks), [&](const Database& other) {
        KJ_REQUIRE(other == sibling);
        ++visits;
        return coldSlot;
      }, 4096);
    });
    auto bytes = uint64_t(measured.pageSize) * measured.pageCount;
    KJ_REQUIRE(bytes && visits == 1 && !coldSlot->served && !coldSlot->position &&
        rebuilt.growth.databaseBytes(db) == bytes && rebuilt.growth.stats().evictedDatabases == 1 &&
        rebuilt.growth.objectBytes(db.object) == bytes * 2 &&
        rebuilt.growth.localTenantBytes(grant.registration().tenantId) == bytes * 2 &&
        rebuilt.sizes.prepared(sibling) && !rebuilt.sizes.siblingReserve(db) && reopened->writerCurrent());
  }
  auto recovered = OwnerFiles(*records(), db, serving, scope.number).evidence();
  KJ_REQUIRE(recovered.registered && recovered.published == 2 &&
      recovered.exposed == (serving == term ? 2 : 0), "wrong evidence after reopen");
  refused(initial->evictOwner(), wait);
  KJ_REQUIRE(stream->accepting() && reopened->writerCurrent());
  if (mode == "data-port-contest" || mode == "data-port-end") {
    contest(wait, objects, grant, *reopened, rotate, mode == "data-port-end");
    KJ_REQUIRE(!stream->accepting());
    slot = std::make_shared<ProbeSlot>();
    refused(second->openDatabase(request()), wait);
    KJ_REQUIRE(preparations == 2 && serves == 2 && attempts == 1 && !slot->served);
    return;
  }
  bool retained = mode == "data-port-tail-return" || mode == "data-port-tail-release";
  if (mode == "data-port-fenced" || retained) {
    // Separate, owner-only failure injection after checking the two
    // actual kernel writes. Replay the final frame changes into position
    // 3. Drop this stream before its queued worker can return a receipt.
    auto frames = directory.openFile(kj::Path({"second.frames"}))->readAllBytes();
    auto bytes = ownerRecordBytes(frames.size());
    auto reservation = stream->owner().reserve(bytes);
    KJ_REQUIRE(std::holds_alternative<Ticket>(reservation));
    probe::UnknownSuffix retirement;
    auto refusedBeforeSubmit = [&](const FlushCheck& check) {
      KJ_REQUIRE(bool(check) && budget->interrupted(db, term, 3) == check);
      auto failure = kj::runCatchingExceptions([&] { reopened->reconcileFlush(check, retirement).wait(wait); });
      // Require the guard before submit(), not a stale ticket, a worker
      // error or the second stopped() check after the worker replies.
      KJ_REQUIRE(KJ_ASSERT_NONNULL(failure).getDescription().contains("active or unrelated owner flush") &&
          budget->interrupted(db, term, 3) == check && !retirement.fences && !retirement.probes,
          "did not reject before owner file submission");
    };
    // Interrupt a budget hold without writing a file. The slot and
    // its original stream are both live. Remove only this fixture debit
    // before the real queued write at the same position.
    auto hold = budget->reserve(db, term, bytes);
    KJ_REQUIRE(bool(hold) && stream->accepting() && reopened->ownerCurrent());
    hold->commit(3);
    hold.reset();
    auto live = budget->interrupted(db, term, 3);
    refusedBeforeSubmit(live);
    budget->covered({db, {File::SMALL_LOG, 3, 3, term}});
    auto pending = stream->owner().append(std::move(std::get<Ticket>(reservation)),
        {3000, 4096, std::string(frames.asChars().begin(), frames.size()),
            retained ? std::optional<uint64_t>(0) : std::nullopt}, 1000);
    stream->stop();
    stream.reset();
    auto check = budget->interrupted(db, term, 3);
    KJ_REQUIRE(bool(check) && *check == *live && check != live && !reopened->writerCurrent());
    // The previous slot had the same database and term. It must not
    // inspect the replacement's interrupted ticket.
    refused(initial->reconcileFlush(check, retirement), wait);
    // With the stream gone, revoke the fixture slot's lease while the
    // real check is still outstanding. Restore it for the positive case.
    slot->term = {};
    KJ_REQUIRE(!reopened->ownerCurrent());
    refusedBeforeSubmit(check);
    slot->term = term;
    KJ_REQUIRE(reopened->ownerCurrent());
    auto reconciliation = reopened->reconcileFlush(check, retirement);
    KJ_REQUIRE(kj::mv(pending).wait(wait) == Confirmation::NOT_CONFIRMED);
    kj::mv(reconciliation).wait(wait);
    KJ_REQUIRE(!delivery->number && !retirement.fences && !retirement.probes &&
        !budget->interrupted(db, term, 3), "lost or retired a surviving interrupted write");
    auto dir = records();
    OwnerFiles disk(*dir, db, term, scope.number);
    auto survived = disk.read(3);
    KJ_REQUIRE(survived.has_value() && survived->payload.frames == std::string_view(frames.asChars().begin(), frames.size()) &&
        survived->preChecksum == published && survived->postChecksum == published &&
        disk.evidence().exposed == 3 && disk.evidence().published == 2, "wrong interrupted record");
    // Recovery must neither double-charge nor refund the unpublished bytes.
    budget->recover(db, term, 3, bytes, false);
    constexpr uint64_t limit = 4ull << 30;
    KJ_REQUIRE(!budget->reserve(db, term, limit - bytes + 1) &&
        budget->reserve(db, term, limit - bytes) != nullptr, "wrong surviving byte charge");
    refused(grant.openDatabase(request()), wait);
    if (retained) {
      grant.release(serving);
      return;
    }
    dispatch.noticeDeletion(scope.namespaceId);
    KJ_REQUIRE(!reopened->ownerCurrent());
    grant.release(serving);
    return;
  }
  reopened->evictOwner().wait(wait);
  KJ_REQUIRE(!reopened->writerCurrent() && !stream->accepting());
  stream.reset();
  delivery.reset();
  if (mode == "data-port-return" || mode == "data-port-release" || mode == "data-port-resume") {
    // A restart drops the local slot, preserving the bucket term,
    // namespace and owner journals. Do not issue a release.
    grant.release(serving);
    return;
  }
  revoke = true;
  slot = std::make_shared<ProbeSlot>();
  refused(grant.openDatabase(request()), wait);
  KJ_REQUIRE(preparations == 3 && serves == 3 && !slot->served && !slot->recorded() && attempts == 1);
  grant.release(serving);
  KJ_REQUIRE(!initial->holder->owns(db, serving) && !initial->holder->answeredCut(db));
}

}  // namespace

std::function<void(NodeGrant&)> routeRestartTest(kj::WaitScope&, ObjectStore&, const state::Bucket&,
    std::filesystem::path, Shard, DurableShards&, RouteInputs&,
    std::function<void()>, bool&);
void settlementRestoreTest(kj::WaitScope&, ObjectStore&, const state::Bucket&);
void ownerRestartTest(kj::WaitScope&, kj::Timer&, ObjectStore&, NodeGrant&, const state::Bucket&,
    const std::filesystem::path&, Shard, std::shared_ptr<NamespaceRevocations>, bool successor, bool retained);
void partnerDiskTest(kj::AsyncIoContext&, std::filesystem::path);

void takeoverJournal(kj::WaitScope&, std::filesystem::path, ObjectStore&, uint64_t, bool seed, bool remote = false);
kj::Promise<void> awaitIdleLogs(ObjectStore&, kj::Timer&, uint64_t);
void checkIdleLogs(std::filesystem::path);
void sendTakeoverHistory(kj::WaitScope&, DurableLogPort&, ObjectStore&, const std::filesystem::path&, bool);
void checkTakeoverHistory(PartnerFiles&);
void takeoverTest(kj::AsyncIoContext&, ObjectStore&, NodeGrant&, BucketMembers&,
    uint64_t, std::shared_ptr<NamespaceRevocations>, unsigned&, bool retry, FinishProbe&, DurableLogPort* remote, const std::string& cluster,
    bool withdrew = false, bool autonomous = false);

// Only on the isolated process fixture. No node advertises a new
// generation until the cluster-wide switch.
void selectFixtureGeneration(DurableLogPort&);
void setPublicationFault(DurableLogPort&, test::PublicationFault);
bool discoveryRequested(AlarmSchedule&);
// Whether the pass left something for the next one.
kj::Promise<bool> discoverOnce(AlarmSchedule&);
void coldChain(DurableLogPort&, const Shard&);
bool idleJournal(DurableLogPort&, uint64_t uploaded);
ControlPeers::StopWatch watchStops(DurableLogPort&, Member, ControlPeers::Stop);
IncomingStop partnerNotice(DurableLogPort&, Member, Member, std::weak_ptr<const uint8_t>);
void withDataListener(kj::AsyncIoContext&,
    std::function<void(DurableLogPort::PeerSessions, std::shared_ptr<PeerPurposeRouter>, uint16_t)>);

namespace {
// A registration read in the first page deliberately outlives the
// discard of records in a later page. A failed read is never a miss.
void leavingPartner(kj::AsyncIoContext& io, const std::filesystem::path& root, const ObjectStoreConfig& config,
    const state::Bucket& bucket, const coworkerd::MembershipView& membership, std::shared_ptr<NodeLease> lease,
    AlarmSchedule& alarms, NodeRecovery recovery) {
  auto& wait = io.waitScope;
  auto fs = kj::newDiskFilesystem();
  auto dir = fs->getRoot().openSubdir(fs->getCurrentPath().evalNative(root.c_str()), kj::WriteMode::CREATE);
  dir->openFile(kj::Path({"cluster-id"}), kj::WriteMode::CREATE)->writeAll(kj::str(bucket.clusterId.c_str()));
  auto files = dir->openSubdir(kj::Path({"partner-records"}), kj::WriteMode::CREATE);
  Database db{{scope.namespaceId, "0000000000000003" + std::string(48, 'a')}, 0};
  PartnerPosition position{db, scope.number, 1, 1};
  PartnerFiles(*files).append({db, scope.number, position.term, 1, 0, uint64_t{1} << 63,
      {12, 4096, std::string(4120, 'x')}}, true, 0);
  auto disk = makeDepartureStore(KJ_SYSCALL_FD(::open(root.c_str(), O_DIRECTORY | O_RDONLY | O_CLOEXEC)),
      bucket, self.nodeId, [] { return true; });
  auto intent = std::make_shared<VoluntaryDepartureController>(self.nodeId, *disk);
  intent->recover().wait(wait);
  auto registry = std::make_shared<NamespaceRevocations>();
  auto observation = registry->watch(scope.namespaceId);
  Reader names;
  names.marked = true;
  Catalog catalog;
  catalog::NamespaceDispatch dispatch(names, catalog, *registry);
  auto& timer = io.provider->getTimer();
  DurableShards shards({"owner"}, config, io.provider->getNetwork(), timer, membership, [] { return true; });
  auto routes = std::make_shared<RouteInputs>(RouteInputs{2 * kj::SECONDS});
  routes->departure = intent;
  {
    DurableLogPort port({"owner", "one", root, {}}, config, timer, membership, lease);
    bindFixture(shards, port, alarms, {bucket, [] { return kj::READY_NOW; },
        dispatch, catalog, recovery, {}, routes});
    port.start(1).wait(wait);
    coldChain(port, scope);
    refused(port.departPartner(self, PartnerDeparture::CLOSE), wait);
    intent->beginDeparture().wait(wait);
    refused(port.departPartner(self, PartnerDeparture::SETTLE), wait);
    port.departPartner(self, PartnerDeparture::CLOSE).wait(wait);
    port.departPartner(self, PartnerDeparture::SETTLE).wait(wait);
    port.departPartner(self, PartnerDeparture::UPLOAD).wait(wait);
    KJ_REQUIRE(port.stop(0).wait(wait));
  }
  // The files are on the disk once the port has ended.
  PartnerFiles reopened(*files);
  KJ_REQUIRE(registry->isNamespaceDeleted(scope.namespaceId) &&
      reopened.admissionClosed() && !reopened.lookup(position), "unsettled departing partner");
}

void idleDiscard(kj::AsyncIoContext& io, const std::filesystem::path& root, const ObjectStoreConfig& config,
    const state::Bucket& bucket, const coworkerd::MembershipView& membership, std::shared_ptr<NodeLease> lease,
    AlarmSchedule& alarms, NodeRecovery recovery) {
  auto paused = kj::newPromiseAndFulfiller<void>();
  auto slow = paused.promise.fork();
  auto last = kj::newPromiseAndFulfiller<void>();
  struct Names final: state::NamespaceReader {
    Names(kj::ForkedPromise<void>& slow, kj::Promise<void>& last): slow(slow), last(last) {}
    kj::ForkedPromise<void>& slow;
    kj::Promise<void>& last;
    unsigned inFlight = 0, peak = 0;
    std::map<char, unsigned> reads, marks;
    bool gone = false;
    kj::Promise<std::optional<state::NamespaceRegistration>> registration(std::string id) override {
      auto name = id.front();
      peak = std::max(peak, ++inFlight);
      KJ_DEFER(--inFlight);
      ++reads[name];
      if (name == '0' || name == 'a') {
        co_await slow.addBranch();
        co_return std::nullopt;
      }
      if (name == 'b' && reads[name] == 2) co_await kj::mv(last);
      KJ_REQUIRE(name != 'd' || reads[name] > 1, "transient registration failure");
      if (name == 'd') co_return std::nullopt;
      if (name == 'e') id = std::string(64, 'f');
      co_return state::NamespaceRegistration{id, "blue", state::NamespaceRegistration::CLASS, 1024, 1};
    }
    kj::Promise<bool> deleted(std::string id) override {
      ++marks[id.front()];
      KJ_REQUIRE(id.front() != 'b', "unknown namespace deletion");
      co_return id.front() != 'f' || gone;
    }
  } names(slow, last.promise);
  auto files = root / "partner-records";
  KJ_REQUIRE(std::filesystem::create_directories(files));
  auto fs = kj::newDiskFilesystem();
  auto dir = fs->getRoot().openSubdir(fs->getCurrentPath().evalNative(files.c_str()), kj::WriteMode::MODIFY);
  auto position = [](char id, uint64_t term) {
    Database db{{std::string(64, id), "0000000000000003" + std::string(48, 'c')}, 0};
    return PartnerPosition{db, 3, term, 1};
  };
  {
    PartnerFiles disk(*dir);
    for (char id: {'a', 'b', 'c', 'd', 'e'}) {
      auto pos = position(id, 1);
      disk.append({pos.database, pos.shard, pos.term, 1, 0, uint64_t{1} << 63,
          {12, 4096, std::string(4120, 'x')}}, true, 0);
    }
    // Thirty different trimmed namespaces and 'a' leave one reader
    // available across timers. The first two pages contain no 'd'.
    for (unsigned i = 10; i < 40; ++i) {
      auto pos = position('0', 1);
      pos.database.object.namespaceId.replace(62, 2, std::to_string(i));
      disk.trim(pos, true, 1);
    }
    for (unsigned i = 2; i <= 34; ++i) disk.trim(position('a', i), true, 1);
    disk.trim(position('f', 1), true, 1);
  }
  auto registry = std::make_shared<NamespaceRevocations>();
  Catalog catalog;
  catalog::NamespaceDispatch dispatch(names, catalog, *registry);
  auto& timer = io.provider->getTimer();
  {
    DurableShards shards({"owner"}, config, io.provider->getNetwork(), timer, membership, [] { return false; });
    DurableLog::Settings settings{"owner", "one", root, {}};
    settings.config.segmentIntervalMs = 100;
    DurableLogPort port(settings, config, timer, membership, lease);
    unsigned markers = 0;
    bool allow = false;
    auto marker = [&]() -> kj::Promise<void> {
      KJ_REQUIRE(++markers == 1 || allow, "unknown bucket marker");
      co_return;
    };
    // Old rounds. Every pass asks once for all its namespaces, and none of them goes on without a listing of the members.
    auto rounds = std::make_shared<ControlRounds>([] { return 0.0; });
    rounds->renewMembers = [&]() -> kj::Promise<void> {
      co_await marker();
      for (auto kind: {ControlRounds::MEMBERS, ControlRounds::RETIREMENT}) rounds->applied(rounds->begin(kind));
    };
    rounds->renewCatalog = [&]() -> kj::Promise<void> {
      rounds->applied(rounds->begin(ControlRounds::CHANGES));
      return kj::READY_NOW;
    };
    bindFixture(shards, port, alarms, {bucket, marker, dispatch, catalog, recovery, {}, {}, rounds});
    port.start(1).wait(io.waitScope);
    auto exercise = [&]() -> kj::Promise<void> {
      auto step = [&] { return timer.afterDelay(10 * kj::MILLISECONDS); };
      const auto from = timer.now();
      // Between two passes, after some that failed.
      for (unsigned seen = 0; markers < 5 || markers != seen;) {
        seen = markers;
        co_await timer.afterDelay(50 * kj::MILLISECONDS);
      }
      KJ_REQUIRE(names.reads.empty() && timer.now() - from > 100 * kj::MILLISECONDS, "each namespace asked for itself");
      allow = true;
      while (names.reads['b'] < 2) co_await step();
      KJ_REQUIRE(names.inFlight == 32 && names.peak == 32 && names.reads.at('d') == 1 &&
          names.reads.at('0') == 30 && names.reads.at('a') == 1, "wrong recovery reader bound");
      last.fulfiller->fulfill();
      for (;;) {
        unsigned retained = 0;
        for (auto& file: std::filesystem::directory_iterator(files)) {
          if (file.path().extension() == ".record") ++retained;
        }
        if (retained <= 3) break;
        co_await step();
      }
      KJ_REQUIRE(names.reads.at('d') >= 2 && names.reads.at('0') == 30 && names.peak == 32 &&
          names.reads.at('a') == 1 && paused.fulfiller->isWaiting() &&
          !registry->isNamespaceDeleted(std::string(64, 'a')), "stalled lookup blocked independent recovery");
      paused.fulfiller->fulfill();
      // Nothing is left of 'f' but the row, and it is live: one question for the registration of the node.
      while (!names.reads['f']) co_await step();
      const auto passes = names.reads.at('b');
      while (names.reads.at('b') < passes + 3) co_await step();
      KJ_REQUIRE(names.reads.at('f') == 1, "asked again about a trimmed row", names.reads.at('f'));
      names.gone = true;
      dispatch.onDeletion(std::string(64, 'f'));
      // The journal can limit each timer to a page of cleanups.
      while (!idleJournal(port, 0)) co_await step();
    };
    timer.timeoutAfter(5 * kj::SECONDS, exercise()).wait(io.waitScope);
    KJ_REQUIRE(port.stop(0).wait(io.waitScope));
  }
  PartnerFiles disk(*dir);
  KJ_REQUIRE(names.marks.contains('b') && names.marks.contains('c') && names.marks.at('f') == 2 &&
      names.reads.at('f') == 2 &&
      names.marks.size() == 3 && !catalog.pins);
  for (char id: {'a', 'b', 'c', 'd', 'e'}) {
    bool keep = id == 'b' || id == 'e';
    KJ_REQUIRE(!registry->isNamespaceDeleted(std::string(64, id)), "partner observation outlived LOG");
    auto row = disk.lookup(position(id, 1));
    KJ_REQUIRE(row.has_value() == keep && (!row || (row->firstRetained == 1 && !row->uploadedThrough)));
  }
  KJ_REQUIRE(disk.recover({}, {}, 40).positions.size() == 2, "incomplete partner metadata discard");
}

const Member holder{"peer", 6};
const auto holderRoot = std::filesystem::path("holder");

PeerLookup admittedPeer(const state::Bucket& bucket, state::NodeRegistration expected) {
  return [bucket, expected](const state::NodeRegistration& key) -> std::optional<state::MemberFeatures> {
    if (key != expected) return std::nullopt;
    return state::MemberFeatures{expected.nodeId, bucket.clusterId, {"fixture"}};
  };
}

void receiverAdmission(DurableLogPort& port, DurableShards& shards, const state::Bucket& bucket,
    std::shared_ptr<NamespaceRevocations> registry, MemberTable peers, PeerLookup& lookup) {
  struct Receiver final: NodeFinishReceiver {
    using NodeFinishReceiver::NodeFinishReceiver;
    bool valid() const { return current(); }
  };
  bool connected = true;
  DataConnection input{bucket, self, {{holder.nodeId, bucket.clusterId, {"fixture"}}, holder.nodeEpoch},
      "two", {INTER_NODE_GENERATION, INTER_NODE_GENERATION}, 1, [&] { return connected; }, {}, {},
      [](FinishRequest) -> kj::Promise<bool> { KJ_UNREACHABLE; }, {}, [] {}};
  auto reject = [&](DataConnection value, std::string instance) {
    auto error = kj::runCatchingExceptions([&] {
      Receiver invalid(port, shards, instance, registry, std::move(value));
    });
    KJ_REQUIRE(error != kj::none, "unverified peer registration");
  };

  auto wrong = input;
  wrong.instance = "other";
  reject(wrong, "one");
  reject(input, "other");
  wrong = input;
  ++wrong.remote.epoch;
  reject(wrong, "one");
  wrong = input;
  wrong.generations = {2, 2};
  reject(wrong, "one");
  wrong = input;
  wrong.remote.registration.known.clear();
  reject(wrong, "one");
  wrong = input;
  wrong.expected.clusterId.front() = bucket.clusterId.front() == '0' ? '1' : '0';
  wrong.remote.registration.clusterId = wrong.expected.clusterId;
  reject(wrong, "one");
  KJ_REQUIRE(port.dataPeer(holder.nodeId) == input.remote && !port.dataPeer(self.nodeId));
  // The lookup can stop admitting an otherwise unchanged member.
  // Discard an old receiver and reject a new one in that interval.
  auto originalLookup = lookup;
  for (auto variant: {"tool", "cluster", "name", "missing"}) {
    Receiver active(port, shards, "one", registry, input);
    lookup = [&, variant = std::string_view(variant)](const state::NodeRegistration& key) {
      auto result = originalLookup(key);
      KJ_REQUIRE(result.has_value());
      if (variant == "tool") result->role = state::MemberFeatures::TOOL;
      if (variant == "cluster") result->clusterId = wrong.expected.clusterId;
      if (variant == "name") result->memberId = self.nodeId;
      if (variant == "missing") result.reset();
      return result;
    };
    KJ_REQUIRE(!port.dataPeer(holder.nodeId) && !active.valid());
    reject(input, "one");
    lookup = originalLookup;
  }
  for (std::string invalid: {"0", "06", "6a", "7", "18446744073709551616"}) {
    auto changed = peers;
    changed.members.at(holder.nodeId).epoch = invalid;
    port.setMembers(changed);
    KJ_REQUIRE(!port.dataPeer(holder.nodeId));
  }
  auto restarted = peers;
  restarted.members.at(holder.nodeId).instance = "restarted";
  port.setMembers(restarted);
  KJ_REQUIRE(!port.dataPeer(holder.nodeId));
  port.setMembers(peers);
  connected = false;
  reject(input, "one");
  connected = true;

  // A removal and return to the same fields can be coalesced before
  // LOG sees either one. The old connection must still lose authority.
  for (auto id: {self.nodeId, holder.nodeId}) {
    Receiver original(port, shards, "one", registry, input);
    KJ_REQUIRE(original.valid());
    auto other = peers;
    other.members.at(id).address += "-changed";
    port.setMembers(other);
    port.setMembers(peers);
    KJ_REQUIRE(!original.valid(), "reused disconnected registration");
    Receiver replacement(port, shards, "one", registry, input);
    KJ_REQUIRE(replacement.valid());
    connected = false;
    KJ_REQUIRE(!replacement.valid());
    connected = true;
    replacement.disconnect();
    KJ_REQUIRE(!replacement.valid());
  }
}

void connectHolder(DurableLogPort& port, bool prior = false) {
  std::string endpoint;
  std::getline(std::cin, endpoint);
  KJ_REQUIRE(!endpoint.empty() && endpoint.find_first_not_of("0123456789") == std::string::npos);
  MemberTable peers;
  peers.members["owner"] = {"owner", "a", "1", 1, "active", 0, 0, 1, "one", 0, INTER_NODE_GENERATION};
  if (prior) peers.members["prior"] = {"prior", "c", "1", 1, "active", 0, 0, 1, "left", 0, INTER_NODE_GENERATION};
  peers.members["peer"] = {"peer", "127.0.0.1:" + endpoint, "6", 2, "active", 0, 0, 1, "two", 0, INTER_NODE_GENERATION};
  port.setMembers(peers);
  selectFixtureGeneration(port);
}

// The prior owner has its own registration, port and data directory.
// Send the two committed frames through the same delivery path as O5.
void seedPeer(kj::AsyncIoContext& io, const ObjectStoreConfig& config, const state::Bucket& bucket,
    ObjectStore& objects, catalog::NamespaceDispatch& dispatch, Catalog& catalog, OpenScratch& scratch,
    const coworkerd::MembershipView& membership, bool firstSend) {
  auto root = std::filesystem::current_path() / "prior";
  KJ_REQUIRE(firstSend ? std::filesystem::create_directory(root) : std::filesystem::is_directory(root));
  auto& timer = io.provider->getTimer();
  auto& wait = io.waitScope;
  auto lease = std::make_shared<NodeLease>(60000, 5000);
  lease->begin(1);
  KJ_REQUIRE(lease->settled(lease->sent(1, false, 0, 0), true));
  DurableShards shards({"prior"}, config, io.provider->getNetwork(), timer, membership, [] { return false; });
  AlarmSchedule alarms({"prior", {}}, config, io.provider->getNetwork(), timer, membership, {});
  PeerAuth auth({"peer.json", 30000}, "prior", timer);
  xs::SetupStore<ObjectStore> markers(objects);
  state::MemberFeatures member{"prior", bucket.clusterId, {}};
  DurableLogPort port({"prior", "left", root, {}}, config, timer, membership, lease, {&auth});
  bindFixture(shards, port, alarms, {bucket, [&]() -> kj::Promise<void> {
    KJ_REQUIRE(!(co_await xs::check(markers, state::Access::READ, member)));
  }, dispatch, catalog, {*io.lowLevelProvider, scratch}, admittedPeer(bucket, {"peer", "two", 6})});
  port.start(1).wait(wait);
  connectHolder(port, true);
  sendTakeoverHistory(wait, port, objects, root, firstSend);
  if (firstSend) {
    KJ_REQUIRE(port.stop(0).wait(wait));
    return;
  }
  // Notices are node-wide. Use the existing connection in the other
  // role too and verify both wire alternatives on the receiving loop.
  Member sender{"prior", 1};
  refused(port.notifyOwner(sender, {"peer", 5}, {}), wait);
  refused(port.notifyOwner(sender, holder, 0), wait);
  port.notifyOwner(sender, holder, 71000).wait(wait);
  port.notifyOwner(sender, holder, {}).wait(wait);
  KJ_REQUIRE(port.stop(0).wait(wait));
}

// The holder and candidate run in separate processes. Only the holder
// owns the old journal. Its RPC loop asks the same port as local finish.
struct Holder final: kj::HttpService {
  kj::HttpHeaderTable headers;
  PeerAuth& auth;
  DurableLogPort& port;
  DurableShards& shards;
  ObjectStore& objects;
  state::Bucket bucket;
  std::shared_ptr<NamespaceRevocations> registry;
  std::string phase;
  MemberTable members;
  std::function<void()> beforeCheck;
  unsigned checks = 0;
  bool admitted = true;
  bool withdrawing() const { return phase == "registration" || phase == "disconnect" || phase == "admission"; }
  unsigned pages = 0;
  unsigned denied = 0;

  Holder(PeerAuth& auth, DurableLogPort& port, DurableShards& shards, ObjectStore& objects, state::Bucket bucket,
      std::shared_ptr<NamespaceRevocations> registry, std::string phase, MemberTable members)
      : auth(auth), port(port), shards(shards), objects(objects), bucket(std::move(bucket)),
        registry(std::move(registry)), phase(std::move(phase)), members(std::move(members)) {}

  class Receiver final: public NodeFinishReceiver {
  public:
    Receiver(Holder& owner, DataConnection connection)
        : NodeFinishReceiver(owner.port, owner.shards, "two", owner.registry, std::move(connection)), owner(owner) {}

  private:
    Holder& owner;

    kj::Promise<PartnerPage> readPage(FinishRequest request, std::string cursor, uint32_t limit) override {
      auto& count = owner.pages;
      KJ_REQUIRE(request.shard == scope && request.partner == holder.nodeId &&
          request.sender == self && request.instance == "one" && cursor.empty() == !count);
      if (request.previous == 1 && owner.withdrawing()) {
        // The sender was current when the term reader ran. Withdraw it
        // during LOG's last round trip to CONTROL, just before acceptance.
        owner.beforeCheck = [this] {
          if (++owner.checks != 2) return;
          if (owner.phase == "disconnect") {
            disconnect();
          } else if (owner.phase == "admission") {
            owner.admitted = false;
          } else {
            auto removed = owner.members;
            removed.members.erase(self.nodeId);
            owner.port.setMembers(removed);
            owner.port.setMembers(owner.members);
          }
        };
      }
      KJ_DEFER(owner.beforeCheck = {});
      auto page = co_await NodeFinishReceiver::readPage(std::move(request), std::move(cursor), limit);
      KJ_REQUIRE(count < 2 && page.databases.size() == 1 && page.next.empty() == bool(count) &&
          page.databases.front().object.objectId.back() == (count ? 'd' : 'b'));
      if (++count == 2) {
        auto first = "0000000000000003" + std::string(48, 'b');
        auto hint = co_await owner.objects.get(key(AlarmHint{scope, first, 2, 0, 0}));
        KJ_REQUIRE(hint.status == 200 && hint.bytes == state::formatOnlyBody(owner.bucket.format));
        if (owner.phase == "lost") KJ_FAIL_REQUIRE("lost last remote page");
      }
      co_return page;
    }
  };

  kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
      kj::AsyncInputStream&, Response&) override { KJ_UNREACHABLE; }

  kj::Promise<void> connect(kj::StringPtr host, const kj::HttpHeaders& request,
      kj::AsyncIoStream& stream, ConnectResponse& response, kj::HttpConnectSettings) override {
    KJ_REQUIRE(host == "coworkerd-peer" && peerHeader(request, "x-coworkerd-peer-protocol") == "2" &&
        peerHeader(request, "x-coworkerd-peer-purpose") == PEER_PURPOSE_DURABLE_LOG);
    auto verified = auth.verify(request, "CONNECT", host);
    KJ_REQUIRE(verified.refusal.empty() && !verified.keyTag.empty());
    kj::HttpHeaders accepted(headers);
    accepted.addPtrPtr("X-Coworkerd-Peer-Protocol", "2");
    auth.addConnectCapabilities(accepted, verified.connect, PeerAuth::ConnectDirection::RESPONSE, 0);
    response.accept(200, "OK", accepted);

    // One fixed, independently supplied membership view for this case.
    auto source = port.dataPeer(self.nodeId);
    KJ_REQUIRE(source.has_value());
    DataConnection connection{bucket, holder, std::move(*source),
      "one", {INTER_NODE_GENERATION, INTER_NODE_GENERATION}, 1, [] { return true; }, {}, {},
      [this](FinishRequest proof) -> kj::Promise<bool> {
        KJ_REQUIRE(proof.sender == self && proof.partner == holder.nodeId);
        if (proof.previous == 2) ++denied;
        return true;
      }, {}, [] {}};
    auto receiver = kj::heap<Receiver>(*this, std::move(connection));
    auto& session = *receiver;
    RpcMessageCounts messages;
    CoarseTwoPartyServer server(rpc::DataPeer::Client(kj::mv(receiver)));
    KJ_DEFER(session.disconnect());
    co_await server.accept(stream, &messages);
  }
};

void runHolder(kj::AsyncIoContext& io, ObjectStore& objects, ObjectStoreConfig config,
    state::Bucket bucket, Reader& reader, Catalog& catalog, std::shared_ptr<NamespaceRevocations> registry,
    catalog::NamespaceDispatch& dispatch, std::string phase) {
  auto& wait = io.waitScope;
  auto& network = io.provider->getNetwork();
  auto& timer = io.provider->getTimer();
  if (phase == "retry") {
    takeoverJournal(wait, holderRoot, objects, bucket.format, false, true);
  } else {
    auto files = kj::newDiskFilesystem();
    auto dir = files->getCurrent().openSubdir(kj::Path({"holder", "partner-records"}), kj::WriteMode::MODIFY);
    PartnerFiles journal(*dir);
    KJ_REQUIRE(!journal.fenced(scope, 1), "withdrawn sender fenced the old term");
    if (phase != "seed") checkTakeoverHistory(journal);
  }
  Holder* active = nullptr;
  xs::SetupStore<ObjectStore> markers(objects);
  state::MemberFeatures member{holder.nodeId, bucket.clusterId, {}};
  auto marker = [&]() -> kj::Promise<void> {
    KJ_REQUIRE(!(co_await xs::check(markers, state::Access::READ, member)));
  };
  reader.bucket = &objects;
  reader.probe.beforeRegistration = [&]() -> kj::Promise<void> {
    if (active && active->beforeCheck) active->beforeCheck();
    return kj::READY_NOW;
  };
  auto lease = std::make_shared<NodeLease>(60000, 5000);
  lease->begin(holder.nodeEpoch);
  KJ_REQUIRE(lease->settled(lease->sent(holder.nodeEpoch, false, 0, 0), true));
  coworkerd::MembershipView membership;
  membership.conditionalPutAtomic = "true";
  membership.epoch = std::to_string(holder.nodeEpoch);
  DurableShards shards({holder.nodeId}, config, network, timer, membership, [] { return false; });
  auto root = std::filesystem::absolute(holderRoot);
  AlarmSchedule alarms({holder.nodeId, {}}, config, network, timer, membership, {});
  OpenScratch scratch(8u << 20, 4u << 20);
  auto lookup = admittedPeer(bucket, {self.nodeId, "one", self.nodeEpoch});
  MemberTable peers;
  peers.members["owner"] = {"owner", "a", "1", 1, "active", 0, 0, 1, "one", 0, INTER_NODE_GENERATION};
  peers.members["peer"] = {"peer", "b", "6", 2, "active", 0, 0, 1, "two", 0, INTER_NODE_GENERATION};
  if (phase == "seed" || phase == "retry") {
    if (phase == "seed") {
      lookup = admittedPeer(bucket, {"prior", "left", 1});
      peers.members["prior"] = {"prior", "c", "1", 1, "active", 0, 0, 1, "left", 0, INTER_NODE_GENERATION};
    }
    // Exercise live append and the final takeover through the node's
    // forwarding listener, purpose router and signed CONNECT service.
    withDataListener(io, [&](DurableLogPort::PeerSessions sessions, std::shared_ptr<PeerPurposeRouter> router,
        uint16_t endpoint) {
      unsigned admissions = 0;
      DurableLogPort port({holder.nodeId, "two", root, {}}, config, timer, membership, lease, sessions);
      bindFixture(shards, port, alarms, {bucket, marker, dispatch, catalog, {*io.lowLevelProvider, scratch},
          [&](const state::NodeRegistration& key) { ++admissions; return lookup(key); }});
      port.start(holder.nodeEpoch, std::move(router)).wait(wait);
      port.setMembers(peers);
      selectFixtureGeneration(port);
      std::vector<std::optional<uint64_t>> notices;
      auto watch = watchStops(port, holder, [&](Member sender, std::optional<uint64_t> deadline) {
        KJ_REQUIRE(sender.nodeId == "prior" && sender.nodeEpoch == 1);
        notices.push_back(deadline);
      });
      auto done = io.lowLevelProvider->wrapInputFd(KJ_SYSCALL_FD(dup(STDIN_FILENO)));
      std::cout << endpoint << std::endl;
      // The fixture closes the pipe after the candidate exits.
      char b;
      KJ_REQUIRE(!timer.timeoutAfter(25 * kj::SECONDS, done->tryRead(&b, 1, 1)).wait(wait));
      if (phase == "seed") {
        KJ_REQUIRE(notices.size() == 2 && notices[0] == 71000 && !notices[1]);
      } else KJ_REQUIRE(notices.empty());
      KJ_REQUIRE(admissions && !catalog.pins && port.stop(0).wait(wait));
    });
    return;
  }
  PeerAuth auth({"peer.json", 30000}, holder.nodeId, timer);
  DurableLogPort port({holder.nodeId, "two", root, {}}, config, timer, membership, lease, {&auth});
  auto rounds = freshRounds();
  if (phase == "registration" || phase == "disconnect" || phase == "admission") {
    // Without the notices it reads the namespace at each question, where the sender is withdrawn.
    rounds->missedChange();
    rounds->renewMembers = [rounds = rounds.get()]() -> kj::Promise<void> {
      for (auto kind: {ControlRounds::MEMBERS, ControlRounds::RETIREMENT}) rounds->applied(rounds->begin(kind));
      return kj::READY_NOW;
    };
    rounds->renewCatalog = [marker]() -> kj::Promise<void> { return marker(); };
  }
  bindFixture(shards, port, alarms, {bucket, marker, dispatch, catalog, {*io.lowLevelProvider, scratch},
      [&](const state::NodeRegistration& key) { return active && active->admitted ? lookup(key) : std::nullopt; },
      {}, rounds});
  port.start(holder.nodeEpoch).wait(wait);
  port.setMembers(peers);
  Holder service(auth, port, shards, objects, bucket, registry, phase, peers);
  active = &service;
  KJ_DEFER(active = nullptr);
  kj::HttpServer server(timer, service.headers, service);
  auto listener = network.parseAddress("127.0.0.1", 0).wait(wait)->listen();
  std::cout << listener->getPort() << std::endl;
  auto stream = timer.timeoutAfter(15 * kj::SECONDS, listener->accept()).wait(wait);
  timer.timeoutAfter(25 * kj::SECONDS, server.listenHttp(kj::mv(stream))).wait(wait);
  KJ_REQUIRE(service.denied == 1 && !catalog.pins);
  if (service.withdrawing()) { KJ_REQUIRE(!service.pages && service.checks == 2, service.pages, service.checks); }
  else KJ_REQUIRE(service.pages == 2);
  KJ_REQUIRE(port.stop(0).wait(wait));
}
}  // namespace

// The native kernel compares both epoch fields as part of the Open.
static std::string homeFields(const std::string& ns, const std::string& id, uint64_t data, uint64_t term) {
  std::ostringstream fields;
  makeRootStorageRef(ns, id, data).writeHomeFields(fields, term);
  return fields.str();
}

static void activeRootTest() {
  auto home = [](uint64_t data, uint64_t term) {
    return homeFields(scope.namespaceId, std::string(64, 'b'), data, term);
  };
  KJ_REQUIRE(home(1, 1) == home(1, 2) && home(1, 2) == home(1, 3));
  KJ_REQUIRE(home(2, 2) != home(1, 2) && home(2, 2) == home(2, 3));
  KJ_REQUIRE(kj::runCatchingExceptions([&] { home(3, 2); }) != kj::none);

  catalog::RuntimeConsumers runtime;
  auto ticket = runtime.publish(Catalog::load(scope, "blue"), {}).front();
  auto closure = std::make_shared<const catalog::RuntimeClosure>(
      catalog::bindRuntime(ticket->revision, "work", {}, {}));
  auto stored = closure->workers.at("blue/work").pin;
  catalog::WorkerSource source(closure, stored);
  VersionPins pins{{stored.workerId, stored}};
  catalog::NamespaceOwner owner{source.tenant(),
      {scope.namespaceId, "blue", state::NamespaceRegistration::CLASS, 1024, 1}, stored.workerId, "Count", stored};
  auto forwarded = forwardedRootPins(runtime, owner, stored.workerId, "Count");
  KJ_REQUIRE(forwarded != nullptr && *forwarded == pins);
  auto idle = idleActorPins(runtime, source, scope.namespaceId);
  KJ_REQUIRE(idle != nullptr && *idle == pins && matchesObjectCaller(source, *idle, source.loaderPin()));
  KJ_REQUIRE(!idleActorPins(runtime, source, otherScope.namespaceId));
  // A received actor issuing its own child call presents the loader
  // identity. The next invocation still inherits the stored closure.
  KJ_REQUIRE(matchesObjectCaller(source, *forwarded, source.loaderPin()));
  auto otherActor = source.loaderPin();
  otherActor.workerId = "red/work";
  KJ_REQUIRE(!matchesObjectCaller(source, *forwarded, otherActor));
  // An actor event can call another object without inheriting a
  // request lease. Its loader and its retained tree must still agree.
  auto eventPins = *forwarded;
  eventPins.at(stored.workerId).definitionHash[0] ^= 1;
  KJ_REQUIRE(!matchesObjectCaller(source, eventPins, source.loaderPin()));
  KJ_REQUIRE(!forwardedRootPins(runtime, owner, "red/work", "Count"));
  KJ_REQUIRE(!forwardedRootPins(runtime, owner, stored.workerId, "Other"));
  KJ_REQUIRE(matchesObjectCaller(source, pins, source.loaderPin()));
  KJ_REQUIRE(!matchesObjectCaller(source, pins, stored));
  pins.at(stored.workerId).contentHash = source.loaderPin().contentHash;
  KJ_REQUIRE(!matchesObjectCaller(source, pins, source.loaderPin()));
  auto binding = activeRootOwner(runtime, source, stored.workerId, "Count", scope.namespaceId);
  KJ_REQUIRE(binding.has_value() && binding->tenant == "blue" && binding->workerId == stored.workerId &&
      binding->className == "Count" && binding->active() && !binding->isDatabase() &&
      !binding->platformClass && binding->shards == 1024);
  auto root = source.rootDispatch(7, 128, scope.namespaceId, std::string(64, 'e'), 1, 0, 0);
  KJ_REQUIRE(root.has_value() && !root->fingerprint.empty());
  KJ_REQUIRE(!source.rootDispatch(7, 128, otherScope.namespaceId, std::string(64, 'e'), 1, 0, 0));
  KJ_REQUIRE(!activeRootOwner(runtime, source, "red/work", "Count", scope.namespaceId));
  KJ_REQUIRE(!activeRootOwner(runtime, source, stored.workerId, "Other", scope.namespaceId));
  KJ_REQUIRE(!activeRootOwner(runtime, source, stored.workerId, "Count", otherScope.namespaceId));
  {
    // What a Worker's objects are made of, one change at a time.
    const auto& before = source.tenant()->manifest;
    const auto& plain = source.version();
    auto changes = [&](const state::Manifest& from, const VersionDefinition& version, auto&& edit) {
      auto after = from;
      ++after.revision;
      edit(after);
      return !sameObjectDefinition(from, after, version);
    };
    KJ_REQUIRE(sameObjectDefinition(before, before, plain));
    KJ_REQUIRE(!changes(before, plain, [](auto& m) {
      m.quotas.logLinesPerSecond = 101;
      m.privateNetwork = !m.privateNetwork;
      m.defaultLimits.subrequests = 7;
      m.workers["other"].secrets["KEY"].value.nonce = "n";
      m.workers.at("work").secrets["UNDECLARED"].value.nonce = "n";
      m.workers.at("work").routes.push_back({"*", "/blue/other"});
      m.databases["side"].id = std::string(64, 'd');
    }));
    // A tenant's default CPU or memory limit counts only where the Worker sets none itself.
    auto inherits = before;
    inherits.workers.at("work").active->limits = {};
    KJ_REQUIRE(changes(inherits, plain, [](auto& m) { m.defaultLimits.cpuMs = 7; }));
    KJ_REQUIRE(changes(inherits, plain, [](auto& m) { m.defaultLimits.memoryMiB = 7; }));
    KJ_REQUIRE(!changes(inherits, plain, [](auto& m) { m.defaultLimits.d1Queries = 7; }));
    auto sets = inherits;
    sets.workers.at("work").active->limits.cpuMs = 9;
    KJ_REQUIRE(!changes(sets, plain, [](auto& m) { m.defaultLimits.cpuMs = 7; }));
    KJ_REQUIRE(changes(sets, plain, [](auto& m) { m.defaultLimits.memoryMiB = 7; }));
    sets.workers.at("work").active->limits.memoryMiB = 9;
    KJ_REQUIRE(!changes(sets, plain, [](auto& m) { m.defaultLimits.cpuMs = 7; m.defaultLimits.memoryMiB = 7; }));
    KJ_REQUIRE(changes(before, plain, [](auto& m) { m.workers.at("work").active->limits.cpuMs = 7; }));
    KJ_REQUIRE(changes(before, plain, [](auto& m) { m.workers.at("work").active->versionId += "x"; }));
    KJ_REQUIRE(changes(before, plain, [](auto& m) { m.workers.at("work").active.reset(); }));
    KJ_REQUIRE(changes(before, plain, [](auto& m) { m.workers.at("work").namespaces.at("Count").status = "deleting"; }));
    KJ_REQUIRE(changes(before, plain, [](auto& m) { m.workers.at("work").namespaces["Other"].id = std::string(64, 'c'); }));
    KJ_REQUIRE(changes(before, plain, [](auto& m) { m.workers.erase("work"); }));
    auto bound = plain;
    bound.secrets = {"KEY"};
    bound.durableObjects.push_back({"DB", "", "main"});
    KJ_REQUIRE(!sameObjectDefinition(before, before, bound));  // a declared secret that neither revision holds
    auto with = before;
    with.workers.at("work").secrets["KEY"].value.nonce = "n";
    KJ_REQUIRE(sameObjectDefinition(with, with, bound));  // the database is missing in both
    KJ_REQUIRE(changes(with, bound, [](auto& m) { m.databases["main"].id = std::string(64, 'd'); }));
    with.databases["main"].id = std::string(64, 'd');
    KJ_REQUIRE(sameObjectDefinition(with, with, bound));
    KJ_REQUIRE(!changes(with, bound, [](auto& m) { m.databases["side"].id = std::string(64, 'e'); }));
    KJ_REQUIRE(changes(with, bound, [](auto& m) { m.workers.at("work").secrets.at("KEY").value.setAtUnixMs = 2; }));
    KJ_REQUIRE(changes(with, bound, [](auto& m) { m.workers.at("work").secrets.erase("KEY"); }));
    KJ_REQUIRE(changes(with, bound, [](auto& m) { m.databases.at("main").id = std::string(64, 'e'); }));
    KJ_REQUIRE(changes(with, bound, [](auto& m) { m.databases.at("main").status = "deleting"; }));
    KJ_REQUIRE(changes(with, bound, [](auto& m) { m.databases.erase("main"); }));
  }
  // A revision that leaves this Worker alone: a call admitted before it still reaches its class.
  auto quiet = std::make_shared<catalog::LoadedTenant>(*source.tenant());
  ++quiet->manifest.revision;
  quiet->manifest.quotas.logLinesPerSecond = 101;
  quiet->manifest.databases["side"].id = std::string(64, 'd');
  runtime.publish(quiet, {});
  KJ_REQUIRE(runtime.current("blue")->revision->view()->manifest.revision == quiet->manifest.revision);
  auto kept = activeRootOwner(runtime, source, stored.workerId, "Count", scope.namespaceId);
  KJ_REQUIRE(kept.has_value() && kept->workerId == stored.workerId && kept->className == "Count" && kept->shards == 1024);
  KJ_REQUIRE(!activeRootOwner(runtime, source, stored.workerId, "Count", otherScope.namespaceId));
  {
    // What a new event may spend is read from the record as it is now, by the rule a call is
    // bound with: down and up again, and never over the version's own subrequest limit.
    using Allowance = std::pair<uint32_t, uint32_t>;
    catalog::RuntimeConsumers records;
    auto allowance = [&] {
      auto limits = source.bound().limits;
      currentAllowance(records, source, 9, limits);
      return Allowance{limits.subrequests, limits.d1Queries};
    };
    const Allowance admitted{source.bound().limits.subrequests, source.bound().limits.d1Queries};
    KJ_REQUIRE(allowance() == admitted);  // no record of the tenant here
    auto record = std::make_shared<catalog::LoadedTenant>(*source.tenant());
    records.publish(record, {});
    KJ_REQUIRE(allowance() == admitted);  // the revision the call was admitted with
    auto publish = [&](uint32_t subrequests, uint32_t queries) {
      record = std::make_shared<catalog::LoadedTenant>(*record);
      ++record->manifest.revision;
      record->manifest.defaultLimits.subrequests = subrequests;
      record->manifest.defaultLimits.d1Queries = queries;
      records.publish(record, {});
    };
    const auto own = source.version().subrequestLimit;
    publish(1, 2);
    KJ_REQUIRE(allowance() == Allowance(own.value_or(1), 2));
    publish(5, 6);
    KJ_REQUIRE(allowance() == Allowance(own.value_or(5), 6));
    publish(0, 0);  // the tenant sets none: the node's and the product's
    KJ_REQUIRE(allowance() == Allowance(own.value_or(9), DEFAULT_D1_QUERY_LIMIT));
    auto limited = source.version();
    limited.subrequestLimit = 4;
    WorkerLimits limits;
    catalog::eventAllowance(limits, {0, 0, 1, 2}, limited, 9);
    KJ_REQUIRE(limits.subrequests == 4 && limits.d1Queries == 2);
    limited.subrequestLimit.reset();
    catalog::eventAllowance(limits, {0, 0, 1, 2}, limited, 9);
    KJ_REQUIRE(limits.subrequests == 1 && limits.d1Queries == 2);
    // A record older than the call's own is never read back.
    if (source.tenant()->manifest.revision > 0) {
      catalog::RuntimeConsumers stale;
      auto older = std::make_shared<catalog::LoadedTenant>(*source.tenant());
      --older->manifest.revision;
      older->manifest.defaultLimits.subrequests = 1;
      older->manifest.defaultLimits.d1Queries = 2;
      stale.publish(older, {});
      auto kept = source.bound().limits;
      currentAllowance(stale, source, 9, kept);
      KJ_REQUIRE(Allowance(kept.subrequests, kept.d1Queries) == admitted);
    }
  }
  auto newer = std::make_shared<catalog::LoadedTenant>(*quiet);
  ++newer->manifest.revision;
  auto objects = std::make_shared<std::vector<state::CodeObject>>(*newer->content);
  auto child = source.version();
  child.workerId.clear();
  child.definitionHash.clear();
  child.declaredClasses.clear();
  auto service = state::definition("blue", "service", child);
  auto& worker = newer->manifest.workers["service"];
  worker.versions[child.versionId] = {service.key.hash, 2};
  worker.active = ManifestPointer{child.versionId, service.key.hash, {}};
  auto parent = source.version();
  parent.versionId = "v2";
  parent.definitionHash.clear();
  parent.bindings = {{"NEXT", "blue/service", ""}};
  objects->push_back(state::definition("blue", "work", parent));
  auto& updated = newer->manifest.workers.at("work");
  updated.versions[parent.versionId] = {objects->back().key.hash, 2};
  updated.active = ManifestPointer{parent.versionId, objects->back().key.hash, {}};
  objects->push_back(std::move(service));
  newer->content = objects;
  auto& database = newer->manifest.databases["main"];
  database.id = otherScope.namespaceId;
  database.shards = 1024;
  database.status = "active";
  auto next = runtime.publish(newer, {}).front();
  auto id = durableObjectIdFromName(database.id, DATABASE_OBJECT_NAME);
  KJ_REQUIRE(activeDatabaseShards(runtime, "blue", "main", database.id, id) == 1024);
  KJ_REQUIRE(!activeDatabaseShards(runtime, "red", "main", database.id, id));
  KJ_REQUIRE(!activeDatabaseShards(runtime, "blue", "other", database.id, id));
  KJ_REQUIRE(!activeDatabaseShards(runtime, "blue", "main", scope.namespaceId, id));
  KJ_REQUIRE(!activeDatabaseShards(runtime, "blue", "main", database.id, std::string(64, 'f')));
  KJ_REQUIRE(!bindsDatabase(source, "blue", "main", database.id));
  KJ_REQUIRE(!activeRootOwner(runtime, source, stored.workerId, "Count", scope.namespaceId));
  KJ_REQUIRE(!idleActorPins(runtime, source, scope.namespaceId));
  KJ_REQUIRE(!forwardedRootPins(runtime, owner, stored.workerId, "Count"));
  owner.tenant = newer;
  KJ_REQUIRE(!forwardedRootPins(runtime, owner, stored.workerId, "Count"));
  owner.version = versionPin(*next->revision->version("work", parent.versionId));
  auto selected = forwardedRootPins(runtime, owner, stored.workerId, "Count");
  KJ_REQUIRE(selected != nullptr && selected->size() == 2);
  auto admitted = catalog::bindRuntime(next->revision, "work", {}, {}, *selected);
  KJ_REQUIRE(admitted.workers.at(stored.workerId).pin == *owner.version);
  KJ_REQUIRE(admitted.workers.at("blue/service").pin == selected->at("blue/service"));
  catalog::WorkerSource current(std::make_shared<const catalog::RuntimeClosure>(std::move(admitted)), *owner.version);
  auto nested = idleActorPins(runtime, current, scope.namespaceId);
  KJ_REQUIRE(nested != nullptr && *nested == *selected);
}

// The forwarding listener tests use the same marker, registration lookup and
// CONTROL dependencies as the node port tests. Keep them alive until LOG exits.
state::Bucket setupListenerBucket(kj::AsyncIoContext& io, const ObjectStoreConfig& config) {
  ObjectStore objects(config, io.provider->getNetwork(), io.provider->getTimer());
  auto bucket = state::newBucket(xs::FORMAT);
  state::MemberFeatures member{"a", bucket.clusterId, {}};
  Exclusive exclusion;
  exclusion.store = &objects;
  xs::SetupStore<ObjectStore> setup(objects, exclusion);
  KJ_REQUIRE(!xs::setup(setup, member).wait(io.waitScope));
  return bucket;
}

state::NamespaceRegistration listenerNamespace() { return Reader().record; }

// With `controls`, the node admits the data RPCs of every node they name, reads
// the namespace from the bucket as a node does and can hold grants.
kj::Own<void> bindListenerPort(kj::AsyncIoContext& io, DurableLogPort& port, const ObjectStoreConfig& config,
    const state::Bucket& bucket, const std::string& id, uint64_t epoch, test::ListenerControls* controls) {
  struct Fixture {
    coworkerd::MembershipView membership;
    Reader reader;
    Catalog tenants;
    std::shared_ptr<NamespaceRevocations> registry = std::make_shared<NamespaceRevocations>();
    catalog::NamespaceDispatch dispatch{reader, tenants, *registry};
    OpenScratch scratch{8u << 20, 4u << 20};
    ObjectStore objects;
    xs::SetupStore<ObjectStore> markers;
    state::MemberFeatures member;
    std::unique_ptr<VoluntaryDepartureStore> departures;
    DurableShards shards;
    AlarmSchedule alarms;

    Fixture(kj::AsyncIoContext& io, const ObjectStoreConfig& config,
        const state::Bucket& bucket, const std::string& id, uint64_t epoch, test::ListenerControls* controls)
        : objects(config, io.provider->getNetwork(), io.provider->getTimer()), markers(objects),
          member{id, bucket.clusterId, {}},
          shards({id}, config, io.provider->getNetwork(), io.provider->getTimer(), membership,
              [controls] { return controls && controls->draining; }),
          alarms({id, {}}, config, io.provider->getNetwork(), io.provider->getTimer(), membership, {}) {
      membership.conditionalPutAtomic = "true";
      membership.epoch = std::to_string(epoch);
    }
  };
  auto fixture = kj::heap<Fixture>(io, config, bucket, id, epoch, controls);
  auto marker = [self = fixture.get()]() -> kj::Promise<void> {
    KJ_REQUIRE(!(co_await xs::check(self->markers, state::Access::READ, self->member)));
  };
  if (controls) {
    auto* self = fixture.get();
    self->reader.bucket = &self->objects;
    auto lookup = [cluster = bucket.clusterId, controls](const state::NodeRegistration& key)
        -> std::optional<state::MemberFeatures> {
      if (!controls->peers.contains(key.nodeId) || key.instance != "instance-" + key.nodeId) return std::nullopt;
      return state::MemberFeatures{key.nodeId, cluster, {"fixture"}};
    };
    controls->rounds = std::make_shared<ControlRounds>([controls] { return controls->clock; });
    controls->at(controls->clock);
    controls->deleteNamespace = [self] { self->dispatch.noticeDeletion(scope.namespaceId); };
    controls->noticeTenant = [self] { self->dispatch.onTenantChange("blue"); };
    controls->unloadTenant = [self] { self->tenants.unloaded = true; };
    controls->editTenant = [self] {
      auto next = std::make_shared<catalog::LoadedTenant>(*self->tenants.loaded);
      ++next->manifest.revision;
      self->tenants.replace(std::move(next));
    };
    controls->readTerms = [self, id, epoch](std::shared_ptr<NodeControl> control) -> kj::Promise<void> {
      auto grant = co_await NodeGrant::resolve(std::move(control), scope, {id, epoch}, self->objects, [] { return true; });
      auto terms = grant->terms({});
      co_await terms.tip(scope);
    };
    std::shared_ptr<RouteInputs> routes;
    if (!controls->identity.empty()) {
      auto dir = kj::newDiskFilesystem()->getRoot().openSubdir(
          kj::newDiskFilesystem()->getCurrentPath().evalNative(controls->identity.c_str()),
          kj::WriteMode::CREATE | kj::WriteMode::MODIFY);
      dir->openFile(kj::Path({"cluster-id"}), kj::WriteMode::CREATE | kj::WriteMode::MODIFY)
          ->writeAll(kj::str(bucket.clusterId.c_str()));
      self->departures = makeDepartureStore(
          KJ_SYSCALL_FD(::open(controls->identity.c_str(), O_DIRECTORY | O_RDONLY | O_CLOEXEC)), bucket, id,
          [] { return true; });
      routes = std::make_shared<RouteInputs>(RouteInputs{2 * kj::SECONDS});
      routes->departure = std::make_shared<VoluntaryDepartureController>(id, *self->departures);
      routes->departure->recover().wait(io.waitScope);
      controls->leave = [departure = routes->departure] { return departure->beginDeparture(); };
    }
    bindFixture(self->shards, port, self->alarms, {bucket, marker, self->dispatch, self->tenants,
        {*io.lowLevelProvider, self->scratch}, lookup, routes, controls->rounds,
        [controls] { return controls->catalogRunning; }});
    return kj::mv(fixture);
  }
  auto remote = id == "a" ? state::NodeRegistration{"b", "instance-b", 9} :
      state::NodeRegistration{"a", "instance-a", 7};
  bindFixture(fixture->shards, port, fixture->alarms, {bucket, marker, fixture->dispatch, fixture->tenants,
      {*io.lowLevelProvider, fixture->scratch}, admittedPeer(bucket, remote)});
  return kj::mv(fixture);
}

void nodePortTest(std::string_view mode) {
  if (mode == "process-end") {
    auto io = kj::setupAsyncIo();
    return processExit(io);
  }
  if (mode == "data-port") activeRootTest();
  const bool remote = mode == "data-port-remote";
  const bool autonomous = mode == "data-port-recover";
  const bool startup = mode == "startup-hooks" || mode == "startup-hooks-record";
  const bool boundary = mode == "object-boundary" || startup;
  bool bucket = mode != "data-port" && !boundary;
  bool race = mode == "data-port-race";
  bool lifetime = mode == "data-port-lifetime";
  std::string scenario;
  bool dropped = mode == "data-port-dropped";
  bool loss = mode == "data-port-contest" || mode == "data-port-end";
  bool rotate = mode == "data-port-switch" || loss;
  bool retained = mode == "data-port-tail-return" || mode == "data-port-tail-release";
  bool restart = retained || mode == "data-port-resume" || mode == "data-port-return" || mode == "data-port-release";
  bool writer = mode == "data-port-writer" || mode == "data-port-process" || mode == "data-port-cold" ||
      mode == "data-port-fenced" || rotate || restart;
  bool opening = mode == "data-port-open" || writer;
  auto root = (std::filesystem::temp_directory_path() / "coworkerd-data-port-XXXXXX").string();
  if (mode == "data-port-log") {
    // The second threaded process uses this same isolated stack. Never
    // attach to or remove a directory that preceded the fixture.
    root = (std::filesystem::current_path() / "ox-stack").string();
    KJ_REQUIRE(std::filesystem::create_directory(root));
  } else {
    KJ_REQUIRE(::mkdtemp(root.data()) != nullptr);
  }
  KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(root, ignored); });
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  auto& network = io.provider->getNetwork();
  auto& timer = io.provider->getTimer();
  ObjectStoreConfig config;
  if (bucket) {
    auto line = [] {
      std::string result;
      std::getline(std::cin, result);
      KJ_REQUIRE(!result.empty());
      return result;
    };
    auto port = line();
    KJ_REQUIRE(port.find_first_not_of("0123456789") == std::string::npos);
    config.endpoint = "http://127.0.0.1:" + port;
    config.bucket = line();
    KJ_REQUIRE(config.bucket.starts_with("ox-"));
    config.accessKey = line();
    config.secretKey = line();
    if (lifetime) scenario = line();
  } else {
    config.backend = "directory";
    if (!boundary) {
      processHello(wait);
      partnerDiskTest(io, std::filesystem::path(root) / "peer");
    }
    config.directory = std::filesystem::path(root) / "objects";
    config.endpoint = "unused";
  }
  ObjectStore objects(config, network, timer);
  if (mode == "data-port-retirement") {
    // The parent has joined every process of the isolated remote takeover,
    // and will not launch the old prior owner again. Read its actual bucket.
    std::string cluster, id, reason, requester, timestamp;
    std::getline(std::cin, cluster);
    std::getline(std::cin, id);
    std::getline(std::cin, reason);
    std::getline(std::cin, requester);
    std::getline(std::cin, timestamp);
    auto marker = objects.get("cluster/bucket").wait(wait);
    KJ_REQUIRE(marker.status == 200 && state::decodeBucket(marker.bytes) == (state::Bucket{xs::FORMAT, cluster}));
    KJ_REQUIRE(id == "prior", "only the isolated prior owner may be retired");
    struct ExcludedPrior final: NodeExclusion {
      ObjectStore& store;
      uint64_t excluded;
      bool durable = false;
      explicit ExcludedPrior(ObjectStore& store, uint64_t excluded): store(store), excluded(excluded) {}
      std::optional<uint64_t> excludedSinceMs(const std::string& id) const override {
        KJ_REQUIRE(id == "prior" && excluded);
        return excluded;
      }
      kj::Promise<MembershipView> currentMembership(std::string id) override {
        KJ_REQUIRE(id == "prior");
        auto listing = co_await store.list(memberPrefix(id));
        KJ_REQUIRE(listing.dateUnixMs && listing.objects.empty(), "prior owner still has a bucket membership");
        co_return MembershipView{listing.dateUnixMs, {}, false};
      }
      void noteRetirementDurable(const std::string& id) override {
        KJ_REQUIRE(id == "prior" && !durable);
        durable = true;
      }
    } exclusion(objects, marker.dateUnixMs);
    auto store = makeRetirementStore(objects, xs::FORMAT);
    Retirement decision{id, reason, requester, std::stoull(timestamp)};
    std::cout << retirementPrompt({id, false}) << std::endl;
    refused(retireUnreachableNode(*store, exclusion, decision, {true, false}), wait);
    KJ_REQUIRE(!readRetirement(objects, id, xs::FORMAT).wait(wait) && !exclusion.durable);
    KJ_REQUIRE(retireUnreachableNode(*store, exclusion, decision, {true, true}).wait(wait) == decision);
    KJ_REQUIRE(exclusion.durable && !mayRegister(*store, id).wait(wait));
    return;
  }
  auto expected = mode == "data-port-holder" ? state::Bucket{xs::FORMAT, {}} : state::newBucket(xs::FORMAT);
  if (!bucket && !boundary) {
    sessionDemand(wait, expected);
    rootInstallFailures(timer.now());
    openLimits(wait);
    unreadPageClose(io);
    facetDispatch();
    writerQuotas();
    reportTenantBytes();
    databaseReadmission(wait);
    restoreAdmission(wait);
    idleShardListing(wait);
    probe::writerTimeouts(io, objects, expected);
  }
  Reader namespaces;
  Catalog catalog;
  auto registry = std::make_shared<NamespaceRevocations>();
  auto observation = registry->watch(scope.namespaceId);
  catalog::NamespaceDispatch dispatch(namespaces, catalog, *registry);
  if (scenario == "d1" || scenario == "late-d1") {
    namespaces.record.kind = state::NamespaceRegistration::DATABASE;
    auto loaded = std::make_shared<catalog::LoadedTenant>(*catalog.loaded);
    loaded->manifest.workers.clear();
    loaded->manifest.databases["books"] = {{scope.namespaceId, 1, "active", 1024}, {}, {}, {}};
    catalog.loaded = loaded;
  }
  if (mode == "data-port-holder") {
    std::getline(std::cin, expected.clusterId);
    std::string round;
    std::getline(std::cin, round);
    KJ_REQUIRE(expected.clusterId.size() == 32);
    if (round == "first-send" || round == "resend") {
      OpenScratch scratch(8u << 20, 4u << 20);
      coworkerd::MembershipView membership;
      membership.conditionalPutAtomic = "true";
      membership.epoch = "1";
      namespaces.bucket = &objects;
      seedPeer(io, config, expected, objects, dispatch, catalog, scratch, membership, round == "first-send");
      return;
    }
    KJ_REQUIRE(round == "seed" || round == "registration" || round == "disconnect" || round == "admission" ||
        round == "lost" || round == "retry");
    runHolder(io, objects, config, expected, namespaces, catalog, registry, dispatch, round);
    return;
  }
  state::MemberFeatures member{"owner", expected.clusterId, {}};
  if (bucket) {
    Exclusive exclusion;
    exclusion.store = &objects;
    xs::SetupStore<ObjectStore> setup(objects, exclusion);
    KJ_REQUIRE(!xs::setup(setup, member).wait(wait));
  }
  xs::SetupStore<ObjectStore> reader(objects);
  Receipts receipts{expected};
  if (bucket) {
    auto name = state::key(state::NamespaceKey{scope.namespaceId, false});
    KJ_REQUIRE(objects.createOnce(name, state::encodeRegistration(namespaces.record)).wait(wait).created);
    namespaces.bucket = &objects;
  }
  static std::atomic<double> leaseAheadMs;
  leaseAheadMs = 0;
  auto lease = std::make_shared<NodeLease>(60000, 5000, [] { return leaseClockMs() + leaseAheadMs.load(); });
  coworkerd::MembershipView membership;
  membership.conditionalPutAtomic = "true";
  auto registerNode = [&](uint64_t epoch) {
    membership.epoch = std::to_string(epoch);
    lease->begin(epoch);
    KJ_REQUIRE(lease->settled(lease->sent(epoch, false, 0, 0), true));
  };
  registerNode(1);
  bool maintaining = false;
  const bool idleSelection = scenario == "selection-idle-1";
  kj::TimerImpl selectionClock(timer.now());
  DurableShards shards({"owner"}, config, network, idleSelection ? selectionClock : timer,
      membership, [&] { return maintaining; });
  AlarmSchedule alarms({"owner", {}}, config, network, timer, membership, {});
  auto thread = std::this_thread::get_id();
  unsigned reads = 0;
  bool fail = true;
  auto marker = [&]() -> kj::Promise<void> {
    KJ_REQUIRE(thread == std::this_thread::get_id());
    ++reads;
    KJ_REQUIRE(!fail, "fixture marker failure");
    if (namespaces.probe.beforeMarker) co_await namespaces.probe.beforeMarker();
    if (bucket) { KJ_REQUIRE(!(co_await xs::check(reader, state::Access::READ, member))); }
  };
  OpenScratch scratch(8u << 20, 4u << 20);
  NodeRecovery recovery{*io.lowLevelProvider, scratch};
  DataHooks hooks{expected, marker, dispatch, catalog, recovery};
  double roundsClock = 0;
  hooks.rounds = freshRounds([&] { return roundsClock; });
  // What the membership and the catalog do on a node when somebody finds the rounds old.
  unsigned renewals = 0;
  double renewalTakesMs = 0;
  bool noticesReadable = true;
  bool retired = bucket;  // the object directory cannot prove that a record is absent
  auto& rounds = *hooks.rounds;
  rounds.renewCatalog = [&]() -> kj::Promise<void> {
    ++renewals;
    auto polled = rounds.begin(ControlRounds::CHANGES);
    roundsClock += renewalTakesMs;
    co_await marker();
    if (!noticesReadable) rounds.missedChange();
    KJ_REQUIRE(noticesReadable, "unreadable change notice");
    rounds.applied(polled);
  };
  rounds.renewMembers = [&]() -> kj::Promise<void> {
    co_await marker();  // the store answers
    if (rounds.readOwnRetirement && retired) co_await rounds.readOwnRetirement();
    for (auto kind: {ControlRounds::MEMBERS, ControlRounds::RETIREMENT}) rounds.applied(rounds.begin(kind));
  };
  struct Live {
    DataHooks& hooks;
    kj::Promise<void> checkMarker() { return hooks.checkMarker(); }
    bool running() const { return true; }
    std::shared_ptr<ControlRounds> controlRounds() const { return hooks.rounds; }
    catalog::NamespaceDispatch& dispatch() { return hooks.dispatch; }
    catalog::TenantAccess& tenants() { return hooks.tenants; }
    std::optional<state::MemberFeatures> admittedNode(const state::NodeRegistration& member) {
      return hooks.lookup ? hooks.lookup(member) : std::nullopt;
    }
  } live{hooks};
  if (startup) {
    fail = false;
    struct Fault { const char* member; test::PublicationFault omit; bool recordOnly = false; };
    // The last port starts on the same empty directory with the intact
    // live assembly. No shard, database, child or snapshot is requested.
    for (auto [name, omit, recordOnly]: std::initializer_list<Fault>{
        {"prepareSnapshot", [](PublicationHooks& h) { h.prepareSnapshot = {}; }},
        {"verifyHistory", [](PublicationHooks& h) { h.verifyHistory = {}; }},
        {"warnSmallLogs", [](PublicationHooks& h) { h.warnSmallLogs = {}; }},
        {"snapshotSlotDenied", [](PublicationHooks& h) { h.snapshotSlotDenied = {}; }},
        {"compactionAllowed", [](PublicationHooks& h) { h.compactionAllowed = {}; }},
        {"abandoned", [](PublicationHooks& h) { h.abandoned = {}; }, true},
        {"cleanup.expire", [](PublicationHooks& h) { h.cleanup.expire = {}; }, true},
        {"latest", [](PublicationHooks& h) { h.latest = {}; }},
        {"hint", [](PublicationHooks& h) { h.hint = {}; }},
        {"removal", [](PublicationHooks& h) { h.removal = {}; }},
        {"reconcile", [](PublicationHooks& h) { h.reconcile = {}; }},
        {nullptr, nullptr}}) {
      if (recordOnly && mode != "startup-hooks-record") continue;
      DurableShards routes({"owner"}, config, network, timer, membership, [] { return false; });
      AlarmSchedule schedule({"owner", {}}, config, network, timer, membership, {});
      PeerAuth auth({}, "owner", timer);
      DurableLogPort port({"owner", "one", root, {}}, config, timer, membership, lease, {&auth});
      auto channel = bindWriterChannels(routes, port, schedule, expected, live, recovery, {2 * kj::SECONDS});
      if (omit) {
        setPublicationFault(port, omit);
        auto error = kj::runCatchingExceptions([&] { port.start(1).wait(wait); });
        KJ_REQUIRE(KJ_ASSERT_NONNULL(error).getDescription().contains(kj::str("missing PublicationHooks.", name)),
            "wrong startup failure", name);
        KJ_REQUIRE(!std::filesystem::exists(std::filesystem::path(root) / "partner-records"));
      } else {
        port.start(1).wait(wait);
        KJ_REQUIRE(std::filesystem::is_directory(std::filesystem::path(root) / "partner-records"));
        KJ_REQUIRE(port.stop(0).wait(wait));
      }
    }
    return;
  }
  RouteProbe routeProbe;
  auto& beforeFacetDrain = test::beforeFacetDrain;
  KJ_DEFER(test::observeListing = {}; beforeFacetDrain = {};);
  std::unique_ptr<VoluntaryDepartureStore> maintenanceDisk;
  if (mode == "data-port-log" || dropped || lifetime) {
    membership.instance = "one";
    membership.grantedTtlSeconds = 60;
    membership.livenessGraceMs = 1000;
    routeProbe.afterDispatch = &namespaces.probe;
    auto inputs = std::make_shared<RouteInputs>(RouteInputs{2 * kj::SECONDS});
    test::observeListing = [&](const ObjectListing& listing) { return routeProbe.observe(listing); };
    if (dropped || scenario == "drain" || scenario.starts_with("stop-")) {
      struct Directory final: state::NodeDirectory {
        state::NodeRegistration entry{"owner", "one", 1};
        std::optional<std::string> boundNodeId() const override { return entry.nodeId; }
        bool recorded(const state::NodeRegistration& value) const override { return value == entry; }
        kj::Promise<std::optional<state::NodeRegistration>> newest(std::string) override { return std::optional{entry}; }
        kj::Promise<bool> retired(std::string) override { return false; }
        kj::Promise<bool> bindAndFlush(state::NodeRegistration) override { KJ_UNREACHABLE; }
        bool activateIfCurrent(const state::NodeRegistration&) override { KJ_UNREACHABLE; }
      };
      auto fs = kj::newDiskFilesystem();
      auto identity = fs->getCurrentPath().evalNative(root.c_str()).eval("identity");
      auto dir = fs->getRoot().openSubdir(identity, kj::WriteMode::CREATE);
      dir->openFile(kj::Path({"cluster-id"}), kj::WriteMode::CREATE)->writeAll(kj::str(expected.clusterId.c_str()));
      auto path = std::filesystem::path(root) / "identity";
      maintenanceDisk = makeDepartureStore(KJ_SYSCALL_FD(::open(path.c_str(), O_DIRECTORY | O_RDONLY | O_CLOEXEC)),
          expected, self.nodeId, [] { return true; });
      inputs->directory = std::make_shared<Directory>();
      inputs->departure = std::make_shared<VoluntaryDepartureController>(self.nodeId, *maintenanceDisk);
      inputs->departure->recover().wait(wait);
    }
    hooks.routes = inputs;
  }
  auto lookup = admittedPeer(expected, {holder.nodeId, "two", holder.nodeEpoch});
  if (!bucket || remote || dropped) {
    hooks.lookup = [&](const state::NodeRegistration& key) { return lookup(key); };
  }
  {
    DurableLogPort blocked({"owner", "one", root, {}}, config, timer, membership, lease);
    bindFixture(shards, blocked, alarms, hooks);
    refused(blocked.start(1), wait);
    KJ_REQUIRE(reads == 1 && !std::filesystem::exists(std::filesystem::path(root) / "do/log"));
  }
  fail = false;
  if (autonomous || mode == "data-port-finish") takeoverJournal(wait, root, objects, expected.format, true);
  if (autonomous) {
    // One trimmed namespace never answers while another must retry a
    // transient registration failure before publishing both roots.
    auto delayed = kj::newPromiseAndFulfiller<void>();
    struct RetryNames final: state::NamespaceReader {
      Reader& source;
      kj::Promise<void>& pause;
      unsigned waiting = 0, live = 0, checked = 0;
      RetryNames(Reader& source, kj::Promise<void>& pause): source(source), pause(pause) {}
      kj::Promise<std::optional<state::NamespaceRegistration>> registration(std::string id) override {
        if (id != scope.namespaceId) {
          KJ_REQUIRE(id == std::string(64, '1') && ++waiting == 1, "duplicate slow registration");
          co_await kj::mv(pause);
          co_return std::nullopt;
        }
        KJ_REQUIRE(++live > 1, "transient registration failure");
        co_return co_await source.registration(std::move(id));
      }
      kj::Promise<bool> deleted(std::string id) override {
        auto result = co_await source.deleted(std::move(id));
        ++checked;
        co_return result;
      }
    } retry(namespaces, delayed.promise);
    auto idleRegistry = std::make_shared<NamespaceRevocations>();
    catalog::NamespaceDispatch observed(retry, catalog, *idleRegistry);
    {
      auto fs = kj::newDiskFilesystem();
      auto path = fs->getCurrentPath().evalNative(root.c_str()).eval("partner-records");
      auto dir = fs->getRoot().openSubdir(path, kj::WriteMode::MODIFY);
      Database other{{std::string(64, '1'), "0000000000000003" + std::string(48, 'b')}, 0};
      PartnerFiles(*dir).trim({other, 3, 1, 1}, true, 1);
    }
    {
      DurableShards unattended({"owner"}, config, network, timer, membership, [] { return false; });
      DurableLog::Settings settings{"owner", "one", root, {}};
      settings.config.segmentIntervalMs = 100;
      DurableLogPort idle(settings, config, timer, membership, lease);
      bindFixture(unattended, idle, alarms, {expected, [&]() -> kj::Promise<void> {
        KJ_REQUIRE(!(co_await xs::check(reader, state::Access::READ, member)));
      }, observed, catalog, recovery, {}});
      idle.start(1).wait(wait);
      timer.timeoutAfter(10 * kj::SECONDS, awaitIdleLogs(objects, timer, expected.format)).wait(wait);
      KJ_REQUIRE(retry.live >= 2 && retry.checked && retry.waiting == 1 && delayed.fulfiller->isWaiting(),
          "independent logs did not precede registration release");
      delayed.fulfiller->fulfill();
      auto trimmed = [&]() -> kj::Promise<void> {
        while (!idleJournal(idle, 2)) co_await timer.afterDelay(20 * kj::MILLISECONDS);
      };
      timer.timeoutAfter(5 * kj::SECONDS, trimmed()).wait(wait);
      KJ_REQUIRE(!catalog.pins && idle.stop(0).wait(wait));
    }
    checkIdleLogs(root);
  }
  TermRecord previous{scope, 7, self, "one", std::string(32, 'e'), {}, 0};
  TermRecord emptyTerm{scope, 1, self, "one", std::string(32, 'a'), {}, 0};
  Database published{{scope.namespaceId, "0000000000000003" + std::string(48, 'b')}, 0};
  Database removedFacet{published.object, 9};
  std::optional<Handover> proof;
  std::filesystem::path covered;
  if (!bucket && !boundary) {
    leavingPartner(io, std::filesystem::path(root) / "leaving", config, expected, membership, lease, alarms, recovery);
    idleDiscard(io, std::filesystem::path(root) / "unattended", config, expected, membership, lease, alarms, recovery);
    // A crash after a durable partner trim can leave the old record.
    // The port must reconcile it on its worker before the first grant.
    auto fs = kj::newDiskFilesystem();
    auto parent = fs->getRoot().openSubdir(fs->getCurrentPath().evalNative(root.c_str()), kj::WriteMode::MODIFY);
    auto child = parent->openSubdir(kj::Path({"partner-records"}), kj::WriteMode::CREATE);
    PartnerFiles files(*child);
    auto disk = std::filesystem::path(root) / "partner-records";
    Database db{{scope.namespaceId, "0000000000000003" + std::string(48, 'e')}, 0};
    Term term{7};
    files.append({db, scope.number, term, 1, 0, uint64_t{1} << 63, {123, 4096, std::string(4120, 'x')}}, true, 0);
    for (auto& item: std::filesystem::directory_iterator(disk)) {
      if (item.path().extension() == ".record") covered = item.path();
    }
    KJ_REQUIRE(!covered.empty());
    auto saved = std::filesystem::path(root) / "interrupted";
    std::filesystem::copy_file(covered, saved);
    files.trim({db, scope.number, term, 1}, true, 1);
    std::filesystem::rename(saved, covered);

    // Neither stream owes bytes on startup. Both must be accounted for
    // before a returning sole holder can claim its old term is covered.
    auto owners = parent->openSubdir(kj::Path({"owner-records"}), kj::WriteMode::CREATE);
    RecoveryJournal live(*owners, published, term);
    live.registered(namespaces.record);
    live.published({published, {File::SMALL_LOG, 1, 1, term}});
    RecoveryJournal deleted(*owners, removedFacet, term);
    deleted.registered(namespaces.record);
    deleted.endsAt(2);
    deleted.settle(2, DeletionBasis::FACET);
    auto ticket = std::make_shared<const Member>(self);
    runIndex(root, {self, ticket, namespaces.record, emptyTerm, {}, expected.format, OwnerIndexJob::PROPOSE});
  }
  if (remote) {
    KJ_REQUIRE(std::filesystem::create_directory(holderRoot));
    takeoverJournal(wait, holderRoot, objects, expected.format, true, true);
    std::cout << expected.clusterId << std::endl;
  }
  PeerAuth auth(remote ? PeerAuthConfig{"peer.json", 30000} : PeerAuthConfig{}, "owner", timer);
  DurableLog::Settings settings{"owner", "one", root, {}};
  const bool reload = lifetime && scenario.starts_with("reload-");
  const bool slowFacet = lifetime && (scenario.starts_with("slow-facet") || scenario == "facet-eof");
  std::vector<DurableLog::ObjectIdentity> resets;
  bool lostClose = scenario == "slow-facet-reload-eof";
  if (scenario == "stop-waiting") settings.config.confirmTimeoutMs = 1500;
  if (reload || (slowFacet && scenario != "facet-eof")) settings.config.confirmTimeoutMs = lostClose ? 15000 : 1500;
  auto instance = kj::heap<DurableLogPort>(std::move(settings),
      config, timer, membership, lease, DurableLogPort::PeerSessions{&auth});
  auto& port = *instance;
  std::optional<ProcessPool::DurableChannel> channel;
  if (mode == "data-port-log" || dropped || lifetime) {
    channel = bindWriterChannels(shards, port, alarms, expected, live, recovery, *hooks.routes);
  } else {
    bindFixture(shards, port, alarms, hooks);
  }
  KJ_REQUIRE(kj::runCatchingExceptions([&] { bindFixture(shards, port, alarms, hooks); }) != kj::none);
  auto next = kj::newPromiseAndFulfiller<void>();
  auto retiringSocket = kj::newPromiseAndFulfiller<DurableLog::ObjectIdentity>();
  port.listen({.epochWritten = [&](uint64_t n) { if (n == 2) next.fulfiller->fulfill(); },
      .retireSockets = [&](const auto& root, const auto& process, uint64_t generation) {
        KJ_REQUIRE(dropped && process == "retiring" && generation == 14 && retiringSocket.fulfiller->isWaiting());
        retiringSocket.fulfiller->fulfill(kj::cp(root));
      },
      .resetHome = [&](const auto& root) { resets.push_back(root); }});
  refused(shards.dataGrant(scope), wait);
  if (scenario == "retained-facet" || scenario == "pruned-facet" || scenario == "merged-facet") {
    const bool merged = scenario == "merged-facet", pruned = merged || scenario == "pruned-facet";
    // The root must charge this sibling before its first SELECT. The
    // partner published commit 1, but the old owner's receipt is missing.
    EmptyWriter writer{io, port, *channel};
    auto& shard = writer.shard;
    Database facet{{writer.root.namespaceId, writer.root.objectId}, 1};
    FacetRegistry<ObjectStore> registry(objects, facet.object, expected, [] { return true; });
    KJ_REQUIRE(registry.resolve({0, "room"}, FacetAccess::CREATE).wait(wait) == facet);
    auto fs = kj::newDiskFilesystem();
    auto owners = fs->getRoot().openSubdir(fs->getCurrentPath().evalNative(root.c_str()).eval("owner-records"),
        kj::WriteMode::CREATE);
    RecoveryJournal(*owners, facet, 1).registered(namespaces.record);
    OwnerFiles records(*owners, facet, 1, shard.number);
    std::string page(4096, 'p'), frame(24, 0), log;
    frame[3] = frame[7] = 1;
    auto sum = ltx::replacePage(0, 0, ltx::pageChecksum(1, page));
    records.append({facet, shard.number, 1, 1, 0, sum, {1000, 4096, frame + page}});
    auto format = ltx::codec().outputFormat();
    ltx::codec().write({format.version, format.flags, 4096, 1, 1, 1, 0, 1000}, sum,
        [&](const ltx::Page& emit) { emit(1, page); }, [&](std::string_view chunk) { log += chunk; });
    auto archive = std::filesystem::path(root) / OwnerFiles::SUPERSEDED;
    if (pruned) {
      // Another owner removed the original. Its snapshot took the old cut as well.
      // Without a snapshot only its merge holds the record now, and more.
      // A bad archive at startup must warn once and allow registration.
      if (merged) {
        auto marker = state::formatOnlyBody(expected.format);
        objects.put(key(FileKey{facet, {File::CUT, 1, 1, 1}}), marker).wait(wait);
        objects.put(key(FileKey{facet, {File::CUT, 2, 2, 2, 1}}), marker).wait(wait);
        log.clear();
        std::string after(4096, 'q');
        ltx::codec().write({format.version, format.flags, 4096, 1, 1, 2, 0, 1000},
            ltx::replacePage(0, 0, ltx::pageChecksum(1, after)),
            [&](const ltx::Page& emit) { emit(1, after); }, [&](std::string_view chunk) { log += chunk; });
      }
      objects.put(key(FileKey{facet, {merged ? File::MERGED_LOG : File::SNAPSHOT, 1, merged ? 2u : 1u, 2}}), log)
          .wait(wait);
      fs->getRoot().openFile(fs->getCurrentPath().evalNative(archive.c_str()), kj::WriteMode::CREATE);
    } else {
      objects.put(key(FileKey{facet, {File::CUT, 1, 1, 1}}), state::formatOnlyBody(expected.format)).wait(wait);
      objects.put(key(FileKey{facet, {File::SMALL_LOG, 1, 1, 1}}), log).wait(wait);
    }
    uint64_t previous = pruned ? 2 : 1;
    for (uint64_t n = 1; n <= previous; ++n) {
      TermRecord old{shard, n, {"prior", n}, "old", std::string(32, 'a'), {}, 0};
      objects.put(key(TermKey{shard, n, TermKey::TERM}), encodeTerm(old, expected.format)).wait(wait);
      objects.put(key(TermKey{shard, n, TermKey::END}),
          encodeEnd({shard, n, old.owner, EndMark::RELEASED}, expected.format)).wait(wait);
    }
    port.start(1).wait(wait);
    if (pruned) {
      KJ_REQUIRE(std::filesystem::remove(archive));
    }
    registerOwner(wait, objects, expected.format);
    auto route = shards.route(shard.namespaceId, shard.number).wait(wait);
    KJ_REQUIRE(route.kind == ShardRoute::Kind::LOCAL && route.epoch == previous + 1, route.reason.c_str());
    writer.root.shardEpoch = route.epoch;
    writer.launch(7);
    KJ_REQUIRE(records.read(1).has_value() && !records.evidence().published);
    auto request = writer.reserve(1, 7);
    request.hold.neverSent();
    auto saved = records.evidence();
    // A covered record goes after the round that took its position to the disk.
    for (int i = 0; i < 1000 && records.read(1); ++i) ::usleep(5000);
    KJ_REQUIRE(!records.read(1));
    if (pruned) {
      KJ_REQUIRE(!saved.published && saved.settled == 1 && saved.deletion == DeletionBasis::SUPERSEDED);
      auto day = std::filesystem::directory_iterator(archive)->path();
      KJ_REQUIRE(std::filesystem::is_regular_file(day / (ownerStem(facet, 1) + "-1.commit")));
    } else {
      KJ_REQUIRE(saved.published == 1 && !saved.settled && !std::filesystem::exists(archive));
    }
    writer.peer = nullptr;
    channel->ended("empty-7").wait(wait);
    shards.dropAll("finished retained sibling");
    KJ_REQUIRE(port.stop(0).wait(wait));
    return;
  }
  port.start(1).wait(wait);
  if (boundary) {
    processRegistration(port, io);
    return;
  }
  if (lifetime) {
    registerOwner(wait, objects, expected.format);
    auto waitForRead = [&] {
      auto gate = io.lowLevelProvider->wrapInputFd(KJ_SYSCALL_FD(dup(STDIN_FILENO)));
      char signal;
      timer.timeoutAfter(5 * kj::SECONDS, gate->read(kj::arrayPtr(&signal, 1).asBytes())).wait(wait);
    };
    if (scenario == "unused-shards") {
      auto discover = [&] { return timer.timeoutAfter(3 * kj::SECONDS, discoverOnce(alarms)).wait(wait); };
      auto put = [&](const std::string& name, std::string bytes) {
        KJ_REQUIRE(objects.createOnce(name, bytes).wait(wait).created);
      };
      auto term = [&](uint32_t shard, uint64_t number, std::vector<std::string> partners = {},
          Member owner = {}, bool locator = true) {
        const uint32_t confirmations = partners.empty() ? 0 : 1;
        TermRecord record{{scope.namespaceId, shard}, number, owner.nodeId.empty() ? routeProbe.peer : owner, "other",
            std::string(32, char(0x61 + number)), std::move(partners), confirmations};
        put(key(TermKey{record.shard, number, TermKey::TERM}), encodeTerm(record, expected.format));
        if (locator) put(key(termLocator(record)), "");
        return record;
      };
      auto end = [&](const TermRecord& record, EndMark::Kind kind) {
        put(key(TermKey{record.shard, record.number, TermKey::END}),
            encodeEnd({record.shard, record.number, record.owner, kind}, expected.format));
      };
      auto clue = [&](const TermRecord& record) { return objects.exists(key(termLocator(record))).wait(wait); };
      // Old locators go beside the work.
      auto gone = [&](const TermRecord& record) {
        for (int i = 0; i < 200 && clue(record); ++i) timer.afterDelay(5 * kj::MILLISECONDS).wait(wait);
        return !clue(record);
      };
      auto held = [&](uint32_t shard) { return shards.heldShardEpoch(scope.namespaceId, shard); };
      // Released, without an alarm: nobody takes it, and its clues go, also those of its earlier terms.
      std::vector<TermRecord> unused;
      for (uint32_t shard: {5, 6}) {
        for (uint64_t number: {1, 2, 3}) {
          unused.push_back(term(shard, number));
          end(unused.back(), number == 3 ? EndMark::RELEASED : EndMark::CONTINUED);
        }
      }
      // The latest term belongs to a node that is alive. With its own locator there the older ones go.
      // Without it they may be the only way to the shard.
      const Member alive{"alive", 3};
      membership.members[alive.nodeId] = {alive.nodeId, "127.0.0.1:4570", "3", 1, "active", 0, 0, 1,
          "other", 0, INTER_NODE_GENERATION};
      port.setMembers(membership);
      std::vector<TermRecord> older;
      for (uint32_t shard: {9, 10}) {
        for (uint64_t number: {1, 2}) {
          older.push_back(term(shard, number));
          end(older.back(), EndMark::CONTINUED);
        }
      }
      auto confirmed = term(9, 3, {}, alive), starting = term(10, 3, {}, alive, false);
      // Released with an alarm, and lost without a mark: both still get an owner by themselves.
      auto alarm = term(7, 1), before = term(8, 1);
      end(before, EndMark::CONTINUED);
      auto lost = term(8, 2, {self.nodeId});
      put(alarmsPrefix(alarm.shard) + std::string(64, '7') + "/00000001-0000000000000001-0000000000000009", "");
      end(alarm, EndMark::RELEASED);
      KJ_REQUIRE(discover(), "a pass that gave two shards an owner was the last one");
      KJ_REQUIRE(!held(5) && !held(6) && held(7) == 2 && held(8) == 3 && shards.heldCount() == 2,
          shards.heldCount(), held(5), held(6), held(7), held(8));
      for (auto& record: unused) KJ_REQUIRE(gone(record), "a clue of an unused shard stayed", record.number);
      KJ_REQUIRE(gone(older[0]) && gone(older[1]) && clue(confirmed) && clue(older[2]) && clue(older[3]) &&
          !clue(starting), "wrong clues for a shard of another node");
      // This node owns two of them now. Only the locators of its own terms are left.
      KJ_REQUIRE(!discover(), "searched on although every shard has its owner");
      KJ_REQUIRE(gone(alarm) && gone(before) && gone(lost));
      for (uint32_t shard: {7, 8}) {
        auto reader = shards.dataGrant({scope.namespaceId, shard}).wait(wait);
        auto tip = reader->terms({}).tip({scope.namespaceId, shard}).wait(wait);
        KJ_REQUIRE(tip.term.has_value() && tip.term->owner == self && clue(*tip.term), shard);
      }
      // Its terms stay, and the next request finds it.
      auto route = shards.route(scope.namespaceId, 5).wait(wait);
      KJ_REQUIRE(route.kind == ShardRoute::Kind::LOCAL && route.epoch == 4, route.code.c_str(), route.reason.c_str());
      KJ_REQUIRE(!held(6));
      shards.closeLocalRoutes();
      KJ_REQUIRE(port.stop(0).wait(wait));
      return;
    }
    if (scenario.starts_with("selection-")) {
      unsigned number = scenario.ends_with("-2") ? 2 : 1;
      bool progress = scenario == "selection-progress-2";
      bool continued = scenario == "selection-continued-2" || progress;
      bool renewed = scenario == "selection-registration-1";
      Member owner = self;
      auto discover = [&] { return timer.timeoutAfter(3 * kj::SECONDS, discoverOnce(alarms)).wait(wait); };
      if (idleSelection || continued) {
        discover();
        KJ_REQUIRE(!discoveryRequested(alarms) && !shards.heldCount());
      }
      if (number == 2 && !continued) {
        TermRecord prior{scope, 1, routeProbe.peer, "other", std::string(32, 'a'), {self.nodeId}, 1};
        KJ_REQUIRE(objects.createOnce(key(TermKey{scope, 1, TermKey::TERM}),
            encodeTerm(prior, expected.format)).wait(wait).created);
      }
      auto accept = [&](uint64_t term) { return shards.accept(scope.namespaceId, scope.number, term); };
      auto local = [&] { return shards.route(scope.namespaceId, scope.number); };
      bool shared = scenario.starts_with("selection-shared-");
      auto name = key(TermKey{scope, number, TermKey::TERM});
      Hold hold, closing;
      KJ_DEFER({
        shards.closeLocalRoutes();
        namespaces.probe.beforeRegistration = {};
        routeProbe.pause = nullptr;
      });
      if (continued) {
        TermRecord prior{scope, 1, self, membership.instance, std::string(32, 'c'), {"peer"}, 1};
        auto record = key(TermKey{scope, 1, TermKey::TERM});
        KJ_REQUIRE(objects.createOnce(record, encodeTerm(prior, expected.format)).wait(wait).created);
        auto stale = accept(1);
        KJ_REQUIRE(stale.poll(wait) && kj::mv(stale).wait(wait).status == 409 &&
            discoveryRequested(alarms) && !shards.heldCount());
        if (progress) {
          Shard other{scope.namespaceId, scope.number + 1};
          TermRecord lost{other, 1, routeProbe.peer, "other", std::string(32, 'a'), {self.nodeId}, 1};
          KJ_REQUIRE(objects.createOnce(key(TermKey{other, 1, TermKey::TERM}),
              encodeTerm(lost, expected.format)).wait(wait).created);
          objects.put(key(termLocator(lost)), "").wait(wait);
          // One discovery worker. The locator takes priority and the
          // queued selection can stay suspended across a second pass.
          shards.onShardTaken([&](const std::string&, uint32_t shard, uint64_t, uint64_t, uint64_t) {
            if (shard == other.number) routeProbe.pause = &hold;
          });
          KJ_DEFER(shards.onShardTaken({}));
          Shard unused{scope.namespaceId, scope.number + 2};
          auto absent = [&] { return shards.accept(unused.namespaceId, unused.number, 1).wait(wait); };
          KJ_REQUIRE(absent().status == 409);
          KJ_REQUIRE(discover(), "a pass that took a shard over was the last one");
          timer.timeoutAfter(2 * kj::SECONDS, kj::mv(hold.entered.promise)).wait(wait);
          KJ_REQUIRE(shards.heldCount() == 1 && shards.heldShardEpoch(other.namespaceId, other.number) == 2);
          auto reader = shards.dataGrant(other).wait(wait);
          auto store = reader->terms({});
          auto tip = store.tip(other).wait(wait);
          KJ_REQUIRE(!tip.damaged && !tip.end && tip.term && tip.term->number == 2 && tip.term->owner == self &&
              objects.exists(key(termLocator(*tip.term))).wait(wait));
          KJ_REQUIRE(objects.get(key(TermKey{other, 1, TermKey::END})).wait(wait).bytes ==
              encodeEnd({other, 1, self, EndMark::TAKEN}, expected.format));
          // An empty key left the queue, so a later notice can wake a new pass.
          KJ_REQUIRE(!discoveryRequested(alarms) && absent().status == 409 && discoveryRequested(alarms));
          discover();
          KJ_REQUIRE(hold.gate.fulfiller->isWaiting() && shards.heldCount() == 1 &&
              !objects.exists(key(TermKey{unused, 1, TermKey::TERM})).wait(wait));
          hold.gate.fulfiller->fulfill();
        } else {
          // A transient lookup leaves the key for the next regular pass.
          namespaces.probe.fault = FinishProbe::UNKNOWN;
          KJ_REQUIRE(discover(), "a pass that failed was the last one");
          KJ_REQUIRE(!shards.heldCount() && !discoveryRequested(alarms));
          KJ_REQUIRE(accept(1).wait(wait).status == 409 && !discoveryRequested(alarms));
          discover();
        }
        KJ_REQUIRE(!discoveryRequested(alarms) &&
            objects.get(record).wait(wait).bytes == encodeTerm(prior, expected.format));
      } else if (renewed) {
        // Keep a partner in the placement but only this node eligible to serve.
        auto peer = routeProbe.peer;
        auto noAddress = memberRecordJson({peer.nodeId, "", "active", "other",
            peer.nodeEpoch, 1, 1, 1, 0, INTER_NODE_GENERATION});
        for (auto path: {memberRegistrationKey(peer.nodeId, peer.nodeEpoch),
            memberHeartbeatKey(peer.nodeId, peer.nodeEpoch)})
          KJ_REQUIRE(objects.createOnce(path, noAddress).wait(wait).created);
        auto old = local();
        waitForRead();
        KJ_REQUIRE(!old.poll(wait) && !shards.heldCount());
        membership.selfExpired = true;
        shards.dropAll("registration ended");
        registerNode(2);
        membership.selfExpired = false;
        owner.nodeEpoch = 2;
        auto info = memberRecordJson({"owner", "127.0.0.1:1234", "active", "one", 2, 1, 1, 1, 0, INTER_NODE_GENERATION});
        KJ_REQUIRE(objects.createOnce(memberRegistrationKey("owner", 2), info).wait(wait).created);
        KJ_REQUIRE(objects.createOnce(memberHeartbeatKey("owner", 2), info).wait(wait).created);
        port.setNodeEpoch(2);
        timer.timeoutAfter(5 * kj::SECONDS, kj::mv(next.promise)).wait(wait);
        Hold fresh;
        routeProbe.pause = &fresh;
        auto replacement = local();
        timer.timeoutAfter(2 * kj::SECONDS, kj::mv(fresh.entered.promise)).wait(wait);
        KJ_REQUIRE(!old.poll(wait));
        std::cout << "selection-active" << std::endl;
        KJ_REQUIRE(kj::mv(old).wait(wait).kind == ShardRoute::Kind::REFUSE &&
            !objects.exists(name).wait(wait) && !shards.heldCount() && !discoveryRequested(alarms));
        auto joined = local();
        KJ_REQUIRE(!joined.poll(wait) && shards.json().find("\"waits\":1,") != std::string::npos);
        fresh.gate.fulfiller->fulfill();
        KJ_REQUIRE(kj::mv(replacement).wait(wait).nodeEpoch == 2 && kj::mv(joined).wait(wait).nodeEpoch == 2);
        // Once it is leaving, nobody waits for its answers in a new term.
        auto partners = [&](uint32_t shard) {
          auto opened = decodeTerm(objects.get(key(TermKey{{scope.namespaceId, shard}, 1, TermKey::TERM}))
              .wait(wait).bytes, expected.format);
          KJ_REQUIRE(opened.has_value() && opened->confirmations == opened->partners.size());
          return opened->partners;
        };
        KJ_REQUIRE(objects.createOnce(memberDrainKey(peer.nodeId, peer.nodeEpoch), noAddress).wait(wait).created);
        KJ_REQUIRE(shards.route(scope.namespaceId, scope.number + 1).wait(wait).kind == ShardRoute::Kind::LOCAL);
        KJ_REQUIRE(partners(scope.number) == std::vector<std::string>{peer.nodeId} &&
            partners(scope.number + 1).empty(), "a leaving member is the only partner");
      } else if (scenario.starts_with("selection-doubt-")) {
        // The lease ran out and a heartbeat still decides. The node may not open a term, nor end another node's.
        leaseAheadMs = 60000;
        KJ_REQUIRE(lease->judge(1).verdict == LeaseTracker::Verdict::WAIT && lease->mine(1));
        auto refused = local().wait(wait);
        KJ_REQUIRE(refused.kind == ShardRoute::Kind::REFUSE && refused.status == 503 && !shards.heldCount(),
            refused.code.c_str(), refused.reason.c_str());
        KJ_REQUIRE(!objects.exists(key(TermKey{scope, number, TermKey::TERM})).wait(wait) &&
            !objects.exists(key(TermKey{scope, 1, TermKey::END})).wait(wait));
        KJ_REQUIRE(lease->judge(1).verdict == LeaseTracker::Verdict::WAIT, "the case took too long");
        KJ_REQUIRE(lease->settled(lease->sent(1, true, 0, 60000), true));
        auto route = local().wait(wait);
        KJ_REQUIRE(route.kind == ShardRoute::Kind::LOCAL && route.epoch == number, route.code.c_str(), route.reason.c_str());
      } else if (idleSelection || shared || scenario.starts_with("selection-initial-") || scenario.starts_with("selection-final-")) {
        if (scenario.starts_with("selection-initial-")) {
          routeProbe.pause = &hold;
        } else {
          // The namespace is read after the create in any case.
          namespaces.probe.beforeRegistration = [&]() -> kj::Promise<void> {
            if (hold.entered.fulfiller->isWaiting() && (co_await objects.exists(name))) {
              hold.entered.fulfiller->fulfill();
              co_await kj::mv(hold.gate.promise);
              KJ_REQUIRE(!shared && !idleSelection, "fixture marker unavailable");
            }
          };
        }
        std::optional<kj::Promise<ShardRoute>> waiter(local());
        timer.timeoutAfter(2 * kj::SECONDS, kj::mv(hold.entered.promise)).wait(wait);
        KJ_REQUIRE(!shards.heldShardEpoch(scope.namespaceId, scope.number));
        if (idleSelection) {
          // The warning observes the selection once and never ends it.
          selectionClock.advanceTo(selectionClock.now() + 60 * kj::SECONDS);
          KJ_REQUIRE(!waiter->poll(wait));
          selectionClock.advanceTo(selectionClock.now() + 60 * kj::SECONDS);
          KJ_REQUIRE(!waiter->poll(wait));
        } else {
          auto stale = accept(number + 1);
          KJ_REQUIRE(stale.poll(wait) && kj::mv(stale).wait(wait).status == 409);
        }
        if (!shared) waiter.reset();
        hold.gate.fulfiller->fulfill();
        if (idleSelection) {
          auto until = timer.now() + 2 * kj::SECONDS;
          while (!discoveryRequested(alarms) && timer.now() < until)
            timer.afterDelay(5 * kj::MILLISECONDS).wait(wait);
          KJ_REQUIRE(discoveryRequested(alarms) && !shards.heldCount());
          auto original = objects.get(name).wait(wait);
          KJ_REQUIRE(original.status == 200);
          discover();
          KJ_REQUIRE(!discoveryRequested(alarms) && objects.get(name).wait(wait).bytes == original.bytes);
        } else if (shared) {
          KJ_REQUIRE(kj::mv(*waiter).wait(wait).kind == ShardRoute::Kind::REFUSE);
          auto original = objects.get(name).wait(wait);
          KJ_REQUIRE(original.status == 200 && !shards.heldShardEpoch(scope.namespaceId, scope.number));
          auto forward = accept(number);
          auto joined = local();
          KJ_REQUIRE(kj::mv(forward).wait(wait).epoch == number && kj::mv(joined).wait(wait).epoch == number);
          KJ_REQUIRE(objects.get(name).wait(wait).bytes == original.bytes);
        }
      } else {
        std::optional<kj::Promise<ShardRoute>> first(local());
        waitForRead();
        KJ_REQUIRE(!first->poll(wait) && !shards.heldCount());
        first.reset();
        std::cout << "selection-active" << std::endl;
        auto stale = accept(number + 1);
        KJ_REQUIRE(stale.poll(wait) && kj::mv(stale).wait(wait).status == 409);
        auto result = accept(number).wait(wait);
        if (scenario.starts_with("selection-new-")) {
          KJ_REQUIRE(result.kind == ShardRoute::Kind::REFUSE && !shards.heldCount());
          result = accept(number).wait(wait);
        }
        KJ_REQUIRE(result.kind == ShardRoute::Kind::LOCAL && result.epoch == number);
      }
      // Observe the installed owner before making another request.
      auto until = timer.now() + 2 * kj::SECONDS;
      while (!shards.heldShardEpoch(scope.namespaceId, scope.number) && timer.now() < until)
        timer.afterDelay(5 * kj::MILLISECONDS).wait(wait);
      KJ_REQUIRE(shards.heldCount() == (progress || renewed ? 2 : 1) &&
          shards.heldShardEpoch(scope.namespaceId, scope.number) == number);
      auto reader = shards.dataGrant(scope).wait(wait);
      auto store = reader->terms({});
      auto tip = store.tip(scope).wait(wait);
      KJ_REQUIRE(!tip.damaged && !tip.end && tip.term && tip.term->number == number &&
          tip.term->owner == owner && tip.term->instance == membership.instance &&
          objects.exists(key(termLocator(*tip.term))).wait(wait));
      if (continued) KJ_REQUIRE(!discover(), "searched on although every shard has its owner");
      if (number == 2) {
        auto prior = objects.get(key(TermKey{scope, 1, TermKey::END})).wait(wait);
        auto kind = continued ? EndMark::CONTINUED : EndMark::TAKEN;
        KJ_REQUIRE(prior.status == 200 && prior.bytes == encodeEnd({scope, 1, self, kind}, expected.format));
      }
      KJ_REQUIRE(accept(number).wait(wait).epoch == number && accept(number + 1).wait(wait).status == 409);
      // Term 1 was another home, whether this node or another one owned it. Only the terms since this home was opened
      // name it.
      if (number == 2) KJ_REQUIRE(accept(1).wait(wait).status == 409, "took a request for the term of another home");
      // All selection work must be gone before its dependencies close.
      Shard unused{scope.namespaceId, scope.number + 20};
      routeProbe.pause = &closing;
      auto last = shards.route(unused.namespaceId, unused.number);
      timer.timeoutAfter(2 * kj::SECONDS, kj::mv(closing.entered.promise)).wait(wait);
      shards.closeLocalRoutes();
      KJ_REQUIRE(!closing.gate.fulfiller->isWaiting());
      KJ_REQUIRE(kj::mv(last).wait(wait).kind == ShardRoute::Kind::REFUSE);
      KJ_REQUIRE(!objects.exists(key(TermKey{unused, 1, TermKey::TERM})).wait(wait));
      KJ_REQUIRE(port.stop(0).wait(wait));
      return;
    }
    EmptyWriter writer{io, port, *channel};
    auto& object = writer.root;
    if (scenario == "d1" || scenario == "late-d1") {
      object.objectId = state::databaseRootId(object.namespaceId);
      object.shard = shardOf(object.objectId, 1024);
    }
    auto route = shards.route(object.namespaceId, object.shard).wait(wait);
    KJ_REQUIRE(route.kind == ShardRoute::Kind::LOCAL && route.epoch == 1, route.reason.c_str());
    writer.launch(7);
    if (scenario.starts_with("death-")) {
      deathInCommit(writer, *channel, scenario, root);
      shards.dropAll("finished the death in a commit");
      KJ_REQUIRE(port.stop(0).wait(wait));
      return;
    }
    if (scenario == "activation" || scenario == "activation-exit") {
      catalog::NamespaceOwner selected;
      KJ_REQUIRE(port.openObject(object, 1, &selected).wait(wait).ready);
      auto claim = [&] { return port.claimActiveRoot(object, 1, "empty", 7, "v1", selected); };
      auto first = writer.reserve(1, 7);
      first.hold.sent();
      writer.attach(false);
      KJ_REQUIRE(!claim().activated(), "an ATTACH is not proof of a dispatched request");
      first.hold.finish();
      writer.reserve(1, 7).hold.neverSent();  // LOG sees a stable, previously dispatched root.
      KJ_REQUIRE(claim().activated());
      // The clock can put a lease in doubt before CONTROL or LOG gets
      // an event. The same open can be used again after a fresh grant.
      leaseAheadMs = 60000;
      KJ_REQUIRE(lease->judge(1).verdict == LeaseTracker::Verdict::WAIT && !claim().activated());
      KJ_REQUIRE(lease->settled(lease->sent(1, true, 0, 60000), true));
      writer.reserve(1, 7).hold.neverSent();
      auto live = claim();
      KJ_REQUIRE(live.activated());
      live.sent();
      if (scenario == "activation-exit") {
        // A local claim keeps the root occupied without retaining a
        // Process. Reaping must not let maintenance retire it early.
        writer.peer = nullptr;
        channel->ended("empty-7").wait(wait);
        std::vector<std::string> names{object.namespaceId};
        KJ_REQUIRE(!claim().activated() && port.closeNamespaces(names).wait(wait).empty());
        live.finish();
        KJ_REQUIRE(port.closeNamespaces(names).wait(wait) == names);
        shards.dropAll("finished the exit during an activation");
        KJ_REQUIRE(port.stop(0).wait(wait));
        return;
      }
      for (auto change: {0, 1, 2, 3, 4}) {
        auto wrong = object;
        if (change == 0) ++wrong.dataEpoch;
        if (change == 1) ++wrong.shardEpoch;
        if (change == 2) ++wrong.shard;
        if (change == 3) wrong.tenant = "other";
        if (change == 4) wrong.objectId.back() = 'c';
        KJ_REQUIRE(!port.claimActiveRoot(wrong, 1, "empty", 7, "v1", selected).activated());
      }
      KJ_REQUIRE(!port.claimActiveRoot(object, 2, "empty", 7, "v1", selected).activated() &&
          !port.claimActiveRoot(object, 1, "empty", 8, "v1", selected).activated() &&
          !port.claimActiveRoot(object, 1, "empty", 7, "v2", selected).activated());
      auto last = claim();
      KJ_REQUIRE(last.activated());
      auto drained = channel->drain("empty-7");
      live.finish();
      // The LOG answer orders this check after retirement. The last local
      // claim must prevent CLOSE, even though no LOG reservation remains.
      KJ_REQUIRE(!port.reserveObject(object, 1, "empty", 7, "v1").wait(wait).ready);
      char frame[4 + 9];
      auto close = writer.peer->read(kj::arrayPtr(frame, sizeof(frame)).asBytes());
      KJ_REQUIRE(!claim().activated() && !drained.poll(wait) && !close.poll(wait));
      last.neverSent();
      timer.timeoutAfter(kj::SECONDS, kj::mv(close)).wait(wait);
      KJ_REQUIRE(std::string_view(frame, sizeof(frame)) == little(9, 4) + little(6, 1) + little(1, 8));
      auto name = durableHostName(object.namespaceId, object.objectId, object.dataEpoch) + "/0";
      auto body = little(7, 1) + little(1, 8) + little(name.size(), 2) + name + std::string(16, 0);
      auto reply = little(body.size(), 4) + body;
      writer.peer->write(kj::arrayPtr(reply.data(), reply.size()).asBytes()).wait(wait);
      timer.timeoutAfter(kj::SECONDS, kj::mv(drained)).wait(wait);
      writer.peer = nullptr;
      channel->ended("empty-7").wait(wait);
      shards.dropAll("finished the activation");
      KJ_REQUIRE(port.stop(0).wait(wait));
      return;
    }
    if (scenario == "attach-namespace") {
      // The namespace goes after the process verified and opened the file and
      // before its ATTACH. The process did nothing wrong: its channel, which
      // every other object of the process uses, has to stay.
      const auto target = object;
      catalog::NamespaceOwner selected;
      KJ_REQUIRE(port.openObject(target, 1, &selected).wait(wait).ready);
      auto neighbor = target;
      neighbor.objectId.back() = 'c';
      writer.root = neighbor;
      auto held = writer.reserve(1, 7);
      held.hold.sent();
      writer.attach(false);
      writer.root = target;
      writer.firstOpen = 21;
      auto place = writer.reserve(1, 7);
      place.hold.sent();
      writer.attach(false, 0, {}, false, false, false, false, [&] {
        dispatch.noticeDeletion(target.namespaceId);
        kj::evalLast([] {}).wait(wait);
      });
      KJ_REQUIRE(channel->current("empty", 7), "a deleted namespace ended the channel of its process");
      KJ_REQUIRE(!port.claimActiveRoot(target, 1, "empty", 7, "v1", selected).activated(),
          "a late ATTACH authorized a deleted namespace");
      // The neighbor is still answered on that channel.
      writer.root = neighbor;
      writer.firstOpen = 1;
      auto answer = kj::runCatchingExceptions([&] { writer.commit(0, 41, false); });
      KJ_IF_SOME(refusal, answer) {
        KJ_REQUIRE(refusal.getDescription().contains("commit not admitted"), refusal.getDescription());
      }
      KJ_REQUIRE(channel->current("empty", 7));
      held.hold.finish();
      place.hold.finish();
      writer.peer = nullptr;
      channel->ended("empty-7").wait(wait);
      shards.dropAll("finished the deletion before an attach");
      KJ_REQUIRE(port.stop(0).wait(wait));
      return;
    }
    Database db{{object.namespaceId, object.objectId}, 0};
    Term term{1};
    DurableLogPort::ObjectReservation first;
    if (slowFacet || scenario == "facet" || scenario == "late-facet") {
      first = writer.reserve(1, 7);
      first.hold.sent();
      writer.attach(false);
      FacetRegistry<ObjectStore> registry(objects, db.object, expected, [] { return true; });
      db.number = 1;
      KJ_REQUIRE(registry.resolve({0, "room"}, FacetAccess::CREATE).wait(wait) == db);
    }
    auto format = ltx::codec().outputFormat();
    std::string page(4096, 'p'), log;
    ltx::codec().write({format.version, format.flags, 4096, 1, 1, 1, 0, 1000},
        ltx::replacePage(0, 0, ltx::pageChecksum(1, page)),
        [&](const ltx::Page& emit) { emit(1, page); }, [&](std::string_view chunk) { log += chunk; });
    std::vector<DurableLog::ObjectIdentity> batch;
    const bool stopping = scenario.starts_with("stop-"), cold = stopping || scenario.starts_with("cold-");
    for (int i = 0; i < (reload || cold ? 0 : scenario == "burst" ? 6 : 1); ++i) {
      auto& id = batch.emplace_back(object);
      if (scenario == "burst") id.objectId.back() = 'a' + i;
      db.object.objectId = id.objectId;
      objects.put(key(FileKey{db, {File::CUT, 1, 1, term}}), state::formatOnlyBody(expected.format)).wait(wait);
      objects.put(key(FileKey{db, {File::SMALL_LOG, 1, 1, term}}), log).wait(wait);
    }
    auto finish = [&](uint64_t generation) {
      writer.peer = nullptr;
      channel->ended("empty-" + std::to_string(generation)).wait(wait);
    };
    auto reserveAll = [&] {
      std::vector<kj::Promise<DurableLogPort::ObjectReservation>> requests;
      for (auto& id: batch) requests.push_back(port.reserveObject(id, 1, "empty", 7, "v1"));
      return requests;
    };
    if (!reload && !cold && !slowFacet && scenario != "facet" && !scenario.starts_with("late")) {
      auto requests = reserveAll();
      waitForRead();
      for (auto& request: requests) KJ_REQUIRE(!request.poll(wait));
      for (auto& id: batch) KJ_REQUIRE(!port.waitForAlarmRebuild(id).poll(wait));
    }
    if (cold) {
      // The first opening of an object and of a new facet. The parent counts how often each asks for the owner's place.
      if (scenario == "cold-aged") roundsClock = 15000;
      if (scenario == "cold-old") roundsClock = 15001;
      if (scenario == "cold-missed") hooks.rounds->missedChange();
      auto phase = [&](std::string_view name) {
        std::cout << "phase " << name << std::endl;
        waitForRead();
      };
      phase("before");
      first = writer.reserve(1, 7);
      phase("object");
      first.hold.sent();
      writer.attach(false);
      phase("attached");
      writer.attach(false, 7);
      phase("facet");
      if (stopping) {
        // Two databases with a record that is confirmed and not uploaded yet. The parent sees what the stop asks.
        writer.commit(0, 41);
        writer.commit(7, 42);
        char answers[2 * (4 + 10)];
        timer.timeoutAfter(5 * kj::SECONDS, writer.peer->read(kj::arrayPtr(answers, sizeof(answers)).asBytes()))
            .wait(wait);
        KJ_REQUIRE(!answers[4 + 9] && !answers[14 + 4 + 9], "a write without partners was not confirmed");
        const bool waiting = scenario == "stop-waiting";
        if (waiting) writer.commit(0, 43, false);
        else first.hold.finish();
        if (scenario == "stop-ended") {
          Shard held{object.namespaceId, object.shard};
          auto grant = shards.dataGrant(held).wait(wait);
          auto terms = grant->terms({});
          auto tip = terms.tip(held).wait(wait);
          KJ_REQUIRE(tip.term.has_value() && !tip.end);
          // The store never answers, so the mark may exist. The node cannot rule out a later term any more.
          phase("ending");
          refused(terms.end(*tip.term, EndMark::RELEASED, true), wait);
        }
        if (scenario == "stop-old") roundsClock += 15001;
        phase("written");
        maintaining = true;
        if (!waiting) finish(7);
        auto leaving = shards.releaseAll(monotonicTimeMs() + 5000).eagerlyEvaluate(nullptr);
        if (waiting) {
          timer.afterDelay(200 * kj::MILLISECONDS).wait(wait);
          // The stop waits for the request. It must not meet a process that is just ending.
          finish(7);
          first.hold.finish();
        }
        leaving.wait(wait);
        phase("stopped");
        KJ_REQUIRE(port.stop(0).wait(wait));
        return;
      }
      // A shard whose owner is gone.
      Shard lost{object.namespaceId, object.shard + 1};
      TermRecord prior{lost, 1, {"gone", 5}, "other", std::string(32, 'a'), {self.nodeId}, 1};
      KJ_REQUIRE(objects.createOnce(key(TermKey{lost, 1, TermKey::TERM}),
          encodeTerm(prior, expected.format)).wait(wait).created);
      phase("prepared");
      auto taken = shards.route(lost.namespaceId, lost.number).wait(wait);
      KJ_REQUIRE(taken.kind == ShardRoute::Kind::LOCAL && taken.epoch == 2, taken.reason.c_str());
      phase("taken");
      finish(7);
    } else if (scenario == "reload-retired") {
      // The background round reads that this node is retired. It has a
      // valid lease and an open term without partners.
      reloadFacets(writer, objects, expected, scenario, log, waitForRead, [&] {
        objects.put(state::key(state::RetiredNodeKey{self.nodeId}),
            encodeRetirement({self.nodeId, "test", "test", 1}, expected.format)).wait(wait);
        hooks.rounds->readOwnRetirement().wait(wait);
      });
      KJ_REQUIRE(!shards.heldCount(), "a retired node kept its shards");
      KJ_REQUIRE(shards.route(object.namespaceId, object.shard).wait(wait).kind == ShardRoute::Kind::REFUSE);
    } else if (reload) {
      reloadFacets(writer, objects, expected, scenario, log, waitForRead);
      auto count = scenario == "reload-written" ? 3u :
          scenario == "reload-siblings" || scenario == "reload-nested" ? 2u : 1u;
      KJ_REQUIRE(resets.size() == count && channel->current("empty", 7));
    } else if (scenario.starts_with("late")) {
      // In a root reservation the first lookup is checkRootSelection,
      // after needsRoot. SELECT checks the parent first (its grant and
      // currentOwner), then asks for the new facet's grant.
      Hold lookup;
      bool facet = scenario == "late-facet";
      unsigned skip = facet ? 2 : 0;
      catalog.beforeLookup = [&]() -> kj::Promise<void> {
        if (skip) { --skip; return kj::READY_NOW; }
        lookup.entered.fulfiller->fulfill();
        return kj::mv(lookup.gate.promise);
      };
      EmptyWriter successor{io, port, *channel};
      successor.root = object;
      auto replace = [&] {
        timer.timeoutAfter(2 * kj::SECONDS, kj::mv(lookup.entered.promise)).wait(wait);
        catalog.beforeLookup = {};
        if (facet) first.hold.finish();
        successor.launch(8);
        if (lookup.gate.fulfiller->isWaiting()) lookup.gate.fulfiller->fulfill();
      };
      if (facet) {
        writer.attach(false, 7, replace, true);
      } else {
        auto old = port.reserveObject(object, 1, "empty", 7, "v1");
        replace();
        auto result = old.wait(wait);
        KJ_REQUIRE(!result.ready && result.channelMissing, result.reason.c_str());
      }
      finish(7);
      // A fresh generation can measure cold siblings. Count those reads
      // separately from any attempt to install into the retired process.
      std::cout << "successor-ready" << std::endl;
      waitForRead();
      auto nextRequest = successor.reserve(1, 8);
      nextRequest.hold.neverSent();
      successor.peer = nullptr;
      channel->ended("empty-8").wait(wait);
    } else if (scenario == "facet-eof") {
      KJ_REQUIRE(channel->current("empty", 7));
      writer.attach(false, 7, waitForRead, false, true);
      first.hold.finish();
      // The peer is gone with its GET still held. Admission must notice
      // the EOF independently of settling the channel's outstanding work.
      auto by = timer.now() + kj::SECONDS;
      for (;;) {
        auto result = timer.timeoutAt(by, port.reserveObject(object, 1, "empty", 7, "v1")).wait(wait);
        if (result.channelMissing) break;
        if (result.ready) result.hold.neverSent();
        timer.afterDelay(kj::MILLISECONDS).wait(wait);
      }
      KJ_REQUIRE(!channel->current("empty", 7));
      finish(7);
      std::cout << "waiter-left" << std::endl;
      EmptyWriter successor{io, port, *channel};
      successor.launch(8);
      KJ_REQUIRE(!channel->current("empty", 7) && channel->current("empty", 8));
      auto other = object;
      other.objectId.back() = 'c';
      auto result = port.reserveObject(other, 1, "empty", 8, "v1").wait(wait);
      KJ_REQUIRE(result.ready, result.reason.c_str());
      result.hold.neverSent();
      successor.peer = nullptr;
      channel->ended("empty-8").wait(wait);
    } else if (slowFacet) {
      auto start = timer.now();
      writer.attach(false, 7, waitForRead, true, false, true, lostClose);
      auto elapsed = timer.now() - start;
      auto expected = (lostClose ? 3000 : 900) * kj::MILLISECONDS;
      KJ_REQUIRE(elapsed >= expected - 50 * kj::MILLISECONDS && elapsed < expected + 500 * kj::MILLISECONDS);
      first.hold.finish();
      KJ_REQUIRE(!port.waitForAlarmRebuild(object).poll(wait));
      if (lostClose) {
        // Release the GET but withhold the ordered CLOSE. Once CONTROL
        // serves the pin, the retry must still wait outside the process.
        auto joined = port.reserveObject(object, 1, "empty", 7, "v1");
        std::cout << "waiter-left" << std::endl;
        auto by = timer.now() + 2 * kj::SECONDS;
        while (kj::runCatchingExceptions([&] { port.socketFacetDatabase(object, 1, "empty", 7, 7); }) != kj::none) {
          KJ_REQUIRE(timer.now() < by);
          timer.afterDelay(5 * kj::MILLISECONDS).wait(wait);
        }
        KJ_REQUIRE(!joined.poll(wait));
        writer.peer->shutdownWrite();
        auto result = timer.timeoutAfter(kj::SECONDS, kj::mv(joined)).wait(wait);
        KJ_REQUIRE(!result.ready && result.channelMissing && !channel->current("empty", 7));
      } else if (scenario == "slow-facet") {
        // Drop one caller and join the same installation from a second.
        KJ_REQUIRE(!port.reserveObject(object, 1, "empty", 7, "v1").poll(wait));
        auto joined = port.reserveObject(object, 1, "empty", 7, "v1");
        timer.afterDelay(20 * kj::MILLISECONDS).wait(wait);
        KJ_REQUIRE(!joined.poll(wait));
        std::cout << "waiter-left" << std::endl;
        auto result = joined.wait(wait);
        KJ_REQUIRE(result.ready, result.reason.c_str());
        result.hold.sent();
        writer.firstOpen = 101;
        writer.attach(false);
        writer.attach(false, 7, [] {});
        KJ_REQUIRE(port.socketFacetDatabase(object, 1, "empty", 7, 7) == 1);
        KJ_REQUIRE(resets.size() == 1 && resets.front().namespaceId == object.namespaceId &&
            resets.front().objectId == object.objectId && resets.front().dataEpoch == object.dataEpoch &&
            resets.front().shardEpoch == object.shardEpoch);
      } else {
        if (scenario == "slow-facet-loss") shards.fenceOwner(object.namespaceId, object.shard, route.epoch);
        else if (scenario == "slow-facet-namespace") dispatch.noticeDeletion(object.namespaceId);
        else if (scenario == "slow-facet-tenant") catalog.withdraw();
        else if (scenario == "slow-facet-drain") {
          maintaining = true;
          writer.peer = nullptr;
          channel->ended("empty-7").wait(wait);
          shards.releaseAll(monotonicTimeMs() + 5000).wait(wait);
        } else KJ_UNREACHABLE;
        kj::evalLast([] {}).wait(wait);
        KJ_REQUIRE(port.waitForAlarmRebuild(object).poll(wait), "facet installation still running");
        std::cout << "waiter-left" << std::endl;
      }
    } else if (scenario == "facet") {
      writer.attach(false, 7, [&] {
        waitForRead();
        first.hold.finish();
        std::cout << "waiter-left" << std::endl;
      });
      KJ_REQUIRE(port.socketFacetDatabase(object, 1, "empty", 7, 7) == 1);
      auto nextRequest = writer.reserve(1, 7);
      nextRequest.hold.neverSent();
    } else if (scenario == "burst") {
      timer.afterDelay(100 * kj::MILLISECONDS).wait(wait);
      auto retries = reserveAll();
      for (auto& request: retries) KJ_REQUIRE(!request.poll(wait));
      std::cout << "waiter-left" << std::endl;
      for (auto& request: retries) {
        auto result = request.wait(wait);
        KJ_REQUIRE(result.ready, result.reason.c_str());
        result.hold.neverSent();
      }
    } else if (scenario == "failure") {
      std::cout << "waiter-left" << std::endl;
      auto until = timer.now() + 5 * kj::SECONDS;
      while (!port.waitForAlarmRebuild(object).poll(wait)) {
        KJ_REQUIRE(timer.now() < until);
        timer.afterDelay(kj::MILLISECONDS).wait(wait);
      }
      timer.afterDelay(100 * kj::MILLISECONDS).wait(wait);
      KJ_REQUIRE(!port.socketFrameCurrent(object, "empty", 7, route.epoch));
      auto nextRequest = writer.reserve(1, 7);
      nextRequest.hold.neverSent();
    } else if (scenario == "root" || scenario == "d1") {
      std::cout << "waiter-left" << std::endl;
      // Check the served pin without starting or joining another install.
      auto until = timer.now() + 5 * kj::SECONDS;
      while (!port.socketFrameCurrent(object, "empty", 7, route.epoch)) {
        KJ_REQUIRE(timer.now() < until, "open did not finish without a request");
        timer.afterDelay(kj::MILLISECONDS).wait(wait);
      }
      auto nextRequest = writer.reserve(1, 7);
      nextRequest.hold.neverSent();
    } else {
      EmptyWriter successor{io, port, *channel};
      if (scenario == "exit") finish(7);
      else if (scenario == "replace") successor.launch(8);
      else if (scenario == "rotate") channel->drain("empty-7").wait(wait);
      else if (scenario == "loss") shards.fenceOwner(object.namespaceId, object.shard, route.epoch);
      else if (scenario == "namespace") dispatch.noticeDeletion(object.namespaceId);
      else if (scenario == "tenant") catalog.withdraw();
      else if (scenario == "drain") {
        maintaining = true;
        shards.releaseAll(monotonicTimeMs() + 5000).wait(wait);
      } else KJ_UNREACHABLE;
      kj::evalLast([] {}).wait(wait);
      // The range is still blocked. An alarm can no longer join the old work.
      KJ_REQUIRE(port.waitForAlarmRebuild(object).poll(wait), "retired install still running", scenario.c_str());
      if (scenario == "replace") {
        auto nextRequest = successor.reserve(1, 8);
        nextRequest.hold.neverSent();
        successor.peer = nullptr;
        channel->ended("empty-8").wait(wait);
      }
      std::cout << "waiter-left" << std::endl;
    }
    if (writer.peer.get() && !scenario.starts_with("late")) finish(7);
    shards.dropAll("finished serving open");
    KJ_REQUIRE(port.stop(0).wait(wait));
    return;
  }
  KJ_REQUIRE(reads == 2 && std::filesystem::is_directory(std::filesystem::path(root) / "partner-records"));
  KJ_REQUIRE(bucket || !std::filesystem::exists(covered), "unreconciled partner startup");
  refused(shards.dataGrant({scope.namespaceId, 1024}), wait);
  auto grant = shards.dataGrant(scope).wait(wait);
  KJ_REQUIRE(grant->registration().tenantId == "blue" && grant->registration().shards == 1024);
  // Fresh rounds answer, also while the store does not.
  fail = true;
  grant->terms({}).checkMarker().wait(wait);
  roundsClock = 15001;
  refused(grant->terms({}).checkMarker(), wait);
  fail = false;
  auto renewed = [&, before = renewals]() mutable { return renewals - std::exchange(before, renewals); };
  // Everybody who finds the rounds old at the same time shares one renewal. It
  // counts for them, even if it takes longer than rounds stay fresh.
  unsigned registrations = 0;
  namespaces.probe.beforeRegistration = [&]() -> kj::Promise<void> { ++registrations; co_return; };
  renewalTakesMs = 20000;
  {
    auto first = grant->terms({}), second = grant->terms({});
    kj::joinPromises(kj::arr(first.checkMarker(), second.checkMarker())).wait(wait);
    KJ_REQUIRE(renewed() == 1 && rounds.stale(15000), "each question had a renewal of its own");
    KJ_REQUIRE(first.active(scope).wait(wait) && renewed() == 1 && !registrations, registrations);
  }
  renewalTakesMs = 0;
  // A notice that cannot be read stops nobody. The namespace itself is read
  // then, and nobody waits for a renewal that would end at the same notice.
  roundsClock += 15001;
  noticesReadable = false;
  KJ_REQUIRE(grant->terms({}).active(scope).wait(wait) && renewed() == 1 && registrations, "nobody read the namespace");
  registrations = 0;
  KJ_REQUIRE(grant->terms({}).active(scope).wait(wait) && registrations, "nobody read the namespace");
  KJ_REQUIRE(renewed() == 0, "waited for a renewal without the notice");
  noticesReadable = true;
  registrations = 0;
  rounds.renew().wait(wait);  // The node's own next poll.
  KJ_REQUIRE(grant->terms({}).active(scope).wait(wait) && renewed() == 1 && !registrations, registrations);
  KJ_REQUIRE(grant->terms({}).active(scope).wait(wait) && renewed() == 0, "fresh rounds were renewed");
  namespaces.probe.beforeRegistration = {};
  reads = 2;
  TermChecks full;
  full.ask = true;
  auto terms = grant->terms(std::move(full));
  terms.checkMarker().wait(wait);
  KJ_REQUIRE(reads == 2, "read the marker of an unchanged registration");
  KJ_REQUIRE(terms.active(scope).wait(wait));
  TermChecks denied;
  denied.live = [] { return false; };
  auto withdrawn = grant->terms(std::move(denied));
  refused(withdrawn.checkMarker(), wait);
  Term term{1};
  KJ_REQUIRE(!grant->adopt(term, registry->begin(scope, term), [] { return false; }).wait(wait) && !catalog.pins);
  if (!bucket) {
    NodeClaim claim{registry, [](const TermRecord&) { return false; }};
    KJ_REQUIRE(claim.checks().fenced(emptyTerm), "unproven candidate");
    claim.begin(emptyTerm);
    auto checks = claim.checks();
    KJ_REQUIRE(!checks.fenced(emptyTerm));
    grant->release(term);
    KJ_REQUIRE(checks.fenced(emptyTerm) && !registry->isRevoked(scope, term) &&
        !grant->adopt(term, claim.candidate, [] { return true; }).wait(wait) && !catalog.pins,
        "late candidate reacquired after retirement");
    auto inventory = port.departureInventory(self).wait(wait);
    KJ_REQUIRE(inventory.rosters == (std::vector<OwnerReceipt>{{emptyTerm, true}}) && std::ranges::all_of(inventory.retained.streams, [](auto& stream) {
          return stream.bytes.empty() && stream.evidence.settled;
        }),
        "departure lost an idle sole holder or charged a settled stream");
    proof.emplace(grant->handover(previous).wait(wait));
    auto page = proof->page(previous, 0).wait(wait);
    KJ_REQUIRE(page.has_value() && page->total == 2 && page->streams.at(1).database == published &&
        grant->retainedOwners()->streams.size() == 1, "confused debt with frozen handover");
    refused(proof->verify(previous), wait);
    // This directory fixture has no conditional writes. An ambiguous
    // 404 above cannot confirm settlement. Install the exact marker.
    objects.put(key(FacetKey{removedFacet, true}), state::formatOnlyBody(expected.format)).wait(wait);
    proof->verify(previous).wait(wait);
    // An independent port can have exactly the same bucket and member.
    // Never issue a local fence under its epoch token.
    auto other = std::make_shared<const Member>(self);
    PartnerAuthority wrong{{expected, self, other}, grant->registration(), registry};
    auto foreign = kj::runCatchingExceptions([&] {
      port.finishLocal({wrong, "one", scope, term, 2, {}, 1, {}}).wait(wait);
    });
    KJ_REQUIRE(KJ_ASSERT_NONNULL(foreign).getDescription().contains("inactive local partner"));
    // Deliver one page request to LOG with a current epoch pair, but
    // an unrelated candidate. Then withdraw the peer on CONTROL.
    MemberTable peers;
    peers.members["owner"] = {"owner", "a", "1", 1, "active", 0, 0, 1, "one", 0, INTER_NODE_GENERATION};
    peers.members["peer"] = {"peer", "b", "6", 2, "active", 0, 0, 1, "two", 0, INTER_NODE_GENERATION};
    port.setMembers(peers);
    TermRecord proposal{scope, 2, self, "wrong", std::string(32, 'd'), {}, 0};
    receiverAdmission(port, shards, expected, registry, peers, lookup);
    auto destination = port.dataPeer("peer").value();
    auto ask = [&] {
      return port.finishPage(std::make_shared<const FinishTransfer>(
          FinishTransfer{proposal, destination, term, {}, {}}));
    };
    auto failure = kj::runCatchingExceptions([&] { ask().wait(wait); });
    KJ_REQUIRE(KJ_ASSERT_NONNULL(failure).getDescription().contains("unrelated takeover candidate"));
    port.setMembers(membership);
    proposal.instance = "one";
    auto removed = kj::runCatchingExceptions([&] { ask().wait(wait); });
    KJ_REQUIRE(KJ_ASSERT_NONNULL(removed).getDescription().contains("unregistered finish destination"));
  }
  if (dropped) {
    registerOwner(wait, objects, expected.format);
    // A peer can see the first term before its owner has finished OPEN.
    for (bool drop: {false, true}) {
      Shard cold{scope.namespaceId, scope.number + 5 + unsigned(drop)};
      auto accept = [&](uint64_t epoch) { return shards.accept(cold.namespaceId, cold.number, epoch); };
      KJ_REQUIRE(accept(1).wait(wait).status == 409);
      Hold opening;
      auto name = key(TermKey{cold, 1, TermKey::TERM});
      KJ_DEFER(namespaces.probe.beforeRegistration = {});
      namespaces.probe.beforeRegistration = [&]() -> kj::Promise<void> {
        if (opening.entered.fulfiller->isWaiting() && (co_await objects.exists(name))) {
          opening.entered.fulfiller->fulfill();
          co_await kj::mv(opening.gate.promise);
        }
      };
      auto local = shards.route(cold.namespaceId, cold.number);
      timer.timeoutAfter(2 * kj::SECONDS, kj::mv(opening.entered.promise)).wait(wait);
      KJ_REQUIRE(!shards.heldShardEpoch(cold.namespaceId, cold.number));
      auto matching = accept(1);
      auto wrong = accept(2);
      KJ_REQUIRE(wrong.poll(wait) && kj::mv(wrong).wait(wait).status == 409);
      KJ_REQUIRE(!matching.poll(wait), "refused the visible term before OPEN completed");
      if (drop) shards.dropAll("lost while opening");
      opening.gate.fulfiller->fulfill();
      auto owner = kj::mv(local).wait(wait);
      auto joined = kj::mv(matching).wait(wait);
      if (drop) {
        KJ_REQUIRE(owner.kind == ShardRoute::Kind::REFUSE && joined.kind == ShardRoute::Kind::REFUSE);
      } else {
        KJ_REQUIRE(owner.epoch == 1 && joined.kind == ShardRoute::Kind::LOCAL &&
            joined.epoch == 1 && joined.dataEpoch == 1);
        // The admitted invocation still has its local OPEN. Even a
        // matching forward is a new dispatch once drain has started.
        maintaining = true;
        KJ_DEFER(maintaining = false);
        auto held = shards.route(cold.namespaceId, cold.number).wait(wait);
        KJ_REQUIRE(held.kind == ShardRoute::Kind::LOCAL && held.epoch == 1);
        KJ_REQUIRE(accept(1).wait(wait).status == 409 && accept(0).wait(wait).status == 409);
        Shard unused{cold.namespaceId, cold.number + 2};
        auto route = shards.route(unused.namespaceId, unused.number).wait(wait);
        KJ_REQUIRE(route.kind == ShardRoute::Kind::REFUSE &&
            !objects.exists(key(TermKey{unused, 1, TermKey::TERM})).wait(wait),
            "drain started a new term");
      }
    }
    // O4. Neither term came from this process's pending dispatch map.
    // The two owner records require no local database or receipt.
    for (bool partnered: {false, true}) {
      Shard target{scope.namespaceId, scope.number + unsigned(partnered)};
      TermRecord old{target, 1, self, "one", std::string(32, 'c'), {}, 0};
      if (partnered) {
        old.partners = {"peer"};
        old.confirmations = 1;
      }
      auto put = objects.createOnce(key(TermKey{target, 1, TermKey::TERM}), encodeTerm(old, expected.format));
      KJ_REQUIRE(put.wait(wait).created);
      auto selected = shards.route(target.namespaceId, target.number).wait(wait);
      KJ_REQUIRE(selected.kind == ShardRoute::Kind::LOCAL && selected.epoch == 2 &&
          selected.dataEpoch == 2, "dropped term not replaced", partnered, selected.status);
      auto reader = shards.dataGrant(target).wait(wait);
      auto store = reader->terms({});
      auto end = objects.get(key(TermKey{target, 1, TermKey::END})).wait(wait);
      KJ_REQUIRE(end.status == 200 &&
          end.bytes == encodeEnd({target, 1, self, EndMark::CONTINUED}, expected.format));
      auto tip = store.tip(target).wait(wait);
      KJ_REQUIRE(!tip.damaged && !tip.end && tip.term && tip.term->number == 2 && tip.term->owner == self);
      KJ_REQUIRE(shards.accept(target.namespaceId, target.number, 1).wait(wait).status == 409);
      KJ_REQUIRE(shards.route(target.namespaceId, target.number).wait(wait).epoch == 2);
    }
    shards.dropAll("dropped-term probe");

    // The first tip read races a maintenance release. The incumbent
    // is still active in the address cache but its drain marker already
    // forbids forwarding. Only a second full read may select a successor.
    Shard rolling{scope.namespaceId, scope.number + 2};
    const auto peer = routeProbe.peer;
    // It leaves, hands the shard over and stays present. Then it can be a
    // partner, but not take a shard: the bucket has no address of it.
    auto info = memberRecordJson({peer.nodeId, "", "active", "other",
        peer.nodeEpoch, 1, 1, 1, 0, INTER_NODE_GENERATION});
    membership.members[peer.nodeId] = {peer.nodeId, "127.0.0.1:4567", "8", 1, "active", 0, 0, 1,
        "other", 0, INTER_NODE_GENERATION};
    for (auto name: {memberRegistrationKey(peer.nodeId, peer.nodeEpoch),
        memberHeartbeatKey(peer.nodeId, peer.nodeEpoch), memberDrainKey(peer.nodeId, peer.nodeEpoch)}) {
      KJ_REQUIRE(objects.createOnce(name, info).wait(wait).created);
    }
    TermRecord old{rolling, 1, peer, "other", std::string(32, 'd'), {self.nodeId}, 1};
    KJ_REQUIRE(objects.createOnce(key(TermKey{rolling, 1, TermKey::TERM}),
        encodeTerm(old, expected.format)).wait(wait).created);
    // The partner entering maintenance must still admit the live
    // owner's pending append until that owner answers its stop notice.
    lookup = admittedPeer(expected, {peer.nodeId, "other", peer.nodeEpoch});
    membership.members[self.nodeId] = {self.nodeId, "127.0.0.1:4566", "1", 1, "active", 0, 0, 1,
        "one", 0, INTER_NODE_GENERATION};
    port.setMembers(membership);
    auto socket = std::make_shared<const uint8_t>(1);
    auto notice = partnerNotice(port, self, peer, socket);
    auto append = [&] {
      PartnerPosition position{{{rolling.namespaceId, "0000000000000005" + std::string(48, 'b')}, 0},
          rolling.number, 1, 1};
      return NodeFinishReceiver::authorizeWrite(port,
          {notice.start, notice.sender, "other", notice.registrations, socket, position, false});
    };
    append().wait(wait);
    maintaining = true;
    KJ_REQUIRE(kj::runCatchingExceptions([&] { shards.dataGrant(rolling).wait(wait); }) != kj::none);
    append().wait(wait);
    membership.selfExpired = true;
    refused(append(), wait);
    membership.selfExpired = false;
    maintaining = false;
    auto firstScan = routeProbe.scans;
    routeProbe.protectAt = firstScan + 2;
    routeProbe.beforeDispatch = [&]() -> kj::Promise<void> {
      auto mark = encodeEnd({rolling, 1, peer, EndMark::RELEASED}, expected.format);
      auto put = co_await objects.createOnce(key(TermKey{rolling, 1, TermKey::END}), mark);
      KJ_REQUIRE(put.created);
      co_await objects.remove(memberDrainKey(peer.nodeId, peer.nodeEpoch));
    };
    auto routed = shards.route(rolling.namespaceId, rolling.number).wait(wait);
    KJ_REQUIRE(routeProbe.scans >= firstScan + 2 && routed.kind == ShardRoute::Kind::LOCAL &&
        routed.epoch == 2, "maintenance release did not reach the successor", routed.status, routed.reason.c_str());
    // Exercise the scheduled switch, CONTROL admission and LOG using
    // one attached process socket. There is no second SELECT or ATTACH.
    EmptyWriter writer{io, port, *channel};
    writer.root.objectId = "0000000000000005" + std::string(48, 'b');
    writer.root.shard = rolling.number;
    writer.root.dataEpoch = writer.root.shardEpoch = routed.epoch;
    writer.launch(12);
    auto place = writer.reserve(1, 12);
    place.hold.sent();
    writer.attach(false);
    writer.attach(false, 7);
    KJ_REQUIRE(port.socketFacetDatabase(writer.root, 1, "empty", 12, 7) == 1);
    auto relay = port.holdConnection(writer.root, "empty", 12);
    auto control = port.authorizeSocketOpen(writer.root, 12, 1).wait(wait);
    KJ_REQUIRE(control.has_value());
    control->transitions->adopt = {7, true};
    // Leave a second open idle even after the next term wins.
    EmptyWriter idle{io, port, *channel};
    idle.process = "idle";
    idle.root = writer.root;
    idle.root.objectId.back() = 'c';
    idle.launch(13);
    auto idlePlace = idle.reserve(1, 13);
    idlePlace.hold.sent();
    idle.attach(false);
    idlePlace.hold.finish();
    // A committed park cannot continue the SQLite open. The relay
    // may still be waiting for the child to finish closing that open.
    EmptyWriter retiring{io, port, *channel};
    retiring.process = "retiring";
    retiring.root = writer.root;
    retiring.root.objectId.back() = 'd';
    retiring.launch(14);
    auto retiringPlace = retiring.reserve(1, 14);
    retiringPlace.hold.sent();
    retiring.attach(false);
    retiring.attach(false, 7);
    auto lastRelay = port.holdConnection(retiring.root, "retiring", 14);
    auto parking = port.authorizeSocketOpen(retiring.root, 14, 1).wait(wait);
    KJ_REQUIRE(parking.has_value());
    // Commit the park only after the root was kept. Its facet cannot
    // follow it. The cold path must still request the root's CLOSE.
    beforeFacetDrain = [&](const Database& db) {
      if (db.object.objectId == retiring.root.objectId)
        parking->transitions->parkedOpen.store(1, std::memory_order_release);
    };
    retiringPlace.hold.finish();
    // One request has a write in the root and one in a facet. The partner
    // never answers them, and the request cannot end before they have.
    EmptyWriter busy{io, port, *channel};
    busy.process = "busy";
    busy.root = writer.root;
    busy.root.objectId.back() = 'e';
    busy.launch(15);
    auto busyPlace = busy.reserve(1, 15);
    busyPlace.hold.sent();
    busy.attach(false);
    busy.attach(false, 7);
    busy.commit(0, 41);
    busy.commit(7, 42);
    EmptyWriter leaver{io, port, *channel};
    leaver.process = "leaver";
    leaver.root = writer.root;
    leaver.root.objectId.back() = 'f';
    leaver.launch(16);
    auto leaverPlace = leaver.reserve(1, 16);
    leaverPlace.hold.sent();
    leaver.attach(false);
    leaver.commit(0, 45);
    // Two objects are closed at the time of the change, as most are. One is
    // used under the next term, the other only after another owner had it.
    EmptyWriter sleeper{io, port, *channel}, absent{io, port, *channel};
    sleeper.process = "sleeper";
    absent.process = "absent";
    sleeper.root = absent.root = writer.root;
    sleeper.root.objectId.back() = '9';
    absent.root.objectId.back() = '8';
    sleeper.launch(17);
    absent.launch(18);
    auto sleeperPlace = sleeper.reserve(1, 17), absentPlace = absent.reserve(1, 18);
    sleeperPlace.hold.sent();
    absentPlace.hold.sent();
    sleeper.attach(false);
    sleeper.attach(false, 7);
    absent.attach(false);
    sleeper.commit(0, 46);
    sleeper.commit(7, 47);
    absent.commit(0, 48);
    refused(append(), wait);  // The immutable end for term 1 still fences the old sender.
    bool sawContinuation = false;
    shards.onShardTaken([&](const std::string& ns, uint32_t shard, uint64_t term, uint64_t prior, uint64_t data) {
      if (ns == rolling.namespaceId && shard == rolling.number)
        sawContinuation = prior == routed.epoch && term == 3 && data == routed.dataEpoch;
    });
    auto frameReady = [&](uint64_t verified) {
      return port.socketFrameCurrent(writer.root, "empty", 12, verified);
    };
    KJ_REQUIRE(frameReady(2) && !frameReady(1) && !port.socketFrameCurrent(writer.root, "empty", 13, 2));
    auto stopped = NodeFinishReceiver::stopping(port, notice);
    // Wait for the real pre-dispatch barrier while holding the old
    // request. A forward for a term of this home can cross the
    // continuation, and one that arrives afterwards still names this owner.
    auto forward = [&] { return shards.accept(rolling.namespaceId, rolling.number, routed.epoch); };
    auto pending = forward();
    KJ_REQUIRE(!pending.poll(wait), "new dispatch crossed the required stop");
    timer.afterDelay(20 * kj::MILLISECONDS).wait(wait);
    KJ_REQUIRE(!stopped.poll(wait), "partner left before the live request settled");
    // This caller already resolved the old route, but has not started
    // an event. It must not enter behind the quiescence check.
    auto late = port.reserveObject(writer.root, 1, "empty", 12, "v1").wait(wait);
    KJ_REQUIRE(!late.ready && late.status == 409, "late reservation crossed the partner barrier");
    auto frame = port.resumeSocket(writer.root, "empty", 12, "v1");
    KJ_REQUIRE(!frameReady(2) && !frame.poll(wait), "ordinary frame crossed the partner barrier");
    place.hold.finish();
    // The change uploads both before it waits for the request.
    auto outcome = busy.outcomes(2, 2 * kj::SECONDS);
    KJ_REQUIRE(outcome == (std::map<uint8_t, uint8_t>{{41, 0}, {42, 0}}), "a write that is in the bucket was not confirmed",
        outcome[41], outcome[42]);
    busyPlace.hold.finish();
    KJ_REQUIRE(leaver.outcomes(1, kj::SECONDS)[45] == 0);
    leaverPlace.hold.finish();
    KJ_REQUIRE(sleeper.outcomes(2, kj::SECONDS) == (std::map<uint8_t, uint8_t>{{46, 0}, {47, 0}}) &&
        absent.outcomes(1, kj::SECONDS)[48] == 0);
    sleeper.close(7).wait(wait);
    sleeper.close(0).wait(wait);
    absent.close(0).wait(wait);
    timer.afterDelay(20 * kj::MILLISECONDS).wait(wait);
    sleeperPlace.hold.finish();
    absentPlace.hold.finish();
    timer.timeoutAfter(kj::SECONDS, kj::mv(stopped)).wait(wait);
    auto switched = [&]() -> kj::Promise<ShardRoute> {
      for (;;) {
        auto attempt = co_await shards.route(rolling.namespaceId, rolling.number);
        if (attempt.epoch != routed.epoch) co_return attempt;
        co_await timer.afterDelay(5 * kj::MILLISECONDS);
      }
    };
    char asked[13];
    timer.timeoutAfter(3 * kj::SECONDS, retiring.peer->read(kj::arrayPtr(asked, sizeof(asked)).asBytes())).wait(wait);
    KJ_REQUIRE(std::string_view(asked, sizeof(asked)) == little(9, 4) + little(6, 1) + little(1, 8));
    KJ_REQUIRE(parking->transitions->parkedOpen.load() == 1);
    beforeFacetDrain = {};
    auto closeSlot = [&](uint32_t facet) {
      auto name = durableHostName(rolling.namespaceId, retiring.root.objectId, routed.dataEpoch) +
          "/" + std::to_string(facet);
      auto body = little(7, 1) + little(1 + facet, 8) + little(name.size(), 2) + name + std::string(16, 0);
      return little(body.size(), 4) + body;
    };
    auto closed = closeSlot(7) + closeSlot(0);
    retiring.peer->write(kj::arrayPtr(closed.data(), closed.size()).asBytes()).wait(wait);
    auto retiringHome = timer.timeoutAfter(kj::SECONDS, kj::mv(retiringSocket.promise)).wait(wait);
    KJ_REQUIRE(retiringHome.namespaceId == rolling.namespaceId && retiringHome.shard == rolling.number &&
        retiringHome.objectId == retiring.root.objectId && retiringHome.tenant == retiring.root.tenant &&
        retiringHome.dataEpoch == routed.dataEpoch && retiringHome.shardEpoch == routed.epoch);
    lastRelay = nullptr;
    // Calls that wait for the change look again every 10 ms. Busy like the
    // daemon's loop, some of them look in the turns in which the new term
    // arrives. Each must get the home that the shard was opened under.
    std::vector<kj::Promise<ShardRoute>> callers;
    wait.setBusyPollInterval(0);
    KJ_DEFER(wait.setBusyPollInterval(kj::maxValue));
    for (int n = 0; n < 400; ++n) {
      callers.push_back(shards.route(rolling.namespaceId, rolling.number).eagerlyEvaluate(nullptr));
      timer.afterDelay(25 * kj::MICROSECONDS).wait(wait);
    }
    std::map<std::string, unsigned> got;
    for (auto& caller: callers) {
      auto route = caller.wait(wait);
      ++got[std::to_string(route.epoch) + "/" + std::to_string(route.dataEpoch)];
    }
    std::string all;
    for (auto& [home, n]: got) all += home + " x" + std::to_string(n) + "; ";
    KJ_REQUIRE(got.size() == 1 && got.contains("3/2"), "a call got another home of the same object", all.c_str());
    auto warm = timer.timeoutAfter(10 * kj::SECONDS, switched()).wait(wait);
    shards.onShardTaken({});
    KJ_REQUIRE(sawContinuation && warm.kind == ShardRoute::Kind::LOCAL && warm.epoch == 3 && warm.dataEpoch == 2,
        "partner switch broke the live route", warm.status, warm.reason.c_str(), warm.epoch, warm.dataEpoch);
    // The new term has a locator of its own, and the one before goes.
    auto locator = [&](uint64_t number) {
      auto record = objects.get(key(TermKey{rolling, number, TermKey::TERM})).wait(wait);
      return key(termLocator(decodeTerm(record.bytes, expected.format).value()));
    };
    KJ_REQUIRE(objects.exists(locator(3)).wait(wait));
    for (int i = 0; i < 200 && objects.exists(locator(2)).wait(wait); ++i)
      timer.afterDelay(5 * kj::MILLISECONDS).wait(wait);
    KJ_REQUIRE(!objects.exists(locator(2)).wait(wait), "a change of partners left its old locator");
    auto accepted = pending.wait(wait);
    KJ_REQUIRE(accepted.kind == ShardRoute::Kind::LOCAL && accepted.epoch == warm.epoch &&
        accepted.dataEpoch == warm.dataEpoch, "matching call lost at partner barrier", accepted.status);
    auto kept = forward().wait(wait);
    KJ_REQUIRE(kept.kind == ShardRoute::Kind::LOCAL && kept.epoch == warm.epoch && kept.dataEpoch == warm.dataEpoch,
        "sender that kept this owner refused after a partner change", kept.status);
    // Term 1 was another home, whoever owned it.
    KJ_REQUIRE(shards.accept(rolling.namespaceId, rolling.number, 1).wait(wait).status == 409,
        "obsolete forward accepted");
    auto home = [&](const ShardRoute& route) {
      return homeFields(rolling.namespaceId, writer.root.objectId, route.dataEpoch, route.epoch);
    };
    KJ_REQUIRE(home(routed) == home(warm) && home(accepted) == home(routed),
        "new term changed the kernel home");
    auto homeTerm = [&](uint64_t data, uint64_t native) {
      return shards.heldHomeTerm(rolling.namespaceId, rolling.number, data, native);
    };
    KJ_REQUIRE(homeTerm(2, 2) == 3 && !homeTerm(2, 3) && !homeTerm(1, 1) && !homeTerm(3, 3));
    auto previous = writer.root;
    writer.root.shardEpoch = warm.epoch;
    // A socket alone must reinstall the writer before any HTTP request.
    KJ_REQUIRE(!frameReady(2) && frame.wait(wait) == 3 && frameReady(3));
    KJ_REQUIRE(port.socketFacetDatabase(writer.root, 1, "empty", 12, 7) == 1);
    KJ_REQUIRE(shards.acceptHome(rolling.namespaceId, rolling.number, previous.dataEpoch).wait(wait).epoch == 3 &&
        shards.acceptHome(rolling.namespaceId, rolling.number, 1).wait(wait).status == 409);
    auto resumed = writer.reserve(1, 12);
    resumed.hold.sent();
    auto current = shards.dataGrant(rolling).wait(wait);
    Database db{{rolling.namespaceId, writer.root.objectId}, 0};
    timer.timeoutAfter(kj::SECONDS, current->writerAttached(db, 3)).wait(wait);
    KJ_REQUIRE(!port.authorizeSocketOpen(previous, 12, 1).wait(wait) &&
        !port.authorizeSocketOpen(writer.root, 12, 2).wait(wait) &&
        !port.authorizeSocketOpen(writer.root, 13, 1).wait(wait) &&
        port.authorizeSocketOpen(writer.root, 12, 1).wait(wait).has_value());
    auto continued = port.authorizeSocketOpen(writer.root, 12, 1).wait(wait);
    KJ_REQUIRE(continued.has_value() && continued->transitions == control->transitions &&
        continued->transitions->adopt.attempt == 7 && continued->transitions->adopt.accepted);
    relay = nullptr;
    resumed.hold.finish();
    // The object that has written goes on as well. Its process still has both
    // databases open, so nothing is read back from the bucket.
    {
      std::ostringstream lines;
      auto* out = std::cout.rdbuf(lines.rdbuf());
      KJ_DEFER(std::cout.rdbuf(out));
      std::string text;
      auto events = [&](std::string_view name) {
        text = lines.str();
        size_t n = 0;
        for (auto at = text.find(name); at != text.npos; at = text.find(name, at + 1)) ++n;
        return n;
      };
      const std::string_view carried = "\"database-carried\"", refusal = "\"database-not-carried\"";
      // A process closes its database while it is being carried over. The
      // call goes on with the file.
      leaver.root.shardEpoch = warm.epoch;
      test::keptAdopted = [&](const Database&) -> kj::Promise<void> {
        co_await leaver.close(0);
        co_await timer.afterDelay(50 * kj::MILLISECONDS);
      };
      KJ_DEFER(test::keptAdopted = {});
      auto closing = leaver.reserve(1, 16);
      closing.hold.neverSent();
      test::keptAdopted = {};
      KJ_REQUIRE(events(carried) == 1 && !events(refusal), text.c_str());
      leaver.peer = nullptr;
      channel->ended("leaver-16").wait(wait);
      busy.root.shardEpoch = warm.epoch;
      auto again = busy.reserve(1, 15);
      again.hold.sent();
      busy.commit(0, 43);
      busy.commit(7, 44);
      auto later = busy.outcomes(2, 2 * kj::SECONDS);
      KJ_REQUIRE(later == (std::map<uint8_t, uint8_t>{{43, 0}, {44, 0}}), later[43], later[44]);
      again.hold.finish();
      KJ_REQUIRE(events(carried) == 3 && !events(refusal), text.c_str());
      // The one that was closed opens its files again, each when it is used.
      sleeper.root.shardEpoch = warm.epoch;
      auto woken = sleeper.reserve(1, 17);
      woken.hold.sent();
      sleeper.firstOpen = 101;
      KJ_REQUIRE(sleeper.reopen(0) == 1 && events(carried) == 4);
      sleeper.commit(0, 49);
      KJ_REQUIRE(sleeper.outcomes(1, 2 * kj::SECONDS)[49] == 0);
      KJ_REQUIRE(sleeper.reopen(7) == 1 && events(carried) == 5 && !events(refusal), text.c_str());
      sleeper.commit(7, 50);
      KJ_REQUIRE(sleeper.outcomes(1, 2 * kj::SECONDS)[50] == 0);
      woken.hold.finish();
      // What is in the bucket after that is the whole database, for whoever
      // knows nothing else.
      busy.peer = nullptr;
      channel->ended("busy-15").wait(wait);
      sleeper.peer = nullptr;
      channel->ended("sleeper-17").wait(wait);
      auto page = ltx::pageChecksum(1, EmptyWriter::pageAfter(2));
      for (auto& [object, number]: {std::pair{&busy, 7u}, {&busy, 0u}, {&sleeper, 7u}, {&sleeper, 0u}}) {
        Database written{{rolling.namespaceId, object->root.objectId}, number ? 1u : 0u};
        KJ_REQUIRE(current->drainWriter(written, 3).wait(wait) == 2);
        auto slot = std::make_shared<ProbeSlot>();
        slot->term = 3;
        std::optional<FacetName> facet;
        if (number) facet = FacetName{0, "room"};
        auto read = current->measureDatabase({written, 3, 4096, slot, facet, {}}).wait(wait);
        KJ_REQUIRE(read.position.through == 2 && read.pageCount == 1 &&
            read.position.checksum == ltx::databaseChecksum(4096, std::vector<uint64_t>{page}), number);
      }
    }
    // A late fence cannot close a continued home. Losing the current
    // grant must ask the idle actor to close without another dispatch.
    char request[13];
    auto close = idle.peer->read(kj::arrayPtr(request, sizeof(request)).asBytes());
    shards.fenceOwner(rolling.namespaceId, rolling.number, routed.epoch);
    KJ_REQUIRE(!close.poll(wait));
    shards.fenceOwner(rolling.namespaceId, rolling.number, warm.epoch);
    KJ_REQUIRE(!frameReady(3) && !port.resumeSocket(writer.root, "empty", 12, "v1").wait(wait),
        "socket followed a lost term");
    timer.timeoutAfter(kj::SECONDS, kj::mv(close)).wait(wait);
    KJ_REQUIRE(std::string_view(request, sizeof(request)) == little(9, 4) + little(6, 1) + little(1, 8));
    retiring.peer = nullptr;
    channel->ended("retiring-14").wait(wait);
    idle.peer = nullptr;
    channel->ended("idle-13").wait(wait);
    writer.peer = nullptr;
    channel->ended("empty-12").wait(wait);
    // Another owner has written since. The process still has the closed file
    // of its own time, and never gets to see it again.
    {
      auto create = [&](std::string name, std::string bytes) {
        KJ_REQUIRE(objects.createOnce(std::move(name), std::move(bytes)).wait(wait).created);
      };
      create(key(TermKey{rolling, 3, TermKey::END}), encodeEnd({rolling, 3, self, EndMark::RELEASED}, expected.format));
      create(key(TermKey{rolling, 4, TermKey::TERM}),
          encodeTerm({rolling, 4, peer, "other", std::string(32, 'f'), {}, 0}, expected.format));
      Database moved{{rolling.namespaceId, absent.root.objectId}, 0};
      create(key(FileKey{moved, {File::CUT, 2, 2, 4}}), state::formatOnlyBody(expected.format));
      std::string log, bytes(4096, 'q');
      auto format = ltx::codec().outputFormat();
      auto before = ltx::pageChecksum(1, EmptyWriter::pageAfter(1));
      auto sum = ltx::databaseChecksum(4096, std::vector<uint64_t>{before});
      ltx::codec().write({format.version, format.flags, 4096, 1, 2, 2, sum, 1000},
          ltx::replacePage(sum, before, ltx::pageChecksum(1, bytes)),
          [&](const ltx::Page& emit) { emit(1, bytes); }, [&](std::string_view chunk) { log += chunk; });
      create(key(FileKey{moved, {File::SMALL_LOG, 2, 2, 4}}), log);
      create(key(TermKey{rolling, 4, TermKey::END}), encodeEnd({rolling, 4, peer, EndMark::RELEASED}, expected.format));
      auto back = shards.route(rolling.namespaceId, rolling.number).wait(wait);
      KJ_REQUIRE(back.kind == ShardRoute::Kind::LOCAL && back.epoch == 5 && back.dataEpoch == 5, back.epoch, back.status);
      absent.root.shardEpoch = absent.root.dataEpoch = back.epoch;
      absent.firstOpen = 101;
      auto returned = absent.reserve(1, 18);
      returned.hold.sent();
      KJ_REQUIRE(absent.reopen(0) == 2, "opened the file from before another owner's write");
      absent.peer = nullptr;
      returned.hold.finish();
      channel->ended("absent-18").wait(wait);
    }

    // Membership can also change between S2 selection and dispatch.
    // The first proposal must not be sent with the stale partner set.
    // The exact same routed request can choose again before dispatch.
    Shard changing{scope.namespaceId, scope.number + 3};
    old.shard = changing;
    auto published = encodeEnd({changing, 1, peer, EndMark::RELEASED}, expected.format);
    KJ_REQUIRE(objects.createOnce(key(TermKey{changing, 1, TermKey::TERM}),
        encodeTerm(old, expected.format)).wait(wait).created);
    KJ_REQUIRE(objects.createOnce(key(TermKey{changing, 1, TermKey::END}), published).wait(wait).created);
    routeProbe.protectAt = routeProbe.scans + 2;
    routeProbe.beforeDispatch = [&]() -> kj::Promise<void> {
      auto joining = memberRecordJson({"third", "127.0.0.1:4568", "draining", "three",
          2, 1, 1, 1, 0, INTER_NODE_GENERATION});
      for (auto name: {memberRegistrationKey("third", 2), memberHeartbeatKey("third", 2),
          memberDrainKey("third", 2)}) {
        auto put = co_await objects.createOnce(name, joining);
        KJ_REQUIRE(put.created);
      }
    };
    auto changed = shards.route(changing.namespaceId, changing.number).wait(wait);
    KJ_REQUIRE(changed.kind == ShardRoute::Kind::LOCAL && changed.epoch == 2,
        "stale membership escaped as a routing error", changed.status, changed.reason.c_str());
    auto fresh = shards.dataGrant(changing).wait(wait);
    auto updated = fresh->terms({});
    auto next = updated.tip(changing).wait(wait);
    KJ_REQUIRE(next.term.has_value() && next.term->number == 2 && next.term->partners.size() == 2);
    // Maintenance can outlive both the partner monitor and the foreground
    // grant. With no installed openings, release the partnered winners
    // retained by CONTROL, including a create cancelled before adoption.
    Shard unserved{scope.namespaceId, scope.number + 4};
    TermRecord sent{unserved, 1, self, "one", std::string(32, 'e'), {peer.nodeId, "third"}, 1};
    {
      auto writer = shards.dataGrant(unserved).wait(wait);
      // One read answers all who asked before it began. Who asks later gets a later one.
      unsigned listings = 0;
      std::vector<kj::Promise<std::vector<Member>>> late;
      BucketMembers members(objects, expected.format, self, 60, 1000,
          [] { return BucketMembers::Recovery{}; }, [&](const auto&) -> kj::Promise<void> {
        if (++listings == 1) for (int i = 0; i < 30; ++i) late.push_back(members.read(unserved));
        return kj::READY_NOW;
      });
      std::vector<kj::Promise<std::vector<Member>>> asked;
      for (uint32_t n = 0; n < 30; ++n) asked.push_back(members.read({scope.namespaceId, n}));
      for (auto& answer: asked) KJ_REQUIRE(kj::mv(answer).wait(wait).size() == 3);
      KJ_REQUIRE(late.size() == 30);
      for (auto& answer: late) KJ_REQUIRE(kj::mv(answer).wait(wait).size() == 3);
      KJ_REQUIRE(listings == 2, "a question took an older answer or a read of its own", listings);
      auto snapshot = members.read(unserved).wait(wait);
      KJ_REQUIRE(listings == 3, listings);
      NodeClaim claim{registry, [](const TermRecord&) { return false; }};
      claim.begin(sent);
      Hold hold;
      claim.afterCreate = [&](const TermRecord& term) -> kj::Promise<void> {
        KJ_REQUIRE(term == sent);
        hold.entered.fulfiller->fulfill();
        co_await kj::mv(hold.gate.promise);
      };
      auto terms = writer->terms(members.bind(unserved, claim.checks()));
      auto inFlight = terms.propose(sent, snapshot).eagerlyEvaluate(nullptr);
      timer.timeoutAfter(2 * kj::SECONDS, kj::mv(hold.entered.promise)).wait(wait);
    }
    shards.dropAll("maintenance probe");
    membership.members.erase(peer.nodeId);
    maintaining = true;
    shards.releaseAll(monotonicTimeMs() + 10000).wait(wait);
    for (const auto& winner: {sent, *next.term}) {
      auto end = objects.get(key(TermKey{winner.shard, winner.number, TermKey::END})).wait(wait);
      KJ_REQUIRE(end.status == 200 && end.bytes == encodeEnd(
          {winner.shard, winner.number, self, EndMark::RELEASED}, expected.format), "missed partnered winner");
    }
    KJ_REQUIRE(port.stop(0).wait(wait));
    return;
  }
  if (remote || autonomous || mode == "data-port-finish") {
    auto members = registerOwner(wait, objects, expected.format);
    if (remote) {
      for (unsigned stage = 0; stage < 3; ++stage) {
        connectHolder(port);
        takeoverTest(io, objects, *grant, members, expected.format, registry, catalog.pins,
            false, namespaces.probe, &port, expected.clusterId, true);
        port.setMembers(membership);
        std::cout << "retry" << std::endl;
      }
      connectHolder(port);
    }
    // It breaks the namespace between two steps. That shows only while each step reads it, for want of the notices.
    if (!remote) {
      roundsClock += 15001;
      noticesReadable = false;
    }
    takeoverTest(io, objects, *grant, members, expected.format, registry, catalog.pins, false, namespaces.probe,
        remote ? &port : nullptr, expected.clusterId, false, autonomous);
    noticesReadable = true;
    KJ_REQUIRE(port.stop(0).wait(wait));
    grant.reset();
    instance = nullptr;
    if (remote) std::cout << "retry" << std::endl;
    else takeoverJournal(wait, root, objects, expected.format, false);
    // Keep this membership epoch and the exact winning proposal. Replace
    // the entire log loop and reopen the worker's private journal.
    DurableShards replacement({"owner"}, config, network, timer, membership, [] { return false; });
    DurableLogPort nextPort({"owner", "one", root, {}}, config, timer, membership, lease, {&auth});
    bindFixture(replacement, nextPort, alarms, hooks);
    nextPort.start(1).wait(wait);
    auto fresh = replacement.dataGrant(scope).wait(wait);
    if (remote) connectHolder(nextPort);
    takeoverTest(io, objects, *fresh, members, expected.format, registry, catalog.pins, true, namespaces.probe,
        remote ? &nextPort : nullptr, expected.clusterId);
    KJ_REQUIRE(nextPort.stop(0).wait(wait));
    if (remote) settlementRestoreTest(wait, objects, expected);
    return;
  }
  if (bucket) {
    if (channel) {
      routeWriter(wait, objects, shards, *grant, routeProbe, membership, expected.format);
      KJ_REQUIRE(catalog.pins == 1);
      logWriter(wait, timer, port, *grant, *channel, namespaces, catalog, shards, expected, root);
      auto delayed = registry->begin(scope, term);
      shards.fenceOwner(scope.namespaceId, scope.number, 1);
      KJ_REQUIRE(!catalog.pins && !registry->valid(delayed, scope, term) && !shards.heldCount() &&
          !shards.heldShardEpoch(scope.namespaceId, scope.number) &&
          shards.accept(scope.namespaceId, scope.number, 1).wait(wait).status == 409 &&
          shards.route(scope.namespaceId, scope.number).wait(wait).kind == ShardRoute::Kind::REFUSE);
      KJ_REQUIRE(port.stop(0).wait(wait));
      return;
    }
    // With old rounds. The first step renews them, and none asks for itself.
    // Only the retry of an open term proves once more that it is the owner.
    roundsClock += 15001;
    noticesReadable = !race;  // without the notices a step sees the mark by itself
    reads = renewals = 0;
    firstTerm(wait, timer, objects, *grant, expected.format, registry, race ? &receipts : nullptr);
    if (race) {
      if (!registry->isNamespaceDeleted(scope.namespaceId)) {
        KJ_REQUIRE(catalog.pins == 1);
        receipts.wait("namespace-pinned");
      }
      KJ_REQUIRE(!terms.active(scope).wait(wait));
      KJ_REQUIRE(registry->isNamespaceDeleted(scope.namespaceId) && !catalog.pins);
      refused(shards.dataGrant(scope), wait);
      receipts.wait("namespace-relinquished");
      KJ_REQUIRE(port.stop(0).wait(wait));
      return;
    }
    KJ_REQUIRE(reads == 2 && renewals == 1 && catalog.pins == 1, reads, renewals);
    if (opening) {
      firstDatabase(wait, objects, shards, *grant, dispatch, writer ? io.lowLevelProvider.get() : nullptr,
          rotate ? registry : nullptr, mode, root, timer);
      KJ_REQUIRE(!catalog.pins && registry->isNamespaceDeleted(scope.namespaceId) == (!loss && !restart));
      KJ_REQUIRE(port.stop(0).wait(wait));
      if (mode == "data-port-fenced" || restart) {
        // End the log thread and file worker. The replacement has only
        // the original stack and bucket, with a fresh registration.
        auto old = std::weak_ptr(grant->uploadBudget());
        grant.reset();
        instance = nullptr;
        KJ_REQUIRE(old.expired(), "original owner account survived teardown");
        registerNode(2);
        auto freshRegistry = std::make_shared<NamespaceRevocations>();
        catalog::NamespaceDispatch freshDispatch(namespaces, catalog, *freshRegistry);
        DurableShards replacement({"owner"}, config, network, timer, membership, [] { return false; });
        DurableLogPort nextPort({"owner", "two", root, {}}, config, timer, membership, lease, {&auth});
        DataHooks nextHooks{expected, marker, freshDispatch, catalog, recovery, {}};
        std::function<void(NodeGrant&)> route;
        if (mode == "data-port-resume") {
          membership.instance = "two";
          membership.grantedTtlSeconds = 60;
          membership.livenessGraceMs = 1000;
          routeProbe.afterDispatch = &namespaces.probe;
          auto inputs = std::make_shared<RouteInputs>(RouteInputs{2 * kj::SECONDS});
          test::observeListing = [&](const ObjectListing& listing) { return routeProbe.observe(listing); };
          route = routeRestartTest(wait, objects, expected, root, scope, replacement,
              *inputs, [&] { routeProbe.failAt = routeProbe.scans + 2; }, catalog.refusePin);
          nextHooks.routes = std::move(inputs);
        }
        bindFixture(replacement, nextPort, alarms, std::move(nextHooks));
        if (route) channel = writerChannels(nextPort);
        nextPort.start(2).wait(wait);
        auto fresh = replacement.dataGrant(scope).wait(wait);
        if (route) {
          route(*fresh);
          // Open a second shard through LOG in this registration. Unlike
          // the explicitly released CONTROL producer, its original process
          // and outstanding holds are all accounted for on LOG.
          EmptyWriter writer{io, nextPort, *channel};
          auto& shard = writer.shard;
          auto acquire = [&] { return replacement.route(shard.namespaceId, shard.number).wait(wait); };
          auto first = acquire();
          KJ_REQUIRE(first.kind == ShardRoute::Kind::LOCAL && first.nodeEpoch == 2 && first.epoch == 1);
          auto prior = fresh->uploadBudget();
          auto owner = replacement.dataGrant(shard).wait(wait);
          auto old = owner->terms({}).latest(shard).wait(wait).value();
          writer.launch(12);
          auto request = writer.reserve(2, 12);
          auto relay = nextPort.holdConnection(writer.root, "empty", 12);
          KJ_REQUIRE(!nextPort.authorizeSocketOpen(writer.root, 12, 1).wait(wait));
          Database emptyDb{{shard.namespaceId, writer.root.objectId}, 0};
          auto account = prior;
          auto freeBudget = [&] {
            return bool(account->reserve(emptyDb, writer.root.shardEpoch, 4ull << 30));
          };
          KJ_REQUIRE(freeBudget());
          request.hold.sent();
          writer.attach(true);
          writer.peer = nullptr;
          channel->ended("empty-12").wait(wait);
          KJ_REQUIRE(!freeBudget(), "skipped grant lost before re-registration");
          // Re-register without replacing LOG. The new registration is
          // installed only after every writer of the earlier one has ended,
          // with an account and inventory rebuilt from the journals.
          auto rotated = kj::newPromiseAndFulfiller<void>();
          nextPort.listen({.epochWritten = [&](uint64_t n) {
            if (n == 3) rotated.fulfiller->fulfill();
          }});
          auto written = rotated.promise.fork();
          auto again = memberRecordJson({"owner", "127.0.0.1:1234", "active", "two", 3, 3, 3, 1, 0, INTER_NODE_GENERATION});
          KJ_REQUIRE(objects.createOnce(memberRegistrationKey("owner", 3), again).wait(wait).created);
          KJ_REQUIRE(objects.createOnce(memberHeartbeatKey("owner", 3), again).wait(wait).created);
          registerNode(3);
          nextPort.setNodeEpoch(3);
          auto blocked = [&] {
            auto installed = written.addBranch().then([] { return true; })
                .exclusiveJoin(timer.afterDelay(300 * kj::MILLISECONDS).then([] { return false; })).wait(wait);
            KJ_REQUIRE(!installed && !replacement.heldShardEpoch(shard.namespaceId, shard.number) &&
                !objects.exists(key(TermKey{scope, 3, TermKey::TERM})).wait(wait) &&
                !objects.exists(key(TermKey{shard, 2, TermKey::TERM})).wait(wait),
                "a registration was installed while a writer of the earlier one was in use");
          };
          KJ_REQUIRE(!owner->live() && !catalog.pins);
          blocked();  // A request still owns the reaped generation.
          request.hold.finish();
          blocked();  // The independent connection hold still owns the slot.
          relay = nullptr;
          timer.timeoutAfter(5 * kj::SECONDS, written.addBranch()).wait(wait);
          nextPort.listen({});
          auto won = acquire();
          KJ_REQUIRE(won.kind == ShardRoute::Kind::LOCAL && won.epoch == 2 && won.dataEpoch == 2 &&
              won.nodeEpoch == 3, won.code.c_str(), won.reason.c_str());
          auto current = replacement.dataGrant(shard).wait(wait);
          auto terms = current->terms({});
          auto winner = terms.latest(shard).wait(wait).value();
          // The earlier account went with its writers. The rebuilt one
          // holds no charge for the grant the ended generation skipped.
          account = current->uploadBudget();
          KJ_REQUIRE(account != prior && winner.owner.nodeEpoch == 3 &&
              terms.ended(shard, 1).wait(wait) && !terms.ended(shard, 2).wait(wait));
          KJ_REQUIRE(freeBudget(), "old registration retained the skipped grant");
          writer.launch(13);
          KJ_REQUIRE(!nextPort.reserveObject(writer.root, 2, "empty", 13, "v1").wait(wait).ready);
          writer.root.dataEpoch = writer.root.shardEpoch = 2;
          auto nextRequest = writer.reserve(3, 13);
          nextRequest.hold.neverSent();
          // Late generation-12 cleanup cannot discard the new writer.
          channel->ended("empty-12").wait(wait);
          auto live = writer.reserve(3, 13);
          auto activeRelay = nextPort.holdConnection(writer.root, "empty", 13);
          live.hold.sent();
          writer.attach(true);
          live.hold.finish();
          writer.peer = nullptr;
          channel->ended("empty-13").wait(wait);
          refused(current->drainWriter(emptyDb, 2), wait);
          KJ_REQUIRE(!freeBudget(), "skipped grant lost before live drain");
          activeRelay = nullptr;
          KJ_REQUIRE(current->drainWriter(emptyDb, 2).wait(wait) == 0 &&
              freeBudget(), "live drain retained the skipped grant");
          current->release(2);
          std::cout << "ox-rotated " << old.nonce << " " << winner.nonce << std::endl;
          KJ_REQUIRE(!catalog.pins && nextPort.stop(0).wait(wait));
          return;
        }
        if (restart) {
          ownerRestartTest(wait, timer, objects, *fresh, expected, root, scope, freshRegistry,
              mode == "data-port-release" || mode == "data-port-tail-release", retained);
          KJ_REQUIRE(!catalog.pins && nextPort.stop(0).wait(wait));
          return;
        }
        auto restored = fresh->retainedOwners();
        KJ_REQUIRE(bool(restored) && restored->streams.size() == 1, "lost retained owner on startup");
        auto& stream = restored->streams.front();
        auto& saved = stream.evidence;
        auto length = ownerRecordBytes(std::filesystem::file_size("second.frames"));
        const Database db{{scope.namespaceId, "0000000000000003" + std::string(48, 'f')}, 0};
        KJ_REQUIRE(saved.database == db &&
            saved.term == term && saved.published == 2 && saved.exposed == 3 && !saved.settled &&
            stream.shard == scope.number && stream.bytes == std::vector<uint64_t>{length},
            "wrong recovered owner position");
        auto budget = fresh->uploadBudget();
        constexpr uint64_t limit = 4ull << 30;
        KJ_REQUIRE(!budget->reserve(saved.database, term, limit - length + 1) &&
            budget->reserve(saved.database, term, limit - length) != nullptr, "restart lost the owner charge");
        KJ_REQUIRE(nextPort.stop(0).wait(wait));
      }
      return;
    }
  }
  KJ_REQUIRE(grant->adopt(term, registry->begin(scope, term), [] { return true; }).wait(wait) && catalog.pins == 1);
  grant->release(term);
  KJ_REQUIRE(!catalog.pins);
  if (!bucket) {
    auto key = state::key(state::RetiredNodeKey{"retired"});
    objects.put(key, encodeRetirement({"wrong", "lost", "operator", 1}, expected.format)).wait(wait);
    refused(terms.declaredLost("retired"), wait);
    KJ_REQUIRE(!terms.retirementSeen("retired"), "malformed retirement entered the view");
    objects.put(key, encodeRetirement({"retired", "lost", "operator", 1}, expected.format)).wait(wait);
    auto secondGrant = shards.dataGrant(scope).wait(wait);
    KJ_REQUIRE(secondGrant->terms({}).declaredLost("retired").wait(wait) && terms.retirementSeen("retired"),
        "separate node grants did not share retirement");
  }
  auto earlierBudget = grant->uploadBudget();
  auto earlierInventory = grant->retainedOwners();
  auto databases = std::filesystem::path(root) / "do" / rootNamespaceUniqueKey(scope.namespaceId);
  std::filesystem::create_directories(databases);
  std::ofstream(databases / "earlier.sqlite") << "old";
  registerNode(2);
  port.setNodeEpoch(2);
  KJ_REQUIRE(!grant->live());
  refused(terms.checkMarker(), wait);
  timer.timeoutAfter(5 * kj::SECONDS, kj::mv(next.promise)).wait(wait);
  auto fresh = shards.dataGrant(scope).wait(wait);
  KJ_REQUIRE(fresh->live() && reads == 3, reads);
  if (!bucket) {
    KJ_REQUIRE(fresh->terms({}).retirementSeen("retired"), "rotation forgot retirement");
  }
  // A later registration of the daemon rebuilds both from the journals,
  // as a daemon start does, instead of carrying the earlier ones over.
  KJ_REQUIRE(bool(earlierBudget) && bool(earlierInventory) &&
      bool(fresh->uploadBudget()) && fresh->uploadBudget() != earlierBudget &&
      bool(fresh->retainedOwners()) && fresh->retainedOwners() != earlierInventory &&
      fresh->retainedOwners()->streams.size() == earlierInventory->streams.size(),
      "registration kept the earlier node owner account");
  KJ_REQUIRE(!std::filesystem::exists(databases), "kept database files of the earlier registration");
  if (proof) {
    refused(port.departureInventory(self), wait);
    refused(proof->verify(previous), wait);
    fresh->handover(previous).wait(wait).verify(previous).wait(wait);
  }
  namespaces.marked = true;
  // Marked, and no notice came yet. A create under what the rounds know still
  // reads the registration afterwards, so its term never opens.
  bool created = false;
  KJ_REQUIRE(fresh->terms({}).active(scope).wait(wait));
  KJ_REQUIRE(!dispatch.createTerm(scope, fresh->registration().tenantId, [&]() -> kj::Promise<bool> {
    created = true;
    return true;
  }, true).wait(wait) && created && registry->isNamespaceDeleted(scope.namespaceId), "opened in a deleted namespace");
  TermChecks doubt;
  doubt.ask = true;
  KJ_REQUIRE(kj::runCatchingExceptions([&] {
    KJ_REQUIRE(!fresh->terms(std::move(doubt)).active(scope).wait(wait));
  }) == kj::none);
  refused(shards.dataGrant(scope), wait);
  if (!bucket) {
    // The blue namespace remains revoked. Check local retirement on
    // a separate live namespace so deletion cannot mask a stale grant.
    namespaces.marked = false;
    catalog.other = Catalog::load(otherScope, "red");
    auto& ns = namespaces.other.emplace(namespaces.record);
    ns.namespaceId = otherScope.namespaceId;
    ns.tenantId = "red";
    auto red = shards.dataGrant(otherScope).wait(wait);
    KJ_REQUIRE(red->live());
    auto key = state::key(state::RetiredNodeKey{self.nodeId});
    objects.put(key, encodeRetirement({self.nodeId, "lost", "operator", 2}, expected.format)).wait(wait);
    KJ_REQUIRE(!red->terms({}).declaredLost(self.nodeId).wait(wait), "asked although the last round is fresh");
    roundsClock += 15001;
    retired = true;
    auto observing = red->terms({});
    refused(observing.declaredLost(self.nodeId), wait);
    KJ_REQUIRE(!red->live() && !fresh->live(), "retired node retained a grant");
    refused(shards.dataGrant(otherScope), wait);
  }
  KJ_REQUIRE(port.stop(0).wait(wait) && !fresh->live());
}

}  // namespace coworkerd::data
