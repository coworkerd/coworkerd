#include "deployment-handoff.h"
#include "state/bucket-changes.h"

#include <iostream>
#include <stdexcept>

template class coworkerd::state::BucketChanges<coworkerd::ObjectStore>;

namespace {
using namespace coworkerd;
using namespace coworkerd::catalog;
using namespace coworkerd::state;
const std::string A(16, 'a'), B(16, 'b'), ns(64, 'a'), second(64, 'b');
const std::string hit = "hit.example.org", miss = "miss.example.org";
const ChangeKey a2{A, 2}, b2{B, 2};

void check(bool condition, const char* why) {
  if (!condition) throw std::runtime_error(why);
}
template <typename T>
void rejected(kj::WaitScope& wait, kj::Promise<T> op) {
  try {
    op.wait(wait);
  } catch (const kj::Exception&) {
    return;
  }
  throw std::runtime_error("expected rejection");
}

struct Objects {
  std::map<std::string, std::string> records;
  std::optional<ObjectResponse> response;
  std::optional<ObjectListingPage> page;
  bool lose = false, cycle = false;
  unsigned puts = 0, gets = 0, pages = 0, removes = 0;

  kj::Promise<CreateResult> createOnce(std::string name, std::string bytes) {
    ++puts;
    bool created = records.emplace(name, bytes).second;
    if (lose) {
      auto e = storageFailure(kj::Exception::Type::FAILED, kj::str("lost reply"));
      markWriteOutcomeUnknown(e);
      kj::throwFatalException(kj::mv(e));
    }
    co_return CreateResult{created, created ? 200u : 412u};
  }
  kj::Promise<ObjectResponse> get(std::string name) {
    ++gets;
    if (response) co_return *response;
    if (records.contains(name)) co_return ObjectResponse{200, records.at(name)};
    co_return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
  }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit,
      std::string token, std::string delimiter, std::string startAfter) {
    ++pages;
    check(delimiter.empty(), "nonflat listing");
    if (page) co_return *page;
    ObjectListingPage result;
    if (cycle) {
      check(pages <= 3, "continued beyond token cycle");
      result.nextToken = token == "A" ? "B" : "A";
      co_return result;
    }
    for (auto& [name, bytes]: records) {
      if (!name.starts_with(prefix) || name <= startAfter || "after:" + name <= token) continue;
      if (result.objects.size() == limit) {
        result.nextToken = "after:" + result.objects.back().key;
        break;
      }
      result.objects.push_back({name, 10, {}, bytes.size(), 100});
    }
    co_return result;
  }
  kj::Promise<ObjectResponse> remove(std::string name) {
    ++removes;
    if (response) co_return *response;
    records.erase(name);
    co_return ObjectResponse{204, {}};
  }
};

void transport(kj::WaitScope& wait) {
  Objects io;
  unsigned checks = 0;
  bool held = true;
  BucketChanges bucket(io, [&]() -> kj::Promise<void> {
    ++checks;
    KJ_REQUIRE(held, "writer withdrawn");
    co_return;
  });
  PagedChangeStore changes(bucket, 1);
  ChangeKey a1{A, 1};
  Change change{{{"a", 1}}, {}, {}};
  auto name = key(a1);
  check(ObjectStore::stateKey(changesPrefix(), true) && ObjectStore::stateKey(writerPrefix(A), true) &&
      ObjectStore::stateKey(name, false) && ObjectStore::stateKey(key(ChangeKey{A, MAX_COUNTER}), false),
      "change path rejected by object store");
  io.lose = true;
  appendChange(changes, a1, change).wait(wait);
  check(io.puts == 1 && io.gets == 1 && checks == 1 && io.records.at(name) == encodeChange(change),
      "lost reply left publication unverified");
  io.lose = false;
  check(!bucket.createOnce(name, "different").wait(wait) && io.records.at(name) == encodeChange(change),
      "collision replaced record");
  appendChange(changes, a2, change).wait(wait);
  check(bucket.listPage(writerPrefix(A), 1, {}, name).wait(wait).objects.at(0).key == key(a2),
      "seek lost exclusive bound");
  auto before = io.pages;
  rejected(wait, bucket.listPage("other/", 1, {}, {}));
  rejected(wait, bucket.listPage(changesPrefix(), 1, "token", name));
  rejected(wait, bucket.listPage(writerPrefix(B), 1, {}, name));
  check(io.pages == before, "dispatched invalid range");
  for (auto names: {std::vector{name, name}, std::vector{key(a2), name}, std::vector{key(b2)}}) {
    io.page.emplace();
    for (auto& item: names) io.page->objects.push_back({item});
    rejected(wait, bucket.listPage(writerPrefix(A), 2, {}, {}));
  }
  io.page.emplace();
  io.page->objects = {{name}, {key(a2)}};
  rejected(wait, bucket.listPage(changesPrefix(), 1, {}, {}));
  io.page->commonPrefixes.push_back(writerPrefix(A));
  rejected(wait, bucket.listPage(changesPrefix(), 2, {}, {}));
  io.page.reset();
  check(!changes.read(b2).wait(wait), "missing record present");
  for (auto r: {ObjectResponse{404, "unknown"}, ObjectResponse{503, "<Error><Code>NoSuchKey</Code></Error>"},
                 ObjectResponse{206, encodeChange(change)}}) {
    io.response = r;
    rejected(wait, bucket.read(name));
    rejected(wait, bucket.remove(name));
  }
  io.response = ObjectResponse{200, "<Error/>"};
  rejected(wait, bucket.remove(name));
  io.response = ObjectResponse{500, ""};
  rejected(wait, bucket.remove(name));
  io.response = ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
  bucket.remove(name).wait(wait);
  io.response.reset();
  BucketChanges readOnly(io);
  held = false;
  auto puts = io.puts, removes = io.removes, gets = io.gets;
  rejected(wait, readOnly.createOnce(name, {}));
  rejected(wait, readOnly.remove(name));
  rejected(wait, bucket.createOnce(key(b2), {}));
  rejected(wait, changes.prune(80));
  held = true;
  auto other = key(NamespaceKey{ns, false});
  rejected(wait, bucket.createOnce(other, {}));
  rejected(wait, bucket.read(other));
  rejected(wait, bucket.remove(other));
  check(puts == io.puts && removes == io.removes && gets == io.gets, "crossed writer or key boundary");
  changes.prune(80).wait(wait);
  check(io.records.empty() && io.removes == removes + 2, "missed expired entry");
  io.cycle = true;
  io.pages = 0;
  PagedChangeStore scan(readOnly, 1, 1);
  check(!scan.discoverStep().wait(wait) && !scan.discoverStep().wait(wait), "published partial listing");
  rejected(wait, scan.discoverStep());
  check(io.pages == 3, "cycle did not stop at first repeat");
}

struct Registrations final: NamespaceReader, TenantAccess {
  data::NamespaceRevocations revoked;
  NamespaceDispatch dispatch{*this, *this, revoked};
  kj::Promise<Lookup> byId(std::string) override { KJ_UNREACHABLE; }
  void pin(const Tenant&) override { KJ_UNREACHABLE; }
  void unpin(std::string) override { KJ_UNREACHABLE; }
  unsigned reads = 0;
  kj::Promise<void>* pause = nullptr;
  kj::Promise<std::optional<NamespaceRegistration>> registration(std::string id) override {
    if (++reads == 4 && pause) co_await *pause;
    co_return NamespaceRegistration{id, "a", NamespaceRegistration::DATABASE, 1024, 1};
  }
  kj::Promise<bool> deleted(std::string) override { return false; }
};

struct Cache final: DeploymentInvalidation {
  bool paused = true;
  std::map<std::string, bool> answers;
  std::string filling;
  std::vector<std::string> released;
  unsigned gaps = 0;
  bool gap() noexcept override {
    ++gaps;
    answers.clear();
    filling.clear();
    return !paused;
  }
  bool forget(const std::string& id) noexcept {
    answers.erase(id);
    if (filling == id) filling.clear();
    return !paused;
  }
  bool hostname(const std::string& host) noexcept override { return forget(host); }
  bool binding(const std::string& id) noexcept override { return forget(id); }
  void release(const std::string& id) noexcept override { released.push_back(id); }
};

ProgressSummary report(const DeploymentProgress& progress) {
  return deploymentSummary(progress, 10, 500, {2, "digest"}).value();
}

void delivery(kj::WaitScope& wait, bool claim) {
  Objects io;
  BucketChanges bucket(io);
  PagedChangeStore changes(bucket, 1);
  for (auto at: {ChangeKey{A, 1}, ChangeKey{B, 1}}) io.records[key(at)] = "never replay";
  auto heads = startAtHeads(changes).wait(wait);
  check(heads == Cursor{{A, 1}, {B, 1}} && io.gets == 0, "startup replayed history");
  DeploymentProgress progress(heads);
  MemberRecord east{"east", {}, "active", "boot", 1};
  auto confirmed = [&](const ChangeKey& key) {
    ObservedProgress observation{{"east", "boot", 1}, false, 0, 1, report(progress)};
    return checkDeployment(key, "cold", {&east, 1}, true, {{"east", observation}}, 1, 10, false).confirmed;
  };
  Registrations registrations;
  Cache cache;
  auto a = registrations.revoked.watch(ns), b = registrations.revoked.watch(second);
  auto first = claim ? hit : ns, last = claim ? miss : second;
  cache.answers = {{first, true}, {last, false}, {"other", true}};
  cache.filling = last;
  auto gate = kj::newPromiseAndFulfiller<void>();
  registrations.pause = &gate.promise;
  auto term = createNamespaceTerm(registrations.dispatch.checkedReader(), ns, "a", []() -> kj::Promise<bool> { return true; });
  check(!term.poll(wait) && registrations.reads == 4, "not waiting for last term check");

  auto old = progress.begin("loading");
  auto candidate = std::make_shared<LoadedTenant>();
  candidate->manifest.tenantId = "loading";
  candidate->manifest.status = "active";
  candidate->manifest.revision = 9;
  if (claim) candidate->manifest.hostnames[miss] = {std::string(32, 'a'), 1};
  else candidate->manifest.databases["db"].id = ns;
  check(progress.track(old, candidate->manifest), "untracked initial check");
  Change entry;
  (claim ? entry.claimedHostnames : entry.deletedNamespaces) = {first, last};
  io.records[key(a2)] = encodeChange(entry);
  io.records[key(b2)] = encodeChange(Change{{{"cold", 2}}, {}, {}});
  auto version = progress.batchVersion();
  ChangeReader reader(changes, heads, [&](Changes part) -> kj::Promise<void> {
    auto reads = deliverChanges(progress, registrations.dispatch, cache, version, std::move(part));
    KJ_REQUIRE(reads.has_value(), "invalidation paused");
    check(reads->empty(), "loaded cold tenant");
    version = progress.batchVersion();
    co_return;
  });
  rejected(wait, reader.poll(8, false, false));
  check(reader.pending() && reader.applied() == Cursor{{A, 1}, {B, 2}} &&
      !confirmed(a2) && confirmed(b2), "writers blocked or advanced together");
  if (!cache.filling.empty()) cache.answers[cache.filling] = true;
  check(cache.answers.size() == 1 && cache.answers.contains("other"), "stale hit, miss or late fill");
  check(claim ? cache.released.empty() : cache.released == std::vector{ns, second}, "release not started");
  check(registrations.revoked.isNamespaceDeleted(ns) == !claim &&
      registrations.revoked.isNamespaceDeleted(second) == !claim, "missed node-wide revocation");
  gate.fulfiller->fulfill();
  check(term.wait(wait) == claim, "deletion failed to fence last term read");
  cache.paused = false;
  reader.poll(8, false, false).wait(wait);
  check(!reader.pending() && reader.applied() == progress.through() && confirmed(a2) &&
      !progress.finish(old, candidate), "late load or lost retry");

  // An exact advance and an unchanged cursor see the same empty listing.
  Changes exact{{{A, 3}, {B, 2}}, {Change{}}, false, {{A, 3}}, Cursor{}};
  check(deliverChanges(progress, registrations.dispatch, cache, version, exact).has_value() &&
      report(progress).through == Cursor{{A, 3}}, "misclassified exact and copied positions");
}

void recovery() {
  Registrations registrations;
  Cache cache;
  DeploymentProgress progress({{A, 1}, {B, 1}});
  auto version = progress.batchVersion();
  Changes partial{{{A, 2}}, {Change{}}, false};
  check(!deliverChanges(progress, registrations.dispatch, cache, version, partial) &&
      !deliverChanges(progress, registrations.dispatch, cache, version, {}) &&
      progress.batchVersion() == version, "accepted incomplete fetch");
  Changes gap{{{A, 3}}, {}, true};
  cache.answers[miss] = false;
  check(!deliverChanges(progress, registrations.dispatch, cache, version, gap) && cache.answers.empty() &&
      cache.gaps == 1 && !report(progress).took(a2, "cold"), "gap confirmed before invalidation");
  cache.paused = false;
  check(deliverChanges(progress, registrations.dispatch, cache, version, gap).has_value() &&
      progress.through().contains(B), "timer retired a writer");
  gap.observedHeads = Cursor{{A, 10}};
  check(!deliverChanges(progress, registrations.dispatch, cache, version, gap) && cache.gaps == 2,
      "late delivery invalidated again");
  check(deliverChanges(progress, registrations.dispatch, cache, progress.batchVersion(), gap).has_value() &&
      report(progress).through == Cursor{{A, 3}}, "discovery acknowledged unread head or kept retired writer");
  gap.through.clear();
  gap.observedHeads = Cursor{};
  check(deliverChanges(progress, registrations.dispatch, cache, progress.batchVersion(), gap).has_value() &&
      progress.through().empty(), "empty discovery ignored");
}

void resident(kj::WaitScope& wait) {
  Objects io;
  BucketChanges bucket(io);
  PagedChangeStore changes(bucket, 10);
  DeploymentProgress progress({{A, 1}});
  Registrations registrations;
  Cache cache;
  auto view = std::make_shared<LoadedTenant>();
  view->manifest.tenantId = "a";
  view->manifest.revision = 1;
  view->manifest.status = "active";
  check(progress.finish(progress.begin("a"), view), "initial resident");
  auto earlier = progress.begin("a");
  io.records[key(a2)] = encodeChange(Change{{{"a", 2}, {"cold", 7}}, {}, {}});
  auto version = progress.batchVersion();
  std::optional<RefreshTicket> retry;
  ChangeReader reader(changes, progress.through(), [&](Changes delivery) -> kj::Promise<void> {
    auto tickets = deliverChanges(progress, registrations.dispatch, cache, version, std::move(delivery));
    check(tickets && tickets->size() == 1 && tickets->front().tenant == "a", "wrong tenant refresh");
    retry = tickets->front();
    co_return;
  });
  reader.poll(4, false, false).wait(wait);
  auto replacement = std::make_shared<LoadedTenant>(*view);
  replacement->manifest.revision = 2;
  check(reader.applied().at(A) == 2 && report(progress).took(a2, "cold") &&
      !report(progress).took(a2, "a") && !progress.finish(earlier, replacement),
      "pending tenant confirmed at read");
  check(retry && !progress.finish(*retry, nullptr) && progress.current("a") == view &&
      !report(progress).took(a2, "a"), "failed refresh lost requirement");
  check(progress.finish(progress.begin("a"), replacement) && report(progress).took(a2, "a"),
      "successful replacement unconfirmed");
}

void query() {
  check(deploymentQuery("writer=" + A + "&sequence=2") == a2 &&
      deploymentQuery("sequence=9999999999&writer=" + B) == ChangeKey{B, MAX_COUNTER},
      "lost exact deployment key");
  for (std::string value: {"", "0", "01", "-1", "+1", "2.0", "1e2", "2 ", "2x",
                           "10000000000", "18446744073709551616", "2&", "2&sequence=3", "2&unknown=x"})
    check(!deploymentQuery("writer=" + A + "&sequence=" + value), "accepted invalid sequence");
  for (std::string value: {"", "000000000000000", "aaaaaaaaaaaaaaaaa", "AAAAAAAAAAAAAAAA",
                           "gggggggggggggggg", "bbbbbbbbbbbbbbbb&writer=aaaaaaaaaaaaaaaa"})
    check(!deploymentQuery("writer=" + value + "&sequence=2"), "accepted invalid writer");
  check(!deploymentQuery("sequence=9") && !deploymentQuery("writer=" + A) && !deploymentQuery(""),
      "missing deployment key");
}

void membership() {
  DeploymentProgress progress({{A, 2}});
  auto view = std::make_shared<LoadedTenant>();
  view->manifest.tenantId = "a";
  view->manifest.revision = 1;
  view->manifest.status = "active";
  check(progress.finish(progress.begin("a"), view), "install failed");
  progress.begin("a");
  check(!deploymentSummary(progress, 10, NODE_SUMMARY_MAX_BYTES + 1, {}) &&
      !deploymentSummary(progress, 10, NODE_SUMMARY_MAX_BYTES - 1, {}), "wrapped envelope budget");
  auto summary = report(progress);
  check(summary.local && summary.local->workers == 2 && summary.local->digest == "digest" &&
      summary.pending == std::vector<std::string>{"a"} &&
      deploymentSummary(progress, 0, 500, {})->pendingCut, "lost stats or ignored pending bound");
  std::vector<MemberRecord> members{{"east", {}, "active", "boot", 1}};
  std::map<std::string, ObservedProgress> reports{{"east", {{"east", "boot", 1}, false, 3, 10, summary}}};
  auto decide = [&](uint64_t now = 17, bool complete = true, bool timeout = false) {
    return checkDeployment(a2, "cold", members, complete, reports, now, 10, timeout);
  };
  auto& row = reports.at("east");
  check(decide().confirmed && !decide(17, false).confirmed && !decide(9).confirmed &&
      !checkDeployment(a2, "a", members, true, reports, 17, 10, false).confirmed &&
      !checkDeployment(b2, "cold", members, true, reports, 17, 10, false).confirmed, "wrong confirmation");
  check(decide(18).keepWaiting && !decide(18, true, true).keepWaiting && !decide(18, true, true).confirmed,
      "stale summary or timeout confirmed");
  row.ageAtListMs = UINT64_MAX;
  check(!decide().confirmed, "age overflow");
  row.ageAtListMs = 3;
  // Unsigned subtraction alone would turn this rollback into two milliseconds.
  row.listedAtMonotonicMs = UINT64_MAX;
  check(!decide(1).confirmed, "clock rollback");
  row.listedAtMonotonicMs = 10;
  for (auto source: {NodeRegistration{"west", "boot", 1}, NodeRegistration{"east", "other", 1},
                     NodeRegistration{"east", "boot", 2}}) {
    row.source = source;
    check(!decide().confirmed, "accepted another incarnation");
  }
  row.source = {"east", "boot", 1};
  row.draining = true;
  check(!decide().confirmed, "draining summary");
  row.draining = false;
  members[0].state = "draining";
  check(!decide().confirmed, "draining membership");
  members[0].state = "active";
  members.push_back({"west", {}, "active", "boot", 1});
  check(decide().unconfirmed == std::vector<std::string>{"west"}, "skipped joining member");
  members.pop_back();
  check(decide().confirmed, "departed member blocked progress");
  for (auto invalid: {NodeRegistration{"", "boot", 1}, NodeRegistration{"east", "", 1},
                      NodeRegistration{"east", "boot", 0}}) {
    members[0] = {invalid.nodeId, {}, "active", invalid.instance, invalid.epoch};
    reports[invalid.nodeId] = {invalid, false, 0, 17, summary};
    check(!decide().confirmed, "empty member identity");
  }
}
}  // namespace

int main() try {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  transport(wait);
  delivery(wait, true);
  delivery(wait, false);
  resident(wait);
  recovery();
  query();
  membership();
  return 0;
} catch (const kj::Exception& e) {
  std::cerr << e.getDescription().cStr() << '\n';
  return 1;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
