#include "bucket-marker.h"
#include "object-store.h"

#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <stdexcept>

namespace {
using namespace coworkerd::state;
using Error = std::optional<BucketError>;

const Bucket a{41, std::string(32, 'a')}, b{41, std::string(32, 'b')};
const Feature optional{"annotation", Feature::MAY_IGNORE, a.format};
const Feature required{"compression", Feature::MUST_UNDERSTAND, a.format};
const MemberFeatures reader{"node", a.clusterId, {}};
const MemberFeatures writer{"node", a.clusterId, {optional.name, required.name}};
const std::vector<MemberFeatures> ready{
  writer,
  {"second", a.clusterId, writer.known},
  {"api", a.clusterId, writer.known, MemberFeatures::CONTROL_PLANE},
  {"tool", a.clusterId, writer.known, MemberFeatures::TOOL},
};

void check(bool ok, const char* message) {
  if (!ok) throw std::runtime_error(message);
}

template <typename F>
void fails(F run, const char* message) {
  try {
    run();
  } catch (const kj::Exception&) {
    return;
  }
  throw std::runtime_error(message);
}

void codecs() {
  auto first = newBucket(a.format);
  check(first.format == a.format && first.clusterId.size() == 32 && first != newBucket(a.format),
      "reused proposal or ignored caller format");
  check(decodeBucket(encodeBucket(first)) == first && encodeBucket(first) == encodeBucket(first),
      "proposal changed across retry");
  check(formatOnlyBody(41) == R"({"format":41})", "format-only body gained fields");
  check(encodeBucket(a) == R"({"format":41,"clusterId":")" + a.clusterId + "\"}", "marker fields");
  check(decodeBucket(R"({"future":[{"format":1,"s":"\":}"}],"clusterId":")" + a.clusterId +
      R"(", "format" : 41 })") == a, "reader lost optional fields or misread format");
  auto wide = newBucket(UINT64_MAX);
  check(decodeBucket(encodeBucket(wide)) == wide, "format rounded");
  auto extra = [](std::string field) { return "{" + field + "," + encodeBucket(a).substr(1); };
  check(!decodeBucket(extra("\"note\":\"x\ny\"")) && !decodeBucket(extra("\"note\":1.")) &&
      !decodeBucket(extra("\"note\":\"\xff\"")), "malformed unknown field");
  check(decodeBucket(extra(R"("note":1,"note":"x\ny")")) == a, "duplicate unknown field rejected");
  for (auto depth: {64, 127, 128}) {
    auto body = extra("\"note\":" + std::string(depth, '[') + "0" + std::string(depth, ']'));
    check((decodeBucket(body) == a) == (depth < 128), "unexpected depth policy");
  }
  auto suffix = std::string("\0x", 2);
  check(!decodeBucket(encodeBucket(a) + suffix) && !decodeFeature(encodeFeature(required) + suffix),
      "raw NUL hid trailing data");
  Feature high{"future", Feature::MUST_UNDERSTAND, UINT64_MAX};
  check(decodeFeature(encodeFeature(high)) == high &&
      !decodeFeature(R"({"format":18446744073709551616,"name":"future","kind":"must-understand"})"),
      "feature format overflow");
  for (auto bad: {"null", "\"41\"", "-1", "41.1", "41.0000000000000001", "18446744073709551616",
                  "41,\"format\":42"}) {
    check(!decodeBucket("{\"format\":" + std::string(bad) + ",\"clusterId\":\"" + a.clusterId + "\"}"),
        "invalid or ambiguous marker format");
  }
  for (auto id: {std::string(), std::string(31, 'b'), std::string(32, 'A'), a.clusterId + "\\u0000x"}) {
    check(!decodeBucket("{\"format\":41,\"clusterId\":\"" + id + "\"}"), "invalid cluster id read");
    fails([&] { encodeBucket({41, id}); }, "invalid cluster id written");
  }
  check(!decodeBucket("{}") && !decodeBucket("[]") && !decodeBucket(encodeBucket(a) + "trailing") &&
      !decodeBucket(formatOnlyBody(41)), "malformed marker accepted");
  for (auto feature: {optional, required}) {
    check(decodeFeature(encodeFeature(feature)) == feature, "feature round trip");
  }
  check(encodeFeature(optional) == R"({"format":41,"name":"annotation","kind":"may-ignore"})" &&
      encodeFeature(required) == R"({"format":41,"name":"compression","kind":"must-understand"})",
      "feature fields");
  for (auto bytes: {R"({"format":41,"name":"x","kind":"other"})",
                    R"({"format":41,"name":"x","kind":"may-ignore","kind":"must-understand"})",
                    R"({"format":41,"name":"X/y","kind":"may-ignore"})",
                    R"({"format":41,"name":"x\u0000y","kind":"may-ignore"})",
                    R"({"name":"x","kind":"may-ignore"})", R"({"format":41,"name":"x"})"}) {
    check(!decodeFeature(bytes), "malformed feature accepted");
  }
  fails([] { encodeFeature({"x/y", Feature::MAY_IGNORE, a.format}); }, "invalid feature name written");
}

// These are store facts. A conditional create may take effect without an
// answer. A transport failure on a read never returns an empty optional.
struct Store final: MarkerStore {
  std::optional<Bucket> marker;
  std::optional<std::string> pin;
  std::set<Marker> old;
  std::vector<Feature> registry;
  bool unrelated = false, loseReply = false, dropRequest = false, offline = false, failFeatures = false;
  bool reject = false, failOld = false, failPin = false, deferRegistration = false;
  std::vector<MemberFeatures> members = ready;
  std::optional<Feature> pending;
  const MemberAdmission* admission = nullptr;
  std::optional<MemberFeatures> publishing;
  std::set<uint64_t> terms;
  bool complete = true, isolated = true, deferSetup = false;
  std::vector<Bucket> outstanding;
  size_t pageSize = 1, pages = 0;
  int creates = 0, dispatches = 0, registrations = 0, saves = 0, reads = 0, listings = 0;
  std::function<void()> afterCreate, duringListing, beforeDispatch;
  std::function<kj::Promise<void>()> holdCreate, holdAfterFirstPage;

  bool admitUnrelated() {
    if (!outstanding.empty()) return false;
    isolated = false;
    unrelated = true;
    return true;
  }
  void settleSetup() {
    if (!marker) marker = outstanding.back();
    outstanding.pop_back();
  }
  bool empty() const { return !marker && registry.empty() && old.empty() && !unrelated; }
  kj::Promise<bool> clusterEmpty() override {
    KJ_REQUIRE(isolated, "no setup exclusion");
    return empty();
  }
  kj::Promise<bool> createOnce(Bucket value) override {
    ++creates;
    if (holdCreate) co_await holdCreate();
    // Model a dedicated bucket. The last prefix check and dispatch are
    // inside the exclusion of non-setup writers, including legacy writers.
    if (!isolated || !empty()) co_return false;
    if (deferSetup) {
      outstanding.push_back(value);
      co_await kj::Promise<void>(kj::NEVER_DONE);
    }
    bool won = !dropRequest && !reject;
    if (won) marker = value;
    if (afterCreate) afterCreate();
    if (reject) coworkerd::failStorage("definite refusal");
    if (loseReply) {
      auto error = coworkerd::storageFailure(kj::Exception::Type::DISCONNECTED, kj::str("lost create reply"));
      coworkerd::markWriteOutcomeUnknown(error);
      throw kj::mv(error);
    }
    co_return won;
  }
  kj::Promise<std::optional<Bucket>> read() override {
    ++reads;
    KJ_REQUIRE(!offline, "transient read failure");
    return marker;
  }
  kj::Promise<bool> exists(Marker which) override {
    check(which != Marker::BUCKET, "checked only the marker key");
    KJ_REQUIRE(!failOld, "legacy check failed");
    return old.contains(which);
  }
  kj::Promise<void> visitFeatures(std::function<void(const Feature&)> visit) override {
    ++listings;
    if (duringListing) duringListing();
    KJ_REQUIRE(!failFeatures, "incomplete feature listing");
    for (size_t i = 0; i < registry.size(); ++i) {
      if (i % pageSize == 0) ++pages;
      visit(registry[i]);
      if (i + 1 == pageSize && holdAfterFirstPage) co_await holdAfterFirstPage();
    }
  }

  // The exclusion belongs to the store, never to a waiting caller. Even
  // after cancellation a dispatched request can still win.
  bool replaceMembers(std::vector<MemberFeatures> next) {
    if (pending || admission || publishing) return false;
    members = kj::mv(next);
    return true;
  }
  bool deliver() {
    auto winner = std::ranges::find(registry, pending->name, &Feature::name);
    bool accepted = winner == registry.end() || *winner == *pending;
    if (winner == registry.end()) registry.push_back(*pending);
    pending.reset();
    return accepted;
  }
  void settleMember() {
    auto it = std::ranges::find(members, publishing->memberId, &MemberFeatures::memberId);
    if (it == members.end()) members.push_back(*publishing);
    else *it = *publishing;
    publishing.reset();
  }
  kj::Promise<Error> registerOnce(Bucket expected, Feature feature,
      std::vector<MemberFeatures> snapshot) override {
    ++dispatches;
    if (beforeDispatch) beforeDispatch();
    if (marker != expected) co_return BucketError::CHANGED;
    if (!complete || !isolated || members != snapshot || pending || admission || publishing) {
      co_return BucketError::MEMBER_NOT_READY;
    }
    auto it = std::ranges::find(registry, feature.name, &Feature::name);
    if (it != registry.end()) {
      if (*it != feature) co_return BucketError::CHANGED;
      co_return std::nullopt;
    }
    ++registrations;
    pending = feature;
    if (deferRegistration) co_await kj::Promise<void>(kj::NEVER_DONE);
    if (!deliver()) co_return BucketError::CHANGED;
    co_return std::nullopt;
  }
  std::optional<std::string> localClusterId() override { return pin; }
  void rememberClusterId(std::string id) override {
    KJ_REQUIRE(!failPin, "pin failed");
    check(!pin, "overwrote directory identity");
    ++saves;
    pin = id;
  }
};

struct Admission final: MemberAdmission {
  Store& store;
  MemberFeatures member;
  bool delayed = false;

  Admission(Store& store, MemberFeatures member): store(store), member(kj::mv(member)) {
    if (store.isolated && !store.pending && !store.admission && !store.publishing) store.admission = this;
  }
  ~Admission() {
    if (store.admission == this) store.admission = nullptr;
  }
  bool heldFor(const MarkerStore& target, const Bucket& expected, const MemberFeatures& local) const override {
    return &store == &target && store.admission == this && store.marker == expected && member == local;
  }
  kj::Promise<void> publish(Bucket expected, MemberFeatures local) override {
    KJ_REQUIRE(heldFor(store, expected, local), "lost exclusion");
    store.publishing = local;
    store.admission = nullptr;
    if (delayed) co_await kj::Promise<void>(kj::NEVER_DONE);
    store.settleMember();
  }
};

void setup(kj::WaitScope& wait) {
  Store s;
  s.unrelated = true;
  check(initialize(s, a).wait(wait) == BucketError::NONEMPTY && !s.marker && !s.creates,
      "unrelated cluster entry ignored");
  s.unrelated = false;
  s.loseReply = true;
  s.dropRequest = true;
  fails([&] { initialize(s, a).wait(wait); }, "uncertain create treated as absence or success");
  s.dropRequest = false;
  check(!initialize(s, a).wait(wait) && s.marker == a && s.creates == 2, "lost winner was not reconciled");
  check(initialize(s, a).wait(wait) == BucketError::NONEMPTY && s.creates == 2, "reinitialized existing bucket");
  check(!checkBucket(s, a.format, a, Access::REWRITE, writer).wait(wait), "read-only setup retry failed");

  Store race;
  race.loseReply = true;
  race.dropRequest = true;
  race.afterCreate = [&] { race.marker = b; };
  check(initialize(race, a).wait(wait) == BucketError::CHANGED && race.marker == b && race.creates == 1,
      "adopted other winner of same format");
  for (auto legacy: {Marker::LEGACY_CLUSTER, Marker::LEGACY_ROOT}) {
    Store late;
    late.afterCreate = [&] { late.old.insert(legacy); };
    check(initialize(late, a).wait(wait) == BucketError::LEGACY_MARKER, "legacy create during setup");
  }

  for (auto prior: {a, b}) {
    Store definite;
    definite.reject = true;
    definite.afterCreate = [&] { definite.marker = prior; };
    fails([&] { initialize(definite, a).wait(wait); }, "definite PUT failure reconciled");
    check(definite.reads == 0 && definite.marker == prior, "definite failure read back");
  }
  for (auto entry: {Marker::BUCKET, Marker::LEGACY_CLUSTER, Marker::LEGACY_ROOT}) {
    Store late;
    auto gate = kj::newPromiseAndFulfiller<void>();
    late.holdCreate = [&] { return kj::mv(gate.promise); };
    auto setup = initialize(late, a);
    check(!setup.poll(wait), "setup did not pause");
    if (entry == Marker::BUCKET) late.unrelated = true;
    else late.old.insert(entry);
    gate.fulfiller->fulfill();
    check(setup.wait(wait) == BucketError::NONEMPTY && !late.marker, "created beside intervening entry");
  }

  // Start both conditional creates before advancing the event loop.
  Store concurrent;
  auto first = concurrent.createOnce(a);
  auto second = concurrent.createOnce(b);
  check(first.wait(wait) && !second.wait(wait) && concurrent.marker == a,
      "conditional create yielded between test and insertion");
  Store unreserved;
  unreserved.isolated = false;
  check(!unreserved.createOnce(a).wait(wait) && !unreserved.marker, "dispatched after loss of isolation");

  // Both have already seen an empty prefix when the second request wins.
  Store pending;
  auto gate = kj::newPromiseAndFulfiller<void>();
  pending.holdCreate = [&] { return kj::mv(gate.promise); };
  auto slow = initialize(pending, a);
  check(!slow.poll(wait) && pending.creates == 1, "first setup was not suspended at create");
  pending.holdCreate = nullptr;
  check(!initialize(pending, b).wait(wait), "second setup could not win");
  gate.fulfiller->fulfill();
  check(slow.wait(wait) == BucketError::NONEMPTY && pending.marker == b, "late setup overwrote winner");
}

void cancelledSetup(kj::WaitScope& wait) {
  Store s;
  s.isolated = false;
  fails([&] { initialize(s, a).wait(wait); }, "setup attempted without isolation");
  check(!s.creates, "unisolated setup sent a create");
  s.isolated = true;
  s.deferSetup = true;
  {
    auto first = s.createOnce(a);
    auto second = s.createOnce(b);
    check(!s.admitUnrelated(), "unrelated write slipped in before dispatch");
    check(!first.poll(wait) && !second.poll(wait) && s.outstanding.size() == 2, "creates not in flight");
  }
  check(!s.read().wait(wait) && !s.admitUnrelated(), "negative read released cancelled setup");
  s.settleSetup();
  check(s.read().wait(wait) == b && !s.admitUnrelated(), "early winner released setup");
  s.settleSetup();
  check(s.admitUnrelated() && s.marker == b && s.creates == 2, "setup did not settle both creates");
}

void identity(kj::WaitScope& wait) {
  Store s;
  auto start = [&] { return checkBucket(s, a.format, std::nullopt, Access::READ, {"node", "", {}}).wait(wait); };
  auto running = [&] { return checkBucket(s, a.format, a, Access::READ, reader).wait(wait); };
  check(start() == BucketError::MISSING && !s.pin, "missing marker admitted");
  s.marker = b;
  check(checkBucket(s, a.format, std::nullopt, Access::READ, reader).wait(wait) == BucketError::WRONG_CLUSTER &&
      !s.pin, "ignored expected member cluster");
  s.marker = a;
  s.failOld = true;
  fails([&] { start(); }, "failed legacy check admitted");
  s.failOld = false;
  s.failPin = true;
  fails([&] { start(); }, "failed pin admitted");
  s.failPin = false;
  s.failFeatures = true;
  fails([&] { start(); }, "incomplete registry admitted");
  s.failFeatures = false;
  check(!s.pin && !start() && s.pin == a.clusterId && !running() && s.saves == 1, "first join did not pin once");
  for (auto value: {"1", "2"}) {
    s.marker = decodeBucket("{\"note\":" + std::string(value) + "," + encodeBucket(a).substr(1));
    check(!running() && s.pin == a.clusterId, "unknown field changed identity");
  }
  s.offline = true;
  fails([&] { running(); }, "transient failure reported as absence");
  s.offline = false;
  check(!running() && s.saves == 1, "transient failure changed pin");
  s.marker = b;
  check(running() == BucketError::CHANGED && start() == BucketError::WRONG_CLUSTER && s.pin == a.clusterId,
      "trusted matching format after a bucket change or restart");
  s.marker = Bucket{42, a.clusterId};
  check(start() == BucketError::FORMAT && running() == BucketError::FORMAT, "unsupported format admitted");
  s.marker.reset();
  check(running() == BucketError::MISSING, "forgot periodic marker check");
  s.marker = a;
  for (auto legacy: {Marker::LEGACY_CLUSTER, Marker::LEGACY_ROOT}) {
    s.old = {legacy};
    check(start() == BucketError::LEGACY_MARKER && running() == BucketError::LEGACY_MARKER,
        "legacy marker ignored on start or recheck");
  }
  check(sameCluster(a, reader) && !sameCluster(b, reader) && !sameCluster(a, {"peer", "", {}}),
      "foreign or unidentified peer admitted");
  Store joining;
  joining.marker = a;
  joining.duringListing = [&] { joining.pin = b.clusterId; };
  check(checkBucket(joining, a.format, std::nullopt, Access::READ, reader).wait(wait) == BucketError::WRONG_CLUSTER &&
      joining.saves == 0, "concurrent first join lost its pin");
}

struct Directory final: NodeDirectory {
  std::optional<std::string> bound;
  std::vector<NodeRegistration> flushed;
  std::optional<NodeRegistration> latest;
  bool isRetired = false, failed = false, flushFailed = false, retirementFailed = false;
  int flushes = 0, activations = 0;
  std::function<void()> duringRetirement;
  std::function<kj::Promise<void>()> holdFlush;

  std::optional<std::string> boundNodeId() const override { return bound; }
  bool recorded(const NodeRegistration& r) const override {
    return std::ranges::find(flushed, r) != flushed.end();
  }
  kj::Promise<std::optional<NodeRegistration>> newest(std::string id) override {
    KJ_REQUIRE(!failed, "cannot prove latest registration");
    if (latest && latest->nodeId != id) return std::optional<NodeRegistration>{};
    return latest;
  }
  kj::Promise<bool> retired(std::string id) override {
    KJ_REQUIRE(!retirementFailed, "retirement unknown");
    if (duringRetirement) duringRetirement();
    return isRetired;
  }
  bool activateIfCurrent(const NodeRegistration& r) override {
    ++activations;
    return latest == r && !isRetired && bound == r.nodeId && recorded(r);
  }
  kj::Promise<bool> bindAndFlush(NodeRegistration r) override {
    ++flushes;
    if (holdFlush) co_await holdFlush();
    KJ_REQUIRE(!flushFailed, "cannot persist registration");
    if (bound && *bound != r.nodeId) co_return false;
    bound = r.nodeId;
    flushed.push_back(r);
    co_return true;
  }
};

void directory(kj::WaitScope& wait) {
  Directory d;
  check(!prepareRegistration(d, {"node", "", 1}).wait(wait) &&
      !prepareRegistration(d, {"node", "first", 0}).wait(wait) &&
      !prepareRegistration(d, {"bad/id", "first", 1}).wait(wait) && !d.bound, "incomplete registration admitted");
  const NodeRegistration one{"node", "first", 1}, two{"node", "second", 2}, three{"node", "third", 3};
  auto gate = kj::newPromiseAndFulfiller<void>();
  d.holdFlush = [&] { return kj::mv(gate.promise); };
  auto prepared = prepareRegistration(d, one);
  check(!prepared.poll(wait) && d.flushed.empty(), "registration allowed before flush");
  gate.fulfiller->fulfill();
  check(prepared.wait(wait) && d.recorded(one) && d.bound == one.nodeId, "first binding was not durable");
  d.holdFlush = nullptr;
  d.retirementFailed = true;
  fails([&] { prepareRegistration(d, two).wait(wait); }, "failed retirement read admitted");
  d.retirementFailed = false;
  d.isRetired = true;
  d.latest = one;  // Retirement landed between preparation and publication.
  check(!registrationActive(d, one).wait(wait) && !d.activations, "used retired epoch after publication");
  d.isRetired = false;
  check(registrationActive(d, one).wait(wait), "active registration refused");
  check(!prepareRegistration(d, {"other", "second", 2}).wait(wait) && d.bound == one.nodeId && d.flushes == 1,
      "reassigned bound directory");
  check(!prepareRegistration(d, {"node", "other", 1}).wait(wait), "changed active instance at same epoch");
  d.failed = true;
  fails([&] { prepareRegistration(d, two).wait(wait); }, "started without registration evidence");
  d.failed = false;
  d.flushFailed = true;
  fails([&] { prepareRegistration(d, two).wait(wait); }, "published after failed flush");
  d.flushFailed = false;
  d.isRetired = true;
  check(!prepareRegistration(d, two).wait(wait) && d.flushed.size() == 1, "retired id came back");
  d.isRetired = false;
  auto oldCopy = d.flushed;
  check(prepareRegistration(d, two).wait(wait) && d.recorded(one) && d.recorded(two),
      "lost previous evidence before new registration published");
  d.latest = two;
  check(!registrationActive(d, one).wait(wait) && d.activations == 1, "used superseded epoch");
  check(prepareRegistration(d, two).wait(wait), "exact retry refused");
  check(!prepareRegistration(d, one).wait(wait), "stale registration proposed");
  d.latest->instance = "other";
  check(!prepareRegistration(d, three).wait(wait), "epoch matched but instance differed");
  d.latest = two;
  d.flushed = oldCopy;
  check(!prepareRegistration(d, three).wait(wait) && d.flushed == oldCopy, "started from older copy");
  d.bound.reset();
  d.flushed.clear();
  check(!prepareRegistration(d, three).wait(wait) && !d.bound, "started on replacement disk");
}

void directoryRaces(kj::WaitScope& wait) {
  const NodeRegistration one{"node", "first", 1}, two{"node", "second", 2};
  Directory replaced;
  replaced.bound = one.nodeId;
  replaced.flushed = {one, two};
  replaced.latest = one;
  replaced.duringRetirement = [&] {
    replaced.latest = two;
    replaced.flushed = {two};
  };
  check(!registrationActive(replaced, one).wait(wait) && replaced.activations == 1,
      "activated epoch replaced during retirement check");

  const NodeRegistration left{"left", "first", 1}, right{"right", "second", 1};
  for (bool leftFirst: {false, true}) {
    Directory d;
    auto gate = kj::newPromiseAndFulfiller<void>();
    d.holdFlush = [&] { return kj::mv(gate.promise); };
    auto slow = prepareRegistration(d, leftFirst ? right : left);
    check(!slow.poll(wait), "first flush did not pause");
    d.holdFlush = nullptr;
    auto fast = leftFirst ? left : right;
    check(prepareRegistration(d, fast).wait(wait), "first completed bind failed");
    gate.fulfiller->fulfill();
    check(!slow.wait(wait) && d.bound == fast.nodeId && d.flushed == std::vector{fast},
        "late flush replaced directory owner");
  }
}

void registrationRaces(kj::WaitScope& wait) {
  Store s;
  s.marker = a;
  s.pin = a.clusterId;
  s.duringListing = [&] { s.marker = b; };
  check(registerFeature(s, required, ready.back(), ready).wait(wait) == BucketError::CHANGED &&
      s.registry.empty() && s.pin == a.clusterId, "switched buckets during listing");
  s.marker = a;
  check(checkBucket(s, a.format, a, Access::READ, reader).wait(wait) == BucketError::CHANGED,
      "running reader missed switch during listing");
  s.marker = a;
  s.duringListing = nullptr;
  s.beforeDispatch = [&] { s.marker = b; };
  check(registerFeature(s, required, ready.back(), ready).wait(wait) == BucketError::CHANGED && s.registry.empty(),
      "switched buckets at dispatch");
  s.marker = a;
  s.beforeDispatch = nullptr;

  auto rollback = ready;
  rollback.front().known.clear();
  auto join = ready;
  join.push_back({"new", a.clusterId, {}});
  auto departure = ready;
  departure.erase(departure.begin());
  for (auto changed: {rollback, join, departure}) {
    s.duringListing = [&] { s.replaceMembers(changed); };
    check(registerFeature(s, required, ready.back(), ready).wait(wait) == BucketError::MEMBER_NOT_READY &&
        s.registrations == 0, "registered with stale support");
    s.replaceMembers(ready);
  }
  s.duringListing = nullptr;

  // Two registrations of different kinds race for one create-only key.
  Feature other{required.name, Feature::MAY_IGNORE, a.format};
  for (auto first: {required, other}) {
    Store racing;
    racing.marker = a;
    racing.beforeDispatch = [&] { racing.registry.push_back(first); };
    auto second = first == required ? other : required;
    check(registerFeature(racing, second, ready.back(), ready).wait(wait) == BucketError::CHANGED &&
        racing.registry == std::vector{first}, "different kind replaced concurrent winner");
  }

  for (auto winner: {required, other}) {
    Store late;
    late.marker = a;
    late.deferRegistration = true;
    {
      auto attempt = registerFeature(late, required, ready.back(), ready);
      check(!attempt.poll(wait) && late.pending == required, "late create did not dispatch");
    }
    late.registry.push_back(winner);
    check(late.deliver() == (winner == required) && late.registry == std::vector{winner} && !late.pending,
        "late delivery ignored immutable winner");
  }

  s.deferRegistration = true;
  {
    auto delayed = registerFeature(s, required, ready.back(), ready);
    check(!delayed.poll(wait) && s.pending == required, "registration did not dispatch");
  }
  {
    Admission blocked(s, reader);
    check(admitMember(s, blocked, a, reader).wait(wait) == BucketError::MEMBER_NOT_READY,
        "allowed admission during pending registration");
  }
  check(s.registry.empty() && !s.replaceMembers(rollback) && !s.replaceMembers(join) &&
      !s.replaceMembers(departure), "cancellation released exclusion");
  s.deliver();
  check(s.registry == std::vector{required} && !registerFeature(s, required, ready.back(), ready).wait(wait) &&
      s.registrations == 1, "uncertain registration did not converge");
  check(checkBucket(s, a.format, a, Access::READ, reader).wait(wait) == BucketError::UNKNOWN_FEATURE,
      "incapable reader rolled back after delayed create");
}

void admissions(kj::WaitScope& wait) {
  Store s;
  s.marker = a;
  MemberFeatures joining{"third", a.clusterId, {}};
  check(!checkBucket(s, a.format, {}, Access::READ, joining).wait(wait), "startup failed before registration");
  check(!registerFeature(s, required, ready.back(), ready).wait(wait), "failed to register during pause");
  for (auto stale: {joining, reader}) {
    Admission attempt(s, stale);
    check(admitMember(s, attempt, a, stale).wait(wait) == BucketError::UNKNOWN_FEATURE && s.members == ready,
        "admitted stale join or rollback after registration");
  }
  joining.known = writer.known;
  {
    Admission attempt(s, joining);
    int listings = s.listings;
    check(admitMember(s, attempt, a, writer).wait(wait) == BucketError::MEMBER_NOT_READY &&
        listings == s.listings, "reused another admission");
    auto foreign = joining;
    foreign.clusterId = b.clusterId;
    check(admitMember(s, attempt, a, foreign).wait(wait) == BucketError::WRONG_CLUSTER,
        "admitted foreign member");
    auto unnamed = joining;
    unnamed.memberId.clear();
    check(admitMember(s, attempt, a, unnamed).wait(wait) == BucketError::WRONG_CLUSTER,
        "admitted nameless member");
    s.duringListing = [&] { s.admission = nullptr; };
    check(admitMember(s, attempt, a, joining).wait(wait) == BucketError::MEMBER_NOT_READY &&
        s.members == ready, "published after losing exclusion");
    s.duringListing = nullptr;
  }
  {
    Admission attempt(s, joining);
    check(registerFeature(s, optional, ready.back(), ready).wait(wait) == BucketError::MEMBER_NOT_READY,
        "registered during admission");
    attempt.delayed = true;
    auto join = admitMember(s, attempt, a, joining);
    check(!join.poll(wait) && s.publishing == joining, "join did not reach publication");
  }
  check(registerFeature(s, optional, ready.back(), ready).wait(wait) == BucketError::MEMBER_NOT_READY,
      "cancelled publication released exclusion");
  s.settleMember();
  check(s.members.back() == joining && !registerFeature(s, optional, ready.back(), s.members).wait(wait),
      "settled join blocked registration");
  auto oldTool = ready.back();
  oldTool.known.erase(optional.name);
  Admission rollback(s, oldTool);
  check(admitMember(s, rollback, a, oldTool).wait(wait) == BucketError::UNKNOWN_FEATURE,
      "admitted tool without rewrite support");
}

void pages(kj::WaitScope& wait) {
  Store s;
  s.marker = a;
  s.pageSize = 100;
  for (int i = 0; i < 9999; ++i) {
    s.registry.push_back({"note-" + std::to_string(10000 + i), Feature::MAY_IGNORE, a.format});
  }
  s.registry.push_back({"z-required", Feature::MUST_UNDERSTAND, a.format});
  check(std::ranges::is_sorted(s.registry, {}, &Feature::name), "out of order feature pages");
  check(checkBucket(s, a.format, a, Access::READ, reader).wait(wait) == BucketError::UNKNOWN_FEATURE &&
      s.pages == 100 && !s.pin, "ignored incompatible feature on last page");
}

void registration(kj::WaitScope& wait) {
  Store s;
  s.marker = a;
  for (size_t i = 0; i < ready.size(); ++i) {
    auto members = ready;
    members[i].known.erase(required.name);
    s.members = members;
    check(registerFeature(s, required, members.back(), members).wait(wait) == BucketError::MEMBER_NOT_READY,
        "registration skipped an incapable member");
    members = ready;
    members[i].clusterId = b.clusterId;
    check(!canRegister(required, members), "foreign support counted");
  }
  s.members = ready;
  auto noNodes = ready;
  std::erase_if(noNodes, [](auto& m) { return m.role == MemberFeatures::NODE; });
  Store fresh;
  fresh.marker = a;
  fresh.members = noNodes;
  fresh.complete = false;
  check(registerFeature(fresh, required, noNodes.back(), noNodes).wait(wait) == BucketError::MEMBER_NOT_READY &&
      fresh.registry.empty(), "missing roster treated as zero nodes");
  fresh.complete = true;
  fresh.isolated = false;
  check(registerFeature(fresh, required, noNodes.back(), noNodes).wait(wait) == BucketError::MEMBER_NOT_READY &&
      fresh.registry.empty(), "registered without exclusion");
  fresh.isolated = true;
  check(!registerFeature(fresh, required, noNodes.back(), noNodes).wait(wait), "required a node before first join");
  for (auto role: {MemberFeatures::CONTROL_PLANE, MemberFeatures::TOOL}) {
    auto missing = ready;
    std::erase_if(missing, [role](auto& m) { return m.role == role; });
    check(!canRegister(required, missing), "incomplete membership admitted");
  }
  check(!canRegister(required, {}) && s.registrations == 0, "empty support registered a feature");
  s.marker = b;
  check(registerFeature(s, required, ready.back(), ready).wait(wait) == BucketError::CHANGED &&
      s.registrations == 0, "registered into a different cluster");
  s.marker = a;
  s.registry.push_back(optional);
  auto partial = ready;
  partial.back().known.erase(optional.name);
  check(registerFeature(s, required, partial.back(), partial).wait(wait) == BucketError::UNKNOWN_FEATURE &&
      s.registrations == 0, "internal writer lacks an existing optional feature");
  s.registry.clear();
  check(!registerFeature(s, required, ready.back(), ready).wait(wait) &&
      !registerFeature(s, required, ready.back(), ready).wait(wait) &&
      s.registrations == 1 && s.registry == std::vector{required}, "feature was not created once");
  check(s.dispatches == 1, "duplicate dispatch for a registered feature");
  Feature downgrade{required.name, Feature::MAY_IGNORE, a.format};
  check(registerFeature(s, downgrade, ready.back(), ready).wait(wait) == BucketError::CHANGED && s.registrations == 1 &&
      s.registry.front() == required, "required feature downgraded");
}

void issuers(kj::WaitScope& wait) {
  const auto& first = ready.back();
  MemberFeatures second{"another-tool", a.clusterId, {required.name}, MemberFeatures::TOOL};
  auto both = ready;
  both.push_back(second);
  // The two programs know the proposed feature. Only the first can
  // rewrite objects with the already registered optional feature.
  for (bool reverse: {false, true}) {
    if (reverse) std::ranges::reverse(both);
    Store s;
    s.marker = a;
    s.members = both;
    s.registry = {optional};
    check(registerFeature(s, required, second, both).wait(wait) == BucketError::UNKNOWN_FEATURE &&
        !s.dispatches, "borrowed the first tool's capabilities");
    check(!registerFeature(s, required, first, both).wait(wait) && s.registrations == 1,
        "capable tool depended on roster order");
  }
  auto refuse = [&](MemberFeatures actual, std::vector<MemberFeatures> roster, const char* message) {
    Store s;
    s.marker = a;
    s.registry = {optional};
    s.members = roster;
    check(registerFeature(s, required, actual, roster).wait(wait) == BucketError::MEMBER_NOT_READY &&
        !s.dispatches && !s.listings, message);
  };
  refuse(writer, ready, "node acted as registering tool");
  auto missing = ready;
  missing.back() = second;
  refuse(first, missing, "missing issuer");
  auto foreign = first;
  foreign.clusterId = b.clusterId;
  refuse(foreign, ready, "foreign issuer");
  auto duplicate = ready;
  duplicate.push_back(first);
  refuse(first, duplicate, "identical duplicate issuer");
  duplicate.back().known.erase(optional.name);
  refuse(first, duplicate, "conflicting duplicate issuer");
  std::ranges::reverse(duplicate);
  refuse(first, duplicate, "issuer conflict depended on roster order");
  auto stale = ready;
  stale.back().known.erase(optional.name);
  refuse(first, stale, "writer did not match its advertised capabilities");
  Store sameId;
  sameId.marker = a;
  sameId.members.front().memberId = first.memberId;
  check(!registerFeature(sameId, required, first, sameId.members).wait(wait),
      "node with same name counted as another tool");
}

void upgrade(kj::WaitScope& wait) {
  Store s;
  s.marker = a;
  auto checkAs = [&](Access access, MemberFeatures local) {
    return checkBucket(s, a.format, a, access, local).wait(wait);
  };
  // Use a fake data reader. Old bytes have no extension requirements.
  const std::string oldFile = "original contents";
  auto readFile = [&](MemberFeatures local, std::vector<Feature> fields) -> std::optional<std::string> {
    if (checkHashedObject(s, a, local, fields).wait(wait)) return {};
    return oldFile;
  };
  check(readFile(reader, {}) == oldFile, "could not read original file");
  check(!checkAs(Access::READ, reader), "rollback refused before registration");
  s.registry.push_back(optional);
  check(!checkAs(Access::READ, reader), "optional feature stopped reader");
  check(checkAs(Access::REWRITE, reader) == BucketError::UNKNOWN_FEATURE, "optional field silently rewritten");
  check(!checkAs(Access::HASHED_OBJECT, reader), "unrelated optional registration blocked old hash");
  check(checkFeatures(Access::HASHED_OBJECT, s.registry, reader) == BucketError::UNKNOWN_FEATURE,
      "hashed field skipped");
  check(checkFeatures(Access::HASHED_OBJECT, s.registry, writer) == BucketError::OPTIONAL_HASH_FIELD,
      "known optional field admitted in a hash");
  check(checkFeatures(Access::HASHED_OBJECT, {&required, 1}, writer) == BucketError::FEATURE_NOT_READY &&
      !readFile(writer, {required}), "local support replaced a missing hash registration");
  Feature promoted{optional.name, Feature::MUST_UNDERSTAND, a.format};
  check(!readFile(writer, {promoted}) && !readFile(writer, {optional}) && readFile(reader, {}) == oldFile,
      "optional registration authorized a required hash field");
  check(!checkAs(Access::REWRITE, writer) && !checkAs(Access::HASHED_OBJECT, writer), "known field refused");
  s.registry.push_back(required);
  check(checkAs(Access::READ, reader) == BucketError::UNKNOWN_FEATURE, "rollback after registration admitted");
  check(readFile(writer, {}) == oldFile && !readFile(reader, {}), "upgrade stranded earlier content");
  check(readFile(writer, {required}) == oldFile && !readFile(writer, {required, promoted}),
      "failed to check each hash field against its registration");
  auto wrong = required;
  ++wrong.format;
  check(!readFile(writer, {wrong}) &&
      checkHashedObject(s, a, writer, {required, wrong}).wait(wait) == BucketError::FORMAT,
      "hash registration format mismatch");
  s.registry.back().format++;
  check(checkAs(Access::READ, writer) == BucketError::FORMAT, "feature format ignored");
  s.registry.back() = required;
  s.registry.back().name = "bad/key";
  check(checkAs(Access::READ, writer) == BucketError::FORMAT, "invalid feature key accepted");
}

void timing(kj::WaitScope& wait) {
  Store s;
  s.marker = a;
  uint64_t now = 151;
  auto makeClock = [&] { return std::make_shared<const std::function<uint64_t()>>([&] { return now; }); };
  auto clock = makeClock();
  const FeatureRule interval{FeatureRule::INTERVAL, {}};
  auto write = [&](std::optional<FeatureObservation> evidence, MemberFeatures local = writer) {
    return checkFeatureWrite(s, a, local, Access::REWRITE, required, evidence, 50, clock, interval).wait(wait);
  };
  auto sample = [&](Bucket bucket, Feature feature, uint64_t at, FeatureClock timer) {
    Store observed;
    observed.marker = bucket;
    observed.registry = {feature};
    auto member = writer;
    member.clusterId = bucket.clusterId;
    auto saved = now;
    now = at;
    auto result = FeatureObservation::read(observed, bucket, member, feature, timer).wait(wait);
    now = saved;
    return std::get<FeatureObservation>(result);
  };
  auto seen = sample(a, required, 100, clock);
  auto observationError = [&](Feature field, FeatureClock timer) {
    auto result = FeatureObservation::read(s, a, writer, field, timer).wait(wait);
    if (auto error = std::get_if<BucketError>(&result)) return Error(*error);
    return Error{};
  };
  check(observationError(required, clock) == BucketError::FEATURE_NOT_READY,
      "timer started without registration");
  check(write(seen) == BucketError::FEATURE_NOT_READY, "absent feature enabled");
  s.registry = {optional};
  check(write(seen) == BucketError::FEATURE_NOT_READY, "nonempty unrelated registry admitted");
  auto hash = [&](Feature field) {
    return checkFeatureWrite(s, a, writer, Access::HASHED_OBJECT, field,
        sample(a, field, 100, clock), 50, clock, interval).wait(wait);
  };
  check(hash(optional) == BucketError::OPTIONAL_HASH_FIELD, "wrote known optional field in hash");
  s.registry = {required};
  check(observationError(required, {}) == BucketError::FEATURE_NOT_READY,
      "observation accepted no clock");
  check(!hash(required), "refused required hash extension after one round");
  Feature wrongKind{required.name, Feature::MAY_IGNORE, a.format};
  check(write(sample(a, wrongKind, 100, clock)) == BucketError::FEATURE_NOT_READY,
      "used evidence of another kind");
  s.registry = {wrongKind};
  check(observationError(required, clock) == BucketError::FEATURE_NOT_READY,
      "timer started on mismatched registration");
  check(write(seen) == BucketError::FEATURE_NOT_READY, "wrong current kind authorized a rewrite");
  check(hash(required) == BucketError::FEATURE_NOT_READY, "wrong current kind authorized a hash field");
  s.registry = {required};
  check(checkFeatureWrite(s, a, writer, Access::REWRITE, required, seen, 50, {}, interval).wait(wait) ==
      BucketError::FEATURE_NOT_READY, "missing clock enabled a field");
  check(write(sample(a, required, 100, makeClock())) == BucketError::FEATURE_NOT_READY,
      "evidence from a different clock enabled a field");
  check(write({}) == BucketError::FEATURE_NOT_READY, "missing observation enabled a field");
  check(write(sample(b, required, 100, clock)) == BucketError::FEATURE_NOT_READY &&
      write(sample(a, optional, 100, clock)) == BucketError::FEATURE_NOT_READY,
      "foreign registration used as evidence");
  check(write(seen, reader) == BucketError::UNKNOWN_FEATURE, "incapable writer admitted");
  for (now = 99; now <= 150; ++now) {
    check(write(seen) == BucketError::FEATURE_NOT_READY, "field written at or before one round");
  }
  // This writer can pass the time boundary even while another capable
  // member has yet to poll. Elapsed time supplies no poll acknowledgement.
  auto gate = kj::newPromiseAndFulfiller<void>();
  int samples = 0;
  auto otherClock = std::make_shared<const std::function<uint64_t()>>([&] { ++samples; return now; });
  s.registry.push_back({"z-later", Feature::MAY_IGNORE, a.format});
  auto capable = writer;
  capable.known.insert("z-later");
  s.holdAfterFirstPage = [&] { return kj::mv(gate.promise); };
  auto pagesBefore = s.pages;
  now = 149;
  auto poll = FeatureObservation::read(s, a, ready[1], required, otherClock);
  check(!poll.poll(wait) && s.pages == pagesBefore + 1 && samples == 0,
      "partial listing counted as observation");
  s.holdAfterFirstPage = nullptr;
  now = 151;
  check(!write(seen, capable) && !poll.poll(wait) && !samples, "field still refused just beyond one round");
  bool acknowledged = false;
  FeatureRule all{FeatureRule::EVERY_MEMBER, [&](const Bucket& bucket, const Feature& feature) {
    return bucket == a && feature == required && acknowledged;
  }};
  auto strict = [&](FeatureRule rule) {
    return checkFeatureWrite(s, a, capable, Access::REWRITE, required, seen, 50, clock, rule).wait(wait);
  };
  check(strict({FeatureRule::EVERY_MEMBER, {}}) == BucketError::FEATURE_NOT_READY,
      "missing acknowledgement check enabled field");
  check(strict(all) == BucketError::FEATURE_NOT_READY, "time alone certified a pending poll");
  gate.fulfiller->fulfill();
  auto completed = std::get<FeatureObservation>(poll.wait(wait));
  check(completed.observedMs == 151 && samples == 1, "did not time from completed listing");
  acknowledged = completed.bucket == a && completed.feature == required;
  check(!strict(all), "did not honor completed observation");
  now = 150;
  check(strict(all) == BucketError::FEATURE_NOT_READY, "acknowledgement bypassed time");
  ++now;
  s.registry = {required};
  auto fresh = std::get<FeatureObservation>(FeatureObservation::read(s, a, writer, required, clock).wait(wait));
  now += 50;
  check(write(fresh) == BucketError::FEATURE_NOT_READY, "fresh observation inherited elapsed time");
  ++now;
  check(!write(fresh), "fresh observation never enabled");
  s.registry.clear();
  check(write(fresh) == BucketError::FEATURE_NOT_READY, "aged evidence bypassed recheck");
  s.registry = {required};
  now = UINT64_MAX;
  check(write(sample(a, required, now - 10, clock)) == BucketError::FEATURE_NOT_READY,
      "wrapped deadline enabled field");
  s.registry.push_back({"later", Feature::MAY_IGNORE, a.format});
  check(write(seen) == BucketError::UNKNOWN_FEATURE, "write bypassed other unknown registrations");
  s.marker = b;
  check(observationError(required, clock) == BucketError::CHANGED,
      "observed foreign marker");
  check(write(seen) == BucketError::CHANGED, "write reused stale marker");
}

// A term request can be queued long before the actual conditional create.
// The owner calls the shared reader at dispatch, even after a healthy join.
kj::Promise<Error> delayedTerm(Store& s, kj::Promise<void> dispatch) {
  co_await kj::mv(dispatch);
  if (auto error = co_await checkBucket(s, a.format, a, Access::READ, reader)) co_return error;
  if (!s.terms.insert(1).second) co_return BucketError::CHANGED;
  co_return std::nullopt;
}

void orders(kj::WaitScope& wait) {
  enum Event { FIRST, SECOND, LEGACY, JOIN, PEER, REGISTER, TERM };
  std::array events{FIRST, SECOND, LEGACY, JOIN, PEER, REGISTER, TERM};
  do {
    for (auto old: {Marker::LEGACY_CLUSTER, Marker::LEGACY_ROOT}) {
      Store s;
      auto dispatch = kj::newPromiseAndFulfiller<void>();
      auto term = delayedTerm(s, kj::mv(dispatch.promise));
      check(!term.poll(wait), "term was not delayed");
      std::optional<Bucket> winner;
      bool mixed = false, enabled = false, joined = false;
      for (auto event: events) {
        bool compatible = winner == a && !mixed;
        switch (event) {
          case FIRST:
          case SECOND: {
            auto proposal = event == FIRST ? a : b;
            auto result = initialize(s, proposal).wait(wait);
            if (winner || mixed) check(result == BucketError::NONEMPTY, "setup ignored prior entry");
            else {
              check(!result, "first setup failed");
              winner = proposal;
            }
            break;
          }
          case LEGACY:
            s.old.insert(old);
            mixed = true;
            break;
          case JOIN: {
            Admission attempt(s, reader);
            joined = !admitMember(s, attempt, a, reader).wait(wait);
            check(joined == (compatible && !enabled) && (s.members.front() == reader) == joined,
                "join disagrees with bucket history");
            break;
          }
          case PEER:
            if (joined) check(sameCluster(*winner, reader) && !sameCluster(*winner, {"peer", b.clusterId, {}}),
                "connected to the wrong peer");
            break;
          case REGISTER:
            enabled = !registerFeature(s, required, ready.back(), s.members).wait(wait);
            check(enabled == (compatible && !joined), "feature registration ignored history");
            break;
          case TERM: {
            auto before = s.reads;
            auto listings = s.listings;
            dispatch.fulfiller->fulfill();
            auto allowed = !term.wait(wait);
            check(s.terms.contains(1) == allowed, "term creation disagrees with dispatch result");
            check(allowed == (compatible && !enabled) && s.reads > before && (!compatible || s.listings > listings),
                "delayed term used stale marker or feature check");
            break;
          }
        }
        check(s.marker == winner && s.registrations == int(enabled), "immutable fact changed");
      }
    }
  } while (std::next_permutation(events.begin(), events.end()));
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  codecs();
  setup(wait);
  cancelledSetup(wait);
  identity(wait);
  directory(wait);
  directoryRaces(wait);
  registration(wait);
  issuers(wait);
  registrationRaces(wait);
  admissions(wait);
  pages(wait);
  upgrade(wait);
  timing(wait);
  orders(wait);
}
