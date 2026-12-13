#include "bucket-marker.h"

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
  int creates = 0, registrations = 0, saves = 0, reads = 0, listings = 0;
  std::function<void()> afterCreate, duringListing;
  std::function<kj::Promise<void>()> holdCreate;

  kj::Promise<bool> clusterEmpty() override {
    return !marker && registry.empty() && old.empty() && !unrelated;
  }
  kj::Promise<bool> createOnce(Bucket value) override {
    ++creates;
    if (holdCreate) co_await holdCreate();
    bool won = !marker && !dropRequest;
    if (won) marker = value;
    if (afterCreate) afterCreate();
    KJ_REQUIRE(!loseReply, "lost create reply");
    co_return won;
  }
  kj::Promise<std::optional<Bucket>> read() override {
    ++reads;
    KJ_REQUIRE(!offline, "transient read failure");
    return marker;
  }
  kj::Promise<bool> exists(Marker which) override {
    check(which != Marker::BUCKET, "checked only the marker key");
    return old.contains(which);
  }
  kj::Promise<std::vector<Feature>> features() override {
    ++listings;
    if (duringListing) duringListing();
    KJ_REQUIRE(!failFeatures, "incomplete feature listing");
    return registry;
  }
  kj::Promise<void> registerOnce(Feature feature) override {
    ++registrations;
    check(std::ranges::find(registry, feature.name, &Feature::name) == registry.end(), "duplicate create");
    registry.push_back(feature);
    return kj::READY_NOW;
  }
  std::optional<std::string> localClusterId() override { return pin; }
  void rememberClusterId(std::string id) override {
    check(!pin, "overwrote directory identity");
    ++saves;
    pin = id;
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

void identity(kj::WaitScope& wait) {
  Store s;
  auto start = [&] { return checkBucket(s, a.format, std::nullopt, Access::READ, {"node", "", {}}).wait(wait); };
  auto running = [&] { return checkBucket(s, a.format, a, Access::READ, reader).wait(wait); };
  check(start() == BucketError::MISSING && !s.pin, "missing marker admitted");
  s.marker = b;
  check(checkBucket(s, a.format, std::nullopt, Access::READ, reader).wait(wait) == BucketError::WRONG_CLUSTER &&
      !s.pin, "ignored expected member cluster");
  s.marker = a;
  s.failFeatures = true;
  fails([&] { start(); }, "incomplete registry admitted");
  s.failFeatures = false;
  check(!s.pin && !start() && s.pin == a.clusterId && !running() && s.saves == 1, "first join did not pin once");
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
  bool isRetired = false, failed = false, flushFailed = false;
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
  kj::Promise<bool> retired(std::string id) override { return isRetired; }
  kj::Promise<void> bindAndFlush(NodeRegistration r) override {
    if (holdFlush) co_await holdFlush();
    KJ_REQUIRE(!flushFailed, "cannot persist registration");
    bound = r.nodeId;
    flushed.push_back(r);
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
  d.latest = one;
  check(!prepareRegistration(d, {"other", "second", 2}).wait(wait) && d.bound == one.nodeId,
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

void registration(kj::WaitScope& wait) {
  Store s;
  s.marker = a;
  for (size_t i = 0; i < ready.size(); ++i) {
    auto members = ready;
    members[i].known.erase(required.name);
    check(registerFeature(s, required, members).wait(wait) == BucketError::MEMBER_NOT_READY,
        "registration skipped an incapable member");
    members = ready;
    members[i].clusterId = b.clusterId;
    check(!canRegister(required, members), "foreign support counted");
  }
  for (auto role: {MemberFeatures::NODE, MemberFeatures::CONTROL_PLANE, MemberFeatures::TOOL}) {
    auto missing = ready;
    std::erase_if(missing, [role](auto& m) { return m.role == role; });
    check(!canRegister(required, missing), "incomplete membership admitted");
  }
  check(!canRegister(required, {}) && s.registrations == 0, "empty support registered a feature");
  s.marker = b;
  check(registerFeature(s, required, ready).wait(wait) == BucketError::WRONG_CLUSTER &&
      s.registrations == 0, "registered into a different cluster");
  s.marker = a;
  s.registry.push_back(optional);
  auto partial = ready;
  partial.back().known.erase(optional.name);
  check(registerFeature(s, required, partial).wait(wait) == BucketError::UNKNOWN_FEATURE &&
      s.registrations == 0, "internal writer lacks an existing optional feature");
  s.registry.clear();
  check(!registerFeature(s, required, ready).wait(wait) && !registerFeature(s, required, ready).wait(wait) &&
      s.registrations == 1 && s.registry == std::vector{required}, "feature was not created once");
  Feature downgrade{required.name, Feature::MAY_IGNORE, a.format};
  check(registerFeature(s, downgrade, ready).wait(wait) == BucketError::CHANGED && s.registrations == 1 &&
      s.registry.front() == required, "required feature downgraded");
}

void upgrade(kj::WaitScope& wait) {
  Store s;
  s.marker = a;
  auto checkAs = [&](Access access, MemberFeatures local) {
    return checkBucket(s, a.format, a, access, local).wait(wait);
  };
  auto oldFile = encodeBucket(a);
  check(!checkAs(Access::READ, reader), "rollback refused before registration");
  s.registry.push_back(optional);
  check(!checkAs(Access::READ, reader), "optional feature stopped reader");
  check(checkAs(Access::REWRITE, reader) == BucketError::UNKNOWN_FEATURE, "optional field silently rewritten");
  check(checkAs(Access::HASHED_OBJECT, reader) == BucketError::UNKNOWN_FEATURE, "hashed field skipped");
  check(!checkAs(Access::REWRITE, writer) && !checkAs(Access::HASHED_OBJECT, writer), "known field refused");
  s.registry.push_back(required);
  check(checkAs(Access::READ, reader) == BucketError::UNKNOWN_FEATURE, "rollback after registration admitted");
  check(!checkAs(Access::READ, writer) && decodeBucket(oldFile) == a, "upgrade stranded earlier content");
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
  auto write = [&](std::optional<FeatureObservation> evidence, MemberFeatures local = writer) {
    return checkFeatureWrite(s, a, local, required, evidence, 50, [&] { return now; }).wait(wait);
  };
  const FeatureObservation seen{a, required, 100};
  check(write(seen) == BucketError::FEATURE_NOT_READY, "absent feature enabled");
  s.registry = {required};
  check(checkFeatureWrite(s, a, writer, required, seen, 50, {}).wait(wait) == BucketError::FEATURE_NOT_READY,
      "missing clock enabled a field");
  check(write({}) == BucketError::FEATURE_NOT_READY, "missing observation enabled a field");
  check(write(FeatureObservation{b, required, 100}) == BucketError::FEATURE_NOT_READY &&
      write(FeatureObservation{a, optional, 100}) == BucketError::FEATURE_NOT_READY,
      "foreign registration used as evidence");
  check(write(seen, reader) == BucketError::UNKNOWN_FEATURE, "incapable writer admitted");
  for (now = 99; now <= 150; ++now) {
    check(write(seen) == BucketError::FEATURE_NOT_READY, "field written at or before one round");
  }
  check(!write(seen), "field still refused just beyond one round");
  now = UINT64_MAX;
  check(write(FeatureObservation{a, required, now - 10}) == BucketError::FEATURE_NOT_READY,
      "wrapped deadline enabled field");
  s.registry.push_back({"later", Feature::MAY_IGNORE, a.format});
  check(write(seen) == BucketError::UNKNOWN_FEATURE, "write bypassed other unknown registrations");
  s.marker = b;
  check(write(seen) == BucketError::CHANGED, "write reused stale marker");
}

// A term request can be queued long before the actual conditional create.
// The owner calls the shared reader at dispatch, even after a healthy join.
kj::Promise<Error> delayedTerm(Store& s, kj::Promise<void> dispatch) {
  co_await kj::mv(dispatch);
  co_return co_await checkBucket(s, a.format, a, Access::READ, reader);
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
          case JOIN:
            joined = !checkBucket(s, a.format, std::nullopt, Access::READ, reader).wait(wait);
            check(joined == (compatible && !enabled), "join disagrees with bucket history");
            break;
          case PEER:
            if (joined) check(sameCluster(*winner, reader) && !sameCluster(*winner, {"peer", b.clusterId, {}}),
                "connected to the wrong peer");
            break;
          case REGISTER:
            enabled = !registerFeature(s, required, ready).wait(wait);
            check(enabled == compatible, "feature registration ignored history");
            break;
          case TERM: {
            auto before = s.reads;
            auto listings = s.listings;
            dispatch.fulfiller->fulfill();
            auto allowed = !term.wait(wait);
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
  identity(wait);
  directory(wait);
  registration(wait);
  upgrade(wait);
  timing(wait);
  orders(wait);
}
