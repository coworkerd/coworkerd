#include "epoch-publisher.h"

#include <kj/async-io.h>
#include <algorithm>
#include <stdexcept>

template class coworkerd::catalog::EpochPublisher<coworkerd::ObjectStore>;

namespace {
using namespace coworkerd;
using namespace coworkerd::state;

void check(bool condition, const char* message) {
  if (!condition) throw std::runtime_error(message);
}

const NodeRegistration id{"east", "local", 4};
const MemberRecord record{"east", "host:1234", "active", "local", 4};
const auto name = memberRegistrationKey("east", 4);

struct Objects {
  std::map<std::string, std::string> data;
  std::vector<std::string> reads;
  unsigned writes = 0;
  bool lastReadWasRegistration() const { return !reads.empty() && reads.back() == name; }
  enum Response { SUCCESS, CONFLICT, UNKNOWN, UNKNOWN_EMPTY, DENIED } result = SUCCESS;
  kj::Promise<void>* pause = nullptr;
  std::function<void()> onWrite, onList, onRead;

  kj::Promise<ObjectResponse> get(std::string key) {
    reads.push_back(key);
    if (key == name && onRead) onRead();
    if (auto it = data.find(key); it != data.end()) co_return ObjectResponse{200, it->second};
    co_return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
  }

  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit, std::string token) {
    check(prefix == featuresPrefix() && token.empty(), "wrong feature listing");
    if (onList) onList();
    ObjectListingPage out;
    for (const auto& [n, bytes]: data) if (n.starts_with(prefix)) out.objects.push_back({n});
    co_return out;
  }

  kj::Promise<CreateResult> createOnce(std::string key, std::string bytes) {
    check(key == name && !writes++, "unexpected registration write");
    onWrite();
    if (pause) co_await *std::exchange(pause, nullptr);
    if (result == CONFLICT) co_return CreateResult{false, 412};
    if (result == DENIED) failStorage("publication denied");
    if (result != UNKNOWN_EMPTY) data.emplace(key, bytes);
    if (result == UNKNOWN || result == UNKNOWN_EMPTY) {
      auto lost = storageFailure(kj::Exception::Type::FAILED, kj::str("no reply"));
      markWriteOutcomeUnknown(lost);
      kj::throwFatalException(kj::mv(lost));
    }
    co_return CreateResult{true, 200};
  }
};

struct Site final: catalog::RegistrationWindow<Objects>, NodeDirectory,
                   data::RetirementStore, data::VoluntaryDepartureStore {
  Objects objects;
  Bucket bucket = newBucket(integration::FORMAT);
  MemberFeatures local{"east", bucket.clusterId, {"known"}};
  bool admitted = true, pending = false, stopped = false, retiredHere = false;
  bool allow = true, loseAtBegin = false, flushed = false, activated = false;
  unsigned settledCount = 0;
  data::NodeRegistrationGate gate{"east", "local", *this, *this, *this};
  catalog::EpochPublisher<Objects> publisher;

  explicit Site(kj::Timer& timer, uint32_t delay = 0): publisher(objects, *this, bucket, local, record, timer, delay,
      [this] { stopped = true; }) {
    objects.data[key(Marker::BUCKET)] = encodeBucket(bucket);
    objects.onWrite = [&] { check(pending && flushed && admitted, "sent without durable authority"); };
  }

  kj::Promise<bool> start() { return gate.registerAndActivateEpoch(id.epoch, publisher); }
  bool heldFor(const Objects& store, const Bucket& expected, const MemberFeatures& member,
      const NodeRegistration& candidate) const override {
    return &store == &objects && expected == bucket && member == local && candidate == id && admitted;
  }
  bool begin() override {
    check(!pending && flushed, "unprepared registration");
    if (!allow) return false;
    if (loseAtBegin) admitted = false;
    pending = true;
    return true;
  }
  void settled() override {
    check(pending, "settled twice");
    pending = false;
    ++settledCount;
  }

  std::optional<std::string> boundNodeId() const override { return flushed ? std::optional(id.nodeId) : std::nullopt; }
  bool recorded(const NodeRegistration& reg) const override { return flushed && reg == id; }
  kj::Promise<std::optional<NodeRegistration>> newest(std::string) override {
    if (!objects.data.contains(name)) co_return std::nullopt;
    co_return id;
  }
  kj::Promise<bool> retired(std::string) override { co_return retiredHere; }
  kj::Promise<bool> bindAndFlush(NodeRegistration reg) override {
    flushed = reg == id;
    co_return flushed;
  }
  bool activateIfCurrent(const NodeRegistration& reg) override {
    activated = reg == id && !retiredHere;
    return activated;
  }
  kj::Promise<data::Retirement> createOnce(const WriteToken&, data::Retirement) override { KJ_UNREACHABLE; }
  kj::Promise<void> removeMembership(const WriteToken&, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<void> removeDurableUsage(const WriteToken&, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<data::VoluntaryDepartureState>> load(std::string) override { co_return std::nullopt; }
  kj::Promise<data::VoluntaryDepartureState> update(std::string,
      std::function<void(data::VoluntaryDepartureState&)>) override { KJ_UNREACHABLE; }
};

void exercise(kj::WaitScope& wait) {
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  for (auto result: {Objects::SUCCESS, Objects::UNKNOWN}) {
    Site s(timer, 5);
    check(!s.publisher.fenceHeld({"east", "other", 4}) && !s.publisher.fenceHeld({"east", "local", 5}),
        "shared another registration's fence");
    s.objects.result = result;
    s.objects.data[key(FeatureKey{"optional"})] = encodeFeature({"optional", Feature::MAY_IGNORE, s.bucket.format});
    auto started = s.start();
    check(!started.poll(wait) && s.objects.writes == 1 && s.pending == (result == Objects::UNKNOWN) &&
        !s.objects.lastReadWasRegistration() && !s.activated, "skipped settle delay");
    check(std::ranges::count(s.objects.reads, key(Marker::BUCKET)) == 2 &&
        std::ranges::count(s.objects.reads, key(FeatureKey{"optional"})) == 1,
        "did not recheck the marker and registered features");
    timer.advanceTo(timer.now() + 5 * kj::MILLISECONDS);
    check(started.wait(wait) && s.gate.activeEpoch() == 4 && s.activated && !s.pending &&
        s.settledCount == 1 && s.objects.lastReadWasRegistration() &&
        decodeNodeRegistration(s.objects.data.at(name), id) == s.local, "failed to publish verified bytes");
    check(!s.publisher.publishIfFenced(id).wait(wait) && s.objects.writes == 1, "reused a publication");
  }
  for (unsigned step = 0; step < 7; ++step) {
    Site s(timer);
    if (step == 0) s.admitted = false;
    if (step == 1) s.objects.onList = [&] { s.admitted = false; };
    if (step == 2) s.allow = false;
    if (step == 3) s.loseAtBegin = true;
    if (step == 4) s.objects.data[key(Marker::BUCKET)] = encodeBucket(newBucket(integration::FORMAT));
    if (step == 5) s.objects.data[key(FeatureKey{"new"})] =
        encodeFeature({"new", Feature::MUST_UNDERSTAND, s.bucket.format});
    if (step == 6) s.objects.data[key(Marker::LEGACY_ROOT)] = "legacy";
    check(!s.start().wait(wait) && s.stopped == (step >= 4) && !s.activated && !s.pending &&
        !s.objects.writes && !s.gate.activeEpoch(), "registration bypassed the final admission");
  }
  for (unsigned step = 0; step < 4; ++step) {
    Site s(timer);
    s.objects.onRead = [&] {
      if (step == 0) s.admitted = false;
      if (step == 1) s.retiredHere = true;
      if (step >= 2) {
        auto changed = s.local;
        changed.known.clear();
        s.objects.data[name] = encodeNodeRegistration(record, changed);
      }
    };
    if (step == 3) s.objects.result = Objects::UNKNOWN;
    check(!s.start().wait(wait) && !s.pending && s.settledCount == 1 && !s.activated &&
        !s.gate.activeEpoch(), "activated without current evidence");
  }
  {
    Site s(timer);
    s.objects.onList = [&] { s.objects.data[name] = encodeNodeRegistration(record, s.local); };
    s.objects.result = Objects::CONFLICT;
    check(!s.start().wait(wait) && !s.pending && !s.activated && s.settledCount == 1 &&
        !s.objects.lastReadWasRegistration(), "adopted a refused create");
  }
  {
    Site s(timer);
    s.objects.result = Objects::UNKNOWN;
    s.objects.onRead = [] { failStorage("unavailable read"); };
    bool failed = false;
    try { s.start().wait(wait); }
    catch (const kj::Exception& error) { failed = isWriteOutcomeUnknown(error); }
    check(failed && s.pending && !s.activated && !s.stopped && s.objects.writes == 1,
        "lost uncertainty after a failed read");
  }
  {
    Site s(timer);
    s.objects.onList = [] { failStorage("outage"); };
    bool failed = false;
    try { s.start().wait(wait); }
    catch (const kj::Exception& error) { failed = isStorageFailure(error); }
    check(failed && !s.stopped && !s.pending && !s.objects.writes, "treated a read outage as a mismatch");
  }
  {
    Site s(timer);
    s.objects.data[key(Marker::BUCKET)] = "{";
    bool failed = false;
    try { s.start().wait(wait); }
    catch (const kj::Exception&) { failed = true; }
    check(failed && s.stopped && !s.pending && !s.objects.writes, "malformed marker did not stop the node");
  }
  for (auto result: {Objects::UNKNOWN_EMPTY, Objects::DENIED}) {
    Site s(timer);
    s.objects.result = result;
    bool failed = false;
    try { s.start().wait(wait); }
    catch (const kj::Exception& error) {
      bool uncertain = result == Objects::UNKNOWN_EMPTY;
      check(isWriteOutcomeUnknown(error) == uncertain && s.pending == uncertain &&
          (s.objects.lastReadWasRegistration()) == uncertain, "wrong outcome or early admission release");
      failed = true;
    }
    check(failed && !s.activated && s.objects.writes == 1 && !s.stopped, "publication failure disappeared");
  }
  Site s(timer);
  auto pause = kj::newPromiseAndFulfiller<void>();
  s.objects.pause = &pause.promise;
  {
    auto running = s.start();
    check(!running.poll(wait) && !s.objects.pause && s.pending, "failed to suspend publication");
  }
  check(s.pending && !s.activated && !s.settledCount, "cancellation released admission");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  exercise(wait);
}
