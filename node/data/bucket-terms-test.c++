#include "bucket-terms.h"
#include "test-listing-progress.h"

#include <map>
#include <stdexcept>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

const Shard shard{std::string(64, 'a'), 3}, other{std::string(64, 'b'), 3};
const Member self{"local", 19};

void expect(bool ok, const char* reason) {
  if (!ok) throw std::runtime_error(reason);
}
template <typename T>
void rejected(kj::Promise<T> promise, kj::WaitScope& wait) {
  try {
    promise.wait(wait);
  } catch (const kj::Exception&) {
    return;
  }
  throw std::runtime_error("accepted uncertain or inconsistent evidence");
}

TermRecord proposal() {
  return {shard, 9, self, "instance", std::string(32, 'e'), "restart", 12,
      Member{"previous", 8}, 8, {"peer"}, 1};
}

// Keep the test independent of the term module. The decoder deliberately
// ignores suffixes so a decoded identity alone cannot prove a create.
struct Records {
  std::string encodeTerm(const TermRecord& record) const { return "proposal-" + record.nonce; }
  std::optional<TermRecord> decodeTerm(std::string_view bytes) const {
    auto result = proposal();
    if (bytes.starts_with("proposal-")) return result;
    if (bytes == "other") result.shard = other;
    else if (bytes == "eight") result.number = 8;
    else return {};
    return result;
  }
  std::string encodeStart(Start start) const { return start == Start::OPEN ? "open" : "void"; }
  std::optional<Start> decodeStart(std::string_view bytes) const {
    if (bytes == "open") return Start::OPEN;
    if (bytes == "void") return Start::VOID;
    return {};
  }
  std::optional<Release> decodeRelease(std::string_view bytes) const {
    Release result{shard, 9, self};
    if (bytes == "foreign") result.shard = other;
    else if (bytes == "earlier") result.number = 8;
    else if (bytes == "owner") result.owner.nodeId = "another";
    else if (bytes == "epoch") result.owner.nodeEpoch++;
    else if (bytes != "released") return {};
    return result;
  }
};

std::string name(uint64_t number, EpochKey::Kind kind = EpochKey::TERM) {
  return key(EpochKey{shard, number, kind});
}

struct Store {
  enum Mode { NORMAL, LOST, IN_FLIGHT, FAILED } mode = NORMAL;
  bool live = true, active = true, expireOnRead = false, failListing = false;
  unsigned cycle = 0;
  unsigned writes = 0, reads = 0, lists = 0, markers = 0, checks = 0;
  std::map<std::string, std::string> bucket;
  std::function<kj::Promise<void>()> onWrite = [] { return kj::READY_NOW; };

  kj::Promise<CreateResult> createOnce(std::string path, std::string bytes) {
    ++writes;
    co_await onWrite();
    if (mode == IN_FLIGHT) co_return CreateResult{false, 409};
    if (mode == FAILED) failStorage("request failed before write");
    auto created = bucket.emplace(std::move(path), std::move(bytes)).second;
    if (mode == LOST) {
      auto error = KJ_EXCEPTION(DISCONNECTED, "lost reply");
      markWriteOutcomeUnknown(error);
      kj::throwFatalException(kj::mv(error));
    }
    co_return CreateResult{created, created ? 200u : 412u};
  }
  kj::Promise<ObjectResponse> get(std::string path) {
    ++reads;
    if (expireOnRead) live = false;
    if (!bucket.contains(path)) return ObjectResponse{404, {}};
    return ObjectResponse{200, bucket.at(path)};
  }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t, std::string cursor) {
    ++lists;
    KJ_REQUIRE(prefix == epochsPrefix(shard));
    ObjectListingPage page;
    if (cycle) {
      if (cycle <= 3) page.nextToken = cycle == 2 ? "B" : "A";
      ++cycle;
    } else if (cursor.empty()) {
      page.objects = {{name(8)}, {name(8, EpochKey::START)}};
      page.nextToken = "second";
    } else {
      KJ_REQUIRE(cursor == "second");
      if (failListing) failStorage("listing interrupted");
      page.objects = {{name(9)}, {name(10, EpochKey::RELEASED)}, {prefix + "unknown"},
          {key(EpochKey{other, 12, EpochKey::TERM})}};
    }
    return page;
  }
  auto terms() {
    return BucketTerms<Store, Records, TestListingProgress>(*this, {}, shard, self, {
      [this] { return live; },
      [this]() -> kj::Promise<void> { ++markers; return kj::READY_NOW; },
      [this]() -> kj::Promise<bool> { ++checks; return active; },
      [](std::string node) -> kj::Promise<bool> { return node == "retired"; }
    });
  }
};

void evidence(kj::WaitScope& wait) {
  Store store;
  auto terms = store.terms();
  terms.checkMarker().wait(wait);
  expect(store.markers == 1 && terms.active(shard).wait(wait), "skipped marker or namespace");
  store.active = false;
  expect(!terms.active(shard).wait(wait) && store.checks == 2, "cached live namespace");
  expect(!terms.declaredLost("absent").wait(wait) && terms.declaredLost("retired").wait(wait),
      "membership loss counted as retirement");
  rejected(terms.active(other), wait);

  store.bucket[name(9)] = Records{}.encodeTerm(proposal());
  store.bucket[name(8)] = "eight";
  expect(terms.latest(shard).wait(wait)->number == 9 && store.lists == 2 && store.reads == 1,
      "latest skipped a page or read the wrong key");
  expect(TestListingProgress::calls == 2, "missed a term page");
  store.cycle = 1;
  rejected(terms.latest(shard), wait);
  expect(store.cycle == 4, "passed a repeated term cursor");
  store.cycle = 0;
  expect(terms.latest(shard).wait(wait)->number == 9, "failed to restart term listing");
  expect(terms.previous(shard, 9).wait(wait)->number == 8, "wrong predecessor");
  expect(!terms.previous(shard, 1).wait(wait), "invented term zero");
  store.failListing = true;
  rejected(terms.latest(shard), wait);
  store.bucket.erase(name(8));
  rejected(terms.previous(shard, 9), wait);
  for (auto bad : {"other", "eight", "invalid"}) {
    store.bucket[name(9)] = bad;
    rejected(terms.previous(shard, 10), wait);
  }
}

void winners(kj::WaitScope& wait) {
  for (auto mode : {Store::NORMAL, Store::LOST}) {
    Store store;
    auto terms = store.terms();
    store.mode = mode;
    expect(terms.createTerm(proposal()).wait(wait), "lost our own term");
    expect(store.bucket.at(name(9)) == Records{}.encodeTerm(proposal()), "wrong term key or body");
    expect(store.reads == (mode == Store::LOST ? 1 : 0), "unproved create");
    expect(terms.createTerm(proposal()).wait(wait), "same proposal did not resume");
    store.bucket[name(9)] += "-extra";
    expect(!terms.createTerm(proposal()).wait(wait), "accepted different bytes");
    store.bucket[name(9)] = Records{}.encodeTerm(proposal());
    auto another = proposal();
    another.nonce[0] = 'f';
    expect(!terms.createTerm(another).wait(wait), "ignored the proposal nonce");
    expect(terms.createStart(shard, 9, Start::VOID).wait(wait) == Start::VOID, "lost a VOID");
    expect(terms.createStart(shard, 9, Start::OPEN).wait(wait) == Start::VOID, "overrode a VOID");
    store.bucket[name(9, EpochKey::START)] = "invalid";
    rejected(terms.createStart(shard, 9, Start::OPEN), wait);
    expect(store.writes == 7, "retried a conditional write");
  }
  Store store;
  auto terms = store.terms();
  store.mode = Store::IN_FLIGHT;
  rejected(terms.createTerm(proposal()), wait);
  rejected(terms.createStart(shard, 9, Start::OPEN), wait);
  expect(store.reads == 2 && store.writes == 2, "409 proved success or triggered a second PUT");
  store.mode = Store::FAILED;
  store.bucket[name(9)] = Records{}.encodeTerm(proposal());
  rejected(terms.createTerm(proposal()), wait);
  expect(store.reads == 2, "definite failure became a successful retry");
}

void releases(kj::WaitScope& wait) {
  Store store;
  auto terms = store.terms();
  auto release = name(9, EpochKey::RELEASED);
  expect(!terms.released(shard, 9).wait(wait), "absent release counted");
  store.bucket[release] = "released";
  rejected(terms.released(shard, 9), wait);
  store.bucket[name(9)] = Records{}.encodeTerm(proposal());
  expect(terms.released(shard, 9).wait(wait), "ignored matching release");
  for (auto bad : {"invalid", "foreign", "earlier", "owner", "epoch"}) {
    store.bucket[release] = bad;
    rejected(terms.released(shard, 9), wait);
  }
}

void fenced(kj::WaitScope& wait) {
  Store store;
  auto terms = store.terms();
  auto record = proposal();
  ++record.owner.nodeEpoch;
  rejected(terms.createTerm(record), wait);
  record.owner = {"other", self.nodeEpoch};
  rejected(terms.createTerm(record), wait);
  store.live = false;
  rejected(terms.createTerm(proposal()), wait);
  rejected(terms.createStart(shard, 9, Start::OPEN), wait);
  expect(store.writes == 0, "fenced owner wrote to the store");

  store.live = true;
  auto gate = kj::newPromiseAndFulfiller<void>();
  store.onWrite = [&] { return kj::mv(gate.promise); };
  auto pending = terms.createTerm(proposal());
  expect(!pending.poll(wait), "claimed before response");
  store.live = false;
  gate.fulfiller->fulfill();
  rejected(kj::mv(pending), wait);
  expect(store.writes == 1 && store.bucket.contains(name(9)), "late term did not land");
  store.live = true;
  store.expireOnRead = true;
  rejected(terms.previous(shard, 10), wait);
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  evidence(wait);
  winners(wait);
  releases(wait);
  fenced(wait);
}
