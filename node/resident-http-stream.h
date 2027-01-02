#pragma once

#include <kj/async-io.h>
#include <kj/debug.h>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <unordered_map>
#include <vector>

// The product and threaded kernel use the same local stream implementation.
// One physical socket per active registration. An OPEN bit on the first
// payload creates a logical lane. Two bounded byte windows per lane keep a
// slow HTTP reader from blocking independent responses. FIN is a half close.
// No lane numbers are recycled and a failed write is never replayed.
namespace coworkerd::resident_http {
using Bytes = kj::ArrayPtr<const kj::byte>;
using Pieces = kj::ArrayPtr<const Bytes>;
using Stream = kj::Own<kj::AsyncIoStream>;
// Both endpoints are local to the same node. The registration preface
// negotiates this native-endian version before either side can send a GET.
constexpr uint64_t VERSION = 3;
// Before entry only the first three results prove that the Worker did not run.
// A failure after response headers always truncates that response.
enum class Outcome : uint8_t {
  CAPACITY = 'N', RETIRED = 'R', EXPIRED = 'E',
  UNSUPPORTED = 'U', UNCERTAIN = 'X', CPU = 'C', MEMORY = 'M', PRESSURE = 'P',
  COMPLETE = 'Z', DRAINING = 'W'
};
inline bool refused(Outcome code) {
  return code == Outcome::CAPACITY || code == Outcome::RETIRED || code == Outcome::EXPIRED;
}
struct Totals {
  uint64_t starts, cpuNs, peak, memoryMiB, refused;
};
static_assert(sizeof(Totals) == 40);
constexpr uint32_t OPEN = 0x80000000u;
constexpr uint32_t FIN = 0u;
constexpr uint32_t CREDIT = 0xffffffffu;
constexpr size_t QUANTUM = 65536;
constexpr size_t WINDOW = 2 * QUANTUM;
constexpr size_t FRAME_PAYLOAD = 32768;
constexpr size_t MAX_PART = FRAME_PAYLOAD + 5;
// The ordinary local RPC reader admits messages up to 64 MiB. This is a
// limit on the whole encoded head, independent of any individual frame.
constexpr size_t MAX_RESPONSE_HEAD = 64u << 20;
constexpr size_t MAX_FEATURE = 256;
constexpr size_t MAX_IDLE_BATCH = WINDOW;
constexpr size_t MAX_LANES = 256;
struct Lane;
struct Bus final : std::enable_shared_from_this<Bus>, kj::TaskSet::ErrorHandler {
  Bus() : tasks(*this) {}
  // The execution owner sends one cumulative sample alongside a batch.
  // It costs no extra acknowledgement, timer or descriptor.
  std::function<Totals()> sample;
  std::function<void(Totals)> observe;
  uint32_t seq = 0;
  bool dead = false, flushing = false;
  Stream wire;
  std::unordered_map<uint32_t, Lane*> lanes;
  std::vector<kj::byte> pending, sending;
  kj::Maybe<kj::Function<void(Stream)>> accept;
  kj::TaskSet tasks;

  void taskFailed(kj::Exception&&) override { stop(); }
  void stop();
  Stream open(uint32_t id = 0);
  void ingest(uint32_t id, uint32_t size, Bytes payload);
  void send(uint32_t id, uint32_t tag, Pieces parts) {
    KJ_REQUIRE(!dead);
    size_t at = pending.size(), amount = (tag == CREDIT ? 0 : tag);
    KJ_REQUIRE(amount <= MAX_PART && at + 8 + amount <= MAX_LANES * (WINDOW + 16));

    pending.resize(at + 8 + amount);
    auto dst = pending.data() + at;
    memcpy(dst, &id, 4);
    memcpy(dst + 4, &tag, 4);
    dst += 8;
    for (auto part : parts) {
      if (part.size()) {
        memcpy(dst, part.begin(), part.size());
        dst += part.size();
      }
    }
    if (!flushing) {
      flushing = true;
      tasks.add(kj::evalLater([this]() { return flush(); }));
    }
  }
  kj::Promise<void> flush() {
    while (!pending.empty() && !dead) {
      sending.clear();
      pending.swap(sending);
      Bytes bytes = kj::arrayPtr(sending.data(), sending.size());
      if (sample) {
        const uint32_t head[] = {0, sizeof(Totals)};
        const Totals totals = sample();
        Bytes block[] = {kj::arrayPtr(head, 2).asBytes(), kj::arrayPtr(&totals, 1).asBytes(), bytes};
        co_await wire->write(kj::arrayPtr(block, 3));
      } else {
        co_await wire->write(bytes);
      }
    }
    // Both vectors can grow during a burst. The last borrowed write is
    // complete and the next batch has not started, so neither is in use.
    if (sending.capacity() > MAX_IDLE_BATCH) std::vector<kj::byte>().swap(sending);
    if (pending.capacity() > MAX_IDLE_BATCH) std::vector<kj::byte>().swap(pending);
    flushing = false;
  }
  kj::Promise<void> readLoop() {
    KJ_DEFER(stop());
    kj::byte buf[65536];
    size_t have = 0, pos = 0;
    for (;;) {
      while (have - pos >= 8) {
        uint32_t id, tag;
        memcpy(&id, buf + pos, 4);
        memcpy(&tag, buf + pos + 4, 4);
        auto len = tag == CREDIT ? 0 : tag;
        KJ_REQUIRE(len <= MAX_PART);
        if (have - pos < 8 + len) break;
        if (id == 0) {
          KJ_REQUIRE(len == sizeof(Totals) && bool(observe));
          Totals totals;
          memcpy(&totals, buf + pos + 8, len);
          observe(totals);
        } else {
          ingest(id, tag, kj::arrayPtr(buf + pos + 8, len));
        }
        pos += 8 + len;
      }
      have -= pos;
      if (have) memmove(buf, buf + pos, have);
      pos = 0;
      size_t n = co_await wire->tryRead(buf + have, 1, sizeof(buf) - have);
      if (!n) {
        KJ_REQUIRE(have == 0);
        co_return;
      }
      have += n;
    }
  }
};

struct Lane final : kj::AsyncIoStream {
  std::shared_ptr<Bus> bus;
  uint32_t id;
  bool fresh, incomingDone = false, outgoingDone = false;
  std::vector<kj::byte> queued;
  size_t pos = 0, consumed = 0, credit = WINDOW;
  kj::Own<kj::PromiseFulfiller<void>> writable;
  kj::Own<kj::PromiseFulfiller<size_t>> reader;
  void* dst = nullptr;
  size_t minRead = 0, maxRead = 0;
  kj::Maybe<kj::ForkedPromise<void>> disconnected;
  kj::Own<kj::PromiseFulfiller<void>> signal;
  Lane(std::shared_ptr<Bus> b, uint32_t n, bool first) : bus(kj::mv(b)), id(n), fresh(first) {}
  ~Lane() noexcept(false) {
    bus->lanes.erase(id);
    shutdownWrite();
  }
  void shutdownWrite() override {
    if (!outgoingDone && !fresh && !bus->dead) {
      try {
        bus->send(id, FIN, {});
      } catch (const kj::Exception&) {
        bus->stop();
      }
    }
    outgoingDone = true;
  }
  static void wake(kj::Own<kj::PromiseFulfiller<void>>& f) {
    if (f.get()) {
      f->fulfill();
      f = nullptr;
    }
  }
  void releaseIdleBuffer() {
    if (queued.empty() && queued.capacity() > 4096) std::vector<kj::byte>().swap(queued);
  }
  void stop() {
    incomingDone = true;
    deliver();
    wake(writable);
    wake(signal);
  }
  kj::Promise<void> whenWriteDisconnected() override {
    if (bus->dead || incomingDone) return kj::READY_NOW;
    KJ_IF_SOME(p, disconnected) return p.addBranch();
    auto pair = kj::newPromiseAndFulfiller<void>();
    signal = kj::mv(pair.fulfiller);
    disconnected = pair.promise.fork();
    return KJ_ASSERT_NONNULL(disconnected).addBranch();
  }
  void ingest(uint32_t tag, Bytes data) {
    if (tag == CREDIT) {
      KJ_REQUIRE(credit <= WINDOW - QUANTUM);
      credit += QUANTUM;
      wake(writable);
      return;
    }
    KJ_REQUIRE(!incomingDone);
    if (tag == FIN) {
      incomingDone = true;
      wake(signal);
    } else {
      KJ_REQUIRE(queued.size() - pos + data.size() <= WINDOW);
      // Charge the frame header too. Return its eight bytes now that
      // parsing is complete. Payload credit follows the actual reader.
      account(8);
      // A cancelled tryRead() invalidates the borrowed buffer immediately.
      // No await between isWaiting() and memcpy on the owning event loop.
      if (queued.empty() && reader.get() && reader->isWaiting() && data.size() >= minRead &&
          data.size() <= maxRead) {
        memcpy(dst, data.begin(), data.size());
        complete(data.size());
        return;
      }
      if (pos && queued.size() + data.size() > WINDOW) {
        queued.erase(queued.begin(), queued.begin() + pos);
        pos = 0;
      }
      queued.insert(queued.end(), data.begin(), data.end());
    }
    deliver();
  }
  void account(size_t n) {
    consumed += n;
    while (consumed >= QUANTUM && !bus->dead) {
      consumed -= QUANTUM;
      bus->send(id, CREDIT, {});
    }
  }
  void complete(size_t n) {
    account(n);
    reader->fulfill(kj::mv(n));
    reader = nullptr;
    dst = nullptr;
  }
  size_t dequeue(void* buffer, size_t max) {
    auto n = kj::min(queued.size() - pos, max);
    if (n) memcpy(buffer, queued.data() + pos, n);
    pos += n;
    if (pos == queued.size()) {
      queued.clear();
      pos = 0;
    }
    return n;
  }
  void deliver() {
    if (reader.get() && reader->isWaiting() && (queued.size() - pos >= minRead || incomingDone))
      complete(dequeue(dst, maxRead));
  }
  kj::Promise<size_t> tryRead(void* buffer, size_t min, size_t max) override {
    KJ_REQUIRE(min <= max && min <= QUANTUM);
    KJ_REQUIRE(!reader.get() || !reader->isWaiting(), "overlapping reads");
    if (queued.size() - pos >= min || incomingDone || bus->dead) {
      auto n = dequeue(buffer, max);
      account(n);
      return n;
    }
    dst = buffer;
    minRead = min;
    maxRead = max;
    auto pair = kj::newPromiseAndFulfiller<size_t>();
    reader = kj::mv(pair.fulfiller);
    return kj::mv(pair.promise);
  }
  kj::Promise<void> write(Bytes part) override {
    // 'part' lives until push has copied the payload. Keep that view in a
    // coroutine frame if credit can stall the send.
    if (part.size() == 0) return kj::READY_NOW;
    if (credit >= part.size() + 8) return push(kj::arrayPtr(&part, 1), part.size());
    return delayed(part);
  }
  kj::Promise<void> delayed(Bytes part) { co_await write(kj::arrayPtr(&part, 1)); }
  kj::Promise<void> write(Pieces parts) override {
    size_t size = 0;
    for (auto part : parts) size += part.size();
    if (size == 0) return kj::READY_NOW;
    if (size + 8 <= credit) return push(parts, size);
    return waitForCredit(parts, size);
  }
  kj::Promise<void> waitForCredit(Pieces parts, size_t size) {
    KJ_REQUIRE(size <= MAX_PART);
    while (credit < size + 8) {
      KJ_REQUIRE(!bus->dead && !outgoingDone);
      auto pair = kj::newPromiseAndFulfiller<void>();
      writable = kj::mv(pair.fulfiller);
      co_await kj::mv(pair.promise);
    }
    co_await push(parts, size);
  }
  kj::Promise<void> push(Pieces parts, size_t size) {
    KJ_REQUIRE(!outgoingDone && !bus->dead && size <= MAX_PART && size + 8 <= credit);
    if (size) {
      bus->send(id | (fresh ? OPEN : 0), size, parts);
      fresh = false;
      credit -= size + 8;
    }
    return kj::READY_NOW;
  }
};

inline void Bus::stop() {
  if (dead) return;
  dead = true;
  for (auto& entry : lanes) entry.second->stop();
  if (wire.get()) {
    try {
      wire->shutdownWrite();
    } catch (const kj::Exception&) {
    }
  }
}
inline Stream Bus::open(uint32_t id) {
  bool first = id == 0;
  KJ_REQUIRE(!dead && lanes.size() < MAX_LANES && seq < OPEN - 1);
  if (first)
    id = ++seq;
  else {
    KJ_REQUIRE(id > seq && id < OPEN);
    seq = id;
  }
  auto stream = kj::heap<Lane>(shared_from_this(), id, first);
  lanes.emplace(id, stream.get());
  return kj::mv(stream);
}
inline void Bus::ingest(uint32_t id, uint32_t tag, Bytes payload) {
  if (id & OPEN) {
    id &= ~OPEN;
    KJ_REQUIRE(id && tag != FIN && tag != CREDIT);
    KJ_REQUIRE(accept != kj::none && id > seq && id < OPEN);
    // A FIN and a subsequent OPEN may arrive before the old coroutine
    // runs its destructor. Refuse only this new call under saturation.
    if (lanes.size() >= MAX_LANES) {
      seq = id;
      send(id, FIN, {});
      return;
    }
    auto peer = open(id);
    lanes.at(id)->ingest(tag, payload);
    KJ_ASSERT_NONNULL(accept)(kj::mv(peer));
  } else {
    auto i = lanes.find(id);
    if (i != lanes.end())
      i->second->ingest(tag, payload);
    else
      KJ_REQUIRE(id <= seq);  // Already retired. Lane numbers never recycle.
  }
}
}  // namespace coworkerd::resident_http
