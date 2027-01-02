#include "resident-http-account.h"

#include <kj/async.h>
#include <array>
#include <barrier>
#include <thread>

namespace {
using namespace coworkerd::resident_http;

// A full response window on one lane must not delay the next response on
// its neighbor. Cancel one outstanding read and verify that it can never
// receive bytes after the caller has reclaimed its buffer.
void flowControl(kj::WaitScope& wait) {
  auto client = std::make_shared<Bus>();
  auto server = std::make_shared<Bus>();
  auto pipe = kj::newTwoWayPipe();
  client->wire = kj::mv(pipe.ends[0]);
  server->wire = kj::mv(pipe.ends[1]);
  std::vector<Stream> accepted;
  auto opened = kj::newPromiseAndFulfiller<void>();
  server->accept = [&](Stream lane) {
    accepted.push_back(kj::mv(lane));
    if (accepted.size() == 2) opened.fulfiller->fulfill();
  };
  server->sample = [] { return Totals{2, 99, 0, 0, 0}; };
  Totals observed{};
  client->observe = [&](Totals totals) { observed = totals; };
  auto readClient = client->readLoop().eagerlyEvaluate(nullptr);
  auto readServer = server->readLoop().eagerlyEvaluate(nullptr);
  auto slow = client->open();
  auto fast = client->open();
  const kj::byte word[] = {42};
  slow->write(kj::arrayPtr(word, 1)).wait(wait);
  fast->write(kj::arrayPtr(word, 1)).wait(wait);
  opened.promise.wait(wait);
  constexpr size_t payload = QUANTUM / 2 - 8;
  auto block = kj::heapArray<kj::byte>(payload);
  memset(block.begin(), 21, payload);
  for (unsigned i = 0; i < 4; ++i) accepted[0]->write(block.asPtr()).wait(wait);
  auto blocked = accepted[0]->write(block.asPtr()).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!blocked.poll(wait));

  kj::byte abandoned = 7;
  {
    auto outstanding = fast->tryRead(&abandoned, 1, 1);
    KJ_REQUIRE(!outstanding.poll(wait));
  }
  accepted[1]->write(kj::arrayPtr(word, 1)).wait(wait);
  kj::byte answer = 0;
  fast->read(kj::arrayPtr(&answer, 1)).wait(wait);
  KJ_REQUIRE(answer == 42 && abandoned == 7);
  KJ_REQUIRE(observed.starts == 2 && observed.cpuNs == 99);
  KJ_REQUIRE(!blocked.poll(wait));

  auto read = kj::heapArray<kj::byte>(2 * payload);
  slow->read(read.asPtr()).wait(wait);
  for (auto byte : read) KJ_REQUIRE(byte == 21);
  blocked.wait(wait);
  slow->read(read.asPtr()).wait(wait);
  slow->read(read.asPtr().first(payload)).wait(wait);
  auto& idle = static_cast<Lane&>(*slow);
  idle.releaseIdleBuffer();
  KJ_REQUIRE(idle.queued.capacity() <= 4096);

  auto ending = accepted[1]->whenWriteDisconnected();
  fast->shutdownWrite();
  ending.wait(wait);
  auto pending = fast->tryRead(&answer, 1, 1);
  server->stop();
  KJ_REQUIRE(pending.wait(wait) == 0);
  KJ_REQUIRE(client->dead);
}

template <class F>
void mustReject(F&& input) {
  bool rejected = false;
  try {
    input();
  } catch (const kj::Exception&) {
    rejected = true;
  }
  KJ_REQUIRE(rejected);
}

void accounting() {
  auto row = std::make_shared<Report>("default/service", "p1", 3, 7);
  Admission gate(2);
  gate.announce(row);
  std::vector<std::shared_ptr<Report>> rows;
  gate.collect(rows);
  gate.collect(rows);
  KJ_REQUIRE(rows.size() == 1);
  KJ_REQUIRE(gate.enter());
  KJ_REQUIRE(gate.enter());
  KJ_REQUIRE(!gate.enter());
  --gate.running;
  KJ_REQUIRE(gate.enter());
  row->sent = 3;
  row->publish({1, 30, 0, 0, 1});
  row->publish({2, 50, 0, 0, 1});
  mustReject([&] { row->publish({1, 50, 0, 0, 1}); });
  mustReject([&] { row->publish({2, 40, 0, 0, 1}); });
  mustReject([&] { row->publish({2, 50, 0, 0, 0}); });
  mustReject([&] { row->publish({3, 50, 0, 0, 1}); });
  KJ_REQUIRE(row->sample().starts == 2 && row->sample().cpuNs == 50);
}

// All contenders must finish admission before anyone can release a slot.
// The collector may observe the last publication concurrently with closure.
void concurrentAccounting() {
  Admission gate(2);
  std::barrier start(5), admitted(5), release(5);
  std::array<std::thread, 4> loops;
  for (size_t i = 0; i < loops.size(); ++i) {
    loops[i] = std::thread([&, i] {
      auto row = std::make_shared<Report>("service", "p0", 1, i + 1);
      gate.announce(row);
      start.arrive_and_wait();
      bool entered = gate.enter();
      admitted.arrive_and_wait();
      release.arrive_and_wait();
      if (entered) {
        ++row->sent;
        row->publish({1, 12, 0, 0, 0});
        --gate.running;
      }
      row->closed = true;
    });
  }
  start.arrive_and_wait();
  std::vector<std::shared_ptr<Report>> rows;
  gate.collect(rows);
  admitted.arrive_and_wait();
  auto running = gate.running.load();
  release.arrive_and_wait();
  uint64_t starts = 0;
  for (auto& row : rows) {
    while (!row->closed.load()) std::this_thread::yield();
    starts += row->sample().starts;
  }
  for (auto& loop : loops) loop.join();
  KJ_REQUIRE(rows.size() == loops.size() && running == 2 && gate.running.load() == 0);
  KJ_REQUIRE(starts == 2 && gate.rejected.load() == 2);
}

// Hold the first write open while the second vector fills. Neither batch
// may be reclaimed until the peer has consumed its borrowed bytes.
void releaseIdleBatches(kj::WaitScope& wait) {
  auto sender = std::make_shared<Bus>();
  auto pipe = kj::newTwoWayPipe();
  sender->wire = kj::mv(pipe.ends[0]);
  constexpr size_t count = 48;
  constexpr size_t size = 32760;
  auto block = kj::heapArray<kj::byte>(size);
  auto batch = [&](kj::byte value) {
    memset(block.begin(), value, size);
    Bytes pieces[] = {block.asPtr()};
    for (uint32_t i = 1; i <= count; ++i) sender->send(i, size, kj::arrayPtr(pieces, 1));
  };
  batch(11);
  kj::evalLater([] {}).wait(wait);
  KJ_REQUIRE(sender->sending.size() == count * (size + 8));
  batch(29);
  KJ_REQUIRE(sender->pending.size() == count * (size + 8));
  for (auto value : {11, 29}) {
    for (size_t i = 0; i < count; ++i) {
      uint32_t head[2];
      pipe.ends[1]->read(kj::arrayPtr(head, 2).asBytes()).wait(wait);
      KJ_REQUIRE(head[0] == i + 1 && head[1] == size);
      pipe.ends[1]->read(block.asPtr()).wait(wait);
      for (auto byte : block) KJ_REQUIRE(byte == value);
    }
  }
  kj::evalLater([] {}).wait(wait);
  KJ_REQUIRE(!sender->flushing && sender->pending.capacity() <= MAX_IDLE_BATCH &&
             sender->sending.capacity() <= MAX_IDLE_BATCH);
}

void invalidFrames(kj::WaitScope& wait) {
  for (auto length : {uint32_t(9), uint32_t(MAX_PART + 1)}) {
    auto bus = std::make_shared<Bus>();
    auto pipe = kj::newTwoWayPipe();
    bus->wire = kj::mv(pipe.ends[0]);
    const uint32_t header[] = {1, length};
    auto reading = bus->readLoop().eagerlyEvaluate(nullptr);
    pipe.ends[1]->write(kj::arrayPtr(header, 2).asBytes()).wait(wait);
    pipe.ends[1]->shutdownWrite();
    mustReject([&] { reading.wait(wait); });
    KJ_REQUIRE(bus->dead);
  }
}

}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  flowControl(wait);
  releaseIdleBatches(wait);
  accounting();
  concurrentAccounting();
  invalidFrames(wait);
}
