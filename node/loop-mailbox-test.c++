#include "loop-mailbox.h"

#include <kj/async-io.h>

#include <chrono>
#include <functional>
#include <future>
#include <iostream>
#include <string_view>
#include <thread>

namespace coworkerd {
namespace {

static_assert(crossesLoops<uint64_t> && crossesLoops<std::vector<std::string>> && crossesLoops<std::optional<kj::OwnFd>>);
static_assert(crossesLoops<std::shared_ptr<const std::string>>);
static_assert(!crossesLoops<std::shared_ptr<std::string>> && !crossesLoops<std::shared_ptr<void>>);
static_assert(!crossesLoops<kj::Promise<void>> && !crossesLoops<kj::Own<kj::PromiseFulfiller<void>>>);
static_assert(!crossesLoops<std::function<void()>> && !crossesLoops<const char*> && !crossesLoops<std::vector<kj::Own<int>>>);

using Strings = std::vector<std::string>;

// Stands for whatever belongs to one loop.
std::atomic<int> alive = 0, misplaced = 0;
struct Bound {
  Bound() { ++alive; }
  ~Bound() {
    --alive;
    if (std::this_thread::get_id() != home) ++misplaced;
  }
  KJ_DISALLOW_COPY_AND_MOVE(Bound);
  const std::thread::id home = std::this_thread::get_id();
};

// Both sides are the same, so that everything can be done in either direction.
struct Party final: private kj::TaskSet::ErrorHandler {
  using Mailbox = LoopMailbox<Party>;
  using Handle = LoopHandle<Party, std::string>;

  Party(kj::Timer& timer, std::shared_ptr<Mailbox> own, std::shared_ptr<Mailbox> other)
      : own(own), other(kj::mv(other)), timer(timer), end(*this, kj::mv(own), timer, *this), tasks(*this) {}

  template <typename T, typename Func, typename... Args>
  kj::Promise<T> ask(Func func, Args... args) { return end.ask<T>(other, func, kj::mv(args)...); }
  // Something of this side for the other one to hold.
  Handle keep() {
    Handle handle(own, [](Party& side, uint64_t number, std::string last) {
      side.seen.push_back("back " + last);
      KJ_REQUIRE(side.kept.erase(number) == 1);
    }, ++lastKept, std::string("unused"));
    kept.try_emplace(lastKept);
    return handle;
  }
  // Keeps entries, questions and answers on their way until the mailboxes close.
  kj::Promise<void> chat() {
    Bound bound;
    try {
      for (int i = 0;; ++i) {
        other->send([](Party& side, int number, Handle) { side.numbers.push_back(number); }, i, keep());
        auto slow = ask<Handle>([](Party& side, Handle held) -> kj::Promise<Handle> {
          Bound bound;
          co_await side.timer.afterDelay(50 * kj::MICROSECONDS);
          co_return side.keep();
        }, keep());
        auto dropped = ask<void>([](Party&, Handle held) -> kj::Promise<void> {
          Bound bound;
          co_await kj::Promise<void>(kj::NEVER_DONE);
        }, keep());
        auto back = co_await ask<Handle>([](Party&, Handle held) { return held; }, keep());
        if (i % 3 != 0) co_await slow;
      }
    } catch (const kj::Exception& error) {
      if (error.getType() != kj::Exception::Type::DISCONNECTED) throw;
    }
  }
  void taskFailed(kj::Exception&& error) override { errors.push_back(error.getDescription().cStr()); }

  const std::shared_ptr<Mailbox> own, other;
  kj::Timer& timer;
  Strings seen, errors;
  std::vector<int> numbers;
  uint64_t lastKept = 0;
  std::map<uint64_t, Bound> kept;
  std::vector<kj::Own<kj::PromiseFulfiller<int>>> gates;
  LoopEnd<Party> end;
  kj::TaskSet tasks;
};
using Handle = Party::Handle;

// `here` is on the thread of the test, the other side on one of its own.
struct Fixture {
  // Whatever is sent before begin() is there when the other side starts to read.
  explicit Fixture(bool begin = true) { if (begin) this->begin(); }
  ~Fixture() noexcept(false) { stop(); }

  void begin() {
    std::promise<void> ready;
    thread = std::thread([this, &ready]() {
      auto io = kj::setupAsyncIo();
      Party party(io.provider->getTimer(), toThere, toHere);
      ready.set_value();
      party.end.closed().wait(io.waitScope);
      seen = party.seen;
      errors = party.errors;
    });
    ready.get_future().wait();
  }
  void stop() {
    toThere->close();
    if (thread.joinable()) thread.join();
  }
  // Runs `func` as the other side, behind everything that was sent to it.
  template <typename Func>
  std::invoke_result_t<Func, Party&> onThere(Func func) {
    return here.ask<std::invoke_result_t<Func, Party&>>([](Party& side, uintptr_t func) {
      return (*reinterpret_cast<Func*>(func))(side);
    }, reinterpret_cast<uintptr_t>(&func)).wait(wait);
  }

  kj::AsyncIoContext io = kj::setupAsyncIo();
  kj::WaitScope& wait = io.waitScope;
  const std::shared_ptr<Party::Mailbox> toHere = std::make_shared<Party::Mailbox>(),
      toThere = std::make_shared<Party::Mailbox>();
  Party here{io.provider->getTimer(), toHere, toThere};
  Strings seen, errors;  // of the other side, when it has ended
  std::thread thread;
};

constexpr auto see = [](Party& side, std::string text) { side.seen.push_back(kj::mv(text)); };
Strings seenThere(Fixture& f) { return f.onThere([](Party& side) { return side.seen; }); }

std::atomic<int> delivered = -1;
void order() {
  Fixture f(false);
  f.toThere->send([](Party& side) {
    see(side, "1");
    side.own->send(see, std::string("4"));
  });
  f.toThere->send(see, std::string("2"));
  f.toThere->send([](Party&) -> void { KJ_FAIL_REQUIRE("the entry failed"); });
  auto own = loopCall<Party>(see, std::string("3"));
  f.toThere->post(kj::mv(own));
  f.begin();
  seenThere(f);
  KJ_REQUIRE(seenThere(f) == Strings({"1", "2", "3", "4"}), "in the order sent, past one that fails");
  const auto errors = f.onThere([](Party& side) { return side.errors; });
  KJ_REQUIRE(errors.size() == 1 && errors[0].find("the entry failed") != std::string::npos);

  // Both threads send to both sides at the same time.
  static constexpr int COUNT = 20'000;
  f.toThere->send([](Party& side) { for (int i = 0; i < COUNT; ++i) side.other->send([](Party& side, int number) {
    side.numbers.push_back(number);
  }, i); });
  for (int i = 0; i < COUNT; ++i) f.toThere->send([](Party& side, int number) { side.numbers.push_back(number); }, i);
  const auto check = [](Party& side) {
    KJ_REQUIRE(side.numbers.size() == COUNT);
    for (int i = 0; i < COUNT; ++i) KJ_REQUIRE(side.numbers[i] == i);
  };
  f.onThere(check);
  check(f.here);

  // One entry at a time, each sent the moment the one before it was delivered: one that comes while the other side
  // goes to sleep wakes it.
  for (int i = 0; i < 20'000; ++i) {
    f.toThere->send([](Party&, int number) { delivered.store(number, std::memory_order_release); }, i);
    for (const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(5); delivered.load() != i;)
      KJ_REQUIRE(std::chrono::steady_clock::now() < until, "an entry waits while its loop sleeps", i);
  }
}

// A full mailbox lets the loop's timers and sockets run in between.
void turns() {
  static constexpr int COUNT = LoopEnd<Party>::ENTRIES_PER_TURN * 3;
  Fixture f(false);
  f.toThere->send([](Party& side) {
    side.tasks.add(side.timer.afterDelay(0 * kj::MILLISECONDS).then([&side]() {
      side.seen.push_back(std::to_string(side.numbers.size()));
    }));
  });
  for (int i = 0; i < COUNT; ++i) f.toThere->send([](Party& side, int number) { side.numbers.push_back(number); }, i);
  f.begin();
  KJ_REQUIRE(f.onThere([](Party& side) { return side.numbers.size(); }) == COUNT);
  const auto atTimer = std::stoi(seenThere(f).at(0));
  KJ_REQUIRE(atTimer >= 1 && atTimer <= COUNT * 2 / 3, atTimer);
}

void closed() {
  Fixture f(false);
  const auto never = [](Party& side, Handle) { see(side, "ran"); };
  f.toThere->send(never, f.here.keep());
  f.toThere->close();
  f.wait.poll();
  KJ_REQUIRE(f.here.seen == Strings({"back unused"}) && f.here.kept.empty(), "what waits is dropped with what it holds");
  f.toThere->send(never, f.here.keep());
  f.wait.poll();
  KJ_REQUIRE(f.here.seen.size() == 2 && f.here.kept.empty());
  f.begin();
  f.stop();
  KJ_REQUIRE(f.seen.empty());
}

std::atomic<int> signalled;
void signal() {
  Fixture f(false);
  LoopSignal<Party> cell(f.toThere, [](Party& side) { side.numbers.push_back(signalled); });
  for (signalled = 1; signalled < 5; ++signalled) cell.raise();
  f.begin();
  const auto numbers = [](Party& side) { return side.numbers; };
  KJ_REQUIRE(f.onThere(numbers) == std::vector<int>({5}), "the waiting entry reads the newest value");
  cell.raise();
  KJ_REQUIRE(f.onThere(numbers) == std::vector<int>({5, 5}));
  // Whatever changes while it is delivered is told once more: the last change is never missed.
  for (int i = 0; i < 20'000; ++i) {
    signalled = i;
    cell.raise();
  }
  KJ_REQUIRE(f.onThere(numbers).back() == 19'999);
  // Also when that is the delivery's own doing.
  static LoopSignal<Party>* again;
  LoopSignal<Party> twice(f.toThere, [](Party& side) {
    see(side, "told");
    if (side.seen.size() == 1) again->raise();
  });
  again = &twice;
  twice.raise();
  seenThere(f);
  KJ_REQUIRE(seenThere(f) == Strings({"told", "told"}));
}

void value() {
  Fixture f(false);
  LoopValue<Party, std::string> cell(f.toThere, [](Party& side, std::string&& text) { see(side, kj::mv(text)); });
  cell.set("first");
  f.toThere->send(see, std::string("between"));
  cell.set("second");
  f.toThere->send(see, std::string("after"));
  f.begin();
  KJ_REQUIRE(seenThere(f) == Strings({"second", "between", "after"}), "what is sent after a value finds it");
  for (int i = 0; i < 20'000; ++i) cell.set(std::to_string(i));
  const auto seen = seenThere(f);
  KJ_REQUIRE(seen.back() == "19999");
  for (size_t i = 4; i < seen.size(); ++i) KJ_REQUIRE(std::stoi(seen[i - 1]) < std::stoi(seen[i]));
}

void question() {
  Fixture f;
  auto& here = f.here;

  // An answer at once, one that waits, one without a value, and a failure.
  KJ_REQUIRE(here.ask<int>([](Party&) { return 7; }).wait(f.wait) == 7);
  auto waiting = here.ask<int>([](Party& side) {
    auto gate = kj::newPromiseAndFulfiller<int>();
    side.gates.push_back(kj::mv(gate.fulfiller));
    return kj::mv(gate.promise);
  });
  seenThere(f);
  KJ_REQUIRE(!waiting.poll(f.wait));
  f.onThere([](Party& side) { side.gates.back()->fulfill(8); });
  KJ_REQUIRE(waiting.wait(f.wait) == 8);
  here.ask<void>([](Party& side) -> kj::Promise<void> { see(side, "asked"); return kj::READY_NOW; }).wait(f.wait);
  KJ_REQUIRE(seenThere(f) == Strings({"asked"}));
  for (const bool later : {false, true}) {
    auto failed = kj::runCatchingExceptions([&]() {
      if (later) here.ask<int>([](Party&) -> kj::Promise<int> { KJ_FAIL_REQUIRE("no answer"); }).wait(f.wait);
      else here.ask<int>([](Party&) -> int { KJ_FAIL_REQUIRE("no answer"); }).wait(f.wait);
    });
    KJ_IF_SOME(error, failed) {
      KJ_REQUIRE(std::string_view(error.getDescription().cStr()).find("no answer") != std::string_view::npos, error);
    } else KJ_FAIL_REQUIRE("the asker must see the failure");
  }
  KJ_REQUIRE(f.onThere([](Party& side) { return side.errors; }).empty(), "a failed answer is the asker's");

  // An asker that goes while the answer is being made stops it. A question that was sent is asked, even then.
  const auto never = [](Party& side, Handle) -> kj::Promise<void> {
    Bound bound;
    see(side, "never");
    co_await kj::Promise<void>(kj::NEVER_DONE);
  };
  for (const bool early : {false, true}) {
    here.seen.clear();
    const auto before = alive.load();
    {
      auto gone = here.ask<void>(never, here.keep());
      if (!early) {
        seenThere(f);
        KJ_REQUIRE(!gone.poll(f.wait) && here.kept.size() == 1 && alive == before + 2);
      }
    }
    KJ_REQUIRE(seenThere(f).back() == "never");
    while (!here.kept.empty()) here.timer.afterDelay(1 * kj::MILLISECONDS).wait(f.wait);
    KJ_REQUIRE(here.seen == Strings({"back unused"}) && alive == before);
  }
  KJ_REQUIRE(seenThere(f) == Strings({"asked", "never", "never"}));

  // An asker that goes while the answer is on its way: what it holds goes back.
  {
    auto gone = here.ask<Handle>([](Party& side) { return side.keep(); });
    here.ask<void>([](Party&) {}).wait(f.wait);
  }
  seenThere(f);
  KJ_REQUIRE(seenThere(f).back() == "back unused" && f.onThere([](Party& side) { return side.kept.empty(); }));
}

// A side keys what it answers by the asker's number, which is unique while one end asks it. A second asker is refused,
// and the first one can still stop its answer.
void secondAsker() {
  Fixture g;
  auto first = g.here.ask<int>([](Party& side) {
    auto gate = kj::newPromiseAndFulfiller<int>();
    side.gates.push_back(kj::mv(gate.fulfiller));
    return kj::mv(gate.promise);
  });
  std::string refusal;
  std::thread second([&g, &refusal]() {
    auto io = kj::setupAsyncIo();
    Party asker(io.provider->getTimer(), std::make_shared<Party::Mailbox>(), g.toThere);
    KJ_IF_SOME(error, kj::runCatchingExceptions([&]() {
      asker.ask<int>([](Party&) -> kj::Promise<int> { return 9; }).wait(io.waitScope);
    })) refusal = error.getDescription().cStr();
  });
  second.join();
  const auto errors = g.onThere([](Party& side) { return side.errors; });
  KJ_REQUIRE(refusal.find("dropped") != std::string::npos && errors.size() == 1 &&
      errors[0].find("a second asker of this side") != std::string::npos, refusal.c_str(), errors.size());
  first = nullptr;
  for (const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(5);
       g.onThere([](Party& side) { return side.gates.back()->isWaiting(); });)
    KJ_REQUIRE(std::chrono::steady_clock::now() < until, "an asker that went does not stop its answer");
}

// What belongs to the other side is used there by its number, and given back there last.
void object() {
  Fixture f;
  auto held = f.here.ask<Handle>([](Party& side) { return side.keep(); }).wait(f.wait);
  f.toThere->send([](Party& side, uint64_t number) { see(side, "has " + std::to_string(side.kept.count(number))); },
                  held.number());
  held.last<0>() = "changed";
  auto moved = kj::mv(held);
  KJ_REQUIRE(!held && moved);
  KJ_REQUIRE(seenThere(f) == Strings({"has 1"}));
  moved = Handle();
  KJ_REQUIRE(!moved && seenThere(f) == Strings({"has 1", "back changed"}));
  // Replaced by another one, it is given back, too.
  moved = f.here.ask<Handle>([](Party& side) { return side.keep(); }).wait(f.wait);
  moved = f.here.ask<Handle>([](Party& side) { return side.keep(); }).wait(f.wait);
  KJ_REQUIRE(f.onThere([](Party& side) { return side.kept.size(); }) == 1 && moved.number() == 3);
  // One that outlives the other side does nothing.
  f.stop();
}

constexpr auto never = [](Party&) -> kj::Promise<void> { return kj::NEVER_DONE; };
void refused(Fixture& f, kj::Promise<void>& promise, std::string_view reason) {
  auto answered = promise.exclusiveJoin(f.here.timer.afterDelay(5 * kj::SECONDS));
  KJ_IF_SOME(error, kj::runCatchingExceptions([&]() { answered.wait(f.wait); })) {
    KJ_REQUIRE(error.getType() == kj::Exception::Type::DISCONNECTED &&
               std::string_view(error.getDescription().cStr()).find(reason) != std::string_view::npos, error);
  } else KJ_FAIL_REQUIRE("a question must fail when a side has ended");
}

void questionClosed() {
  Fixture f;
  auto waiting = f.here.ask<void>(never);
  seenThere(f);
  KJ_REQUIRE(!waiting.poll(f.wait));
  f.stop();
  auto late = f.here.ask<void>(never);
  for (auto* promise : {&waiting, &late}) refused(f, *promise, "dropped");

  // A side that knows why the other one has ended says so.
  auto open = f.here.ask<void>(never);
  f.here.end.refuse(KJ_EXCEPTION(DISCONNECTED, "the disk is gone"));
  late = f.here.ask<void>(never);
  for (auto* promise : {&open, &late}) refused(f, *promise, "the disk is gone");
}

// A side that ends stops what it was asked and is refused what it has asked, at once.
void ended() {
  Fixture f;
  auto asked = f.here.ask<void>(never);
  f.toThere->send([](Party& side) {
    side.tasks.add(side.ask<void>([](Party& side) -> kj::Promise<void> {
      see(side, "asked");
      Bound bound;
      co_await kj::Promise<void>(kj::NEVER_DONE);
    }).catch_([](kj::Exception&&) {}));
  });
  while (f.here.seen.empty()) f.here.timer.afterDelay(1 * kj::MILLISECONDS).wait(f.wait);
  KJ_REQUIRE(alive == 1 && !asked.poll(f.wait));
  f.here.end.close();
  KJ_REQUIRE(alive == 0);
  refused(f, asked, "this side of the mailbox has ended");
}

// Either side ends at any moment, with entries, questions and answers on their way in both directions: everything is
// destroyed, and each thing on the thread that it belongs to.
void inFlight() {
  for (int round = 0; round < 300; ++round) {
    {
      Fixture f;
      const auto chat = [](Party& side) { for (int i = 0; i < 4; ++i) side.tasks.add(side.chat()); };
      chat(f.here);
      f.toThere->send(chat);
      f.here.timer.afterDelay(round % 50 * 40 * kj::MICROSECONDS).wait(f.wait);
      if (round % 3 == 0) f.stop();             // the other side first
      else if (round % 3 == 1) f.here.end.close();  // this one first, and the other goes on for a moment
      if (round % 3 == 1) std::this_thread::sleep_for(std::chrono::microseconds(round * 2));
      f.stop();
      KJ_REQUIRE(f.errors.empty() && f.here.errors.empty());
    }
    KJ_REQUIRE(alive == 0 && misplaced == 0, alive.load(), misplaced.load(), round);
  }
}

}  // namespace
}  // namespace coworkerd

int main(int argc, char** argv) {
  using namespace coworkerd;
  try {
    KJ_REQUIRE(argc == 2, "select a mailbox test case");
    const std::string_view label = argv[1];
    if (label == "order") order();
    else if (label == "turns") turns();
    else if (label == "closed") closed();
    else if (label == "signal") signal();
    else if (label == "value") value();
    else if (label == "question") question();
    else if (label == "question-closed") questionClosed();
    else if (label == "second-asker") secondAsker();
    else if (label == "ended") ended();
    else if (label == "object") object();
    else if (label == "in-flight") inFlight();
    else KJ_FAIL_REQUIRE("unknown mailbox test case", argv[1]);
    KJ_REQUIRE(alive == 0 && misplaced == 0, "destroyed on the wrong thread, or not at all", alive.load(), misplaced.load());
  } catch (const kj::Exception& error) {
    std::cerr << kj::str(error).cStr() << '\n';
    return 1;
  }
  std::cout << "loop mailbox " << argv[1] << " passed\n";
  return 0;
}
