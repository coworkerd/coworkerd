#include "loop-mailbox.h"
#include "peer-caller-lease.h"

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
  unsigned cancelled = 0;
  const auto sender = std::this_thread::get_id();
  auto beforeStop = [&]() noexcept {
    if (std::this_thread::get_id() != sender) ++misplaced;
    ++cancelled;
  };
  // The offer is answered by the same loop that asked it. Keep CONTROL
  // waiting past the caller's return. No Stop may interrupt its accounting.
  using LocalReply = LoopEnd<Party>::LocalReply<int>;
  static_assert(!crossesLoops<LocalReply>);
  const auto delegated = [](Party& side) -> kj::Promise<std::optional<int>> {
    auto gate = kj::newPromiseAndFulfiller<int>();
    side.gates.push_back(kj::mv(gate.fulfiller));
    if (const auto n = co_await gate.promise; n > 0) co_return n;
    co_return std::nullopt;
  };
  {
    LocalReply local;
    auto original = here.end.askDelegated<int>(here.other, beforeStop, local, delegated);
    seenThere(f);
    KJ_REQUIRE(!original.poll(f.wait) && local.fulfill(9) && !local.fulfill(10));
    KJ_REQUIRE(original.wait(f.wait) == 9 && cancelled == 0);
    f.onThere([](Party& side) {
      KJ_REQUIRE(side.gates.back()->isWaiting());
      side.gates.back()->fulfill(0);
    });
    seenThere(f);
    KJ_REQUIRE(!local.fulfill(11), "a late result cannot consume a new question");
  }
  {
    LocalReply local;
    auto refused = here.end.askDelegated<int>(here.other, beforeStop, local, delegated);
    f.onThere([](Party& side) { side.gates.back()->fulfill(12); });
    KJ_REQUIRE(refused.wait(f.wait) == 12 && !local.fulfill(13) && cancelled == 0);
  }
  {
    LocalReply local;
    unsigned stopped = 0;
    auto pending = here.end.askDelegated<int>(here.other, [&]() noexcept { ++stopped; }, local, delegated);
    seenThere(f);
    pending = nullptr;
    KJ_REQUIRE(stopped == 1 && !local.fulfill(14));
    seenThere(f);
    KJ_REQUIRE(f.onThere([](Party& side) { return !side.gates.back()->isWaiting(); }));
  }
  here.end.askWithCancel<void>(here.other, beforeStop, [](Party&) {}).wait(f.wait);
  KJ_REQUIRE(cancelled == 0);
  for (const bool early : {false, true}) {
    here.seen.clear();
    const auto before = alive.load();
    {
      auto gone = here.end.askWithCancel<void>(here.other, beforeStop, never, here.keep());
      if (!early) {
        seenThere(f);
        KJ_REQUIRE(!gone.poll(f.wait) && here.kept.size() == 1 && alive == before + 2);
      }
    }
    KJ_REQUIRE(cancelled == (early ? 2 : 1) && misplaced == 0);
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
  LoopEnd<Party>::LocalReply<int> committed, pending;
  const auto hold = [](Party&) -> kj::Promise<std::optional<int>> { return kj::NEVER_DONE; };
  auto answered = f.here.end.askDelegated<int>(f.toThere, []() noexcept {}, committed, hold);
  auto openOffer = f.here.end.askDelegated<int>(f.toThere, []() noexcept {}, pending, hold).ignoreResult();
  seenThere(f);
  KJ_REQUIRE(!waiting.poll(f.wait) && committed.fulfill(42));
  f.stop();
  // Shutting down the issuer returns "dropped" for both requests. Only
  // the one still awaiting acceptance is allowed to observe that error.
  KJ_REQUIRE(answered.wait(f.wait) == 42);
  refused(f, openOffer, "dropped");
  KJ_REQUIRE(!pending.fulfill(43) && !committed.fulfill(44));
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

struct LeaseSourceLoop {
  explicit LeaseSourceLoop(std::shared_ptr<PeerCallerLeaseControl::Mailbox> toControl) {
    std::promise<void> ready;
    thread = std::thread([this, toControl = std::move(toControl), &ready]() mutable {
      auto io = kj::setupAsyncIo();
      auto& timer = io.provider->getTimer();
      PeerCallerLeaseSource source(1, std::move(toControl), timer);
      auto mailbox = std::make_shared<LoopMailbox<SourceHost>>();
      SourceHost host{timer, source};
      class Errors final: public kj::TaskSet::ErrorHandler {
        void taskFailed(kj::Exception&& error) override { KJ_LOG(ERROR, error); }
      } errors;
      LoopEnd<SourceHost> end(host, mailbox, timer, errors);
      cmdMailbox = mailbox;
      ready.set_value();
      end.closed().wait(io.waitScope);
      // Destroy all test-held source leases on the source thread before closing source.
      host.held.clear();
      source.close();
    });
    ready.get_future().wait();
  }
  ~LeaseSourceLoop() { stop(); }
  void stop() {
    if (cmdMailbox) cmdMailbox->close();
    if (thread.joinable()) thread.join();
  }

  struct SourceHost {
    kj::Timer& timer;
    PeerCallerLeaseSource& source;
    std::map<uint64_t, std::shared_ptr<RequestLease>> held;
    unsigned receipts = 0;
    kj::Promise<void> admission = kj::READY_NOW;
  };

  template <typename Func>
  auto run(Func&& func) {
    using R = std::invoke_result_t<Func, SourceHost&>;
    std::promise<R> done;
    auto fut = done.get_future();
    cmdMailbox->send([](SourceHost& host, uintptr_t fnPtr, uintptr_t donePtr) {
      auto& fn = *reinterpret_cast<std::decay_t<Func>*>(fnPtr);
      auto& p = *reinterpret_cast<std::promise<R>*>(donePtr);
      try {
        if constexpr (std::is_void_v<R>) {
          fn(host);
          p.set_value();
        } else {
          p.set_value(fn(host));
        }
      } catch (...) {
        p.set_exception(std::current_exception());
      }
    }, reinterpret_cast<uintptr_t>(&func), reinterpret_cast<uintptr_t>(&done));
    return fut.get();
  }

  std::shared_ptr<LoopMailbox<SourceHost>> cmdMailbox;
  std::thread thread;
};

void callerLease() {

  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  auto& wait = io.waitScope;
  auto waitUntil = [&](auto pred, const char* msg) {
    const auto deadline = timer.now() + 5 * kj::SECONDS;
    while (!pred()) {
      KJ_REQUIRE(timer.now() < deadline, msg);
      timer.afterDelay(1 * kj::MILLISECONDS).wait(wait);
    }
  };

  {
    PeerCallerLeaseControl control(timer);
    LeaseSourceLoop src(control.mailbox());
    auto sourceCount = [&]() { return src.run([](auto& h) { return h.source.activeSourceCountForTest(); }); };

    // 1. Normal completion: 10 open leases attached and dropped without drain/end.
    {
      std::vector<std::shared_ptr<RequestLease>> mirrors;
      for (int i = 0; i < 10; ++i) {
        auto offer = src.run([](auto& h) {
          auto lease = std::make_shared<RequestLease>(h.timer);
          lease->attachCallerWatch(std::make_shared<Bound>());
          return h.source.mirror(std::move(lease));
        });
        mirrors.push_back(control.attach(offer));
      }
      KJ_REQUIRE(control.activeMirrorCountForTest() == 10);
      KJ_REQUIRE(sourceCount() == 10);
      KJ_REQUIRE(!control.hasShortHttp());
      auto makeShort = [&] {
        return control.attach(src.run([](auto& h) {
          return h.source.mirror(std::make_shared<RequestLease>(h.timer), true);
        }));
      };
      auto first = makeShort();
      auto second = makeShort();
      KJ_REQUIRE(control.hasShortHttp());
      first.reset();
      KJ_REQUIRE(control.hasShortHttp());
      second.reset();
      KJ_REQUIRE(!control.hasShortHttp());
      mirrors.clear();
      KJ_REQUIRE(control.activeMirrorCountForTest() == 0);
      waitUntil([&]() { return sourceCount() == 0; }, "normal completion must reap all source leases");
    }

    // 2. Unclaimed offer dropped before attach() still reaps source lease.
    {
      auto offer = src.run([](auto& h) {
        auto lease = std::make_shared<RequestLease>(h.timer);
        lease->attachCallerWatch(std::make_shared<Bound>());
        return h.source.mirror(std::move(lease));
      });
      KJ_REQUIRE(sourceCount() == 1);
      offer.reset();
      waitUntil([&]() { return sourceCount() == 0; }, "unclaimed offer destruction must reap source lease");
    }

    // 3. Pre-attach drain (normal & abandoned) and pre-attach close.
    {
      auto offerNormal = src.run([](auto& h) {
        auto lease = std::make_shared<RequestLease>(h.timer);
        lease->attachCallerWatch(std::make_shared<Bound>());
        auto off = h.source.mirror(lease);
        lease->beginDrain(5 * kj::SECONDS);
        return off;
      });
      auto mirrorNormal = control.attach(offerNormal);
      timer.afterDelay(0 * kj::MILLISECONDS).wait(wait);
      KJ_REQUIRE(mirrorNormal->isClosing() && !mirrorNormal->wasAbandoned() && !mirrorNormal->isClosed());
      KJ_REQUIRE(mirrorNormal->remainingMs() > 0 && mirrorNormal->remainingMs() <= 5000, mirrorNormal->remainingMs());
      mirrorNormal.reset();

      auto offerAbandon = src.run([](auto& h) {
        auto lease = std::make_shared<RequestLease>(h.timer);
        lease->attachCallerWatch(std::make_shared<Bound>());
        auto off = h.source.mirror(lease);
        lease->abandon(5 * kj::SECONDS);
        return off;
      });
      auto mirrorAbandon = control.attach(offerAbandon);
      KJ_REQUIRE(mirrorAbandon->isClosing() && mirrorAbandon->wasAbandoned() && !mirrorAbandon->isClosed());
      mirrorAbandon.reset();

      auto offerClosed = src.run([](auto& h) {
        auto lease = std::make_shared<RequestLease>(h.timer);
        lease->attachCallerWatch(std::make_shared<Bound>());
        auto off = h.source.mirror(lease);
        lease->abandon(0 * kj::MILLISECONDS);
        return off;
      });
      auto mirrorClosed = control.attach(offerClosed);
      KJ_REQUIRE(mirrorClosed->isClosed() && mirrorClosed->wasAbandoned());
      mirrorClosed.reset();
      waitUntil([&]() { return sourceCount() == 0; }, "pre-attach transitioned leases must reap cleanly");
    }

    // 4. Post-attach normal drain -> close, and abandoned drain -> close.
    for (const bool abandoned : {false, true}) {
      auto offer = src.run([](auto& h) {
        auto lease = std::make_shared<RequestLease>(h.timer);
        lease->attachCallerWatch(std::make_shared<Bound>());
        h.held[1] = lease;
        return h.source.mirror(lease);
      });
      auto mirror = control.attach(offer);
      auto closing = mirror->whenClosing();
      auto interrupted = mirror->whenPendingCallInterrupted();
      auto closed = mirror->whenClosed();
      src.run([abandoned](auto& h) {
        if (abandoned) h.held[1]->abandon(10 * kj::SECONDS);
        else h.held[1]->beginDrain(10 * kj::SECONDS);
      });
      timer.timeoutAfter(2 * kj::SECONDS, kj::mv(closing)).wait(wait);
      KJ_REQUIRE(mirror->isClosing() && !mirror->isClosed() && mirror->wasAbandoned() == abandoned);
      KJ_REQUIRE(interrupted.poll(wait) == abandoned);
      src.run([](auto& h) {
        h.held[1]->close();
        h.held.erase(1);
      });
      timer.timeoutAfter(2 * kj::SECONDS, kj::mv(closed)).wait(wait);
      KJ_REQUIRE(mirror->isClosed() && mirror->wasAbandoned() == abandoned);
      mirror.reset();
      waitUntil([&]() { return sourceCount() == 0; }, "closed mirrored lease must reap cleanly");
    }

    // 5. stopWatchingCaller() detaches cleanly without clearing an existing deadline.
    {
      auto offerOpen = src.run([](auto& h) {
        auto lease = std::make_shared<RequestLease>(h.timer);
        lease->attachCallerWatch(std::make_shared<Bound>());
        h.held[2] = lease;
        return h.source.mirror(lease);
      });
      auto mirrorOpen = control.attach(offerOpen);
      mirrorOpen->stopWatchingCaller();
      KJ_REQUIRE(control.activeMirrorCountForTest() == 0);
      waitUntil([&]() { return sourceCount() == 0; }, "stopWatchingCaller must reap source lease");
      src.run([](auto& h) { h.held[2]->close(); h.held.erase(2); });
      timer.afterDelay(10 * kj::MILLISECONDS).wait(wait);
      KJ_REQUIRE(!mirrorOpen->isClosing() && !mirrorOpen->isClosed(),
          "source close after stopWatchingCaller must not affect CONTROL lease");

      auto offerDraining = src.run([](auto& h) {
        auto lease = std::make_shared<RequestLease>(h.timer);
        lease->attachCallerWatch(std::make_shared<Bound>());
        h.held[3] = lease;
        return h.source.mirror(lease);
      });
      auto mirrorDraining = control.attach(offerDraining);
      auto closing = mirrorDraining->whenClosing();
      src.run([](auto& h) { h.held[3]->abandon(10 * kj::SECONDS); });
      timer.timeoutAfter(2 * kj::SECONDS, kj::mv(closing)).wait(wait);
      mirrorDraining->stopWatchingCaller();
      src.run([](auto& h) { h.held[3]->close(); h.held.erase(3); });
      timer.afterDelay(10 * kj::MILLISECONDS).wait(wait);
      KJ_REQUIRE(mirrorDraining->isClosing() && mirrorDraining->wasAbandoned() && !mirrorDraining->isClosed(),
          "stopWatchingCaller must preserve existing deadline while ignoring subsequent source close");
      waitUntil([&]() { return sourceCount() == 0; }, "draining stopWatchingCaller must reap source lease");
    }

    // The complete object operation receives one notification, without
    // waiting for its result or a round trip back to the source thread.
    {
      auto offerCall = [&](bool http) {
        return src.run([http](auto& h) {
          h.held[4] = std::make_shared<RequestLease>(h.timer);
          auto offer = h.source.mirror(h.held[4], http);
          h.admission = offer->expectShortObjectAdmission()
              .then([&h] { ++h.receipts; }).eagerlyEvaluate(nullptr);
          return offer;
        });
      };
      auto receipts = [&] { return src.run([](auto& h) { return h.receipts; }); };
      for (const bool http : {true, false}) {
        auto offer = offerCall(http);
        auto mirror = control.attach(offer);
        KJ_REQUIRE(offer->hasShortObject() && !offer->shortObjectAdmitted());
        const auto before = receipts();
        src.run([](auto& h) { h.held[4]->beginDrain(10 * kj::SECONDS); });
        KJ_REQUIRE(offer->admitShortObject(timer.now()));
        KJ_REQUIRE(offer->shortObjectAdmitted());
        waitUntil([&] { return receipts() == before + 1; }, "missing short object admission");
        src.run([](auto& h) { h.held[4]->close(); });
        KJ_REQUIRE(offer->shortObjectAdmitted(), "a late close must not undo admission");
      }
      enum class Reason { CLOSED, EXPIRED, CANCELLED };
      for (const auto reason : {Reason::CLOSED, Reason::EXPIRED, Reason::CANCELLED}) {
        auto offer = offerCall(false);
        auto mirror = control.attach(offer);
        src.run([reason](auto& h) {
          if (reason == Reason::CLOSED) h.held[4]->close();
          if (reason == Reason::EXPIRED) h.held[4]->beginDrain(5 * kj::SECONDS);
          if (reason == Reason::CANCELLED) h.admission = kj::READY_NOW;
        });
        // src.run() is synchronous. CONTROL has not pumped the queued
        // source transitions and the local mirror still looks open.
        KJ_REQUIRE(!mirror->isClosing());
        KJ_REQUIRE(!offer->admitShortObject(timer.now() + 10 * kj::SECONDS));
        KJ_REQUIRE(!offer->shortObjectAdmitted());
        src.run([](auto& h) { h.admission = kj::READY_NOW; });
      }
      src.run([](auto& h) { h.held.erase(4); });
      waitUntil([&] { return sourceCount() == 0; }, "short object caller leaked");
      KJ_REQUIRE(receipts() == 2);
    }

    // 6. Concurrent race hammer across both event-loop threads (TSan coverage).
    {
      static constexpr int COUNT = 200;
      std::vector<std::shared_ptr<PeerCallerLeaseOffer>> offers;
      offers.reserve(COUNT);
      for (int i = 0; i < COUNT; ++i) {
        offers.push_back(src.run([i](auto& h) {
          auto lease = std::make_shared<RequestLease>(h.timer);
          lease->attachCallerWatch(std::make_shared<Bound>());
          h.held[static_cast<uint64_t>(100 + i)] = lease;
          return h.source.mirror(lease);
        }));
      }
      // Fire transitions concurrently on the source loop while CONTROL attaches,
      // detaches, or drops offers.
      src.cmdMailbox->send([](LeaseSourceLoop::SourceHost& h) {
        for (int i = 0; i < COUNT; ++i) {
          auto it = h.held.find(static_cast<uint64_t>(100 + i));
          if (it == h.held.end()) continue;
          if (i % 4 == 0) it->second->beginDrain(5 * kj::SECONDS);
          else if (i % 4 == 1) it->second->abandon(5 * kj::SECONDS);
          if (i % 3 == 0) it->second->close();
          h.held.erase(it);
        }
      });
      std::vector<std::shared_ptr<RequestLease>> attached;
      for (int i = 0; i < COUNT; ++i) {
        if (i % 7 == 0) {
          offers[i].reset();  // drop unclaimed
          continue;
        }
        auto m = control.attach(offers[i]);
        if (i % 5 == 0) m->stopWatchingCaller();
        if (i % 2 == 0) attached.push_back(std::move(m));
      }
      offers.clear();
      timer.afterDelay(10 * kj::MILLISECONDS).wait(wait);
      attached.clear();
      KJ_REQUIRE(control.activeMirrorCountForTest() == 0);
      waitUntil([&]() { return sourceCount() == 0; }, "concurrent hammer must reap every source lease");
    }

    // 7. Source loop shuts down while CONTROL still holds an open mirror.
    {
      auto offer = src.run([](auto& h) {
        auto lease = std::make_shared<RequestLease>(h.timer);
        lease->attachCallerWatch(std::make_shared<Bound>());
        return h.source.mirror(std::move(lease));
      });
      auto mirror = control.attach(offer);
      auto closed = mirror->whenClosed();
      src.stop();
      timer.timeoutAfter(2 * kj::SECONDS, kj::mv(closed)).wait(wait);
      KJ_REQUIRE(mirror->isClosed(), "source loop shutdown must close open CONTROL mirrors");
    }
  }

  // 8. Control shuts down while CONTROL still retains a mirrored RequestLease.
  {
    std::shared_ptr<RequestLease> outliving;
    auto control = std::make_unique<PeerCallerLeaseControl>(timer);
    LeaseSourceLoop src(control->mailbox());
    auto offer = src.run([](auto& h) {
      auto lease = std::make_shared<RequestLease>(h.timer);
      lease->attachCallerWatch(std::make_shared<Bound>());
      return h.source.mirror(std::move(lease));
    });
    outliving = control->attach(offer);
    control.reset();
    KJ_REQUIRE(outliving->isClosed(), "control shutdown must close open mirrors");
    outliving.reset();
    waitUntil([&]() { return src.run([](auto& h) { return h.source.activeSourceCountForTest(); }) == 0; },
        "destroying an outliving mirror after control shutdown must still reap source");
  }
  KJ_REQUIRE(alive == 0 && misplaced == 0, alive.load(), misplaced.load());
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
    else if (label == "caller-lease") callerLease();
    else KJ_FAIL_REQUIRE("unknown mailbox test case", argv[1]);
    KJ_REQUIRE(alive == 0 && misplaced == 0, "destroyed on the wrong thread, or not at all", alive.load(), misplaced.load());
  } catch (const kj::Exception& error) {
    std::cerr << kj::str(error).cStr() << '\n';
    return 1;
  }
  std::cout << "loop mailbox " << argv[1] << " passed\n";
  return 0;
}
