#pragma once

// How two event loops of the node speak to each other: the control loop and the loop of the durable log
// (docs/durable-log-loop.md). Each loop has a mailbox, into which either thread may send, and a LoopEnd, which belongs
// to that loop alone and delivers the mailbox there.
//
// Who destroys what: an entry of a mailbox holds nothing but values, numbers and handles, so whichever thread has it
// last may destroy it. A promise, a fulfiller, a coroutine and anything else that belongs to one loop stays in that
// loop's end or in a table of its side; the other side knows it by a number. It is destroyed on its own thread, at the
// latest together with that end.

#include <kj/async.h>
#include <kj/debug.h>
#include <kj/exception.h>
#include <kj/io.h>
#include <kj/timer.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

namespace coworkerd {

// Whether either thread may use and destroy a value of this type. Nothing of KJ that belongs to a loop does, nor does
// anything that may hold such a thing (std::function, std::shared_ptr<void>). A struct is named by whoever sends it,
// with plainStruct: it cannot have an owner of KJ's as a member then, since those cannot be copied.
template <typename T> inline constexpr bool crossesLoops = std::is_arithmetic_v<T> || std::is_enum_v<T>;
template <typename T> inline constexpr bool plainStruct = std::is_class_v<T> && std::is_copy_constructible_v<T>;
template <> inline constexpr bool crossesLoops<std::string> = true;
template <> inline constexpr bool crossesLoops<kj::OwnFd> = true;
template <> inline constexpr bool crossesLoops<kj::Exception> = true;
template <typename T> inline constexpr bool crossesLoops<std::optional<T>> = crossesLoops<T>;
template <typename T> inline constexpr bool crossesLoops<std::vector<T>> = crossesLoops<T>;
template <typename T> inline constexpr bool crossesLoops<std::set<T>> = crossesLoops<T>;
template <typename... T> inline constexpr bool crossesLoops<std::tuple<T...>> = (crossesLoops<T> && ...);
template <typename A, typename B> inline constexpr bool crossesLoops<std::pair<A, B>> = crossesLoops<A> && crossesLoops<B>;
template <typename K, typename V> inline constexpr bool crossesLoops<std::unordered_map<K, V>> =
    crossesLoops<K> && crossesLoops<V>;
// What nobody changes any more. The last of its readers destroys it.
template <typename T> inline constexpr bool crossesLoops<std::shared_ptr<const T>> = crossesLoops<T>;

template <typename T> inline constexpr bool isPromise = false;
template <typename T> inline constexpr bool isPromise<kj::Promise<T>> = true;

template <typename Side>
class LoopEnd;

// The entries for one side, delivered on its loop in the order in which they were sent. Both sides share the mailbox.
// From close() on, which either may call, it takes nothing: what is sent is destroyed with what it holds.
template <typename Side>
class LoopMailbox {
public:
  // Something that is sent at most once. Whoever must be able to send it makes it beforehand and owns it until then:
  // sending needs no memory and cannot be refused, and what may wait is bounded by the objects that own such an entry.
  class Entry {
  public:
    virtual ~Entry() noexcept(false) = default;
    // On the receiver's loop. An entry that goes on after this turn keeps itself by taking `self`.
    virtual void deliver(LoopEnd<Side>& end, kj::Own<Entry>& self) = 0;

  private:
    friend class LoopMailbox;
    kj::Own<Entry> next;
  };

  LoopMailbox() = default;
  ~LoopMailbox() noexcept(false) { close(); }
  KJ_DISALLOW_COPY_AND_MOVE(LoopMailbox);

  void post(kj::Own<Entry> entry) {
    std::lock_guard lock(mutex);
    if (closed) return;
    auto& sent = *entry;
    if (last == nullptr) first = kj::mv(entry);
    else last->next = kj::mv(entry);
    last = &sent;
    wakeLocked();
  }
  // Calls `func`, which captures nothing, with the side and these arguments.
  template <typename Func, typename... Args>
  void send(Func func, Args... args);

  void close() {
    kj::Own<Entry> waiting;
    {
      std::lock_guard lock(mutex);
      if (closed) return;
      closed = true;
      waiting = kj::mv(first);
      last = nullptr;
      wakeLocked();
    }
    while (waiting.get() != nullptr) waiting = kj::mv(waiting->next);
  }

private:
  friend class LoopEnd<Side>;

  // LoopEnd drops the sleeping promise as soon as close() returns. Finish the wake under the same lock,
  // even when another thread closes first. KJ queues the wake without running the receiver here.
  void wakeLocked() {
    auto awake = kj::mv(sleeping);
    if (awake.get() != nullptr) awake->fulfill();
  }

  kj::Own<Entry> take() {
    std::lock_guard lock(mutex);
    auto entry = kj::mv(first);
    if (entry.get() != nullptr) first = kj::mv(entry->next);
    if (first.get() == nullptr) last = nullptr;
    return entry;
  }
  // Whether nothing waits, so that the next entry or the close fulfils `awake`.
  bool sleep(kj::Own<kj::CrossThreadPromiseFulfiller<void>>& awake) {
    std::lock_guard lock(mutex);
    if (closed || first.get() != nullptr) return false;
    sleeping = kj::mv(awake);
    return true;
  }
  bool isClosed() const {
    std::lock_guard lock(mutex);
    return closed;
  }

  mutable std::mutex mutex;
  kj::Own<Entry> first;
  Entry* last = nullptr;
  bool closed = false;
  kj::Own<kj::CrossThreadPromiseFulfiller<void>> sleeping;  // the receiver's, while it has nothing to do
};

template <typename Side, typename Func, typename... Args>
class LoopCall final: public LoopMailbox<Side>::Entry {
  static_assert(std::is_empty_v<Func>, "what crosses is an argument, not a capture");
  static_assert((crossesLoops<Args> && ...), "this belongs to one of the loops and cannot cross");

public:
  explicit LoopCall(Args... args): args(kj::mv(args)...) {}
  void deliver(LoopEnd<Side>& end, kj::Own<typename LoopMailbox<Side>::Entry>&) override {
    static_assert(std::is_void_v<std::invoke_result_t<Func, Side&, Args&&...>>, "nobody waits for an answer");
    std::apply([&end](Args&... each) { Func{}(end.side, kj::mv(each)...); }, args);
  }
  std::tuple<Args...> args;
};

template <typename Side, typename Func, typename... Args>
kj::Own<LoopCall<Side, Func, Args...>> loopCall(Func, Args... args) {
  return kj::heap<LoopCall<Side, Func, Args...>>(kj::mv(args)...);
}

template <typename Side>
template <typename Func, typename... Args>
void LoopMailbox<Side>::send(Func func, Args... args) { post(loopCall<Side>(func, kj::mv(args)...)); }

// What one side holds of the other, by the number that it has there: nothing but the entry that gives it back, sent
// at the end of the handle and so behind everything else that was sent about this number.
template <typename Side, typename... Last>
class LoopHandle {
public:
  LoopHandle() = default;
  template <typename Func>
  LoopHandle(std::shared_ptr<LoopMailbox<Side>> home, Func func, uint64_t number, Last... last): home(kj::mv(home)) {
    auto call = loopCall<Side>(func, number, kj::mv(last)...);
    args = &call->args;
    giveBack = kj::mv(call);
  }
  LoopHandle(LoopHandle&&) = default;
  LoopHandle& operator=(LoopHandle&& other) {
    end();
    home = kj::mv(other.home);
    giveBack = kj::mv(other.giveBack);
    args = other.args;
    return *this;
  }
  ~LoopHandle() noexcept(false) { end(); }

  explicit operator bool() const { return giveBack.get() != nullptr; }
  uint64_t number() const { return std::get<0>(*args); }
  // What the other side is told at the end.
  template <size_t index> auto& last() { return std::get<index + 1>(*args); }
  void end() { if (giveBack.get() != nullptr) home->post(kj::mv(giveBack)); }

private:
  std::shared_ptr<LoopMailbox<Side>> home;
  std::tuple<uint64_t, Last...>* args = nullptr;  // in `giveBack`
  kj::Own<typename LoopMailbox<Side>::Entry> giveBack;
};
template <typename Side, typename... Last> inline constexpr bool crossesLoops<LoopHandle<Side, Last...>> = true;

// "Something has changed": at most one entry of it waits. Nothing may depend on its order against the other entries.
template <typename Side>
class LoopSignal {
public:
  LoopSignal(std::shared_ptr<LoopMailbox<Side>> mailbox, void (*func)(Side&))
      : mailbox(kj::mv(mailbox)), state(std::make_shared<State>(func)) {}
  KJ_DISALLOW_COPY_AND_MOVE(LoopSignal);

  // From any thread, after the change.
  void raise() { if (!state->waiting.exchange(true)) mailbox->post(kj::heap<Raised>(state)); }

private:
  struct State {
    explicit State(void (*func)(Side&)): func(func) {}
    void (*const func)(Side&);
    std::atomic<bool> waiting = false;
  };
  struct Raised final: LoopMailbox<Side>::Entry {
    explicit Raised(std::shared_ptr<State> state): state(kj::mv(state)) {}
    void deliver(LoopEnd<Side>& end, kj::Own<typename LoopMailbox<Side>::Entry>&) override {
      state->waiting = false;  // a change from here on is told once more
      state->func(end.side);
    }
    std::shared_ptr<State> state;
  };
  std::shared_ptr<LoopMailbox<Side>> mailbox;
  std::shared_ptr<State> state;
};

// The newest value of something that one side has and the other works with. One that was not delivered yet is replaced.
// It is delivered before everything that is sent after set(): a question that relies on it finds it there.
template <typename Side, typename T>
class LoopValue {
  static_assert(crossesLoops<T>, "this belongs to one of the loops and cannot cross");

public:
  LoopValue(std::shared_ptr<LoopMailbox<Side>> mailbox, void (*func)(Side&, T&&))
      : mailbox(kj::mv(mailbox)), state(std::make_shared<State>(func)) {}
  KJ_DISALLOW_COPY_AND_MOVE(LoopValue);

  void set(T next) {
    std::optional<T> value(kj::mv(next));  // and then the one that was replaced
    {
      std::lock_guard lock(state->mutex);
      std::swap(state->value, value);
    }
    if (!value) mailbox->post(kj::heap<Changed>(state));
  }

private:
  struct State {
    explicit State(void (*func)(Side&, T&&)): func(func) {}
    void (*const func)(Side&, T&&);
    std::mutex mutex;
    std::optional<T> value;
  };
  struct Changed final: LoopMailbox<Side>::Entry {
    explicit Changed(std::shared_ptr<State> state): state(kj::mv(state)) {}
    void deliver(LoopEnd<Side>& end, kj::Own<typename LoopMailbox<Side>::Entry>&) override {
      std::optional<T> value;
      {
        std::lock_guard lock(state->mutex);
        std::swap(state->value, value);
      }
      state->func(end.side, kj::mv(*value));
    }
    std::shared_ptr<State> state;
  };
  std::shared_ptr<LoopMailbox<Side>> mailbox;
  std::shared_ptr<State> state;
};

// One side's own half: its mailbox's delivery, the questions it has asked and the ones it is answering. It is made, used
// and destroyed on the loop of this side.
template <typename Side>
class LoopEnd {
  struct Questions;
public:
  // After this many entries the loop's sockets and timers get their turn.
  static constexpr uint32_t ENTRIES_PER_TURN = 64;

  // Delivers from a later turn on. An entry that throws is reported to `errors`, and the ones behind it are delivered
  // all the same.
  LoopEnd(Side& side, std::shared_ptr<LoopMailbox<Side>> mailbox, kj::Timer& timer, kj::TaskSet::ErrorHandler& errors)
      : side(side), mailbox(kj::mv(mailbox)), timer(timer), errors(errors), answers(kj::heap<kj::TaskSet>(errors)),
        delivery(kj::evalLater([this]() { return deliver(); }).fork()) {}
  ~LoopEnd() noexcept(false) { close(); }
  KJ_DISALLOW_COPY_AND_MOVE(LoopEnd);

  // Nothing is delivered or answered here any more, and what this side has asked is refused. Not from an entry.
  void close() {
    mailbox->close();
    delivery = kj::none;
    answers = nullptr;
    refuse(KJ_EXCEPTION(DISCONNECTED, "this side of the mailbox has ended"));
  }
  // Done when the mailbox was closed, by either side.
  kj::Promise<void> closed() { return KJ_ASSERT_NONNULL(delivery).addBranch(); }

  // The other side will answer nothing any more: what was asked fails with this reason, and what is asked from now on.
  void refuse(kj::Exception reason) {
    if (questions->refused == kj::none) questions->refused = reason.clone();
    for (auto waiting = std::exchange(questions->open, {}); auto& [number, question] : waiting)
      question->reject(reason.clone());
  }

  // Asks the side that reads `there`: `func` is called there as by send(), and its answer, or the promise of one, comes
  // back here. The arguments last until the answer is there. A question that was sent is asked. An asker that is gone
  // stops the answering; an answer that is already on its way then ends here, and what it holds is given back. A side
  // that has ended refuses the question.
  template <typename T, typename There, typename Func, typename... Args>
  kj::Promise<T> ask(const std::shared_ptr<LoopMailbox<There>>& there, Func, Args... args) {
    return askWithCancel<T>(there, []() noexcept {}, Func{}, kj::mv(args)...);
  }

  // Cancellation can awaken the other loop before a suspended coroutine's local
  // destructors run. Publish any local withdrawal state before posting Stop.
  // This hook runs only on the asking loop, only for an unanswered question.
  template <typename T, typename There, typename BeforeStop, typename Func, typename... Args>
  kj::Promise<T> askWithCancel(const std::shared_ptr<LoopMailbox<There>>& there,
      BeforeStop beforeStop, Func, Args... args) {
    return askImpl<T, false>(there, kj::mv(beforeStop), nullptr, Func{}, kj::mv(args)...);
  }

  // Only the asking loop can use this token. An accepted offer can answer
  // the original question here, without waiting for an acknowledgement
  // from its issuer. Reuse the same single-consumer table as a wire answer.
  template <typename T>
  class LocalReply {
  public:
    bool fulfill(T value) {
      auto table = questions.lock();
      if (!table) return false;
      auto waiting = table->take(number);
      if (waiting.get() == nullptr) return false;
      static_cast<Asked<T>&>(*waiting).asker->fulfill(kj::mv(value));
      return true;
    }
  private:
    friend class LoopEnd;
    std::weak_ptr<Questions> questions;
    uint64_t number = 0;
  };

  // The recipient returns a Promise<optional<T>>. Return nullopt only
  // after observing the issuer's local commitment. Cancellation and
  // errors before then follow the ordinary question protocol.
  template <typename T, typename There, typename BeforeStop, typename Func, typename... Args>
  kj::Promise<T> askDelegated(const std::shared_ptr<LoopMailbox<There>>& there,
      BeforeStop beforeStop, LocalReply<T>& local, Func, Args... args) {
    static_assert(!std::is_void_v<T>);
    return askImpl<T, true>(there, kj::mv(beforeStop), &local, Func{}, kj::mv(args)...);
  }

  Side& side;

private:
  template <typename T, bool delegated, typename There, typename BeforeStop, typename Func, typename... Args>
  kj::Promise<T> askImpl(const std::shared_ptr<LoopMailbox<There>>& there,
      BeforeStop beforeStop, LocalReply<T>* local, Func, Args... args) {
    static_assert(std::is_nothrow_invocable_v<BeforeStop&>);
    KJ_IF_SOME(reason, questions->refused) { return reason.clone(); }
    auto paf = kj::newPromiseAndFulfiller<T>();
    auto asker = kj::heap<Asker<There, BeforeStop>>(questions, ++questions->last, there, kj::mv(beforeStop));
    questions->open.emplace(asker->number, kj::heap<Asked<T>>(kj::mv(paf.fulfiller)));
    if constexpr (delegated) {
      KJ_REQUIRE(local->number == 0, "local reply already assigned");
      local->questions = questions;
      local->number = asker->number;
    }
    there->post(kj::heap<Question<There, T, delegated, Func, Args...>>(mailbox, asker->number, kj::mv(args)...));
    return paf.promise.attach(kj::mv(asker));
  }

  template <typename> friend class LoopEnd;
  using Entry = typename LoopMailbox<Side>::Entry;

  // ---- What this side has asked ----
  struct Waiting {
    virtual ~Waiting() noexcept(false) = default;
    virtual void reject(kj::Exception&& reason) = 0;
  };
  template <typename T>
  struct Asked final: Waiting {
    explicit Asked(kj::Own<kj::PromiseFulfiller<T>> asker): asker(kj::mv(asker)) {}
    void reject(kj::Exception&& reason) override { asker->reject(kj::mv(reason)); }
    kj::Own<kj::PromiseFulfiller<T>> asker;
  };
  // Shared with the askers, which may outlive this end, on the same thread.
  struct Questions {
    uint64_t last = 0;
    std::unordered_map<uint64_t, kj::Own<Waiting>> open;
    kj::Maybe<kj::Exception> refused;

    kj::Own<Waiting> take(uint64_t number) {
      auto found = open.extract(number);
      return found.empty() ? kj::Own<Waiting>() : kj::mv(found.mapped());
    }
  };
  // Goes with the promise of the answer.
  template <typename There, typename BeforeStop>
  struct Asker {
    Asker(std::shared_ptr<Questions> questions, uint64_t number, std::shared_ptr<LoopMailbox<There>> there,
        BeforeStop beforeStop)
        : beforeStop(kj::mv(beforeStop)), questions(kj::mv(questions)), number(number), there(kj::mv(there)),
          stop(kj::heap<typename LoopEnd<There>::Stop>(number)) {}
    ~Asker() noexcept(false) {
      if (questions->take(number).get() != nullptr) {
        beforeStop();
        there->post(kj::mv(stop));
      }
    }
    [[no_unique_address]] BeforeStop beforeStop;
    std::shared_ptr<Questions> questions;
    const uint64_t number;
    std::shared_ptr<LoopMailbox<There>> there;
    kj::Own<typename LoopMailbox<There>::Entry> stop;
  };

  // ---- What goes from side to side ----
  // An answer to this side. As it is made, it says that there will be none.
  template <typename T>
  struct Answer final: Entry {
    using Value = std::conditional_t<std::is_void_v<T>, bool, T>;
    static_assert(crossesLoops<Value>, "this belongs to one of the loops and cannot cross");

    explicit Answer(uint64_t number): number(number) {}
    void deliver(LoopEnd& end, kj::Own<Entry>&) override {
      auto waiting = end.questions->take(number);
      if (waiting.get() == nullptr) return;  // nobody waits any more
      KJ_IF_SOME(v, value) {
        auto& asker = *static_cast<Asked<T>&>(*waiting).asker;
        if constexpr (std::is_void_v<T>) asker.fulfill();
        else asker.fulfill(kj::mv(v));
      } else {
        waiting->reject(kj::mv(error).orDefault([]() { return KJ_EXCEPTION(DISCONNECTED, "the question was dropped"); }));
      }
    }
    const uint64_t number;
    kj::Maybe<Value> value;
    kj::Maybe<kj::Exception> error;
  };
  // A question to the side `There`, which owns the answer until it is sent: one that is dropped is answered, too.
  template <typename There, typename T, bool delegated, typename Func, typename... Args>
  struct Question final: LoopMailbox<There>::Entry {
    static_assert(std::is_empty_v<Func>, "what crosses is an argument, not a capture");
    static_assert((crossesLoops<Args> && ...), "this belongs to one of the loops and cannot cross");

    Question(std::shared_ptr<LoopMailbox<Side>> back, uint64_t number, Args... args)
        : back(kj::mv(back)), answer(kj::heap<Answer<T>>(number)), args(kj::mv(args)...) {}
    ~Question() noexcept(false) { settle(); }

    void deliver(LoopEnd<There>& there, kj::Own<typename LoopMailbox<There>::Entry>& self) override {
      const auto call = [&]() {
        return std::apply([&](Args&... each) { return Func{}(there.side, kj::mv(each)...); }, args);
      };
      if constexpr (isPromise<std::invoke_result_t<Func, There&, Args&&...>>) {
        auto answered = [&]() {
          if constexpr (delegated) {
            return kj::evalNow(call).then([this](std::optional<T>&& result) {
              if (result) fulfill(kj::mv(*result));
              else answer = nullptr;  // Answered by the original loop.
            });
          } else if constexpr (std::is_void_v<T>) return kj::evalNow(call).then([this]() { fulfill(true); });
          else return kj::evalNow(call).then([this](T&& value) { fulfill(kj::mv(value)); });
        }();
        there.keepAnswering(answer->number,
            answered.catch_([this](kj::Exception&& error) { reject(kj::mv(error)); }).attach(kj::mv(self)));
      } else {
        KJ_IF_SOME(error, kj::runCatchingExceptions([&]() {
          if constexpr (std::is_void_v<T>) { call(); fulfill(true); }
          else fulfill(call());
        })) reject(kj::mv(error));
      }
    }
    void fulfill(typename Answer<T>::Value value) {
      answer->value = kj::mv(value);
      settle();
    }
    void reject(kj::Exception&& error) {
      answer->error = kj::mv(error);
      settle();
    }
    void settle() { if (answer.get() != nullptr) back->post(kj::mv(answer)); }

    std::shared_ptr<LoopMailbox<Side>> back;
    kj::Own<Answer<T>> answer;
    std::tuple<Args...> args;
  };
  // Nobody waits for the answer to this question any more.
  struct Stop final: Entry {
    explicit Stop(uint64_t number): number(number) {}
    void deliver(LoopEnd& end, kj::Own<Entry>&) override {
      if (auto found = end.stops.find(number); found != end.stops.end()) found->second->fulfill();
    }
    const uint64_t number;
  };

  // ---- What this side does ----
  void keepAnswering(uint64_t number, kj::Promise<void> answer) {
    auto stop = kj::newPromiseAndFulfiller<void>();
    // The number is the asker's, so it is unique while one LoopEnd asks this side. A second asker needs a key of
    // (asker, number), and its Stop has to name the asker.
    KJ_REQUIRE(stops.emplace(number, kj::mv(stop.fulfiller)).second, "a second asker of this side", number);
    answers->add(answer.exclusiveJoin(kj::mv(stop.promise)).attach(kj::defer([this, number]() { stops.erase(number); })));
  }
  kj::Promise<void> deliver() {
    for (uint32_t handled = 0;;) {
      auto entry = mailbox->take();
      if (entry.get() == nullptr) {
        auto next = kj::newPromiseAndCrossThreadFulfiller<void>();
        if (mailbox->sleep(next.fulfiller)) {
          co_await next.promise;
          handled = 0;
        }
        if (mailbox->isClosed()) co_return;
        continue;
      }
      if (handled++ == ENTRIES_PER_TURN) {
        co_await timer.afterDelay(0 * kj::MILLISECONDS);
        handled = 1;
      }
      KJ_IF_SOME(error, kj::runCatchingExceptions([&]() { entry->deliver(*this, entry); })) errors.taskFailed(kj::mv(error));
    }
  }

  const std::shared_ptr<LoopMailbox<Side>> mailbox;
  kj::Timer& timer;
  kj::TaskSet::ErrorHandler& errors;
  const std::shared_ptr<Questions> questions = std::make_shared<Questions>();
  std::unordered_map<uint64_t, kj::Own<kj::PromiseFulfiller<void>>> stops;  // by the question that is being answered
  kj::Own<kj::TaskSet> answers;
  kj::Maybe<kj::ForkedPromise<void>> delivery;
};

}  // namespace coworkerd
