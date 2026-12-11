#pragma once

// How two parts of the node speak to each other when neither may run inside the other's turn. The durable log and the
// control loop do it this way (docs/durable-log-loop.md): both still run on one event loop, and whatever one sends is
// handled in a later turn of the other, so that nothing can rely on an effect or an answer "at once".

#include <kj/async.h>
#include <kj/debug.h>
#include <kj/function.h>
#include <kj/timer.h>

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <type_traits>
#include <utility>

namespace coworkerd {

// Something that is sent at most once. Whoever must be able to send it makes it beforehand and owns it until then:
// sending needs no memory and cannot be refused, and what may wait is bounded by the objects that own such an entry.
class MailboxEntry {
public:
  virtual ~MailboxEntry() noexcept(false) = default;
  virtual void deliver() = 0;

private:
  friend class LoopMailbox;
  kj::Own<MailboxEntry> next;
};

template <std::invocable Func>
kj::Own<MailboxEntry> mailboxEntry(Func func) {
  struct Entry final: MailboxEntry {
    explicit Entry(Func&& func): func(kj::mv(func)) {}
    void deliver() override { func(); }
    Func func;
  };
  return kj::heap<Entry>(kj::mv(func));
}

// The entries for one receiver, delivered in the order they were sent and in a turn after the sender's. After
// ENTRIES_PER_TURN of them the receiver's sockets and timers get their turn. An entry that throws is reported; the ones
// behind it are delivered all the same.
//
// Whoever may still send when the receiver has ended shares the mailbox: from close() on it takes nothing.
class LoopMailbox {
public:
  static constexpr uint32_t ENTRIES_PER_TURN = 64;

  LoopMailbox(kj::Timer& timer, kj::TaskSet::ErrorHandler& errors): timer(timer), errors(errors), answering(kj::heap<kj::TaskSet>(errors)) {}
  ~LoopMailbox() noexcept(false) { close(); }
  KJ_DISALLOW_COPY_AND_MOVE(LoopMailbox);

  void send(kj::Own<MailboxEntry> entry) {
    if (closed) return;
    auto& sent = *entry;
    if (last == nullptr) first = kj::mv(entry);
    else last->next = kj::mv(entry);
    last = &sent;
    if (delivering) return;
    delivering = true;
    delivery = kj::evalLater([this]() { return deliver(); }).eagerlyEvaluate([this](kj::Exception&& error) {
      errors.taskFailed(kj::mv(error));
    });
  }
  template <std::invocable Func>
  void send(Func func) { send(mailboxEntry(kj::mv(func))); }

  // Nothing is delivered or answered any more. What waits is dropped with all it holds, and so is whatever is sent
  // from now on. The receiver calls it, and not from an entry.
  void close() {
    if (closed) return;
    closed = true;
    delivery = nullptr;
    answering = nullptr;
    last = nullptr;
    while (first.get() != nullptr) auto dropped = take();
  }

private:
  template <typename T, typename Func>
  friend kj::Promise<T> askThrough(std::shared_ptr<LoopMailbox> there, std::shared_ptr<LoopMailbox> here, Func question);

  kj::Own<MailboxEntry> take() {
    auto entry = kj::mv(first);
    first = kj::mv(entry->next);
    return entry;
  }

  kj::Promise<void> deliver() {
    for (uint32_t handled = 0; first.get() != nullptr; ++handled) {
      if (handled == ENTRIES_PER_TURN) {
        co_await timer.afterDelay(0 * kj::MILLISECONDS);
        handled = 0;
      }
      auto entry = take();
      if (first.get() == nullptr) last = nullptr;
      try {
        entry->deliver();
      } catch (...) {
        errors.taskFailed(kj::getCaughtExceptionAsKj());
      }
    }
    delivering = false;
  }

  kj::Timer& timer;
  kj::TaskSet::ErrorHandler& errors;
  kj::Own<MailboxEntry> first;
  MailboxEntry* last = nullptr;
  bool closed = false, delivering = false;
  kj::Promise<void> delivery = nullptr;
  // The questions of this mailbox that are being answered.
  kj::Own<kj::TaskSet> answering;
};

// The newest value is enough and the older ones may be skipped: at most one entry of it waits. Nothing may depend on
// its order against the other entries of the mailbox.
class MailboxSignal {
public:
  MailboxSignal(std::shared_ptr<LoopMailbox> mailbox, kj::Function<void()> func)
      : mailbox(kj::mv(mailbox)), state(std::make_shared<State>(kj::mv(func))) {}
  KJ_DISALLOW_COPY_AND_MOVE(MailboxSignal);

  void raise() {
    if (std::exchange(state->waiting, true)) return;
    mailbox->send([state = state]() {
      state->waiting = false;
      state->func();
    });
  }

private:
  struct State {
    explicit State(kj::Function<void()> func): func(kj::mv(func)) {}
    bool waiting = false;
    kj::Function<void()> func;
  };
  std::shared_ptr<LoopMailbox> mailbox;
  std::shared_ptr<State> state;
};

// The newest value of something that one side has and the other works with. One that was not delivered yet is replaced.
// It is delivered before everything that is sent after set(): a question that relies on it finds it there.
template <typename T>
class MailboxValue {
public:
  MailboxValue(std::shared_ptr<LoopMailbox> mailbox, kj::Function<void(T&&)> func)
      : value(std::make_shared<T>()),
        signal(kj::mv(mailbox), [value = value, func = kj::mv(func)]() mutable { func(kj::mv(*value)); }) {}

  void set(T next) {
    *value = kj::mv(next);
    signal.raise();
  }

private:
  std::shared_ptr<T> value;
  MailboxSignal signal;
};

// One question that was asked, shared by both sides. Each field belongs to one of them.
template <typename T>
struct MailboxQuestion {
  kj::Maybe<kj::Own<kj::PromiseFulfiller<T>>> asker;        // the asker's side only
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> stopping;  // the answering side only
};

// The right to answer one question. Dropped unused, it says that there will be no answer.
template <typename T>
class MailboxReply {
public:
  MailboxReply(std::shared_ptr<LoopMailbox> here, std::shared_ptr<MailboxQuestion<T>> state)
      : here(kj::mv(here)), state(kj::mv(state)) {}
  MailboxReply(MailboxReply&&) = default;
  ~MailboxReply() noexcept(false) {
    if (here) settle([](kj::PromiseFulfiller<T>& asker) {
      asker.reject(KJ_EXCEPTION(DISCONNECTED, "the question was dropped"));
    });
  }
  template <typename With>
  void settle(With with) {
    auto mailbox = std::exchange(here, nullptr);
    mailbox->send([state = kj::mv(state), with = kj::mv(with)]() mutable {
      KJ_IF_SOME(asker, state->asker) { with(*asker); }
      state->asker = kj::none;
    });
  }

private:
  std::shared_ptr<LoopMailbox> here;
  std::shared_ptr<MailboxQuestion<T>> state;
};

// A question: `question` runs on the side that reads `there`, and its answer comes back through `here` to the side that
// asks. A question that was sent is asked. An asker that is gone stops the answering, as if it had awaited it directly;
// an answer that is already under way is then destroyed on the asker's side, so that what it holds is given back there.
// An answering side that ends fails the question.
template <typename T, typename Func>
kj::Promise<T> askThrough(std::shared_ptr<LoopMailbox> there, std::shared_ptr<LoopMailbox> here, Func question) {
  struct Asker {
    std::shared_ptr<LoopMailbox> there;
    std::shared_ptr<MailboxQuestion<T>> state;
    kj::Own<MailboxEntry> stop;
    ~Asker() noexcept(false) {
      if (state->asker == kj::none) return;
      state->asker = kj::none;
      there->send(kj::mv(stop));
    }
  };

  auto paf = kj::newPromiseAndFulfiller<T>();
  auto state = std::make_shared<MailboxQuestion<T>>();
  state->asker = kj::mv(paf.fulfiller);
  there->send([&mailbox = *there, state, reply = MailboxReply<T>(kj::mv(here), state), question = kj::mv(question)]() mutable {
    auto stopping = kj::newPromiseAndFulfiller<void>();
    state->stopping = kj::mv(stopping.fulfiller);
    auto replyOwn = kj::heap(kj::mv(reply));
    auto& replyRef = *replyOwn;
    auto running = kj::heap(kj::mv(question));
    auto promise = kj::evalNow([&]() -> kj::Promise<T> { return (*running)(); }).attach(kj::mv(running));
    auto rejected = [&replyRef](kj::Exception&& error) {
      replyRef.settle([error = kj::mv(error)](kj::PromiseFulfiller<T>& asker) mutable { asker.reject(kj::mv(error)); });
    };
    auto answered = [&]() {
      if constexpr (std::is_void_v<T>) {
        return promise.then([&replyRef]() {
          replyRef.settle([](kj::PromiseFulfiller<void>& asker) { asker.fulfill(); });
        }, kj::mv(rejected));
      } else {
        return promise.then([&replyRef](T&& value) {
          replyRef.settle([value = kj::mv(value)](kj::PromiseFulfiller<T>& asker) mutable { asker.fulfill(kj::mv(value)); });
        }, kj::mv(rejected));
      }
    }();
    mailbox.answering->add(answered.attach(kj::mv(replyOwn)).exclusiveJoin(kj::mv(stopping.promise)));
  });
  auto stop = mailboxEntry([state]() {
    KJ_IF_SOME(stopping, state->stopping) { stopping->fulfill(); }
  });
  return paf.promise.attach(kj::heap<Asker>(kj::mv(there), kj::mv(state), kj::mv(stop)));
}

// An object that belongs to the side that reads `home`, held by the other side: it is used in turns of its own side
// only, and it is given back there, after everything that was asked of it here.
template <typename Object>
class RemoteObject {
public:
  RemoteObject(std::shared_ptr<LoopMailbox> home, std::shared_ptr<Object> value)
      : home(kj::mv(home)), object(kj::mv(value)), giveBack(mailboxEntry([object = object]() {})) {}
  ~RemoteObject() noexcept(false) {
    object = nullptr;
    home->send(kj::mv(giveBack));
  }
  KJ_DISALLOW_COPY_AND_MOVE(RemoteObject);

  template <typename T, typename Func>
  kj::Promise<T> ask(std::shared_ptr<LoopMailbox> here, Func question) const {
    return askThrough<T>(home, kj::mv(here), [object = object, question = kj::mv(question)]() mutable {
      return question(*object);
    });
  }
  template <typename Func>
  void send(Func func) const {
    home->send([object = object, func = kj::mv(func)]() mutable { func(*object); });
  }

private:
  std::shared_ptr<LoopMailbox> home;
  std::shared_ptr<Object> object;
  kj::Own<MailboxEntry> giveBack;
};

}  // namespace coworkerd
