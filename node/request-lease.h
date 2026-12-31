#pragma once

#include <kj/async-io.h>
#include <limits>
#include <memory>
#include <utility>

namespace coworkerd {

inline constexpr auto REQUEST_DRAIN_LIMIT = 30 * kj::SECONDS;

class RequestLease {
public:
  class Observer {
  public:
    virtual ~Observer() = default;
    virtual void onClosing(kj::TimePoint stopAt, bool abandoned) = 0;
    virtual void onClosed(bool abandoned) = 0;
  };

  explicit RequestLease(kj::Timer& timer): timer(timer) {}
  KJ_DISALLOW_COPY_AND_MOVE(RequestLease);

  bool isClosed() const { return closed; }
  bool isClosing() const { return draining || closed; }
  kj::Maybe<kj::TimePoint> deadlineTime() const { return deadline; }
  double remainingMs() const {
    if (closed) return 0;
    KJ_IF_SOME(at, deadline) {
      return kj::max(0.0, double((at - timer.now()) / kj::NANOSECONDS) / 1'000'000);
    }
    return std::numeric_limits<double>::infinity();
  }

  kj::Promise<void> whenClosing() { return closing.wait(isClosing()); }
  kj::Promise<void> whenClosed() { return ended.wait(closed); }
  // An unsent call already waiting when the ingress disconnects may withdraw.
  // Background work started during the drain still has the original deadline.
  kj::Promise<void> whenPendingCallInterrupted() {
    return abandoned ? whenClosed() : interrupted.wait(closed);
  }
  bool wasAbandoned() const { return abandoned; }
  void watchCaller(kj::Promise<void> watch) { caller = kj::mv(watch).eagerlyEvaluate(nullptr); }
  void attachCallerWatch(std::shared_ptr<void> watch) { callerWatch = std::move(watch); }
  void setObserver(std::shared_ptr<Observer> next) {
    KJ_REQUIRE(observer == nullptr, "request lease observer already set");
    observer = std::move(next);
  }
  void clearObserver() { observer.reset(); }
  // An answered operation can be owned by its body or socket instead of the
  // incoming request. This cancels only the watch, never an existing deadline.
  void stopWatchingCaller() {
    caller = kj::READY_NOW;
    callerWatch.reset();
  }

  void abandon(kj::Duration remaining = REQUEST_DRAIN_LIMIT) { abandonAt(timer.now(), remaining); }

  void abandonAt(kj::TimePoint observedAt, kj::Duration remaining = REQUEST_DRAIN_LIMIT) {
    if (closed || draining || abandoned) return;
    abandoned = true;
    interrupted.notify();
    beginDrainAt(observedAt, remaining);
  }

  // Only the first transition sets the drain deadline. A repeated notification
  // or a descendant beginning its own cleanup cannot buy another interval.
  void beginDrain(kj::Duration remaining = REQUEST_DRAIN_LIMIT) {
    beginDrainAt(timer.now(), remaining);
  }

  // The producer's monotonic event time, not the receiving loop's current time,
  // starts this interval. A queued response-end report cannot grant more drain
  // time, reopen an ended lease, or replace an already fixed alarm deadline.
  void beginDrainAt(kj::TimePoint observedAt, kj::Duration remaining = REQUEST_DRAIN_LIMIT) {
    if (closed || deadline != kj::none) return;
    const auto stopAt = observedAt + kj::min(remaining, REQUEST_DRAIN_LIMIT);
    if (remaining <= 0 * kj::MILLISECONDS || stopAt <= timer.now()) {
      close();
      return;
    }
    setDeadline(stopAt);
    draining = true;
    closing.notify();
    if (auto obs = observer) obs->onClosing(stopAt, abandoned);
  }

  void startFixed(kj::Duration limit) { setLimit(limit); }

  void close() {
    if (closed) return;
    closed = true;
    if (!draining) closing.notify();
    if (!abandoned) interrupted.notify();
    ended.notify();
    if (auto obs = std::move(observer)) obs->onClosed(abandoned);
  }

private:
  void setLimit(kj::Duration limit) { setDeadline(timer.now() + limit); }
  void setDeadline(kj::TimePoint stopAt) {
    KJ_REQUIRE(!closed && deadline == kj::none, "lease already has a deadline");
    deadline = stopAt;
    expire = timer.atTime(stopAt).then([this]() { close(); }).eagerlyEvaluate(nullptr);
  }

  kj::Timer& timer;
  kj::Maybe<kj::TimePoint> deadline;
  bool closed = false;
  bool draining = false;
  bool abandoned = false;
  // A socket lease often has no pending callers or drain subscribers.
  // The state above is authoritative even if nobody has ever waited.
  class Signal {
    struct Pending {
      kj::PromiseFulfillerPair<void> signal = kj::newPromiseAndFulfiller<void>();
      kj::ForkedPromise<void> subscribers = signal.promise.fork();
    };
    kj::Maybe<Pending> pending;
  public:
    kj::Promise<void> wait(bool ready) {
      if (ready) return kj::READY_NOW;
      if (pending == kj::none) pending.emplace();
      return KJ_ASSERT_NONNULL(pending).subscribers.addBranch();
    }
    void notify() {
      KJ_IF_SOME(p, pending) { p.signal.fulfiller->fulfill(); }
      pending = kj::none;
    }
  };
  Signal closing, ended, interrupted;
  kj::Promise<void> expire = kj::READY_NOW;
  kj::Promise<void> caller = kj::READY_NOW;
  std::shared_ptr<Observer> observer;
  std::shared_ptr<void> callerWatch;
};

}  // namespace coworkerd
