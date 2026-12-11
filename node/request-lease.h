#pragma once

#include <kj/async-io.h>
#include <limits>

namespace coworkerd {

inline constexpr auto REQUEST_DRAIN_LIMIT = 30 * kj::SECONDS;

class RequestLease {
public:
  explicit RequestLease(kj::Timer& timer): timer(timer) {}
  KJ_DISALLOW_COPY_AND_MOVE(RequestLease);

  bool isClosed() const { return closed; }
  bool isClosing() const { return draining || closed; }
  double remainingMs() const {
    if (closed) return 0;
    KJ_IF_SOME(at, deadline) {
      return kj::max(0.0, double((at - timer.now()) / kj::NANOSECONDS) / 1'000'000);
    }
    return std::numeric_limits<double>::infinity();
  }

  kj::Promise<void> whenClosing() { return closing.addBranch(); }
  kj::Promise<void> whenClosed() { return ended.addBranch(); }
  // An unsent call already waiting when the ingress disconnects may withdraw.
  // Background work started during the drain still has the original deadline.
  kj::Promise<void> whenPendingCallInterrupted() {
    return abandoned ? ended.addBranch() : interrupted.addBranch();
  }
  bool wasAbandoned() const { return abandoned; }
  void watchCaller(kj::Promise<void> watch) { caller = kj::mv(watch).eagerlyEvaluate(nullptr); }
  // An answered operation can be owned by its body or socket instead of the
  // incoming request. This cancels only the watch, never an existing deadline.
  void stopWatchingCaller() { caller = kj::READY_NOW; }

  void abandon(kj::Duration remaining = REQUEST_DRAIN_LIMIT) { abandonAt(timer.now(), remaining); }

  void abandonAt(kj::TimePoint observedAt, kj::Duration remaining = REQUEST_DRAIN_LIMIT) {
    if (closed || draining || abandoned) return;
    abandoned = true;
    interruptionSignal.fulfiller->fulfill();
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
    closingSignal.fulfiller->fulfill();
  }

  void startFixed(kj::Duration limit) { setLimit(limit); }

  void close() {
    if (closed) return;
    closed = true;
    if (!draining) closingSignal.fulfiller->fulfill();
    if (!abandoned) interruptionSignal.fulfiller->fulfill();
    endSignal.fulfiller->fulfill();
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
  kj::PromiseFulfillerPair<void> closingSignal = kj::newPromiseAndFulfiller<void>();
  kj::ForkedPromise<void> closing = closingSignal.promise.fork();
  kj::PromiseFulfillerPair<void> endSignal = kj::newPromiseAndFulfiller<void>();
  kj::ForkedPromise<void> ended = endSignal.promise.fork();
  kj::PromiseFulfillerPair<void> interruptionSignal = kj::newPromiseAndFulfiller<void>();
  kj::ForkedPromise<void> interrupted = interruptionSignal.promise.fork();
  kj::Promise<void> expire = kj::READY_NOW;
  kj::Promise<void> caller = kj::READY_NOW;
};

}  // namespace coworkerd
