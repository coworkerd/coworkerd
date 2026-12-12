#pragma once

#include "native-start-reports.h"
#include <cstdio>
#include <exception>
#include <utility>

namespace coworkerd {

// CONTROL owns these transitions regardless of the transport owner. A local
// transport calls them directly; a foreign transport supplies cumulative facts
// to consume(). Call is ProcessCall in production; tests use a retained call
// with the same lifecycle interface to exercise both entrances.
template <typename Call>
class ControlNativeExecution {
public:
  ControlNativeExecution(ExecutionReturnId id, const std::shared_ptr<Call>& call)
      : id(id), call(call), outcomes(call->nativeOutcomes) {}
  // Normal/error completion closes explicitly. Cancellation schedules close on
  // CONTROL, outside the stack dropping capabilities or walking process calls.
  // This net also covers shutdown/allocation failure; it must never terminate
  // the process because an admission callback or its diagnostic allocation threw.
  ~ControlNativeExecution() noexcept {
    try { close(); }
    catch (const kj::Exception& error) { logCloseFailure(error.getDescription().cStr()); }
    catch (const std::exception& error) { logCloseFailure(error.what()); }
    catch (...) { logCloseFailure("unknown exception"); }
  }
  static void cancel(kj::TaskSet& tasks, std::shared_ptr<ControlNativeExecution> owner) noexcept {
    if (!owner || owner->closed || owner->closeScheduled) return;
    auto call = owner->call.lock();
    if (!call || !call->hasExecutionTracking()) return;
    owner->closeScheduled = true;
    try {
      // Retain owner until the callback runs under TaskSet's exception handler.
      // No report reservation, mutex or successful-request wake is introduced.
      tasks.add(kj::evalLater([owner = std::move(owner)] { owner->close(); }));
    } catch (const kj::Exception& error) { logCloseFailure(error.getDescription().cStr()); }
    catch (const std::exception& error) { logCloseFailure(error.what()); }
    catch (...) { logCloseFailure("unable to schedule cancellation close"); }
  }
  const ExecutionReturnId id;
  NativeExecutionLifetime lifetime;
  std::unique_ptr<NativeExecutionByteCredit> memory;

  bool matches(const std::shared_ptr<Call>& expected) const { return call.lock() == expected; }
  void bindRequestLease(std::shared_ptr<RequestLease> value) {
    KJ_REQUIRE(!leaseBound, "request lease must bind once before native open");
    leaseBound = true;
    lease = std::move(value);
  }
  void bindHttp(ExecutionHttpCallbacks callbacks, bool waitForReceipt = false) {
    KJ_REQUIRE(!httpBound, "HTTP admission must bind once to its execution");
    httpBound = true;
    awaitReceipt = waitForReceipt;
    http = std::move(callbacks);
  }
  void bindTerminal(std::function<void(bool)> callback) {
    KJ_REQUIRE(!dispatchTerminal, "terminal settlement must bind once to its execution");
    dispatchTerminal = std::move(callback);
  }
  void detachHttp() {
    http = {}; dispatchTerminal = {}; lease = {};
    call.reset(); outcomes.reset();
  }
  void dropAdmissions() { http = {}; dispatchTerminal = {}; }
  void submitted() { native(true, admitted_, refusal_, refusalMessage(), false); }
  void admitted() {
    KJ_REQUIRE(submitted_ && refusal_ == PreExecutionRefusal::NONE,
        "native acceptance precedes submission or follows refusal");
    native(submitted_, true, refusal_, refusalMessage(), false);
  }
  void refused(PreExecutionRefusal reason, kj::StringPtr message) {
    KJ_REQUIRE(reason != PreExecutionRefusal::NONE && !admitted_ &&
        message.size() < NativeStartReport::REFUSAL_TEXT_BYTES, "invalid local native refusal");
    if (refusal_ != PreExecutionRefusal::NONE) {
      KJ_REQUIRE(reason == refusal_ && message == refusalMessage(), "native refusal changed");
      return;
    }
    native(submitted_, admitted_, reason, message, false);
  }
  void responseEnded(int64_t at) {
    if (responseEnded_) return;
    responseEnded_ = true;
    if (lease) lease->beginDrainAt(kj::origin<kj::TimePoint>() + at * kj::NANOSECONDS);
  }
  void requestReleased(int64_t at) {
    if (requestReleased_) return;
    requestReleased_ = true;
    if (lease) lease->abandonAt(kj::origin<kj::TimePoint>() + at * kj::NANOSECONDS);
  }
  void httpResponseStarted() { startHttp(http.responseStarted); }
  void httpRequestFinished() { finishHttp(http.requestFinished); }
  void httpOutcome(uint status, kj::StringPtr code) { outcomeHttp(status, code, http.outcome); }
  void close() {
    if (closed) return;
    closed = true;
    native(submitted_, admitted_, refusal_, refusalMessage(), true);
  }
  void consume(const NativeStartReport& report, bool terminal) {
    if (auto value = outcomes.lock(); value && report.hasOutcomes)
      static_cast<NativeOpenSnapshot&>(*value) = report.outcomes;
    const auto& events = report.leaseEvents;
    if (events.requestReleased && events.releaseBeforeResponse) requestReleased(events.requestReleasedAtNanos);
    if (events.responseEnded) responseEnded(events.responseEndedAtNanos);
    if (events.requestReleased && !events.releaseBeforeResponse) requestReleased(events.requestReleasedAtNanos);
    // Submission/refusal precedes admission release even in a coalesced report.
    if (terminal) closed = true;
    native(report.submitted, report.admitted, report.refusal, report.refusalMessage(), terminal);
    auto httpEvents = report.httpEvents;
    // A cancelled durable caller cannot decide execution before its receipt.
    if (awaitReceipt && !terminal && !report.admitted && report.refusal == PreExecutionRefusal::NONE)
      httpEvents.requestFinished = false;
    // A moved-from std::function may remain callable (for example in libc++).
    // Clear the owner explicitly before applying a one-shot settlement.
    auto settle = report.settlesDispatchHold(terminal)
        ? std::exchange(dispatchTerminal, {}) : std::function<void(bool)>();
    if (settle) settle(terminal && report.provesNeverSent());
    // Preserve callbacks for all facts in this single report, including a
    // response observed after finish. Later reports must not pin admission.
    auto callbacks = http;
    if (httpEvents.requestFinished && httpEvents.finishBeforeResponse) finishHttp(callbacks.requestFinished);
    if (httpEvents.responseStarted) startHttp(callbacks.responseStarted);
    if (httpEvents.requestFinished && !httpEvents.finishBeforeResponse) finishHttp(callbacks.requestFinished);
    outcomeHttp(httpEvents.status, httpEvents.platformCode(), callbacks.outcome);
  }
private:
  static void logCloseFailure(const char* message) noexcept {
    // Avoid allocating another C++ diagnostic while handling allocation failure.
    std::fprintf(stderr, "[control-execution] close failed: %s\n", message);
  }
  void startHttp(std::function<void()> callback) {
    if (httpStarted) return;
    httpStarted = true;
    if (callback) callback();
  }
  void finishHttp(std::function<void()> callback) {
    if (httpFinished) return;
    httpFinished = true;
    http = {}; // A late receipt/budget must not pin the admission slot.
    if (callback) callback();
  }
  void outcomeHttp(uint status, kj::StringPtr code, std::function<void(uint, kj::StringPtr)> callback) {
    if (status == 0 || httpStatus != 0) return;
    KJ_REQUIRE(status >= 100 && status <= 599 && code.size() < ExecutionHttpEvents::CODE_BYTES,
        "invalid HTTP execution outcome");
    httpStatus = status;
    if (callback) callback(status, code);
    if (auto value = outcomes.lock(); value && value->httpStatus == 0) {
      value->httpStatus = status;
      value->resultUncertain = code == "RESULT_UNCERTAIN";
    }
  }
  void native(bool submitted, bool admitted, PreExecutionRefusal refusal, kj::StringPtr message, bool terminal) {
    auto current = call.lock();
    if (current && !current->hasExecutionTracking()) {
      KJ_ASSERT(terminal && !submitted && !admitted && refusal == PreExecutionRefusal::NONE,
          "untracked preparation published native execution facts");
      current->discardUntrackedPreparation();
      return;
    }
    const bool newSubmitted = submitted && !submitted_, newAdmitted = admitted && !admitted_;
    const bool newRefusal = refusal != PreExecutionRefusal::NONE && refusal_ == PreExecutionRefusal::NONE;
    submitted_ = submitted; admitted_ = admitted;
    if (newRefusal) { refusal_ = refusal; std::copy(message.begin(), message.end(), refusalText.begin());
      refusalSize = message.size(); }
    if (!current) return;
    KJ_ASSERT(current->invocationSequence == id.invocationSequence && current->generation == id.processGeneration);
    if (newSubmitted) current->noteNativeSubmitted();
    if (newAdmitted) current->noteNativeAdmitted();
    if (newRefusal) current->noteNativeRefused(refusal, message);
    else if (terminal && !submitted && refusal_ == PreExecutionRefusal::NONE)
      current->noteNativeRefused(PreExecutionRefusal::CAPACITY, "node execution preparation capacity");
  }
  std::weak_ptr<Call> call;
  std::weak_ptr<NativeInvocationOutcomes> outcomes;
  std::shared_ptr<RequestLease> lease;
  ExecutionHttpCallbacks http;
  std::function<void(bool)> dispatchTerminal;
  bool awaitReceipt = false;
  // Bound refusal storage before admission, just as the mailbox producer does.
  std::array<char, NativeStartReport::REFUSAL_TEXT_BYTES> refusalText{};
  uint16_t refusalSize = 0;
  kj::StringPtr refusalMessage() const { return kj::StringPtr(refusalText.data(), refusalSize); }
  PreExecutionRefusal refusal_ = PreExecutionRefusal::NONE;
  bool submitted_ = false, admitted_ = false, closed = false, closeScheduled = false;
  bool leaseBound = false, httpBound = false, responseEnded_ = false, requestReleased_ = false;
  bool httpStarted = false, httpFinished = false;
  uint httpStatus = 0;
};

}  // namespace coworkerd
