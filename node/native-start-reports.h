#pragma once

#include "execution-progress.h"
#include "native-execution-state.h"
#include "invocation-contract.h"
#include "request-lease-events.h"
#include "execution-http-events.h"
#include <algorithm>
#include <array>

namespace coworkerd {

struct NativeStartReport {
  bool submitted = false;
  bool admitted = false;
  bool hasOutcomes = false;
  bool neverSent = false;
  RequestLeaseEvents leaseEvents;
  ExecutionHttpEvents httpEvents;
  NativeOpenSnapshot outcomes;
  PreExecutionRefusal refusal = PreExecutionRefusal::NONE;
  // Only locally generated refusal reasons enter this channel, never arbitrary
  // exception text from an application. Reserve their storage before handoff so
  // even a full memory budget cannot prevent the refusal from reaching CONTROL.
  // A reason is copied in full or rejected as an invariant violation, never cut.
  static constexpr size_t REFUSAL_TEXT_BYTES = 256;
  std::array<char, REFUSAL_TEXT_BYTES> refusalText{};
  uint16_t refusalSize = 0;
  kj::StringPtr refusalMessage() const { return kj::StringPtr(refusalText.data(), refusalSize); }
  // After admission the process owns the open object. A retained RPC result
  // keeps its session alive, but must not keep a dispatch hold after bind ends.
  bool settlesDispatchHold(bool terminal) const {
    return terminal || (admitted && httpEvents.requestFinished);
  }
  // Consult only on the terminal snapshot, once no producer can submit later.
  // Submission wins over every other fact. Registration can end uncertain
  // before Open; only the transport's explicit non-send proof settles that case.
  bool provesNeverSent() const {
    if (submitted) return false;
    if (neverSent) return true;
    if (!hasOutcomes) return true;  // The reserved grant was abandoned unused.
    for (size_t i = 0; i < outcomes.openCount; ++i)
      if (outcomes.opens[i].outcome != NativeOpenAttempt::Outcome::NOT_SENT) return false;
    return true;
  }
};

// Reports native submission/acceptance/receipts, HTTP admission lifecycle and
// response-end/scope-release events, not backend completion or budget release. A sender is moved
// to its transport owner before use. Its
// activated Source can be shared by callbacks on THAT owner, never concurrently
// mutated by multiple event loops. Only the reserved queue crosses owners.
class NativeStartReports {
  using Queue = ExecutionProgress<NativeStartReport>;
public:
  class Source {
  public:
    Source(const Source&) = delete;
    Source& operator=(const Source&) = delete;
    ~Source() noexcept {
      // Includes a grant abandoned before activation. Terminal means no more
      // producer notifications; it does not release the invocation budget.
      queue->publish(id, ++revision, report, true);
    }
    bool submitted() {
      if (report.submitted) return false;
      report.submitted = true;
      return queue->publish(id, ++revision, report);
    }
    bool neverSubmitted() {
      if (report.neverSent) return false;
      report.neverSent = true;
      return queue->publish(id, ++revision, report);
    }
    bool admitted() {
      if (report.admitted) return false;
      KJ_REQUIRE(report.submitted && report.refusal == PreExecutionRefusal::NONE,
          "native acceptance precedes submission or follows refusal");
      report.admitted = true;
      return queue->publish(id, ++revision, report);
    }
    bool outcomes(const NativeOpenSnapshot& snapshot) {
      KJ_REQUIRE(snapshot.openCount <= snapshot.opens.size());
      report.outcomes = snapshot;
      report.hasOutcomes = true;
      return queue->publish(id, ++revision, report);
    }
    bool refused(PreExecutionRefusal reason, kj::StringPtr message) {
      KJ_REQUIRE(reason != PreExecutionRefusal::NONE && message.size() < report.refusalText.size(),
          "invalid local native refusal report");
      if (report.refusal != PreExecutionRefusal::NONE) {
        KJ_REQUIRE(report.refusal == reason && report.refusalMessage() == message,
            "native refusal changed after publication");
        return false;
      }
      KJ_REQUIRE(!report.admitted, "accepted native execution cannot report a pre-execution refusal");
      std::copy(message.begin(), message.end(), report.refusalText.begin());
      report.refusalSize = message.size();
      report.refusal = reason;
      return queue->publish(id, ++revision, report);
    }
    bool responseEnded(int64_t observedAtNanos) {
      if (!report.leaseEvents.responseEnd(observedAtNanos)) return false;
      return queue->publish(id, ++revision, report);
    }
    bool requestReleased(int64_t observedAtNanos) {
      if (!report.leaseEvents.requestRelease(observedAtNanos)) return false;
      return queue->publish(id, ++revision, report);
    }
    bool httpResponseStarted() {
      if (!report.httpEvents.start()) return false;
      return queue->publish(id, ++revision, report);
    }
    bool httpRequestFinished() {
      if (!report.httpEvents.finish()) return false;
      return queue->publish(id, ++revision, report);
    }
    bool httpOutcome(uint status, kj::StringPtr code) {
      if (!report.httpEvents.report(status, code)) return false;
      return queue->publish(id, ++revision, report);
    }
    ExecutionReturnId identity() const { return id; }
  private:
    friend class NativeStartReports;
    Source(std::shared_ptr<Queue> queue, ExecutionReturnId id): queue(std::move(queue)), id(id) {}
    const std::shared_ptr<Queue> queue;
    const ExecutionReturnId id;
    NativeStartReport report;
    uint64_t revision = 0;
  };

  class Sender {
  public:
    Sender(Sender&&) noexcept = default;
    Sender& operator=(Sender&&) noexcept = default;
    Sender(const Sender&) = delete;
    Sender& operator=(const Sender&) = delete;
    ExecutionReturnId identity() const { KJ_REQUIRE(source != nullptr); return source->identity(); }
    std::shared_ptr<Source> activate() && { KJ_REQUIRE(source != nullptr); return std::move(source); }
  private:
    friend class NativeStartReports;
    explicit Sender(std::shared_ptr<Source> source): source(std::move(source)) {}
    std::shared_ptr<Source> source;
  };

  // Includes the source/control block, owner-local diagnostic copy and receipt
  // publisher storage. Charged BEFORE handoff, including an abandoned grant or
  // a stalled consumer; the transport cannot need new capacity for a report.
  static constexpr uint64_t SOURCE_BYTES = sizeof(Source) + sizeof(NativeInvocationOutcomes) +
      sizeof(ExecutionHttpCallbacks) + 576;
  static constexpr uint64_t RECORD_BYTES = Queue::RECORD_BYTES + SOURCE_BYTES;
  explicit NativeStartReports(std::shared_ptr<NativeExecutionByteBudget> memory)
      : queue(std::make_shared<Queue>(std::move(memory))) {}
  NativeStartReports(const NativeStartReports&) = delete;
  NativeStartReports& operator=(const NativeStartReports&) = delete;

  std::optional<Sender> reserve(uint64_t sequence, uint64_t lease, uint64_t generation,
      uint64_t ownerBytes = 0) {
    if (ownerBytes > UINT64_MAX - SOURCE_BYTES) return {};
    auto id = queue->reserve(sequence, lease, generation, SOURCE_BYTES + ownerBytes);
    if (!id) return {};
    try {
      return Sender(std::shared_ptr<Source>(new Source(queue, *id)));
    } catch (...) {
      queue->withdraw(*id);
      throw;
    }
  }
  std::optional<Queue::Update> take() { return queue->take(); }
  size_t size() const { return queue->size(); }
private:
  const std::shared_ptr<Queue> queue;
};

}  // namespace coworkerd
