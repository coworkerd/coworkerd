#pragma once

#include "execution-progress.h"
#include "native-execution-state.h"

namespace coworkerd {

struct NativeStartReport {
  bool submitted = false;
  bool admitted = false;
  bool hasOutcomes = false;
  NativeOpenSnapshot outcomes;
};

// Reports native submission/acceptance/receipts, not HTTP admission, response completion,
// or budget release. A sender is moved to its transport owner before use. Its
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
      // start notifications; it says nothing about the execution's outcome.
      queue->publish(id, ++revision, report, true);
    }
    bool submitted() {
      if (report.submitted) return false;
      report.submitted = true;
      return queue->publish(id, ++revision, report);
    }
    bool admitted() {
      if (report.admitted) return false;
      KJ_REQUIRE(report.submitted, "native acceptance precedes submission");
      report.admitted = true;
      return queue->publish(id, ++revision, report);
    }
    bool outcomes(const NativeOpenSnapshot& snapshot) {
      KJ_REQUIRE(snapshot.openCount <= snapshot.opens.size());
      report.outcomes = snapshot;
      report.hasOutcomes = true;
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
  static constexpr uint64_t SOURCE_BYTES = sizeof(Source) + sizeof(NativeInvocationOutcomes) + 384;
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
