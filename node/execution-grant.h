#pragma once

#include "ordinary-definition.h"

#include "execution-budget-returns.h"
#include "execution-destination.h"
#include "execution-incarnation.h"
#include "native-start-reports.h"
#include <cstdint>
#include <string>
#include <utility>
#include <variant>

namespace coworkerd {

// One route decision, made while the checked object and storage identity
// are still in scope. The registration payload is the last member of the
// descriptor. Keep an offset into the owned bytes, never a borrowed view.
struct DurableOpen {
  std::string key;
  size_t routeBegin;
  double expiresAtMonotonicMs;
  bool alarm;
  bool socketEvent;
  LoadFallback fallback{};
};

using ExecutionLoad = std::variant<OrdinaryLoad, DurableOpen>;

class ProcessCall;
template <typename Call> class ControlNativeExecution;

// An owned dispatch value, not the control loop's admission or lease owner.
// Transferable grants contain no ProcessCall, KJ capability/promise or borrowed
// descriptor. The direct alternative stays on CONTROL and is rejected by handoff.
struct ExecutionGrant {
  std::string invocationId;
  uint64_t invocationSequence;
  uint64_t leaseGeneration;
  std::string processId;
  uint64_t processGeneration;
  std::string definitionHash;
  std::string descriptor;
  ExecutionLoad load;
  bool threadedSql;
  bool ordinaryCpuHeadroom = false;
  // Binding transports own a local lease, but may not end their parent's
  // CONTROL request lease when their response or RPC session finishes.
  bool reportRequestLease = true;
  std::shared_ptr<const ExecutionDestination> destination;
  std::shared_ptr<const ExecutionIncarnationPublication> nodeIncarnation;
  // Ordinary grants reserve this return before any transport can open.
  std::optional<ExecutionBudgetReturns::Token> budgetReturn;
  std::optional<NativeStartReports::Sender> nativeStart;
  std::shared_ptr<const ExecutionClientState> clientState;
  // CONTROL-only alternative. A grant with this handle must never leave its
  // owner; transferable grants still contain only the reserved mailbox path.
  std::shared_ptr<ControlNativeExecution<ProcessCall>> direct;

  ExecutionGrant(std::string invocationId, uint64_t invocationSequence, uint64_t leaseGeneration,
      std::string processId, uint64_t processGeneration, std::string definitionHash,
      std::string descriptor, bool threadedSql)
      : invocationId(std::move(invocationId)), invocationSequence(invocationSequence),
        leaseGeneration(leaseGeneration), processId(std::move(processId)), processGeneration(processGeneration),
        definitionHash(std::move(definitionHash)), descriptor(std::move(descriptor)), threadedSql(threadedSql) {}
  ExecutionGrant(ExecutionGrant&&) = default;
  ExecutionGrant& operator=(ExecutionGrant&&) = default;
  ExecutionGrant(const ExecutionGrant&) = delete;
  ExecutionGrant& operator=(const ExecutionGrant&) = delete;

  bool matches(const std::string& invocation, uint64_t sequence,
      const std::string& process, uint64_t generation) const {
    return invocationId == invocation && invocationSequence == sequence &&
        processId == process && processGeneration == generation;
  }

  bool destinationMatches() const {
    return destination && (direct || destination->processId == processId) && destination->generation == processGeneration;
  }
};

}  // namespace coworkerd
