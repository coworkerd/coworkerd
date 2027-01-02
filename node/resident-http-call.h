#pragma once

#include "catalog/worker-source.h"
#include "egress.h"
#include "resident-http-account.h"
#include "invocation-leases.h"
#include <unordered_map>

namespace coworkerd::resident_http {

// A bounded index of currently dispatched GETs. The ingress owner follows
// the lane into the drain task, including waitUntil. No KJ endpoint crosses
// loops. Only CONTROL materializes a budget, on the first outbound call.
class DirectCall final {
  using Source = std::shared_ptr<const coworkerd::catalog::WorkerSource>;
  using Lease = coworkerd::InvocationLeaseState;
  static inline std::mutex mutex;
  static inline std::unordered_map<std::string_view, DirectCall*> active;
  static constexpr std::string_view prefix = "http-invocation-";
  char key[32];
  const Source source;
  const std::shared_ptr<Report> instance;
  const double deadline;
  // Ingress publishes the transition. Only CONTROL ever mutates the lease.
  double drainDeadline = 0;
  std::shared_ptr<Lease> lease;

 public:
  DirectCall(const char* tokens, Source source, std::shared_ptr<Report> instance, double deadline)
      : source(std::move(source)), instance(std::move(instance)), deadline(deadline) {
    std::copy_n(tokens, sizeof(key), key);
    std::lock_guard lock(mutex);
    KJ_REQUIRE(active.emplace(std::string_view(key, sizeof(key)), this).second, "duplicate HTTP invocation");
  }
  DirectCall(const DirectCall&) = delete;
  ~DirectCall() {
    std::lock_guard lock(mutex);
    active.erase(std::string_view(key, sizeof(key)));
  }

  void beginDrain(double now) {
    std::lock_guard lock(mutex);
    if (!drainDeadline) drainDeadline = now + REQUEST_DRAIN_LIMIT / kj::MILLISECONDS;
  }

  // Recheck the exact live parent at debit time. Derive every identity
  // field from admission and native registration, never the presenting RPC.
  static std::shared_ptr<Lease> lookup(const coworkerd::EgressInvocation& call) {
    std::string_view id = call.invocationId;
    if (call.actorOwned || call.durable || !id.starts_with(prefix)) return {};
    id.remove_prefix(prefix.size());
    if (id.size() != sizeof(key)) return {};
    std::lock_guard lock(mutex);
    auto pos = active.find(id);
    if (pos == active.end()) return {};
    auto& entry = *pos->second;
    const auto& src = entry.source;
    const auto& process = *entry.instance;
    if (!src || src->attached() || src->needsPolicy()) return {};
    if (!entry.lease) {
      const auto& pin = src->loaderPin();
      coworkerd::InvocationExecutionSource owner{pin.workerId, pin.versionId, process.process, process.generation};
      if (owner != call.execution) return {};
      Lease root{"http-tree-" + std::string(id), {process.allowance, 0}, 0, entry.deadline, {}, {}};
      root.executionSource = std::move(owner);
      root.workerSource = src;
      entry.lease = std::make_shared<Lease>(std::move(root));
    }
    if (!entry.lease->matchesExecution(call.execution)) return {};
    auto& lease = *entry.lease;
    lease.presentedExpiresAtMonotonicMs = entry.deadline;
    lease.held = !entry.drainDeadline;
    if (entry.drainDeadline) lease.expiresAtMonotonicMs = entry.drainDeadline;
    return entry.lease;
  }
};
}  // namespace coworkerd::resident_http
