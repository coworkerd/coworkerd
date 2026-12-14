#pragma once

#include "dependencies.h"
#include "deployment-progress.h"

#include <cstdint>
#include <functional>
#include <optional>
#include <set>
#include <string>
#include <variant>

namespace coworkerd::catalog {

// Decision 67. These refusals occur before dispatch. A successful lookup
// still needs placement, admission and all applicable durable checks.
struct Refusal {
  unsigned status;
  std::string code, reason;
  bool retryable;
  std::optional<uint64_t> retryAfterSeconds;
  static constexpr bool dispatched = false;
};
using PreparedTenants = std::variant<RequestTenants, Refusal>;

enum class PollOutcome { OK, FAILED, INVALID_BUCKET };
enum class RefreshOutcome { FAILED, VERIFIED, RETIRED };
enum class AvailabilityStatus { HEALTHY, DEGRADED, STOPPED };

// One event loop after successful startup. Dependencies, the catalog and
// this adapter outlive pending preparations. No second cache or poll loop.
class Availability {
public:
  using Resolve = std::function<kj::Promise<ResolvedTenants>(Tenant)>;
  using RemainingMs = std::function<uint64_t()>;
  // Bind Dependencies::resolve and TenantCatalog::missRetryAfterMs.
  Availability(Resolve resolve, RemainingMs remainingMs);

  // Pass the winning snapshot or the final selection error. NOT_FOUND
  // here means a route miss. From resolve it means an invalid policy.
  // Keep the returned pair with the selected Worker through last use.
  kj::Promise<PreparedTenants> prepare(Lookup selected);

  // Report serial poll results independently of resident verification.
  // A confirmed bucket mismatch requires immediate shutdown, even if late.
  void pollFinished(PollOutcome outcome);
  // The deployment owner reports only current tickets, after verification
  // and publication, or retirement on eviction or deletion. A superseded
  // attempt and an outstanding ticket are neither failures nor recoveries.
  void refreshFinished(const RefreshTicket& current, RefreshOutcome outcome);
  AvailabilityStatus status() const;
  const std::set<std::string>& failedRefreshes() const { return failures; }

private:
  Refusal refuse(LookupError error) const;
  Resolve resolve;
  RemainingMs remainingMs;
  PollOutcome poll = PollOutcome::OK;
  std::set<std::string> failures;
};

}  // namespace coworkerd::catalog
