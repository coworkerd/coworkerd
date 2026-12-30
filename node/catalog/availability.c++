#include "availability.h"

#include <kj/debug.h>

#include <algorithm>
#include <utility>

namespace coworkerd::catalog {
namespace {
Refusal invalidPolicy(const TenantOutbound& policy) {
  auto entry = policy.worker;
  if (!policy.entrypoint.empty()) entry += ":" + policy.entrypoint;
  return {503, "WORKER_INVALID", "Required outbound entry unavailable: " + entry, false, {}};
}

bool complete(const Tenant& selected, const RequestTenants& pair) {
  if (pair.source != selected) return false;
  const auto& policy = selected->manifest.outbound;
  if (!policy) return !pair.outbound;
  if (!pair.outbound || !*pair.outbound) return false;
  const auto& provider = *pair.outbound;
  return provider->manifest.tenantId == tenantOf(policy->worker) &&
      (provider->manifest.tenantId != selected->manifest.tenantId || provider == selected);
}
}  // namespace

Availability::Availability(Resolve resolve, RemainingMs remainingMs)
    : resolve(std::move(resolve)), remainingMs(std::move(remainingMs)) {
  KJ_REQUIRE(this->resolve != nullptr && this->remainingMs != nullptr, "missing availability callback");
}

Refusal Availability::refuse(LookupError error) const {
  switch (error) {
    case LookupError::NOT_FOUND:
      return {404, "ROUTE_NOT_FOUND", "No route matched", false, {}};
    case LookupError::MISS_LIMIT: {
      const auto ms = remainingMs();
      // The window can expire between lookup and refusal. Round without
      // adding to the duration, even for the largest representable window.
      const auto seconds = std::max<uint64_t>(1, ms / 1000 + (ms % 1000 != 0));
      return {503, "MISS_LIMIT", "Node lookup budget exhausted", true, seconds};
    }
    case LookupError::CACHE_FULL:
      return {503, "CACHE_FULL", "Tenant cache or lookup capacity exhausted", true, {}};
    case LookupError::STORAGE_UNAVAILABLE:
      return {503, "STORAGE_UNAVAILABLE", "Cannot verify request state", true, {}};
  }
  KJ_UNREACHABLE;
}

kj::Promise<PreparedTenants> Availability::prepare(Lookup selected) {
  if (poll == PollOutcome::INVALID_BUCKET) co_return refuse(LookupError::STORAGE_UNAVAILABLE);
  if (auto error = std::get_if<LookupError>(&selected)) co_return refuse(*error);
  auto source = std::get<Tenant>(std::move(selected));
  KJ_REQUIRE(source != nullptr, "missing selected tenant");

  ResolvedTenants result;
  try {
    result = co_await resolve(source);
  } catch (const kj::Exception&) {
    co_return refuse(LookupError::STORAGE_UNAVAILABLE);
  }
  // An invalid marker can arrive while a cold provider is loading.
  if (poll == PollOutcome::INVALID_BUCKET) co_return refuse(LookupError::STORAGE_UNAVAILABLE);
  const auto& policy = source->manifest.outbound;
  if (auto error = std::get_if<LookupError>(&result)) {
    if (*error != LookupError::NOT_FOUND) co_return refuse(*error);
    if (policy) co_return invalidPolicy(*policy);
    co_return refuse(LookupError::STORAGE_UNAVAILABLE);
  }
  auto pair = std::get<RequestTenants>(std::move(result));
  if (!complete(source, pair)) {
    if (policy) co_return invalidPolicy(*policy);
    co_return refuse(LookupError::STORAGE_UNAVAILABLE);
  }
  co_return pair;
}

void Availability::pollFinished(PollOutcome outcome) {
  if (poll != PollOutcome::INVALID_BUCKET) poll = outcome;
}

void Availability::refreshFinished(const RefreshTicket& current, RefreshOutcome outcome) {
  if (outcome == RefreshOutcome::FAILED) failures.insert(current.tenant);
  else failures.erase(current.tenant);
}

AvailabilityStatus Availability::status() const {
  if (poll == PollOutcome::INVALID_BUCKET) return AvailabilityStatus::STOPPED;
  if (poll == PollOutcome::FAILED || !failures.empty()) return AvailabilityStatus::DEGRADED;
  return AvailabilityStatus::HEALTHY;
}

}  // namespace coworkerd::catalog
