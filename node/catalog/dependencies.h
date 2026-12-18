#pragma once

#include "tenant-catalog.h"

#include <kj/async.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <variant>
#include <vector>

// docs/bucket-format.md §§7.2, 8. A tenant may use an outbound Worker owned by
// another tenant. Load the pair on demand and retain both immutable revisions
// for one request. Recompute affected consumers when the provider changes.
namespace coworkerd::catalog {

struct RequestTenants {
  Tenant source;
  std::optional<Tenant> outbound;
};
using ResolvedTenants = std::variant<RequestTenants, LookupError>;

// One event loop. TenantAccess outlives this object and its outstanding
// calls. Keep the returned pair through the request's last use.
//
// For the policy and every reachable local Service Binding, resolve uses
// state::readDefinition to verify the stored bytes against the active hash
// and checks the full Worker id, retained label, executable code, active
// namespaces and presence of declared secrets. It checks the attachment's
// parameter limits, reserved source binding and collisions with the policy's
// environment. Tenant ids use §8, including routes and generation.
//
// Before dispatch, #551 must perform runtime-specific definition checks
// and authenticate and open the secrets. Failure at either stage stops
// the request without direct egress. Invocation roles, admission and
// depth checks stay on the dispatch path.
class Dependencies {
public:
  explicit Dependencies(TenantAccess&);
  ~Dependencies();
  // Pass the selected source once. Only an unattached source succeeds
  // without outbound. Here NOT_FOUND denotes an absent or invalid required
  // policy (WORKER_INVALID at admission), never a route miss.
  // On first linking a cross-tenant policy, pin the caller and check
  // its resident revision before publishing the edge. The selected
  // caller never changes. TenantAccess shares cold provider loads.
  kj::Promise<ResolvedTenants> resolve(Tenant source);
  // A detached actor has no request to borrow. Only reuse a validated
  // resident pair while both catalog publications are still current.
  std::optional<RequestTenants> resident(const Tenant& source) const;
  std::vector<std::string> dependents(const std::string& providerId) const;
  // The catalog synchronously invalidates pending reads and cached
  // validations on withdrawal. After a change or periodic recheck, call
  // refresh to recompute this provider's loaded dependents. Uncertain
  // reads fail the promise without withdrawing a verified provider.
  kj::Promise<void> refresh(std::string providerId);
  // The catalog reports replacements and removals per slot, even during
  // a partial recheck. An explicit eviction also drops the outgoing link
  // and wakes obsolete requests. Other callers keep their own branches.
  void evicted(const std::string& tenantId);

private:
  friend struct DependenciesTest;
  uint64_t validationCount(const std::string& caller) const;
  bool hasValidation(const std::string& caller) const;
  struct State;
  std::unique_ptr<State> state;
};

}  // namespace coworkerd::catalog
