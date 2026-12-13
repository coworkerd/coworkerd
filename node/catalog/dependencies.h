#pragma once

#include "tenant-catalog.h"

#include <kj/async.h>

#include <memory>
#include <optional>
#include <string>
#include <variant>
#include <vector>

// docs/bucket-format.md §7.2. A tenant may use an outbound Worker owned by
// another tenant. Load the pair on demand and retain both immutable revisions
// for one request. Recompute affected consumers when the provider changes.
namespace coworkerd::catalog {

struct RequestTenants {
  Tenant source;
  std::optional<Tenant> outbound;
};
using ResolvedTenants = std::variant<RequestTenants, LookupError>;

// Fake cold, missing or updated providers through CatalogSource. Hold one
// request across refresh, replace an attachment and evict a consumer.
// Only loaded dependents of the changed provider should be recomputed.
class Dependencies {
public:
  explicit Dependencies(TenantCatalog&);
  ~Dependencies();
  kj::Promise<ResolvedTenants> resolve(Tenant source);
  std::vector<std::string> dependents(const std::string& providerId) const;
  kj::Promise<void> refresh(std::string providerId);
  void evicted(const std::string& tenantId);

private:
  struct State;
  std::unique_ptr<State> state;
};

}  // namespace coworkerd::catalog
