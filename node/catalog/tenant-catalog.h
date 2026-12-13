#pragma once

#include "state/change-list.h"
#include "state/hostname-claims.h"
#include "state/manifest.h"
#include "state/namespaces.h"

#include <kj/async.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

// docs/bucket-format.md §§5, 6.1–6.2, 7.1–7.2, 13. Load by claim or the first path
// segment. For an unclaimed hostname consult only the path tenant and
// default. Keep default resident and pin tenants while owning their objects.
namespace coworkerd::catalog {

struct LoadedTenant {
  state::Manifest manifest;
  std::vector<state::Claim> verified;
  std::vector<state::CodeObject> content;
};
using Tenant = std::shared_ptr<const LoadedTenant>;
enum class LookupError { NOT_FOUND, MISS_LIMIT, CACHE_FULL, STORAGE_UNAVAILABLE };
using Lookup = std::variant<Tenant, LookupError>;
struct CatalogLimits {
  uint64_t maxTenants, maxNegativeEntries, negativeTtlMs;
  uint64_t missesPerWindow, windowMs, recheckMs;
};

// Fake tenant-scoped reads, delayed revisions, absent objects, a clock and a
// disconnected store. A miss over budget does no I/O. Store errors must
// not become negative cache entries. Already loaded tenants keep serving.
class CatalogSource {
public:
  virtual ~CatalogSource() = default;
  virtual uint64_t monotonicMs() const = 0;
  // Probe upward by exact key for immutable hostname claims only. Recheck
  // the largest claim's tenant and random number in the current manifest.
  // For either operation only a proved miss returns nullopt. Fail uncertain reads.
  virtual kj::Promise<std::optional<state::Claim>> latest(std::string hostname) = 0;
  // Check registration and deletion. List names after current in one request,
  // taking the maximum including the hinted revision. If the hint or its
  // target is missing, list this tenant's manifest directory from the start.
  // A gap can precede retained history. Never stop at a missing number.
  virtual kj::Promise<std::optional<state::Manifest>> read(std::string tenantId) = 0;
  // For each active namespace check the live registration's tenant before
  // publication. Return nullopt for an absent or deleted registration.
  virtual kj::Promise<std::optional<state::NamespaceRegistration>> registration(std::string namespaceId) = 0;
  // Only this tenant's definition, package, module and asset closure.
  // Verify hash and completeness before publication. Dependencies::resolve
  // pairs outbound versions separately for each request.
  virtual kj::Promise<std::vector<state::CodeObject>> content(const state::Manifest&) = 0;
  // A claimed host has exactly one candidate, even on a route miss.
  // Otherwise compare the path tenant and default under the injected rule.
  // Return an empty pointer on no match. Arrival order confers no priority.
  virtual Tenant selectRoute(std::string_view hostname, std::string_view path,
      std::span<const Tenant> candidates) const = 0;
};

class TenantCatalog {
public:
  TenantCatalog(CatalogSource&, CatalogLimits, std::string defaultHost, const state::ContentGraph&);
  ~TenantCatalog();
  kj::Promise<void> start(state::Cursor heads);
  // Share concurrent loads. Never publish a stale result over a newer
  // revision or a deletion. Request references survive refresh and eviction.
  kj::Promise<Lookup> byId(std::string tenantId);
  // Lowercase the hostname and strip port and trailing dot before lookup.
  // An invalid name has no owner. Never construct a claim key for it.
  kj::Promise<Lookup> route(std::string hostname, std::string path);
  // Record the cursor before first load. Treat an in-flight load as loaded
  // and reread its latest revision if named during loading. Invalidate both
  // positive and negative hostname results even at the same manifest revision.
  // Recheck all loaded tenants after gaps.
  // Periodic rechecks cover a lost entry without loading unrelated tenants.
  kj::Promise<void> refresh(state::Changes);
  kj::Promise<void> recheckDue();
  state::Cursor applied() const;
  // Pin per owned shard until the last release. If all slots are pinned,
  // report CACHE_FULL rather than evicting a pinned tenant.
  void pin(const Tenant&);
  void unpin(std::string tenantId);
  void evict();
  std::vector<std::string> loadedIds() const;

private:
  struct State;
  std::unique_ptr<State> state;
};

}  // namespace coworkerd::catalog
