#pragma once

#include "state/change-list.h"
#include "state/hostname-claims.h"
#include "state/manifest.h"

#include <kj/async.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <variant>
#include <vector>

// docs/bucket-format.md §§5, 7.1–7.2. Load by claim or the first path
// segment. For an unclaimed hostname consult only the path tenant and
// default. Keep default resident and pin tenants while owning their objects.
namespace coworkerd::catalog {

struct LoadedTenant {
  state::Manifest manifest;
  std::vector<state::Claim> verified;
  std::vector<state::CodeObject> content;
};
using Tenant = std::shared_ptr<const LoadedTenant>;
enum class LookupError { NOT_FOUND, MISS_LIMIT, STORAGE_UNAVAILABLE };
using Lookup = std::variant<Tenant, LookupError>;
struct CatalogLimits {
  uint64_t maxTenants, maxNegativeEntries, negativeTtlMs;
  uint64_t missesPerWindow, windowMs, recheckMs;
};

// Fake by-name reads, delayed revisions, absent objects, a clock and a
// disconnected store. A miss over budget does no I/O. Store errors must
// not become negative cache entries. Already loaded tenants keep serving.
class CatalogSource {
public:
  virtual ~CatalogSource() = default;
  virtual uint64_t monotonicMs() const = 0;
  virtual kj::Promise<std::optional<state::Claim>> latest(std::string hostname) = 0;
  virtual kj::Promise<std::optional<state::Manifest>> read(std::string tenantId) = 0;
  virtual kj::Promise<std::vector<state::CodeObject>> content(const state::Manifest&) = 0;
};

class TenantCatalog {
public:
  TenantCatalog(CatalogSource&, CatalogLimits, std::string defaultHost);
  ~TenantCatalog();
  kj::Promise<void> start(state::Cursor heads);
  kj::Promise<Lookup> byId(std::string tenantId);
  kj::Promise<Lookup> route(std::string hostname, std::string path);
  // Record cursor before first load. Apply intervening changes, invalidate
  // new claims even at the same manifest revision and recheck after gaps.
  // Periodic rechecks cover a lost entry without loading unrelated tenants.
  kj::Promise<void> refresh(state::Changes);
  kj::Promise<void> recheckDue();
  state::Cursor applied() const;
  void pin(const Tenant&);
  void unpin(std::string tenantId);
  void evict();
  std::vector<std::string> loadedIds() const;

private:
  struct State;
  std::unique_ptr<State> state;
};

}  // namespace coworkerd::catalog
