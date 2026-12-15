#pragma once

#include "tenant-store.h"
#include "tenancy.h"

#include <functional>
#include <optional>
#include <string>
#include <variant>
#include <vector>

namespace coworkerd::control {

// Pass the authenticated principal separately from any requested filter.
// Only the file deployment tool addresses the system tenant for edits.
struct InventoryAdmin {};
struct DeploymentTool {};
struct TenantScope { std::string id; };
using InventoryAccess = std::variant<TenantScope, InventoryAdmin, DeploymentTool>;

struct UsagePage {
  std::vector<NodeUsageHour> hours;
  std::string continuation;
};
enum class InventoryJob { REPAIR, SWEEP };

// Incomplete reads reject their promise. No partial page or guessed absence.
// All continuation strings are opaque. Only an empty continuation ends a pass.
class InventorySource {
public:
  virtual ~InventorySource() noexcept(false) = default;
  // TenantStore::read and list. Read includes the final deletion check (§5).
  virtual kj::Promise<std::optional<state::Manifest>> read(std::string id) = 0;
  virtual kj::Promise<TenantPage> list(std::string continuation, uint32_t limit) = 0;
  // Repair only the derived current hint for default from a verified read.
  // No new manifest, claims or deployment work.
  virtual kj::Promise<void> repairSystemHint(uint64_t revision) = 0;
  // Include retained accounting from departed nodes and deleted tenants.
  virtual kj::Promise<UsagePage> usage(std::optional<std::string> filter,
      std::string continuation, uint32_t limit) = 0;
  // TenantMaintenance::repair/sweep, scoped to one tenant. Never purge code.
  virtual kj::Promise<std::string> maintain(InventoryJob, std::string id,
      std::string continuation, uint32_t limit) = 0;
  // Check the verified definition -> package -> module/asset graph (§6.1).
  virtual kj::Promise<bool> references(const state::Manifest&, const state::CodeKey&) = 0;
  // Recheck the exact object on the store clock. Absence returns nullopt,
  // missing clock evidence or an incomplete read rejects the promise.
  virtual kj::Promise<std::optional<uint64_t>> ageMs(state::CodeKey) = 0;
  virtual void reportUnreferenced(state::CodeKey, uint64_t ageMs) = 0;
};

// Internal inputs for validation, never serialize a provider into a tenant response.
struct TrialInputs {
  state::Manifest tenant;
  std::optional<state::Manifest> provider;
};

// The adapter and source outlive outstanding requests. Each pass owns its own
// cursor and awaits its consumer before reading more. Discard partial responses
// on failure. A scan is not a snapshot across tenants or across pages.
class TenantInventory {
public:
  // One store listing holds at most 1,000 entries. A fleet with more
  // registrations fills a page during an ordinary unfiltered show. Request
  // at most 1,000 per page and follow continuations for larger results.
  TenantInventory(InventorySource& source, uint32_t pageSize);
  using Visitor = std::function<kj::Promise<void>(const state::Manifest&)>;
  using UsageVisitor = std::function<kj::Promise<void>(const NodeUsageHour&)>;

  kj::Promise<std::optional<state::Manifest>> edit(InventoryAccess, std::string id);
  kj::Promise<TrialInputs> trial(InventoryAccess, std::string id);
  // Filtered show/get uses a direct read. An absent filter lists all tenants.
  // One administrative page. An empty page may have a nonempty cursor.
  kj::Promise<std::string> visitPage(InventoryAdmin, std::string cursor, uint32_t limit, Visitor);
  kj::Promise<void> visit(InventoryAccess, std::optional<std::string> filter, Visitor);
  kj::Promise<void> history(InventoryAccess, std::optional<std::string> filter, UsageVisitor);
  kj::Promise<void> maintain(InventoryAccess, InventoryJob);
  // Immediate and deferred candidates carry their original tenant and kind.
  kj::Promise<void> report(InventoryAccess, std::string id, state::CodeKey,
      uint64_t ageMs, uint64_t sweepAgeMs);

private:
  InventorySource& source;
  uint32_t pageSize;
  kj::Promise<std::optional<state::Manifest>> current(std::string id);
};

}  // namespace coworkerd::control
