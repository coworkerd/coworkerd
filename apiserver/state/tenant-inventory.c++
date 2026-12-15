#include "tenant-inventory.h"

#include "deployment.h"

#include <kj/debug.h>

#include <stdexcept>

#include <unordered_set>
#include <utility>

namespace coworkerd::control {
namespace {
void authorize(const InventoryAccess& access, const std::optional<std::string>& filter) {
  if (filter) {
    KJ_REQUIRE(state::validTenantId(*filter), "invalid tenant filter");
  }
  if (auto scope = std::get_if<TenantScope>(&access)) {
    KJ_REQUIRE(filter.has_value() && *filter == scope->id && scope->id != DEFAULT_TENANT, "tenant scope required");
  }
}

void requireAdmin(const InventoryAccess& access) {
  KJ_REQUIRE(std::holds_alternative<InventoryAdmin>(access), "administrative operation");
}

// Remember tokens, not pages. Check progress before delivering a page to
// a sink that might have side effects. A fresh pass starts with no history.
struct Cursor {
  std::string token;
  std::unordered_set<std::string> seen;
  void advance(std::string next) {
    if (!next.empty() && !seen.insert(next).second) {
      kj::throwFatalException(storageFailure(kj::Exception::Type::FAILED,
          kj::str("repeated inventory continuation")));
    }
    token = std::move(next);
  }
};
}  // namespace

TenantInventory::TenantInventory(InventorySource& source, uint32_t pageSize)
    : source(source), pageSize(pageSize) {
  KJ_REQUIRE(pageSize > 0 && pageSize <= 1000, "invalid inventory page size");
}

kj::Promise<std::optional<state::Manifest>> TenantInventory::current(std::string id) {
  KJ_REQUIRE(state::validTenantId(id), "invalid inventory id");
  auto view = co_await source.read(id);
  if (view) {
    KJ_REQUIRE(view->tenantId == id && view->revision != 0, "wrong tenant revision");
    KJ_REQUIRE(view->status == "active" || view->status == "deleting", "unknown tenant status");
  }
  co_return view;
}

kj::Promise<std::optional<state::Manifest>> TenantInventory::edit(InventoryAccess access, std::string id) {
  authorize(access, id);
  KJ_REQUIRE(id != DEFAULT_TENANT || std::holds_alternative<DeploymentTool>(access), "reserved tenant");
  auto view = co_await current(id);
  KJ_REQUIRE(!view || view->status == "active", "tenant being deleted");
  co_return view;
}

kj::Promise<TrialInputs> TenantInventory::trial(InventoryAccess access, std::string id) {
  auto view = co_await edit(access, id);
  KJ_REQUIRE(view.has_value(), "trial tenant absent");
  TrialInputs inputs{std::move(*view), std::nullopt};
  if (inputs.tenant.outbound) {
    const auto& worker = inputs.tenant.outbound->worker;
    auto provider = tenantOf(worker);
    auto name = workerNameOf(worker);
    KJ_REQUIRE(state::validTenantId(provider) && name.size() <= 255 && deploymentSafeName(name),
        "invalid outbound target");
    if (provider != id) {
      inputs.provider = co_await current(provider);
      KJ_REQUIRE(inputs.provider.has_value() && inputs.provider->status == "active", "outbound tenant unavailable");
      // A deleting revision precedes the permanent mark. Even a live
      // consumer may have changed its outbound policy while we waited.
      auto consumer = co_await current(id);
      KJ_REQUIRE(consumer.has_value() && consumer->status == "active" &&
          consumer->revision == inputs.tenant.revision && consumer->computation == inputs.tenant.computation,
          "trial tenant changed during dependency read");
    }
  }
  co_return inputs;
}

kj::Promise<std::string> TenantInventory::visitPage(InventoryAdmin, std::string cursor,
    uint32_t limit, Visitor sink) {
  KJ_REQUIRE(limit > 0 && limit <= 1000, "invalid tenant page limit");
  auto page = co_await source.list(cursor, limit);
  KJ_REQUIRE(page.tenantIds.size() <= limit, "oversized tenant page");
  KJ_REQUIRE(page.continuation.empty() || page.continuation != cursor, "repeated tenant cursor");
  for (const auto& id: page.tenantIds) {
    auto view = co_await current(id);
    if (view) co_await sink(*view);
  }
  co_return std::move(page.continuation);
}

kj::Promise<void> TenantInventory::visit(InventoryAccess access, std::optional<std::string> filter,
    Visitor sink) {
  authorize(access, filter);
  if (filter) {
    auto view = co_await current(*filter);
    if (view) co_await sink(*view);
    co_return;
  }
  Cursor cursor;
  do {
    auto page = co_await source.list(cursor.token, pageSize);
    KJ_REQUIRE(page.tenantIds.size() <= pageSize, "oversized tenant page");
    cursor.advance(std::move(page.continuation));
    for (const auto& id : page.tenantIds) {
      auto view = co_await current(id);
      if (view) co_await sink(*view);
    }
  } while (!cursor.token.empty());
}

kj::Promise<void> TenantInventory::history(InventoryAccess access, std::optional<std::string> filter,
    UsageVisitor sink) {
  authorize(access, filter);
  KJ_REQUIRE(!std::holds_alternative<DeploymentTool>(access), "tool has no usage access");
  Cursor cursor;
  do {
    auto page = co_await source.usage(filter, cursor.token, pageSize);
    KJ_REQUIRE(page.hours.size() <= pageSize, "oversized usage page");
    cursor.advance(std::move(page.continuation));
    for (auto& hour : page.hours) {
      if (filter) {
        // An old hourly object may contain many tenants, even on a scoped read.
        auto row = hour.tenants.extract(*filter);
        if (row.empty()) continue;
        hour.tenants.clear();
        hour.tenants.insert(std::move(row));
      }
      co_await sink(hour);
    }
  } while (!cursor.token.empty());
}

kj::Promise<void> TenantInventory::maintain(InventoryAccess access, InventoryJob job) {
  requireAdmin(access);
  co_await visit(access, std::nullopt, [this, job](const state::Manifest& view) -> kj::Promise<void> {
    if (view.status != "active") co_return;
    if (job == InventoryJob::REPAIR && view.tenantId == DEFAULT_TENANT) {
      co_await source.repairSystemHint(view.revision);
      co_return;
    }
    // visit just completed the first §5 read. Check again after each
    // suspension before starting another page for the same tenant.
    Cursor inner;
    for (;;) {
      inner.advance(co_await source.maintain(job, view.tenantId, inner.token, pageSize));
      if (inner.token.empty()) co_return;
      auto latest = co_await current(view.tenantId);
      if (!latest || latest->status != "active") co_return;
    }
  });
}

kj::Promise<void> TenantInventory::report(InventoryAccess access, std::string id, state::CodeKey key,
    uint64_t ageMs, uint64_t sweepAgeMs) {
  requireAdmin(access);
  KJ_REQUIRE(key.tenantId == id, "foreign content candidate");
  // A cancelled upload may leave unreferenced bytes past the sweep age.
  // The listing age is only a cheap filter. A writer can refresh that key.
  if (ageMs <= sweepAgeMs) co_return;
  try {
    (void)state::key(key);
  } catch (const std::invalid_argument&) {
    co_return;
  }
  auto view = co_await current(id);
  if (!view || view->status != "active") co_return;
  if (co_await source.references(*view, key)) co_return;
  auto checkedAge = co_await source.ageMs(key);
  if (!checkedAge || *checkedAge <= sweepAgeMs) co_return;
  // A deferred report can race publication or deletion. A changed view
  // needs a fresh reference walk in the next round.
  auto latest = co_await current(id);
  if (latest && latest->status == "active" && latest->revision == view->revision &&
      latest->computation == view->computation) {
    source.reportUnreferenced(std::move(key), *checkedAge);
  }
}
}  // namespace coworkerd::control
