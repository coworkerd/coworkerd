#pragma once

#include "bucket-maintenance.h"
#include "bucket-usage.h"
#include "list-query.h"
#include "tenant-response.h"

#include <charconv>
#include <iostream>
#include <map>

namespace coworkerd::control {

struct ControlReports {
  void reportMissing(std::string, std::string, std::string, coworkerd::state::CodeKey) {
    std::cerr << "[control] missing tenant content" << std::endl;
  }
  void reportDeleted(std::string, std::string) {
    std::cerr << "[control] deleted namespace still referenced" << std::endl;
  }
  void reportUnreferenced(coworkerd::state::CodeKey, uint64_t) {
    std::cerr << "[control] unreferenced tenant content" << std::endl;
  }
  void unprovenUsage(const coworkerd::state::HourlyUsageKey&, const std::string&) {
    std::cerr << "[control] unproven usage contribution" << std::endl;
  }
};

// One binding per admitted API. Only the stateless storage adapters live
// across requests. The inventory, its guards and its sums never do.
template <typename Objects, typename Reports>
class InventoryRequests final {
  using Storage = BucketInventoryStorage<Objects, Reports>;
  using Source = BucketInventory<Storage>;

public:
  using Query = std::map<std::string, std::string>;

  InventoryRequests(BucketWriter<Objects>& writer, Reports& reports, uint64_t sweepWindowMs)
      : writer(writer), storage(writer.transport.objects, writer.storage, reports),
        maintenance(writer.reader.names, reports, sweepWindowMs) {
    KJ_REQUIRE(writer.local.role == state::MemberFeatures::CONTROL_PLANE, "expected the control plane");
  }
  KJ_DISALLOW_COPY_AND_MOVE(InventoryRequests);

  // Tool inspection needs the same verified read and page traversal as
  // administration. It never schedules repair or obtains API privileges.
  static kj::Promise<void> visitTool(BucketWriter<Objects>& writer, Reports& reports,
      std::optional<std::string> tenant, TenantInventory::Visitor visit) {
    KJ_REQUIRE(writer.local.role == state::MemberFeatures::TOOL, "expected the deployment tool");
    writer.requireReady();
    Storage storage(writer.transport.objects, writer.storage, reports);
    BucketMaintenance<Objects, Reports> maintenance(writer.reader.names, reports, writer.options.minimumAgeMs);
    Source source(storage, writer.reader.names.tenants, maintenance.jobs);
    TenantInventory inventory(source, 1000);
    co_await inventory.visit(DeploymentTool{}, std::move(tenant), std::move(visit));
  }

  // One administrative page. The consumer retains the continuation
  // history across HTTP calls, including empty intermediate pages.
  kj::Promise<ApiAnswer> list(Caller caller, std::string rawQuery) {
    if (!caller.admin) co_return forbidden();
    auto query = listQuery(rawQuery);
    if (!query) co_return invalid();
    try {
      writer.requireReady();
      co_await writer.check();
      Source source(storage, writer.reader.names.tenants, maintenance.jobs);
      TenantInventory inventory(source, 1000);
      auto body = co_await tenantListJson(inventory, InventoryAdmin{}, std::to_string(query->limit),
          std::move(query->cursor));
      if (writer.isStopped()) co_return unavailable();
      co_return ApiAnswer::ok(std::move(body));
    } catch (const kj::Exception&) {
      co_return unavailable();
    }
  }

  kj::Promise<ApiAnswer> summary(Caller caller, std::string id, uint64_t now) {
    auto day = [this, scope = access(caller), now](std::string tenant) mutable -> kj::Promise<ApiAnswer> {
      if (now == UINT64_MAX) co_return unavailable();
      Source source(storage, writer.reader.names.tenants, maintenance.jobs);
      co_return co_await source.usageAnswer(std::move(scope), std::move(tenant), start(now), now + 1,
          {}, 1000, UsageView::TOTAL);
    };
    return getTenant(writer, std::move(caller), std::move(id), std::move(day));
  }

  // Scope the object walk before node discovery. Current members add
  // response metadata only. Usage can outlive the node that wrote it.
  kj::Promise<ApiAnswer> usage(Caller caller, std::optional<std::string> id, Query query,
      uint64_t now, std::set<std::string> members) {
    if (!caller.admin && (!id || !caller.mayAct(*id) || *id == DEFAULT_TENANT)) co_return forbidden();
    if (id && !state::validTenantId(*id)) co_return invalid();
    uint64_t from = 0, to = now;
    for (const auto& [name, text]: query) {
      if (name == "from" || name == "to") {
        if (text.size() > 16 || !number(text, name == "from" ? from : to)) co_return invalid();
      } else if (name != "by" || text != "hour") {
        co_return invalid();
      }
    }
    if (!query.contains("from")) from = start(to);
    if (to <= from || to - from > 366ull * DAY) co_return invalid();
    try {
      if (id) {
        if (!(co_await writer.read(*id)))
          co_return ApiAnswer::error(404, "TENANT_NOT_FOUND", "there is no tenant " + *id);
      } else {
        writer.requireReady();
        co_await writer.check();
      }
      Source source(storage, writer.reader.names.tenants, maintenance.jobs);
      auto result = co_await source.usageAnswer(access(caller), std::move(id), from, to, std::move(members));
      if (writer.isStopped()) co_return unavailable();
      co_return std::move(result);
    } catch (const kj::Exception&) {
      co_return unavailable();
    }
  }

private:
  static constexpr uint64_t DAY = 86400000;
  static uint64_t start(uint64_t end) { return end > DAY ? end - DAY : 0; }
  static bool number(const std::string& text, uint64_t& value) {
    auto end = text.data() + text.size();
    auto [p, ec] = std::from_chars(text.data(), end, value);
    return ec == std::errc{} && p == end;
  }
  static InventoryAccess access(const Caller& caller) {
    if (caller.admin) return InventoryAdmin{};
    return TenantScope{caller.tenant};
  }
  static ApiAnswer forbidden() { return ApiAnswer::error(403, "FORBIDDEN", "wrong inventory scope"); }
  static ApiAnswer invalid() { return ApiAnswer::error(400, "INVALID_REQUEST", "invalid inventory query"); }
  static ApiAnswer unavailable() {
    return ApiAnswer::error(503, "STORAGE_UNAVAILABLE", "cannot read inventory");
  }

  BucketWriter<Objects>& writer;
  Storage storage;
  BucketMaintenance<Objects, Reports> maintenance;
};

}  // namespace coworkerd::control
