// The inventory supplies reconciled, retained usage for this request.
#include "state/usage-response.h"

#include <algorithm>
#include <cmath>
#include <limits>

namespace coworkerd::control {
namespace {
void accumulate(UsageCounts& sum, const UsageCounts& counts) {
  constexpr auto max = std::numeric_limits<uint64_t>::max();
  if (counts.requests > max - sum.requests || counts.logLines > max - sum.logLines ||
      counts.egressBytes > max - sum.egressBytes) {
    auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("usage total exceeds the counter range"));
    error.setDetail(UsageResponse::COUNTER_OVERFLOW_DETAIL, kj::heapArray<kj::byte>(0));
    kj::throwFatalException(kj::mv(error));
  }
  requireStorage(counts.cpuMs >= 0 && counts.isolateMs >= 0 &&
      std::isfinite(sum.cpuMs + counts.cpuMs) && std::isfinite(sum.isolateMs + counts.isolateMs),
      "invalid usage total");
  sum.add(counts);
}
}  // namespace

UsageResponse::UsageResponse(std::optional<std::string> tenant, uint64_t from, uint64_t to,
    std::set<std::string> nodes)
    : tenant(std::move(tenant)), from(from), to(to), first(usageHour(from)), last(usageHour(to - 1)),
      nodes(std::move(nodes)) {}

bool UsageResponse::inRange(const std::string& hour, const std::string& name) const {
  return includes(hour) && (!tenant || *tenant == name);
}

void UsageResponse::add(const NodeUsageHour& hour) {
  nodes.insert(hour.nodeId);
  for (const auto& [name, counts]: hour.tenants) {
    if (!inRange(hour.hour, name)) continue;
    auto& sum = hours[{hour.hour, name}];
    requireStorage(sum.nodes.insert(hour.nodeId).second, "duplicate usage contribution");
    accumulate(sum.counts, counts);
    ++sum.rows;
  }
}

void UsageResponse::unproven(const std::string& hour, const std::string& name) {
  if (inRange(hour, name)) hours[{hour, name}].incomplete = true;
}

void UsageResponse::bound(const std::string& node, const std::string& firstRetained) {
  nodes.insert(node);
  observed.insert(node);
  greatestBound = std::max(greatestBound, firstRetained);
}

std::string tenantUsageField(ApiAnswer day) {
  return ",\"usageLast24h\":" + (day.status == 200 ? std::move(day.body) : "null");
}

ApiAnswer UsageResponse::finish(UsageView view) const {
  using json::quote;
  auto fields = [](const Sum& sum, bool incomplete) {
    std::string out;
    if (sum.rows) out = usageCountsFields(sum.counts) + ",";
    else if (incomplete) out = "\"unavailable\":true,";
    return out + "\"complete\":" + (incomplete ? "false" : "true") +
        ",\"nodes\":" + std::to_string(sum.nodes.size()) + ",\"nodeRows\":" + std::to_string(sum.rows);
  };
  std::string out;
  if (view == UsageView::RANGE) {
    out = "{" + (tenant ? "\"tenant\":" + quote(*tenant) + "," : std::string()) +
        "\"from\":" + std::to_string(from) + ",\"to\":" + std::to_string(to) +
        ",\"by\":\"hour\",\"nodes\":[";
    size_t n = 0;
    for (const auto& id: nodes) out += (n++ ? "," : "") + quote(id);
    out += "],\"rows\":[";
  }
  Sum total;
  size_t n = 0;
  for (const auto& [key, sum]: hours) {
    const bool incomplete = sum.incomplete || key.first < greatestBound;
    if (view == UsageView::RANGE) {
      out += std::string(n++ ? "," : "") + "{\"hour\":" + quote(key.first) + ",\"startUnixMs\":" +
          std::to_string(usageHourStartMs(key.first)) + (tenant ? std::string() : ",\"tenant\":" + quote(key.second)) +
          "," + fields(sum, incomplete) + "}";
    }
    // Decision 125. A missing count affects completeness, never the sum.
    total.incomplete |= incomplete;
    if (!sum.rows) continue;
    accumulate(total.counts, sum.counts);
    total.rows += sum.rows;
    total.nodes.insert(sum.nodes.begin(), sum.nodes.end());
  }
  auto encoded = "{" + fields(total, total.incomplete) + "}";
  if (view == UsageView::TOTAL) return ApiAnswer::ok(std::move(encoded));
  return ApiAnswer::ok(out + "],\"total\":" + encoded + "}");
}

}  // namespace coworkerd::control
