#include "usage-sampler.h"

#include "state/record-json.h"

#include <capnp/message.h>
#include <kj/debug.h>

#include <charconv>
#include <cmath>

namespace coworkerd::catalog {
namespace {

json::Json::Reader fieldOnce(json::Json::Reader object, kj::StringPtr name) {
  KJ_REQUIRE(object.isObject(), "invalid drainer object");
  std::optional<json::Json::Reader> result;
  for (auto field: object.getObject()) {
    if (field.getName() != name) continue;
    KJ_REQUIRE(!result.has_value(), "duplicate drainer field", name);
    result = field.getValue();
  }
  return result.value_or(json::Json::Reader());
}

}  // namespace

void UsageSampler::charge(const std::string& tenant, const std::string& hour, UsageCounts delta) {
  if (ledger) ledger->charge(tenant, hour, delta);
  observed(tenant, hour, delta);
}

void UsageSampler::observed(const std::string& tenant, const std::string& hour, UsageCounts delta) {
  if (hour < previousHour) return;
  auto& total = hours[hour].try_emplace(tenant, UsageCounts{}).first->second;
  if (!total) return;
  // Diagnostic overflow cannot wrap a count or affect publication.
  if (UINT64_MAX - total->requests < delta.requests || UINT64_MAX - total->egressBytes < delta.egressBytes ||
      UINT64_MAX - total->logLines < delta.logLines || !std::isfinite(total->cpuMs + delta.cpuMs) ||
      !std::isfinite(total->isolateMs + delta.isolateMs)) total.reset();
  else total->add(delta);
}

std::string UsageSampler::currentHour() {
  const auto at = wallMs();
  auto hour = usageHour(at);
  if (hours.empty() || hour > hours.rbegin()->first) {
    auto previous = usageHour(at >= 3600000 ? at - 3600000 : 0);
    if (previous > previousHour) {
      previousHour = std::move(previous);
      hours.erase(hours.begin(), hours.lower_bound(previousHour));
    }
  }
  return hour;
}

std::string UsageSampler::hoursJson() const {
  std::string result = "{";
  for (const auto& [hour, tenants]: hours) {
    if (result.size() > 1) result += ',';
    result += json::quote(hour) + ":{";
    bool first = true;
    for (const auto& [tenant, total]: tenants) {
      if (!first) result += ',';
      first = false;
      result += json::quote(tenant) + ':';
      result += total ? "{" + usageCountsFields(*total) + "}" : "null";
    }
    result += '}';
  }
  return result + '}';
}

void UsageSampler::request(const std::string& tenant) {
  if (!tenant.empty()) charge(tenant, currentHour(), {.requests = 1});
}

void UsageSampler::egress(const std::string& tenant, uint64_t bytes) {
  if (!tenant.empty() && bytes) charge(tenant, currentHour(), {.egressBytes = bytes});
}

kj::Promise<void> UsageSampler::sample() {
  KJ_REQUIRE(!sampling, "overlapping usage samples");
  sampling = true;
  KJ_DEFER(sampling = false);
  const auto hour = currentHour();
  const auto now = clock.now();
  const double elapsedMs = double((now - last) / kj::NANOSECONDS) / 1e6;
  last = now;
  for (const auto& [tenant, ns]: sources.takeCpuNs())
    if (ns) charge(tenant, hour, {.cpuMs = double(ns) / 1e6});
  for (const auto& [tenant, count]: sources.residentIsolates())
    if (count) charge(tenant, hour, {.isolateMs = elapsedMs * double(count)});

  // Keep the sampling hour across the wait, including an hour rollover
  // or an intervening retention seal. Only a complete reply moves cursors.
  auto answer = co_await sources.logLines();
  capnp::MallocMessageBuilder message;
  auto root = message.initRoot<json::Json>();
  auto tokens = state::decodeRecordJson(answer, root);
  KJ_REQUIRE(tokens.has_value(), "invalid drainer response");
  auto tenants = fieldOnce(root, "tenants"), epoch = fieldOnce(root, "epoch");
  KJ_REQUIRE(tenants.isObject(), "missing drainer counts");
  if (epoch.isNull() && !tenants.getObject().size()) co_return;  // no drainer in this mode
  KJ_REQUIRE(epoch.isString(), "missing drainer epoch");
  auto text = epoch.getString();
  uint64_t id;
  auto [end, error] = std::from_chars(text.begin(), text.end(), id);
  KJ_REQUIRE(error == std::errc{} && end == text.end(), "invalid drainer epoch");
  std::map<std::string, uint64_t> totals;
  for (auto row: tenants.getObject()) {
    std::string tenant(row.getName().begin(), row.getName().size());
    auto kept = fieldOnce(row.getValue(), "keptLines");
    KJ_REQUIRE(state::validTenantId(tenant) && kept.isNumber(), "invalid tenant log count");
    auto count = state::exactInteger((*tokens)(kept));
    KJ_REQUIRE(count.has_value(), "invalid kept line count");
    KJ_REQUIRE(totals.emplace(tenant, *count).second, "duplicate tenant log report");
  }

  // WorkerHistory uses a random epoch. Only equality has meaning. Assign
  // ordered generations here because the ledger rejects older samples.
  if (drainer != id) {
    KJ_REQUIRE(generation < UINT64_MAX, "drainer generation exhausted");
    logs.clear();
    drainer = id;
    ++generation;
  }
  for (const auto& [tenant, kept]: totals) {
    auto& cursor = logs[tenant];
    const auto before = cursor.epoch == generation ? cursor.kept : 0;
    if (ledger) {
      KJ_REQUIRE(ledger->logs(tenant, hour, cursor, cursor.sequence + 1, generation, kept),
          "nonconsecutive drainer sample");
    } else if (kept > before) {
      cursor = {cursor.sequence + 1, generation, kept};
    }
    if (cursor.kept > before) observed(tenant, hour, {.logLines = cursor.kept - before});
  }
}

}  // namespace coworkerd::catalog
