#include "usage-sampler.h"

#include "state/record-json.h"

#include <capnp/message.h>
#include <kj/debug.h>

#include <charconv>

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

void UsageSampler::request(const std::string& tenant) {
  if (!tenant.empty()) ledger.charge(tenant, usageHour(wallMs()), {.requests = 1});
}

void UsageSampler::egress(const std::string& tenant, uint64_t bytes) {
  if (!tenant.empty() && bytes) ledger.charge(tenant, usageHour(wallMs()), {.egressBytes = bytes});
}

kj::Promise<void> UsageSampler::sample() {
  KJ_REQUIRE(!sampling, "overlapping usage samples");
  sampling = true;
  KJ_DEFER(sampling = false);
  const auto hour = usageHour(wallMs());
  const auto now = clock.now();
  const double elapsedMs = double((now - last) / kj::NANOSECONDS) / 1e6;
  last = now;
  for (const auto& [tenant, ns]: sources.takeCpuNs())
    if (ns) ledger.charge(tenant, hour, {.cpuMs = double(ns) / 1e6});
  for (const auto& [tenant, count]: sources.residentIsolates())
    if (count) ledger.charge(tenant, hour, {.isolateMs = elapsedMs * double(count)});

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
    drainer = id;
    ++generation;
  }
  for (const auto& [tenant, kept]: totals) {
    auto& cursor = logs[tenant];
    KJ_REQUIRE(ledger.logs(tenant, hour, cursor, cursor.sequence + 1, generation, kept),
        "nonconsecutive drainer sample");
  }
}

}  // namespace coworkerd::catalog
