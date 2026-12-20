#include "deployment-status.h"

#include "object-state.h"

#include <capnp/message.h>
#include <kj/debug.h>

#include <charconv>
#include <cmath>
#include <set>

namespace coworkerd {
namespace {
using Value = json::Json::Reader;

std::string_view view(kj::StringPtr value) { return {value.begin(), value.size()}; }

bool hex(std::string_view value, size_t width) {
  return value.size() == width && value.find_first_not_of("0123456789abcdef") == value.npos;
}

std::optional<uint64_t> decimal(std::string_view text) {
  if (text.empty() || (text.size() > 1 && text.front() == '0')) return {};
  uint64_t out;
  auto end = text.data() + text.size();
  auto result = std::from_chars(text.data(), end, out);
  if (result.ec != std::errc{} || result.ptr != end) return {};
  return out;
}

// Preserve the distinction between absent and explicitly null. Repeated
// known fields could otherwise turn a pending change into a confirmation.
std::optional<Value> optional(Value object, std::string_view name) {
  KJ_REQUIRE(object.isObject(), "missing deployment object");
  std::optional<Value> result;
  for (auto entry: object.getObject()) {
    if (view(entry.getName()) != name) continue;
    KJ_REQUIRE(!result, "duplicate deployment field");
    result = entry.getValue();
  }
  return result;
}

Value required(Value object, std::string_view name) {
  auto field = optional(object, name);
  KJ_REQUIRE(field.has_value(), "missing deployment field");
  return *field;
}

std::string text(Value value) {
  KJ_REQUIRE(value.isString(), "deployment string required");
  return std::string(view(value.getString()));
}

uint64_t count(Value value) {
  KJ_REQUIRE(value.isNumber(), "deployment count required");
  auto n = value.getNumber();
  KJ_REQUIRE(std::isfinite(n) && n >= 0 && n <= 9007199254740991.0 && n == std::floor(n),
      "invalid deployment count");
  return static_cast<uint64_t>(n);
}

bool flag(Value object, std::string_view name) {
  auto field = required(object, name);
  KJ_REQUIRE(field.isBoolean(), "deployment flag required");
  return field.getBoolean();
}
}  // namespace

namespace catalog {
std::optional<state::ChangeKey> deploymentQuery(std::string_view query) {
  std::optional<std::string_view> writer;
  std::optional<uint64_t> sequence;
  for (;;) {
    auto end = query.find('&');
    auto field = query.substr(0, end);
    if (!writer && field.starts_with("writer=")) {
      writer = field.substr(7);
      if (!hex(*writer, 16)) return {};
    } else if (!sequence && field.starts_with("sequence=")) {
      sequence = decimal(field.substr(9));
      if (!sequence || !*sequence || *sequence > state::MAX_COUNTER) return {};
    } else {
      return {};
    }
    if (end == query.npos) break;
    query.remove_prefix(end + 1);
  }
  if (!writer || !sequence) return {};
  return state::ChangeKey{std::string(*writer), *sequence};
}

std::optional<ObservedProgress> readDeploymentProgress(Value summary, const state::NumberTokens& tokens) {
  auto deployment = required(summary, "deployment");
  auto body = optional(deployment, "progress");
  if (!body) return {};
  auto counter = [&](Value value) {
    KJ_REQUIRE(value.isNumber(), "deployment counter required");
    auto n = state::exactInteger(tokens(value));
    KJ_REQUIRE(n.has_value() && *n <= state::MAX_COUNTER, "invalid deployment counter");
    return n;
  };
  auto epoch = counter(required(summary, "epoch"));
  KJ_REQUIRE(epoch.has_value() && *epoch, "invalid deployment epoch");
  auto node = text(required(summary, "nodeId"));
  auto instance = text(required(summary, "instance"));
  KJ_REQUIRE(!node.empty() && node.find('\0') == node.npos && !instance.empty() &&
      instance.find('\0') == instance.npos, "invalid deployment identity");
  auto index = optional(required(summary, "storage"), "appliedTenantsRevision");
  KJ_REQUIRE(!index || index->isNull(), "mixed deployment revisions");
  KJ_REQUIRE(text(required(*body, "coverage")) == "loaded", "unknown deployment coverage");
  ProgressSummary progress;
  progress.loadedTenants = count(required(*body, "tenants"));
  auto workers = optional(*body, "workers");
  auto digest = optional(*body, "digest");
  KJ_REQUIRE(workers.has_value() == digest.has_value(), "partial deployment statistics");
  if (workers) {
    progress.local = LoadedStats{count(*workers), text(*digest)};
    KJ_REQUIRE(hex(progress.local->digest, 64), "invalid deployment digest");
  }
  progress.pendingCut = flag(*body, "pendingCut");
  progress.writersCut = flag(*body, "writersCut");
  auto through = required(*body, "through");
  auto pending = required(*body, "pending");
  KJ_REQUIRE(through.isObject() && pending.isArray(), "missing deployment positions");
  for (auto field: through.getObject()) {
    auto writer = view(field.getName());
    auto position = counter(field.getValue());
    KJ_REQUIRE(hex(writer, 16) && position.has_value() && progress.through.emplace(writer, *position).second,
        "invalid deployment position");
  }
  std::set<std::string> seen;
  for (auto item: pending.getArray()) {
    auto id = text(item);
    KJ_REQUIRE(state::validTenantId(id) && seen.insert(id).second, "invalid pending tenant");
    progress.pending.push_back(std::move(id));
  }
  KJ_REQUIRE(progress.pending.size() <= progress.loadedTenants, "inconsistent pending count");
  return ObservedProgress{{std::move(node), std::move(instance), *epoch},
      flag(required(summary, "drain"), "draining"), 0, 0, std::move(progress)};
}
}  // namespace catalog

std::string MemberStateDirectory::deploymentStatus(const state::ChangeKey& key, const std::string& tenant,
    double nowMonotonicMs, bool admin) const {
  const bool listed = entireMembership && !storeUnavailableSinceUnixMs;
  const auto loss = static_cast<uint64_t>(ttlSeconds) * 1000 + graceMs;
  size_t confirmed = 0, unconfirmed = 0;
  std::string yes = "[", no = "[";
  if (lastMembers) for (const auto& tracked: *lastMembers) {
    const auto& row = tracked.member;
    bool took = false;
    // Count each member of the listing even if its heartbeat disappeared
    // during GET. Only current bodies have passed validation for this epoch.
    const auto elapsed = nowMonotonicMs - tracked.listedAtMonotonicMs;
    if (listed && tracked.summaryCurrent && tracked.summary && !tracked.deploymentInstance.empty() &&
        elapsed >= 0 && elapsed <= loss && row.heartbeatAgeMs <= loss - elapsed) {
      const auto& summary = *tracked.summary;
      capnp::MallocMessageBuilder message;
      auto root = message.initRoot<json::Json>();
      capnp::JsonCodec().decodeRaw(kj::arrayPtr(summary.rawJson.data(), summary.rawJson.size()), root);
      if (auto report = catalog::readDeploymentProgress(root.asReader(), state::NumberTokens(summary.rawJson, root.asReader()))) {
        report->ageAtListMs = summary.ageAtListMs;
        MemberRecord record{row.id, {}, row.state, tracked.deploymentInstance, row.epoch};
        // Use the listing instant as time zero. Evaluate one summary at
        // a time so the temporary decoded data stays bounded by one node.
        std::map<std::string, catalog::ObservedProgress> reports;
        reports.emplace(row.id, std::move(*report));
        took = catalog::checkDeployment(key, tenant, {&record, 1}, true, reports,
            static_cast<uint64_t>(std::ceil(elapsed)), loss, false).confirmed;
      }
    }
    ++(took ? confirmed : unconfirmed);
    if (admin) {
      auto& ids = took ? yes : no;
      if (ids.size() > 1) ids += ',';
      ids += json::quote(row.id);
    }
  }
  std::string result = "{\"confirmed\":" + std::to_string(confirmed) +
      ",\"unconfirmed\":" + std::to_string(unconfirmed) + ",\"complete\":" +
      (listed && confirmed && !unconfirmed ? "true" : "false");
  if (admin) result += ",\"confirmedNodes\":" + yes + "],\"unconfirmedNodes\":" + no + "]";
  return result + "}";
}
}  // namespace coworkerd
