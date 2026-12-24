#include "data-state.h"
#include "json.h"

#include <sstream>

namespace coworkerd::data {
namespace {
const char* blockerName(PartnerBlocker blocker) {
  switch (blocker) {
    case PartnerBlocker::CHECKING: return "checking";
    case PartnerBlocker::MEMBERSHIP: return "membership";
    case PartnerBlocker::RESELECT: return "reselect";
    case PartnerBlocker::ELIGIBILITY: return "eligibility";
    case PartnerBlocker::POLICY: return "policy";
    case PartnerBlocker::UPLOADING: return "uploading";
    case PartnerBlocker::UPLOAD_FAILED: return "uploadFailed";
    case PartnerBlocker::OPENING: return "opening";
  }
  KJ_UNREACHABLE;
}

void beginRow(std::ostringstream& out, const OpenDataState& entry) {
  if (out.tellp() > 0) out << ',';
  out << "{\"namespaceId\":" << json::quote(entry.shard.namespaceId)
      << ",\"shard\":" << entry.shard.number
      << ",\"openTerm\":\"" << entry.term << "\"";
}
}  // namespace

void DataAccounting::PendingWrites::include(uint64_t excess) {
  // Ordinary traffic cannot reach either bound. Each counted database
  // needs its own in-memory history. Holding nearly 16 EiB of shrink
  // debt on one shard would exceed the default 10 GiB tenant quota.
  // Still reject wraparound with raised limits or duplicate inputs.
  KJ_REQUIRE(heldBytes <= UINT64_MAX - excess && databases != UINT64_MAX);
  ++databases;
  heldBytes += excess;
}

void DataAccounting::observeSmallLogs(const Database& db, uint64_t count) {
  if (!count || count < maximum.count) return;
  auto prefix = databasePrefix(db);
  if (count > maximum.count || prefix < maximum.database) maximum = {count, std::move(prefix)};
}

void DataAccounting::addRetained(const SizeHistory& history, uint32_t shardCount, uint64_t through) {
  auto excess = history.pendingShrink(through);
  if (!excess) return;
  const auto& size = history.current();
  const auto& object = size.database.object;
  byTerm[{object.namespaceId, shardOf(object.objectId, shardCount), size.term}].include(*excess);
}

DataAccounting::PendingWrites DataAccounting::pending(const Shard& shard, Term term) const {
  auto it = byTerm.find({shard.namespaceId, shard.number, term});
  return it == byTerm.end() ? PendingWrites{} : it->second;
}

std::string dataStateJson(std::span<const OpenDataState> open,
    std::span<const WaitingShard> waiting, const std::optional<DataAccounting>& accounting,
    std::span<const Shard> damaged, std::span<const Shard> exhausted) {
  std::ostringstream shortfalls, pending, result;
  for (const auto& entry: open) {
    if (const auto& gap = entry.shortfall) {
      KJ_REQUIRE(gap->shard == entry.shard && validTerm(entry.term) &&
          gap->openTerm == entry.term && gap->recorded < gap->defaultPartners,
          "partner shortfall from another OPEN");
      beginRow(shortfalls, entry);
      shortfalls << ",\"recordedPartners\":" << gap->recorded
                 << ",\"defaultPartners\":" << gap->defaultPartners
                 << ",\"localFlushAlone\":" << (gap->localFlushAlone ? "true" : "false")
                 << ",\"blocker\":\"" << blockerName(gap->blocker) << "\"}";
    }
    if (!accounting) continue;
    auto count = accounting->pending(entry.shard, entry.term);
    if (!count.databases) continue;
    beginRow(pending, entry);
    pending << ",\"databases\":\"" << count.databases
            << "\",\"heldBytes\":\"" << count.heldBytes << "\"}";
  }
  result << "{\"shortfalls\":[" << shortfalls.view() << "],\"pending\":";
  if (accounting) result << '[' << pending.view() << ']';
  else result << "null";
  result << ",\"maxSmallLogs\":";
  if (accounting) {
    const auto& peak = accounting->maxSmallLogs();
    result << "{\"count\":" << peak.count << ",\"database\":"
           << (peak.count ? json::quote(peak.database) : "null") << '}';
  } else result << "null";
  result << ",\"waiting\":[";
  for (const auto& wait: waiting) {
    if (&wait != waiting.data()) result << ',';
    result << waitingStatus(wait);
  }
  auto append = [&](const char* name, std::span<const Shard> rows) {
    result << "],\"" << name << "\":[";
    for (const auto& shard: rows) {
      if (&shard != rows.data()) result << ',';
      result << "{\"namespaceId\":" << json::quote(shard.namespaceId) << ",\"shard\":" << shard.number << "}";
    }
  };
  append("damaged", damaged);
  append("exhausted", exhausted);
  result << "]}";
  return std::move(result).str();
}

}  // namespace coworkerd::data
