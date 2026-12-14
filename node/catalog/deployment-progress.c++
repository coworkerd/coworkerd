#include "deployment-progress.h"

#include "json.h"
#include "object-state.h"

#include <algorithm>
#include <tuple>
#include <utility>

namespace coworkerd::catalog {
namespace {
std::string position(const std::string& writer, uint64_t sequence) {
  return json::quote(writer) + ":\"" + std::to_string(sequence) + "\"";
}

bool sameClaim(const state::Claim& a, const state::Claim& b) {
  return std::tie(a.hostname, a.tenantId, a.number, a.sequence) ==
      std::tie(b.hostname, b.tenantId, b.number, b.sequence);
}
}  // namespace

DeploymentProgress::DeploymentProgress(state::Cursor heads): positions(std::move(heads)) {}

RefreshTicket DeploymentProgress::begin(const std::string& tenant) {
  auto& entry = loaded[tenant];
  entry.pending = true;
  entry.ticket = ++lastTicket;
  return {tenant, entry.ticket};
}

bool DeploymentProgress::finish(const RefreshTicket& read, Tenant& serving, Tenant candidate) {
  auto it = loaded.find(read.tenant);
  if (it == loaded.end() || read.serial == 0 || it->second.ticket != read.serial) return false;
  auto& entry = it->second;
  entry.ticket = 0;
  const auto revision = candidate ? candidate->manifest.revision : 0;
  // A verified deleting revision is terminal even if a later change
  // has raised the required revision for an active installation.
  if (revision > entry.installed && candidate->manifest.tenantId == read.tenant &&
      candidate->manifest.status == "deleting") {
    evict(read.tenant, serving);
    return false;
  }
  if (!revision || candidate->manifest.tenantId != read.tenant || candidate->manifest.status != "active" ||
      revision < entry.required || revision < entry.installed) {
    // A failed first load leaves nothing in the catalog. A failed refresh
    // must still block confirmation for the version that remains installed.
    if (entry.installed == 0) loaded.erase(it);
    return false;
  }
  // Keep the displaced reference alive until bookkeeping is complete.
  serving.swap(candidate);
  // After the swap candidate holds the previous view. A pending claim
  // can be completed by another writer without a new tenant revision.
  if (entry.installed != revision || !candidate ||
      !std::equal(serving->verified.begin(), serving->verified.end(),
          candidate->verified.begin(), candidate->verified.end(), sameClaim)) localChange();
  entry.installed = revision;
  entry.pending = false;
  return true;
}

void DeploymentProgress::evict(const std::string& tenant, Tenant& serving) {
  auto it = loaded.find(tenant);
  if (it == loaded.end()) return;
  if (it->second.installed != 0) localChange();
  loaded.erase(it);
  serving.reset();
}

std::optional<std::vector<RefreshTicket>> DeploymentProgress::apply(
    uint64_t version, const std::optional<state::Changes>& complete,
    const std::optional<state::Cursor>& observedHeads,
    const std::function<bool(const state::Changes&)>& invalidate) {
  if (!complete || version != batch) return std::nullopt;
  for (const auto& [writer, sequence] : complete->through) {
    auto previous = positions.find(writer);
    if (previous != positions.end() && sequence < previous->second) return std::nullopt;
  }

  // Coalesce multiple writers' changes to the same resident tenant.
  // A gap also invalidates first loads that have not returned yet.
  std::map<std::string, uint64_t> refresh;
  const bool affected = complete->recheckLoaded ||
      std::any_of(complete->entries.begin(), complete->entries.end(), [](const auto& change) {
        return !change.claimedHostnames.empty() || !change.deletedNamespaces.empty();
      });
  if (affected) {
    if (!invalidate || !invalidate(*complete)) return std::nullopt;
    // An unfinished read may depend on an answer we just invalidated.
    // We cannot know its dependencies until it returns. Reissue only
    // outstanding reads, except on a gap which rechecks all residents.
    for (const auto& [id, entry] : loaded) {
      if (complete->recheckLoaded || entry.ticket) refresh.emplace(id, entry.required);
    }
    localChange();
  }
  for (const auto& change : complete->entries) {
    for (const auto& [id, revision] : change.revisions) {
      if (!loaded.contains(id)) continue;
      auto& target = refresh[id];
      target = std::max(target, revision);
    }
  }
  std::vector<RefreshTicket> reads;
  for (const auto& [id, revision] : refresh) {
    auto& entry = loaded.at(id);
    entry.required = std::max(entry.required, revision);
    reads.push_back(begin(id));
  }
  // No await between recording the pending set and publishing the cursor.
  for (const auto& [writer, sequence] : complete->through) {
    // Discovery may predate an exact-name read in this same batch. Keep
    // newly reached positions, but don't mistake a copied cursor for a read.
    auto old = positions.find(writer);
    if (observedHeads && !observedHeads->contains(writer) &&
        old != positions.end() && old->second == sequence) {
      positions.erase(old);
    } else {
      positions[writer] = sequence;
    }
  }
  if (observedHeads) {
    std::erase_if(positions, [&](const auto& row) {
      return !observedHeads->contains(row.first) && !complete->through.contains(row.first);
    });
  }
  ++batch;
  return reads;
}

bool DeploymentProgress::trialReady(const std::string& tenant, uint64_t revision) const {
  auto it = loaded.find(tenant);
  return it != loaded.end() && !it->second.pending && it->second.installed >= revision;
}

std::string ProgressSummary::json() const {
  std::string out = "{\"coverage\":\"loaded\",\"tenants\":" + std::to_string(loadedTenants);
  if (local) {
    out += ",\"workers\":" + std::to_string(local->workers) + ",\"digest\":" + json::quote(local->digest);
  }
  out += ",\"through\":{";
  for (const auto& [writer, sequence] : through) {
    if (out.back() != '{') out += ',';
    out += position(writer, sequence);
  }
  out += "},\"writersCut\":";
  out += writersCut ? "true" : "false";
  out += ",\"pending\":[";
  for (const auto& tenant : pending) {
    if (out.back() != '[') out += ',';
    out += json::quote(tenant);
  }
  out += "],\"pendingCut\":";
  out += pendingCut ? "true}" : "false}";
  return out;
}

std::optional<ProgressSummary> DeploymentProgress::summary(
    size_t maxPending, size_t remainingBytes, const LoadedStats& stats) const {
  ProgressSummary out;
  out.loadedTenants = loaded.size();
  const size_t limit = std::min(remainingBytes, NODE_SUMMARY_MAX_BYTES);
  // The empty envelope includes both false flags. Setting either to true
  // only shortens it. Reserve space for pending tenants before writer rows.
  size_t used = out.json().size();
  if (used > limit) return std::nullopt;
  for (const auto& [id, entry] : loaded) {
    if (!entry.pending) continue;
    size_t cost = json::quote(id).size() + !out.pending.empty();
    if (out.pending.size() == maxPending || cost > limit - used) {
      out.pendingCut = true;
      break;
    }
    out.pending.push_back(id);
    used += cost;
  }
  for (const auto& [writer, sequence] : positions) {
    size_t cost = position(writer, sequence).size() + !out.through.empty();
    if (cost > limit - used) {
      out.writersCut = true;
      break;
    }
    out.through.emplace(writer, sequence);
    used += cost;
  }
  if (stats.digest.size() <= limit - used) {
    out.local = stats;
    if (out.json().size() > limit) out.local.reset();
  }
  return out;
}

bool ProgressSummary::took(const state::ChangeKey& change, const std::string& tenant) const {
  auto it = through.find(change.writer);
  return !pendingCut && it != through.end() && it->second >= change.sequence &&
      std::find(pending.begin(), pending.end(), tenant) == pending.end();
}

WaitDecision deploymentWait(const state::ChangeKey& change, const std::string& tenant,
    std::span<const MemberProgress> members, bool membershipComplete, uint64_t lossWindowMs, bool timedOut) {
  WaitDecision result{};
  for (const auto& member : members) {
    if (member.draining || !member.ageMs || *member.ageMs > lossWindowMs ||
        !member.summary || !member.summary->took(change, tenant)) {
      result.unconfirmed.push_back(member.node);
    }
  }
  result.confirmed = membershipComplete && !members.empty() && result.unconfirmed.empty();
  result.keepWaiting = !result.confirmed && !timedOut;
  return result;
}
}  // namespace coworkerd::catalog
