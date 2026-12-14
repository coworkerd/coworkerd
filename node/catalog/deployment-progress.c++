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
  entry.changed = {};
  entry.ticket = ++lastTicket;
  return {tenant, entry.ticket};
}

Tenant DeploymentProgress::current(const std::string& tenant) const {
  auto it = loaded.find(tenant);
  return it == loaded.end() ? nullptr : it->second.serving;
}

bool DeploymentProgress::ChangedKeys::affects(const LoadedTenant& view) const {
  if (hosts.empty() && namespaces.empty()) return false;
  // A manifest hostname can depend on a checked miss as well as a hit.
  for (const auto& [host, pair] : view.manifest.hostnames) {
    if (hosts.contains(host)) return true;
  }
  for (const auto& claim : view.verified) {
    if (hosts.contains(claim.hostname)) return true;
  }
  if (namespaces.empty()) return false;
  for (const auto& [name, worker] : view.manifest.workers) {
    for (const auto& [binding, ns] : worker.namespaces) {
      if (namespaces.contains(ns.id)) return true;
    }
  }
  for (const auto& [name, db] : view.manifest.databases) {
    if (namespaces.contains(db.id)) return true;
  }
  return false;
}

bool DeploymentProgress::finish(const RefreshTicket& read, Tenant candidate) {
  auto it = loaded.find(read.tenant);
  if (it == loaded.end() || read.serial == 0) return false;
  auto& entry = it->second;
  const auto revision = candidate ? candidate->manifest.revision : 0;
  // Tenant IDs are never reused. Even a superseded read can prove
  // deletion while its replacement times out.
  if (revision > entry.installed && candidate->manifest.tenantId == read.tenant &&
      candidate->manifest.status == "deleting") {
    evict(read.tenant);
    return false;
  }
  if (entry.ticket != read.serial) return false;
  entry.ticket = 0;
  auto changed = std::exchange(entry.changed, {});
  if (!revision || candidate->manifest.tenantId != read.tenant || candidate->manifest.status != "active" ||
      revision < entry.required || revision < entry.installed || changed.affects(*candidate)) {
    // A failed first load leaves nothing in the catalog. A failed refresh
    // must still block confirmation for the version that remains installed.
    if (entry.installed == 0) loaded.erase(it);
    return false;
  }
  // Keep the displaced reference alive until bookkeeping is complete.
  auto& serving = entry.serving;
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

void DeploymentProgress::evict(const std::string& tenant) {
  auto it = loaded.find(tenant);
  if (it == loaded.end()) return;
  if (it->second.installed != 0) localChange();
  // Detach the entry before releasing its serving snapshot.
  loaded.extract(it);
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
  ChangedKeys keys;
  for (const auto& change : complete->entries) {
    keys.hosts.insert(change.claimedHostnames.begin(), change.claimedHostnames.end());
    keys.namespaces.insert(change.deletedNamespaces.begin(), change.deletedNamespaces.end());
  }
  if (complete->recheckLoaded || !keys.hosts.empty() || !keys.namespaces.empty()) {
    if (!invalidate || !invalidate(*complete)) return std::nullopt;
    auto forget = [&](const state::Claim& claim) {
      return complete->recheckLoaded || keys.hosts.contains(claim.hostname);
    };
    for (auto& [id, entry] : loaded) {
      // Clear checked ownership even for an idle tenant whose own
      // change has not arrived. Preserve previously admitted snapshots.
      auto& slot = entry.serving;
      if (slot && std::any_of(slot->verified.begin(), slot->verified.end(), forget)) {
        auto next = std::make_shared<LoadedTenant>(*slot);
        std::erase_if(next->verified, forget);
        slot = std::move(next);
      }
      if (complete->recheckLoaded) {
        refresh.emplace(id, entry.required);
      } else if (entry.ticket) {
        // Only the returning view can tell us which keys it used.
        entry.changed.hosts.insert(keys.hosts.begin(), keys.hosts.end());
        entry.changed.namespaces.insert(keys.namespaces.begin(), keys.namespaces.end());
      }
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
