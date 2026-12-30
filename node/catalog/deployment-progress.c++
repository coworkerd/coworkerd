#include "deployment-progress.h"

#include "json.h"
#include "object-state.h"

#include <algorithm>
#include <tuple>
#include <utility>

namespace coworkerd::catalog {
namespace {
std::string position(const std::string& writer, uint64_t sequence, ProgressSummary::Encoding encoding) {
  KJ_REQUIRE(sequence <= state::MAX_COUNTER, "change sequence exhausted");
  auto digits = std::to_string(sequence);
  return json::quote(writer) + ":" + (encoding == ProgressSummary::API ? json::quote(digits) : digits);
}

bool sameClaim(const state::Claim& a, const state::Claim& b) {
  return std::tie(a.hostname, a.tenantId, a.number, a.sequence) ==
      std::tie(b.hostname, b.tenantId, b.number, b.sequence);
}

template <typename Manifest, typename Visit>
void visitBindings(Manifest& manifest, Visit visit) {
  for (auto& [name, worker] : manifest.workers) {
    for (auto& [binding, ns] : worker.namespaces) visit(ns);
  }
  for (auto& [name, db] : manifest.databases) visit(db);
}

// Keep admitted views immutable. Copy only if this slot actually changes.
template <typename Predicate>
void forgetClaims(Tenant& slot, Predicate forget, std::map<std::string, state::Claim>* owners = nullptr) {
  if (!slot || !std::any_of(slot->verified.begin(), slot->verified.end(), forget)) return;
  auto next = std::make_shared<LoadedTenant>(*slot);
  std::erase_if(next->verified, [&](const state::Claim& proof) {
    if (!forget(proof)) return false;
    if (owners) owners->erase(proof.hostname);
    return true;
  });
  slot = std::move(next);
}

bool fenceNamespaces(Tenant& slot, const std::set<std::string>& deleted) {
  if (!slot || deleted.empty()) return false;
  auto affected = [&](const auto& ns) { return ns.status == "active" && deleted.contains(ns.id); };
  bool found = false;
  visitBindings(slot->manifest, [&](const auto& ns) { found = found || affected(ns); });
  if (!found) return false;
  auto next = std::make_shared<LoadedTenant>(*slot);
  visitBindings(next->manifest, [&](auto& ns) {
    if (affected(ns)) ns.status = "deleting";
  });
  slot = std::move(next);
  return true;
}
}  // namespace

DeploymentProgress::DeploymentProgress(state::Cursor heads): positions(std::move(heads)) {}

RefreshTicket DeploymentProgress::begin(const std::string& tenant) {
  auto& entry = loaded[tenant];
  entry.settleTrials();
  checkingHosts.erase(tenant);
  entry.pending = true;
  entry.checks = {};
  entry.ticket = ++lastTicket;
  entry.latest = entry.ticket;
  return {tenant, entry.ticket};
}

bool DeploymentProgress::Entry::expired(const std::string& host, uint64_t nowMs) const {
  if (!firstGap) return false;
  auto it = deadlines.find(host);
  return it == deadlines.end() || nowMs >= it->second;
}

Tenant DeploymentProgress::current(const std::string& tenant, uint64_t nowMs) const {
  auto it = loaded.find(tenant);
  if (it == loaded.end()) return nullptr;
  auto view = it->second.serving;
  if (it->second.firstGap) {
    forgetClaims(view, [&](const state::Claim& claim) {
      return it->second.expired(claim.hostname, nowMs);
    });
  }
  return view;
}

std::optional<Lookup> DeploymentProgress::hostname(const std::string& name, uint64_t nowMs) const {
  auto owner = owners.find(name);
  if (owner == owners.end()) return std::nullopt;
  const auto& id = owner->second.tenantId;
  if (loaded.at(id).expired(name, nowMs)) return LookupError::STORAGE_UNAVAILABLE;
  return current(id, nowMs);
}

void DeploymentProgress::recovered(Entry& entry) {
  if (!entry.firstGap) return;
  const auto gap = std::exchange(entry.firstGap, 0);
  if (!--gaps.at(gap)) gaps.erase(gap);
  releaseRecovered();
}

void DeploymentProgress::releaseRecovered() {
  if (barriers.empty()) return;
  std::erase_if(barriers, [&](const auto& row) {
    return gaps.empty() || row.second.batch < gaps.begin()->first || !positions.contains(row.first);
  });
}

bool DeploymentProgress::track(const RefreshTicket& read, const state::Manifest& manifest) {
  auto it = loaded.find(read.tenant);
  if (it == loaded.end() || !read.serial || it->second.ticket != read.serial ||
      manifest.tenantId != read.tenant || it->second.checks.registered) return false;
  auto& entry = it->second;
  if (entry.sameRevision && (!entry.serving || manifest != entry.serving->manifest)) entry.settleTrials();
  auto& checks = entry.checks;
  checks.registered = true;
  for (const auto& [host, pair] : manifest.hostnames) checks.hosts.emplace(host, HostCheck{pair});
  // Snapshot stronger evidence now. A resident may be evicted during I/O.
  if (!checks.hosts.empty()) checkingHosts.insert(read.tenant);
  for (const auto& [host, pair]: checks.hosts) {
    auto owner = owners.find(host);
    if (owner != owners.end()) checks.observe(owner->second, read.tenant);
  }
  visitBindings(manifest, [&](const auto& ns) {
    if (ns.status == "active") checks.namespaces.insert(ns.id);
  });
  return true;
}

void DeploymentProgress::Dependencies::observe(const state::Claim& winner, const std::string& tenant) {
  auto it = hosts.find(winner.hostname);
  if (it == hosts.end()) return;
  const auto& pair = it->second.pair;
  if (winner.sequence > pair.sequence || (winner.sequence == pair.sequence &&
      (winner.tenantId != tenant || winner.number != pair.number))) {
    it->second.lost = true;
  }
}

bool DeploymentProgress::Dependencies::accepts(const LoadedTenant& view) const {
  for (const auto& [host, pair] : view.manifest.hostnames) {
    auto it = hosts.find(host);
    if (it == hosts.end() || it->second.pair != pair ||
        (it->second.stale && !it->second.lost)) return false;
  }
  for (const auto& claim : view.verified) {
    auto it = view.manifest.hostnames.find(claim.hostname);
    if (it == view.manifest.hostnames.end() || claim.tenantId != view.manifest.tenantId ||
        claim.sequence != it->second.sequence || claim.number != it->second.number) return false;
  }
  bool valid = true;
  visitBindings(view.manifest, [&](const auto& ns) {
    if (ns.status == "active" && !namespaces.contains(ns.id)) valid = false;
  });
  return valid;
}

void DeploymentProgress::removeClaims(const Tenant& view) {
  if (view) for (const auto& claim : view->verified) owners.erase(claim.hostname);
}

bool DeploymentProgress::finish(const RefreshTicket& read, Tenant candidate,
    std::span<const state::Claim> winners, const Deadlines& recheckAt) {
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
  checkingHosts.erase(read.tenant);
  auto checks = std::exchange(entry.checks, {});
  for (const auto& winner : winners) checks.observe(winner, read.tenant);
  if (!revision || candidate->manifest.tenantId != read.tenant || candidate->manifest.status != "active" ||
      revision < entry.required || revision < entry.installed || !checks.accepts(*candidate)) {
    // A failed first load leaves nothing in the catalog. A failed refresh
    // must still block confirmation for the version that remains installed.
    entry.settleTrials();
    if (entry.installed == 0) evict(read.tenant);
    return false;
  }
  forgetClaims(candidate, [&](const state::Claim& claim) {
    return checks.hosts.at(claim.hostname).lost;
  });
  Deadlines deadlines;
  for (const auto& claim : candidate->verified) {
    auto due = recheckAt.find(claim.hostname);
    if (due != recheckAt.end()) deadlines.insert(*due);
  }
  removeClaims(entry.serving);
  for (const auto& claim : candidate->verified) {
    observe(claim);
    owners[claim.hostname] = claim;
  }
  // Keep the displaced reference alive until bookkeeping is complete.
  auto& serving = entry.serving;
  serving.swap(candidate);
  // After the swap candidate holds the previous view. A pending claim
  // can be completed by another writer without a new tenant revision.
  if (entry.installed != revision || !candidate || (entry.firstGap && !serving->verified.empty()) ||
      !std::equal(serving->verified.begin(), serving->verified.end(),
          candidate->verified.begin(), candidate->verified.end(), sameClaim)) localChange();
  entry.deadlines = std::move(deadlines);
  recovered(entry);
  entry.installed = revision;
  entry.pending = false;
  // The catalog reuses the previous view only for an unchanged publication.
  entry.settleTrials(serving == candidate);
  return true;
}

bool DeploymentProgress::pending(const RefreshTicket& ticket) const {
  auto it = loaded.find(ticket.tenant);
  return ticket.serial && it != loaded.end() && it->second.ticket == ticket.serial;
}

bool DeploymentProgress::resident(const std::string& id) const {
  return lastResidentRead(id).has_value();
}

std::optional<RefreshTicket> DeploymentProgress::lastResidentRead(const std::string& id) const {
  auto it = loaded.find(id);
  if (it == loaded.end() || !it->second.installed) return std::nullopt;
  return RefreshTicket{id, it->second.latest};
}

void DeploymentProgress::observe(const state::Claim& winner) {
  // A newer claim fences all in-flight checks even when the winner
  // is evicted before those checks return.
  for (const auto& id : checkingHosts) loaded.at(id).checks.observe(winner, id);
  auto owner = owners.find(winner.hostname);
  if (owner == owners.end() || owner->second.sequence >= winner.sequence) return;
  auto& serving = loaded.at(owner->second.tenantId).serving;
  forgetClaims(serving, [&](const state::Claim& old) { return old.hostname == winner.hostname; }, &owners);
  localChange();
}

void DeploymentProgress::observe(const state::Manifest& manifest) {
  auto it = loaded.find(manifest.tenantId);
  if (it == loaded.end() || manifest.revision < it->second.installed) return;
  auto& serving = it->second.serving;
  auto previous = serving;
  forgetClaims(serving, [&](const state::Claim& claim) {
    return !state::ownsHostname(claim, manifest);
  }, &owners);
  if (serving != previous) localChange();
}

void DeploymentProgress::forgotten(const std::string& host) {
  if (auto owner = owners.find(host); owner != owners.end()) {
    auto& serving = loaded.at(owner->second.tenantId).serving;
    forgetClaims(serving, [&](const state::Claim& proof) { return proof.hostname == host; }, &owners);
    localChange();
  }
  for (const auto& id : checkingHosts) {
    auto& hosts = loaded.at(id).checks.hosts;
    if (auto found = hosts.find(host); found != hosts.end()) found->second.stale = true;
  }
}

void DeploymentProgress::withdraw(const std::string& id) {
  auto it = loaded.find(id);
  if (it == loaded.end() || !it->second.serving) return;
  it->second.settleTrials();
  removeClaims(it->second.serving);
  it->second.serving.reset();
  it->second.pending = true;
  localChange();
}

void DeploymentProgress::evict(const std::string& tenant) {
  auto it = loaded.find(tenant);
  if (it == loaded.end()) return;
  if (it->second.installed != 0) localChange();
  // Detach the entry before releasing its serving snapshot.
  it->second.settleTrials();
  auto removed = loaded.extract(it);
  checkingHosts.erase(removed.key());
  removeClaims(removed.mapped().serving);
  recovered(removed.mapped());
}

std::optional<std::vector<RefreshTicket>> DeploymentProgress::apply(
    uint64_t version, const std::optional<state::Changes>& complete,
    const std::optional<state::Cursor>& observedHeads,
    const std::function<bool(const state::Changes&)>& invalidate,
    const std::function<void(const std::string&)>& release) {
  if (!complete || version != batch) return std::nullopt;
  for (const auto& [writer, sequence] : complete->through) {
    auto previous = positions.find(writer);
    if (previous != positions.end() && sequence < previous->second) return std::nullopt;
  }

  // Coalesce multiple writers' changes to the same resident tenant.
  // A gap also invalidates first loads that have not returned yet.
  std::map<std::string, uint64_t> refresh;
  std::set<std::string> hosts, namespaces;
  for (const auto& change : complete->entries) {
    hosts.insert(change.claimedHostnames.begin(), change.claimedHostnames.end());
    namespaces.insert(change.deletedNamespaces.begin(), change.deletedNamespaces.end());
  }
  if (complete->recheckLoaded || !hosts.empty() || !namespaces.empty()) {
    if (!namespaces.empty() && !release) return std::nullopt;
    bool ready = invalidate && invalidate(*complete);
    // Observed deletion is terminal even while external cache invalidation
    // stalls. Release is idempotent on retry. Keep this writer unconfirmed.
    bool fenced = false;
    if (!namespaces.empty()) {
      for (auto& [id, entry] : loaded) {
        if (fenceNamespaces(entry.serving, namespaces)) fenced = true;
        for (const auto& ns : namespaces) entry.checks.namespaces.erase(ns);
      }
      for (const auto& ns : namespaces) release(ns);
    }
    for (auto& [id, entry] : loaded) {
      if (!ready && !complete->recheckLoaded && !entry.firstGap) continue;
      // A gap alone is not contrary evidence. Explicit names, even in
      // the same delivery, do end the binding immediately.
      auto& slot = entry.serving;
      auto forget = [&](const state::Claim& claim) { return hosts.contains(claim.hostname); };
      auto before = slot;
      forgetClaims(slot, forget, &owners);
      if (slot != before) fenced = true;
      // The periodic check has nothing against a read that is running. The
      // catalog lets that read end (TenantCatalog), so it keeps its ticket.
      if (complete->recheckLoaded && !(complete->routine && entry.ticket)) {
        if (!entry.firstGap && !complete->routine) {
          entry.firstGap = batch + 1;
          ++gaps[entry.firstGap];
        }
        // Keep the old floor in entry.required. Only a notice naming this
        // tenant supplies a revision for the trial to wait for.
        refresh.emplace(id, 0);
        if (!ready) {
          // No recovery tickets can be returned yet. Fence old replies at
          // detection, even when the external cache needs a retry.
          entry.settleTrials();
          entry.ticket = 0;
          checkingHosts.erase(id);
          entry.checks = {};
          entry.pending = true;
        }
      } else if (entry.ticket) {
        for (auto& [host, check] : entry.checks.hosts) {
          if (hosts.contains(host)) check.stale = true;
        }
      }
    }
    if (!ready) {
      if (fenced || complete->recheckLoaded) localChange();
      return std::nullopt;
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
    entry.sameRevision = !entry.firstGap && entry.installed && revision == entry.installed &&
        entry.required == revision && entry.serving;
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
      // Continue reading locally, but hold this writer's public position
      // even for cold tenants until every slot covered by the gap recovers.
      if (complete->recheckLoaded && !loaded.empty() &&
          (old == positions.end() || sequence > old->second)) {
        auto [it, added] = barriers.try_emplace(writer, Barrier{batch + 1, std::nullopt});
        if (added && old != positions.end()) it->second.previous = old->second;
        it->second.batch = batch + 1;
      }
      positions[writer] = sequence;
    }
  }
  if (observedHeads) {
    std::erase_if(positions, [&](const auto& row) {
      return !observedHeads->contains(row.first) && !complete->through.contains(row.first);
    });
  }
  releaseRecovered();
  ++batch;
  return reads;
}

void DeploymentProgress::Entry::settleTrials(bool verified) {
  sameRevision = false;
  if (notifyTrials) {
    notifyTrials->fulfill(kj::mv(verified));
    notifyTrials = nullptr;
    trials = nullptr;
  }
}

bool DeploymentProgress::mayPrepareTrial(const std::string& id, uint64_t revision,
    std::optional<TrialRefresh>& refresh) {
  auto it = loaded.find(id);
  if (it == loaded.end() || it->second.installed != revision) return false;
  auto& entry = it->second;
  if (refresh && refresh->serial != entry.latest) return false;
  if (!entry.pending) return true;
  // A failed refresh can still be pending but has nothing to wait for.
  if (!entry.sameRevision || !entry.ticket) return false;
  if (refresh) return true;
  if (!entry.notifyTrials) {
    auto pair = kj::newPromiseAndFulfiller<bool>();
    entry.notifyTrials = kj::mv(pair.fulfiller);
    entry.trials = pair.promise.fork();
  }
  refresh.emplace(TrialRefresh{entry.ticket, entry.trials.addBranch()});
  return true;
}

bool DeploymentProgress::trialReady(const std::string& tenant, uint64_t revision) const {
  auto it = loaded.find(tenant);
  return it != loaded.end() && !it->second.pending && it->second.installed >= revision;
}

std::string ProgressSummary::json(Encoding encoding) const {
  std::string out = "{\"coverage\":\"loaded\",\"tenants\":" + std::to_string(loadedTenants);
  if (local) {
    out += ",\"workers\":" + std::to_string(local->workers) + ",\"digest\":" + json::quote(local->digest);
  }
  out += ",\"through\":{";
  for (const auto& [writer, sequence] : through) {
    if (out.back() != '{') out += ',';
    out += position(writer, sequence, encoding);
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
  for (const auto& [writer, readThrough] : positions) {
    auto held = barriers.find(writer);
    if (held != barriers.end() && !held->second.previous) continue;
    auto sequence = held == barriers.end() ? readThrough : *held->second.previous;
    size_t cost = position(writer, sequence, ProgressSummary::STORED).size() + !out.through.empty();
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
