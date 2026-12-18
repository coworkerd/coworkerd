#include "deployment-handoff.h"

namespace coworkerd::catalog {

std::optional<ProgressSummary> deploymentSummary(const DeploymentProgress& progress, size_t maxPending,
    size_t bytesUsed, const LoadedStats& stats) {
  if (bytesUsed >= NODE_SUMMARY_MAX_BYTES) return std::nullopt;
  return progress.summary(maxPending, NODE_SUMMARY_MAX_BYTES - bytesUsed, stats);
}

WaitDecision checkDeployment(const state::ChangeKey& key, const std::string& tenant,
    std::span<const MemberRecord> members, bool membershipComplete,
    const std::map<std::string, ObservedProgress>& observations,
    uint64_t nowMonotonicMs, uint64_t lossWindowMs, bool timedOut) {
  std::vector<MemberProgress> current;
  current.reserve(members.size());
  for (const auto& member: members) {
    auto& row = current.emplace_back(MemberProgress{member.nodeId, member.state != "active", {}, {}});
    auto it = observations.find(member.nodeId);
    if (it == observations.end() || member.nodeId.empty() || member.instance.empty() || !member.epoch) continue;
    const auto& seen = it->second;
    if (seen.source != state::NodeRegistration{member.nodeId, member.instance, member.epoch} ||
        nowMonotonicMs < seen.listedAtMonotonicMs) continue;
    uint64_t elapsed = nowMonotonicMs - seen.listedAtMonotonicMs;
    if (elapsed > UINT64_MAX - seen.ageAtListMs) continue;
    row.ageMs = seen.ageAtListMs + elapsed;
    row.draining = row.draining || seen.draining;
    row.summary = seen.progress;
  }
  return deploymentWait(key, tenant, current, membershipComplete, lossWindowMs, timedOut);
}

}  // namespace coworkerd::catalog
