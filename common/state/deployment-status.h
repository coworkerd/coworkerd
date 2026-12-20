#pragma once

#include "bucket-marker.h"
#include "change-list.h"
#include "number-tokens.h"
#include "json.h"

#include <map>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace coworkerd {
struct MemberRecord;

namespace catalog {

// Only the node's loaded set contributes to these values.
struct LoadedStats {
  uint64_t workers;
  std::string digest;
};

struct ProgressSummary {
  state::Cursor through;
  std::vector<std::string> pending;
  bool pendingCut = false;
  bool writersCut = false;
  uint64_t loadedTenants = 0;
  std::optional<LoadedStats> local;

  enum Encoding { STORED, API };
  std::string json(Encoding encoding = STORED) const;
  bool took(const state::ChangeKey&, const std::string& tenant) const;
};

struct WaitDecision {
  bool confirmed, keepWaiting;
  std::vector<std::string> unconfirmed;
};

// A valid observation is bound to the exact incarnation that published
// it. Retain the store age at the listing and advance it monotonically,
// including when reusing a cached body. Never date it by the writer clock.
struct ObservedProgress {
  state::NodeRegistration source;
  bool draining;
  uint64_t ageAtListMs, listedAtMonotonicMs;
  ProgressSummary progress;
};

// Pass the current membership each time. Omit unreadable summaries from
// observations, never the corresponding members. An incomplete listing
// cannot establish deployment even if all the visible members confirm.
WaitDecision checkDeployment(const state::ChangeKey&, const std::string& tenant,
    std::span<const MemberRecord> members, bool membershipComplete,
    const std::map<std::string, ObservedProgress>& observations,
    uint64_t nowMonotonicMs, uint64_t lossWindowMs, bool timedOut);

// A file-mode summary has no progress. Malformed bucket evidence throws.
std::optional<ObservedProgress> readDeploymentProgress(json::Json::Reader summary, const state::NumberTokens& tokens);

// Only the writer and sequence from the published change. Neither a
// tenant revision nor a local generation can substitute for this pair.
std::optional<state::ChangeKey> deploymentQuery(std::string_view query);

}  // namespace catalog
}  // namespace coworkerd
