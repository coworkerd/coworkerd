#pragma once

#include "placement-contract.h"

#include <algorithm>
#include <cstdint>
#include <iomanip>
#include <map>
#include <sstream>
#include <string>

namespace coworkerd {

// Control-loop peer avoidance table. Multiple loop sessions to the same peer
// incarnation that fail together during one outage wave coalesce into a single
// backoff observation rather than multiplying consecutive failure counts.
class PeerAvoidanceTable {
public:
  struct Entry {
    double until = 0;
    double recordedAt = 0;
    uint32_t failures = 0;
    std::string failedIdentity;
  };

  struct FailureInput {
    double nowMs = 0;
    double attemptStartedAtMs = 0;
    double sessionOpenedAtMs = 0;
    std::string memberIdentity;
    uint32_t advertisedMs = 0;
    bool connectionFailure = false;
    uint32_t connectBackoffMs = 0;
    uint32_t avoidMaxMs = 0;
  };

  struct Recorded {
    bool coalesced = false;
    double until = 0;
    uint32_t failures = 0;
  };

  Recorded recordFailure(const std::string& nodeId, const FailureInput& input) {
    auto& entry = entries[nodeId];
    if (input.connectionFailure) {
      const bool sameIncarnation = entry.failedIdentity.empty() || input.memberIdentity.empty() ||
          entry.failedIdentity == input.memberIdentity;
      const bool predatesRecorded = (input.attemptStartedAtMs > 0 && input.attemptStartedAtMs <= entry.recordedAt) ||
          (input.sessionOpenedAtMs > 0 && input.sessionOpenedAtMs <= entry.recordedAt);
      if (entry.failures > 0 && input.nowMs < entry.until && sameIncarnation && predatesRecorded) {
        return {true, entry.until, entry.failures};
      }
      if (!sameIncarnation && !input.memberIdentity.empty()) {
        entry.failures = 0;
      }
      const auto delay = advancePlacementAvoidance(entry.failures, input.advertisedMs, true,
          input.connectBackoffMs, input.avoidMaxMs);
      entry.until = input.nowMs + delay;
      entry.recordedAt = input.nowMs;
      entry.failedIdentity = input.memberIdentity;
      return {false, entry.until, entry.failures};
    }
    const auto delay = advancePlacementAvoidance(entry.failures, input.advertisedMs, false,
        input.connectBackoffMs, input.avoidMaxMs);
    entry.until = std::max(entry.until, input.nowMs + delay);
    entry.recordedAt = input.nowMs;
    if (!input.memberIdentity.empty()) entry.failedIdentity = input.memberIdentity;
    return {false, entry.until, entry.failures};
  }

  void clear(const std::string& nodeId) { entries.erase(nodeId); }

  bool avoided(const std::string& nodeId, double nowMs) const {
    auto found = entries.find(nodeId);
    return found != entries.end() && found->second.until > nowMs;
  }

  const Entry* find(const std::string& nodeId) const {
    auto found = entries.find(nodeId);
    return found == entries.end() ? nullptr : &found->second;
  }

  std::string json(double nowMs) const {
    std::ostringstream out;
    out << "[";
    size_t index = 0;
    for (const auto& [id, value] : entries) {
      if (value.until <= nowMs) continue;
      if (index++) out << ',';
      out << "{\"nodeId\":\"" << id << "\",\"untilMonotonicMs\":" << std::setprecision(17) << value.until
          << ",\"remainingMs\":" << value.until - nowMs << ",\"failures\":" << value.failures << "}";
    }
    out << "]";
    return out.str();
  }

private:
  std::map<std::string, Entry> entries;
};

}  // namespace coworkerd
