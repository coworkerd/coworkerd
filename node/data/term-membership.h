#pragma once

#include "terms.h"
#include "support.h"

#include <kj/debug.h>

#include <set>

namespace coworkerd::data {

// The membership reader supplies a complete shard-ordered view. Protected
// restarts still occupy their slots and permanently retired ids are absent.
inline std::optional<uint64_t> memberEpoch(std::span<const Member> members, std::string_view nodeId) {
  std::set<std::string_view> seen;
  std::optional<uint64_t> epoch;
  for (const auto& entry: members) {
    KJ_REQUIRE(nodeIdName(entry.nodeId) && entry.nodeEpoch != 0 && seen.insert(entry.nodeId).second,
        "invalid bucket membership");
    if (entry.nodeId == nodeId) epoch = entry.nodeEpoch;
  }
  return epoch;
}

inline bool includesOwner(std::span<const Member> members, const Member& owner) {
  return memberEpoch(members, owner.nodeId) == owner.nodeEpoch;
}

// Bind LocatorRecovery::lost and idle loss discovery to this check. A
// protected return changes the epoch but keeps ownership by node id.
// Release is an independent reason to consider a successor.
inline bool ownerLost(std::span<const Member> members, const Member& owner) {
  KJ_REQUIRE(nodeIdName(owner.nodeId) && owner.nodeEpoch, "invalid previous owner");
  return !memberEpoch(members, owner.nodeId);
}

}  // namespace coworkerd::data
