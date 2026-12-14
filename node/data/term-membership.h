#pragma once

#include "terms.h"
#include "support.h"

#include <kj/debug.h>

#include <set>

namespace coworkerd::data {

// The membership reader supplies a complete shard-ordered view. Protected
// restarts still occupy their slots and permanently retired ids are absent.
inline bool includesOwner(std::span<const Member> members, const Member& owner) {
  std::set<std::string_view> seen;
  bool present = false;
  for (const auto& entry: members) {
    KJ_REQUIRE(nodeIdName(entry.nodeId) && entry.nodeEpoch != 0 && seen.insert(entry.nodeId).second,
        "invalid bucket membership");
    if (entry.nodeId == owner.nodeId && entry.nodeEpoch == owner.nodeEpoch) present = true;
  }
  return present;
}

}  // namespace coworkerd::data
