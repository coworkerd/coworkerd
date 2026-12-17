#pragma once

#include "state/bucket-marker.h"

#include <string_view>

namespace coworkerd::data {

// From the authenticated membership session, never the request. A tool
// can have the same id as a node. Only a node in the checked bucket can
// answer for a partner or open a log sink.
struct PeerIdentity {
  state::MemberFeatures registration;
  uint64_t epoch = 0;
  bool operator==(const PeerIdentity&) const = default;

  bool matches(const state::Bucket& expected, std::string_view node) const {
    return epoch != 0 && !node.empty() && registration.role == state::MemberFeatures::NODE &&
        registration.memberId == node && state::sameCluster(expected, registration);
  }
};

}  // namespace coworkerd::data
