#pragma once

#include "bucket-members.h"
#include "state/bucket-marker.h"

namespace coworkerd::data {

struct RouteInputs {
  kj::Duration finishTimeout;
  PartnerPolicy policy = {};
  // Isolated fixture only. The bucket remains the source of all marks.
  std::function<kj::Promise<void>(const ObjectListing&)> observeListing = {};
  // Same recorded registrations and recovered departure intent as startup.
  std::shared_ptr<state::NodeDirectory> directory = {};
  std::shared_ptr<const VoluntaryDepartureController> departure = {};
  std::function<kj::Promise<void>()> refreshMembers = {};
};

}  // namespace coworkerd::data
