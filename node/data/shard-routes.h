#pragma once

#include "bucket-members.h"

namespace coworkerd::data {

struct RouteInputs {
  kj::Duration finishTimeout;
  PartnerPolicy policy = {};
  // Isolated fixture only. The bucket remains the source of all marks.
  std::function<kj::Promise<void>(const ObjectListing&)> observeListing = {};
};

}  // namespace coworkerd::data
