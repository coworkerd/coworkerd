#pragma once

#include "bucket-members.h"

namespace coworkerd::data {

// CONTROL supplies restart marks decoded from the very same membership
// listing. Never treat an unavailable decoder as an empty set of marks.
struct RouteInputs {
  BucketMembers::Restarts restarts;
  kj::Duration finishTimeout;
  PartnerPolicy policy = {};
};

}  // namespace coworkerd::data
