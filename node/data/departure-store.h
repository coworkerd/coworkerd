#pragma once

#include "shard-state.h"

#include <kj/io.h>

namespace coworkerd::data {

// On CONTROL, pass a duplicate of the registration fence's locked directory
// and its live ownership check. Membership and the departure controller
// borrow this store. Destroy both and the store before the fence.
std::unique_ptr<VoluntaryDepartureStore> makeDepartureStore(kj::AutoCloseFd directory,
    state::Bucket expected, std::string nodeId, std::function<bool()> owns);

}  // namespace coworkerd::data
