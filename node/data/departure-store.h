#pragma once

#include "shard-state.h"

#include <filesystem>

namespace coworkerd::data {

// Construct once on CONTROL after persisting cluster-id. Both the membership
// gate and the departure controller borrow this instance. Keep the directory
// and process fence through the last use, including a retry of retirement.
std::unique_ptr<VoluntaryDepartureStore> makeDepartureStore(std::filesystem::path directory,
    state::Bucket expected, std::string nodeId, std::function<bool()> owns);

}  // namespace coworkerd::data
