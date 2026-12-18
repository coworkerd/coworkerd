#pragma once

#include <kj/async-io.h>

#include <set>
#include <string>
#include <vector>

namespace coworkerd {
class ObjectStore;

// The storage checks of the 0.7 data format (`coworkerd check storage` with COWORKERD_CHECK_DATA_FORMAT): their names,
// in the order they run.
const std::vector<std::string>& dataFormatCheckNames();
// Runs the selected checks below a random directory under `prefix` (the literal-name check in a data directory of its
// own, the bucket rule of check 7 in a bucket of its own), printing one JSON line of facts per check; returns the
// contract's named results ({"failed":[...],"<name>":bool,...,"ok":bool}).
std::string runDataFormatChecks(ObjectStore& store, kj::Network& network, kj::Timer& timer, kj::WaitScope& wait,
    const std::string& prefix, const std::set<std::string>& selected);
}  // namespace coworkerd
