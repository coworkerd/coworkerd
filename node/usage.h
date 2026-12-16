#pragma once

#include "config.h"

#include <kj/async-io.h>

#include <cstdint>
#include <functional>
#include <map>
#include <string>

namespace coworkerd {

struct UsageSources {
  std::function<std::map<std::string, uint64_t>()> takeCpuNs;         // per tenant since the last call
  std::function<std::map<std::string, uint64_t>()> residentIsolates;  // per tenant, now
  std::function<kj::Promise<std::string>()> logLines;                 // the drainer's counts (WorkerdOutput::tenantLines)
};

}  // namespace coworkerd
