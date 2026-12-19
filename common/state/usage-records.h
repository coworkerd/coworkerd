#pragma once

#include "keys.h"
#include "tenancy.h"

#include <string_view>

namespace coworkerd::state {

// The caller supplies the row identity from the exact object key.
std::string encodeUsageRecord(const UsageRowKey&, const UsageCounts&);
UsageCounts decodeUsageRecord(const UsageRowKey&, std::string_view bytes);

}  // namespace coworkerd::state
