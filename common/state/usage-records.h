#pragma once

#include "keys.h"
#include "tenancy.h"

#include <string_view>

namespace coworkerd::state {

// §12. Rows and proofs share the counters, but only a row carries a
// revision. The caller supplies the identity from the exact object key.
std::string encodeUsageRecord(const UsageRowKey&, const UsageCounts&);
std::string encodeUsageRecord(const UsageProofKey&, const UsageCounts&);
UsageCounts decodeUsageRecord(const UsageRowKey&, std::string_view bytes);
UsageCounts decodeUsageRecord(const UsageProofKey&, std::string_view bytes);

}  // namespace coworkerd::state
