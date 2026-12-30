#pragma once

#include "tenant-catalog.h"

namespace coworkerd::catalog {

// For scenarios that need exactly N small fixtures to fit regardless of
// allocator, ABI or the length of a fake definition. Exercise normal byte
// accounting directly in tenant-catalog-test.
constexpr CatalogLimits fixtureLimits(uint64_t residents, uint64_t negatives, uint64_t ttl,
    uint64_t misses, uint64_t window, uint64_t recheck) {
  constexpr uint64_t floor = 1 << 20;
  CatalogLimits result{residents * floor, negatives, ttl, misses, window, recheck};
  result.minResidentBytes = floor;
  return result;
}

}  // namespace coworkerd::catalog
