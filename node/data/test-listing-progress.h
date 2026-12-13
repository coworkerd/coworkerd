#pragma once

#include "object-store.h"

#include <set>
#include <string_view>

namespace coworkerd::data {

// Stand in for ListingProgress in the standalone adapter tests. Count
// even the terminal page, which must be checked before using its contents.
struct TestListingProgress {
  std::set<std::string> tokens;
  static inline unsigned calls = 0;
  void advance(std::string_view nextToken) {
    ++calls;
    requireStorage(tokens.emplace(nextToken).second, "repeated test cursor");
  }
};

}  // namespace coworkerd::data
