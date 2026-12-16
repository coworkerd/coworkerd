#pragma once

#include "object-store.h"

#include <string_view>

namespace coworkerd::data {

// Count calls to the shared guard, including the terminal page.
struct TestListingProgress: ListingProgress {
  static inline unsigned calls = 0;
  void advance(std::string_view nextToken) {
    ++calls;
    ListingProgress::advance(nextToken);
  }
};

}  // namespace coworkerd::data
