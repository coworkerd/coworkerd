#pragma once

#include "object-store.h"

namespace coworkerd::data {

// A HEAD 404 can mean the bucket itself is missing. The body of the
// exact GET distinguishes a missing facet mark or request from failure.
template <class Objects>
kj::Promise<bool> facetMarkerPresent(Objects& objects, std::string path) {
  auto response = co_await objects.get(std::move(path));
  if (response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey") co_return false;
  requireStorage(response.status == 200, "cannot verify facet deletion record");
  co_return true;
}

}  // namespace coworkerd::data
