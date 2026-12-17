#pragma once

#include "object-store.h"

#include <functional>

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

// A request can still land after cancellation or a failed exact read.
// The holder closes the number before dispatch and retains the choice
// until it can prove the permanent mark, even across partner changes.
template <class Objects>
kj::Promise<void> confirmFacetMarker(Objects& objects, std::string path, std::string body,
    std::function<bool()> current) {
  KJ_REQUIRE(current(), "lost facet authority");
  bool unknown = false;
  try {
    auto reply = co_await objects.createOnce(path, std::move(body));
    if (reply.created) co_return;
  } catch (const kj::Exception& e) {
    if (!isWriteOutcomeUnknown(e)) throw;
    unknown = true;
  }
  KJ_REQUIRE(current(), "lost facet authority");
  try {
    requireStorage(co_await facetMarkerPresent(objects, std::move(path)), "unconfirmed facet marker");
  } catch (kj::Exception& e) {
    if (unknown) markWriteOutcomeUnknown(e);
    throw;
  }
}

}  // namespace coworkerd::data
