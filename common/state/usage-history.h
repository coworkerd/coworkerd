#pragma once

#include "keys.h"
#include "object-store.h"
#include "tenancy.h"

#include <utility>

namespace coworkerd::state {

// §12, decision 116. Only a confirmed miss leaves a tie unresolved.
// A failed read invalidates the query, even if a later sweep would
// expire this hour. A successful read still needs independent proof.
template <typename Objects>
kj::Promise<std::optional<NodeUsageHour>> readLegacyHour(Objects& objects, HourlyUsageKey id) {
  auto reply = co_await objects.get(key(id));
  if (reply.status == 404 && objectErrorCode(reply.bytes) == "NoSuchKey") co_return std::nullopt;
  requireStorage(reply.status == 200, "cannot read legacy usage");
  try {
    auto hour = decodeNodeUsageHour(reply.bytes);
    requireStorage(hour.nodeId == id.nodeId && hour.hour == id.hour, "wrong legacy usage identity");
    co_return std::move(hour);
  } catch (const kj::Exception&) {
    failStorage("invalid legacy usage response");
  }
}

}  // namespace coworkerd::state
