#pragma once

#include "terms.h"
#include "object-store.h"
#include "state/keys.h"

#include <kj/debug.h>

namespace coworkerd::data {

// LeavingIO fixes the deadline before dispatch. Keep that exact name
// on retry. Only an uncertain writer needs to probe its own marker.
template <typename Objects>
kj::Promise<void> writeRestartMark(Objects& objects, Member member, uint64_t backByUnixMs,
    std::function<bool(const Member&)> current) {
  KJ_REQUIRE(backByUnixMs && current && current(member), "obsolete restart");
  auto path = state::key(state::MemberKey{
      member.nodeId, member.nodeEpoch, state::MemberKey::RESTARTING, backByUnixMs});
  bool present = false;
  try {
    auto result = co_await objects.createOnce(path, "");
    present = result.created || result.status == 412;
  } catch (const kj::Exception& error) {
    if (!isWriteOutcomeUnknown(error)) throw;
  }
  if (!present) {
    requireStorage((co_await objects.headSize(path)).has_value(), "unconfirmed restart mark");
  }
  KJ_REQUIRE(current(member), "expired restart registration");
}

}  // namespace coworkerd::data
