#pragma once

#include "terms.h"
#include "object-store.h"
#include "state/keys.h"

#include <kj/debug.h>

namespace coworkerd::data {

struct RestartMark {
  Member member;
  uint64_t backByUnixMs;
  std::string key = {};
  bool operator==(const RestartMark&) const = default;
};

// Both shard selection and membership cleanup consume the same complete
// listing. Keep expired entries and exact keys for the cleanup pass.
inline std::vector<RestartMark> readRestartMarks(const ObjectListing& listing) {
  requireStorage(listing.pages && listing.dateUnixMs, "missing restart listing clock");
  auto prefix = state::membersPrefix();
  std::vector<RestartMark> marks;
  for (auto& item: listing.objects) {
    std::string_view path = item.key;
    if (!path.starts_with(prefix)) continue;
    path.remove_prefix(prefix.size());
    auto slash = path.find('/');
    if (slash == path.npos) continue;
    auto leaf = path.substr(slash + 1);
    if (leaf.find('/') != leaf.npos || leaf.find(".restarting-") == leaf.npos) continue;
    auto parsed = state::parseKey(item.key);
    auto name = parsed ? std::get_if<state::MemberKey>(&*parsed) : nullptr;
    requireStorage(name && name->kind == state::MemberKey::RESTARTING, "invalid restart key");
    marks.push_back({{name->nodeId, name->epoch}, name->backByUnixMs, item.key});
  }
  return marks;
}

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
