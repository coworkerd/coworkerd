#pragma once

#include "state/namespaces.h"
#include "terms.h"

#include <kj/debug.h>

#include <functional>
#include <optional>
#include <utility>

namespace coworkerd::data {

// The immutable proposal nonce gives every retry the same exact name.
inline AlarmLocator termLocator(const TermRecord& term) {
  return {term.owner.nodeId, term.owner.nodeEpoch, term.shard, term.number, term.nonce};
}

// §§10–11. For the alarm scanner's final check immediately before
// removing an exact locator. Run again on every scan, independently of
// do/ cleanup or local files. Only the real namespace reader can establish
// absence. A failed GET aborts this attempt and leaves the clue intact.
inline kj::Promise<bool> locatorNamespaceDeleted(state::NamespaceReader& namespaces,
    AlarmLocator clue, std::function<bool(std::string_view)> wasRegistered) {
  const auto& id = clue.shard.namespaceId;
  if (co_await namespaces.deleted(id)) co_return true;
  if (!wasRegistered(id)) co_return false;
  co_return !(co_await namespaces.registration(id));
}

// §11. The alarm module owns the paged scan and deletion of individual
// names. Bind each delivered clue to the registered shard, also at restart.
// A clue can predate the latest term or come from a failed start.
template <class Store>
class LocatorRecovery {
public:
  struct Hooks {
    // A complete membership view, including protected restarts. Fail on
    // uncertainty. Takeover itself rechecks eligibility and the lease.
    std::function<bool(const Member&)> lost;
    std::function<kj::Promise<void>(TermRecord)> consider;
    // Read-only proof of this exact name through the alarm module.
    std::function<kj::Promise<bool>(AlarmLocator)> present;
  };

  LocatorRecovery(Store& terms, Hooks hooks): terms(terms), hooks(std::move(hooks)) {}

  // Process this clue as it arrives. Neither an empty hint directory
  // nor a pending start says whether a partner holds the first alarm.
  kj::Promise<void> follow(AlarmLocator clue) {
    auto latest = co_await resolve(clue);
    if (!latest) co_return;
    auto release = co_await terms.release(clue.shard, latest->number);
    if (!(co_await terms.active(clue.shard))) co_return;
    if (release || hooks.lost(latest->owner)) co_await hooks.consider(std::move(*latest));
  }

  // Supply retirement evidence to the alarm module. The only candidate
  // for deletion is the caller's exact old name, never the replacement.
  kj::Promise<std::optional<AlarmLocator>> replacement(AlarmLocator old) {
    auto latest = co_await resolve(old);
    if (!latest || latest->number <= old.shardEpoch) co_return std::nullopt;
    if ((co_await terms.start(old.shard, latest->number)) != Start::OPEN) co_return std::nullopt;
    auto next = termLocator(*latest);
    if (!(co_await hooks.present(next))) co_return std::nullopt;
    if (!(co_await terms.active(old.shard))) co_return std::nullopt;
    co_return next;
  }

private:
  Store& terms;
  Hooks hooks;

  kj::Promise<std::optional<TermRecord>> resolve(const AlarmLocator& clue) {
    if (!(co_await terms.active(clue.shard))) co_return std::nullopt;
    auto latest = co_await terms.latest(clue.shard);
    KJ_REQUIRE(latest.has_value() && latest->shard == clue.shard && latest->number >= clue.shardEpoch,
        "missing or unrelated locator history");
    co_return latest;
  }
};

}  // namespace coworkerd::data
