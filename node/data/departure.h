#pragma once

#include "state/bucket-marker.h"
#include "terms.h"

#include <kj/debug.h>

#include <functional>
#include <tuple>
#include <utility>

namespace coworkerd::data {

// A local index, not a bucket listing. A shard can have more than one
// term needing settlement. Resume strictly after the last completed term.
struct OwnedPosition {
  Shard shard;
  uint64_t number;
};
struct OwnedPage {
  std::vector<TermRecord> terms;
  bool more;
};

struct DepartureTerms {
  // Stop confirmations and acquisitions synchronously. Settle or fence
  // outstanding acquisitions, OPENs and partner changes before paging.
  std::function<void()> stop;
  std::function<kj::Promise<void>()> settle;
  std::function<kj::Promise<OwnedPage>(std::optional<OwnedPosition>)> page;

  // Both permanent entry points use this after closing partner admission.
  // Leaving owns the drain, highest-term release and reconciliation. Its
  // sink must prove settlement even on a lost reply or change of owner.
  using Resolve = std::function<kj::Promise<bool>(TermRecord)>;
  kj::Promise<void> visit(std::string nodeId, Resolve resolve) const {
    stop();
    co_await settle();
    std::optional<OwnedPosition> after;
    for (;;) {
      auto batch = co_await page(after);
      KJ_REQUIRE(!batch.more || !batch.terms.empty(), "owned terms made no progress");
      for (auto& term: batch.terms) {
        KJ_REQUIRE(term.owner.nodeId == nodeId && !nodeId.empty() && term.owner.nodeEpoch &&
            !term.shard.namespaceId.empty() && term.number, "foreign or invalid owned term");
        KJ_REQUIRE(!after || std::tie(after->shard.namespaceId, after->shard.number, after->number) <
            std::tie(term.shard.namespaceId, term.shard.number, term.number), "unordered owned terms");
        OwnedPosition current{term.shard, term.number};
        KJ_REQUIRE(co_await resolve(std::move(term)), "unresolved ownership at departure");
        after = std::move(current);
      }
      if (!batch.more) co_return;
    }
  }
};

// Bound to the returning process's exclusively held directory and lease.
// Check before each old-term write, including a retry. Never use these
// checks to authorize new commits. Only a later OPEN can do that.
template <class Store>
class SoleHolder {
public:
  SoleHolder(state::NodeDirectory& directory, state::NodeRegistration current,
      Store& store, std::function<bool()> leased)
      : directory(directory), current(std::move(current)), store(store), leased(std::move(leased)) {}

  enum class Operation { UPLOAD, RELEASE };
  // Dispatch immediately. If queued, run this check again at actual send.
  using Send = std::function<kj::Promise<void>(TermRecord)>;
  kj::Promise<void> dispatch(TermRecord old, Operation operation, Send send) const {
    state::NodeRegistration original{old.owner.nodeId, old.instance, old.owner.nodeEpoch};
    checkIdentity(original);
    KJ_REQUIRE(old.number && old.partners.empty() && !old.confirmations, "not a sole holder");
    KJ_REQUIRE(co_await store.active(old.shard), "inactive shard");
    auto latest = co_await store.latest(old.shard);
    KJ_REQUIRE(latest.has_value() && latest->shard == old.shard && latest->number >= old.number, "missing term");
    bool hasSuccessor = latest->number > old.number;
    KJ_REQUIRE(operation == Operation::UPLOAD || hasSuccessor, "no successor for old release");
    auto actual = hasSuccessor ? co_await store.previous(old.shard, old.number + 1) : std::move(latest);
    KJ_REQUIRE(actual.has_value() && actual->shard == old.shard && actual->number == old.number &&
        actual->owner.nodeId == original.nodeId && actual->owner.nodeEpoch == original.epoch &&
        actual->instance == original.instance && actual->nonce == old.nonce &&
        actual->partners.empty() && !actual->confirmations, "different holder or proposal");
    KJ_REQUIRE((co_await store.start(old.shard, old.number)) == Start::OPEN, "term did not open");
    KJ_REQUIRE(!(co_await store.release(old.shard, old.number)), "term already released");
    KJ_REQUIRE((co_await directory.newest(current.nodeId)) == current, "registration replaced");
    KJ_REQUIRE(!(co_await directory.retired(current.nodeId)), "retired holder");
    checkIdentity(original);
    co_await send(std::move(*actual));
  }

private:
  state::NodeDirectory& directory;
  state::NodeRegistration current;
  Store& store;
  std::function<bool()> leased;

  void checkIdentity(const state::NodeRegistration& original) const {
    KJ_REQUIRE(original.nodeId == current.nodeId && original.epoch && current.epoch >= original.epoch &&
        directory.boundNodeId() == current.nodeId && directory.recorded(original) &&
        directory.recorded(current) && leased(), "not the original directory or current lease");
  }
};

}  // namespace coworkerd::data
