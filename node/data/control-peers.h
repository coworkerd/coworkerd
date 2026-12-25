#pragma once

#include "peer-events.h"
#include "peer-registration.h"
#include "state/bucket-marker.h"

#include <kj/debug.h>

namespace coworkerd::data {

// The sole strong reference to an epoch stays on CONTROL. Re-registration
// invalidates all old sends synchronously, even with the log loop blocked.
// A queued start, dial or reply only checks the lifetime, never locks it.
struct SessionStart {
  state::Bucket expected;
  Member local;
  std::weak_ptr<const Member> epoch;
  bool current() const { return !epoch.expired(); }
};

struct SessionEvent {
  PeerEvent event;
  PeerRegistrations::Pair registration;
};

// One per node. The marker callback, listeners and lease judgment all
// belong to CONTROL. Neither mailbox transports a function or a promise.
class ControlPeers {
public:
  using Check = std::function<kj::Promise<void>()>;
  using Watch = std::shared_ptr<const PeerEvents::Observe>;
  using Stop = std::function<void(Member, std::optional<uint64_t>)>;
  using StopWatch = std::shared_ptr<const Stop>;

  // `mine`: NodeLease::mine(). Without it only a lease that is held keeps anything.
  ControlPeers(std::string node, state::Bucket expected, Check marker, std::function<bool(uint64_t)> held,
      std::function<bool(uint64_t)> mine = {})
      : node(std::move(node)), expected(std::move(expected)), marker(std::move(marker)), held(std::move(held)),
        mine(mine ? std::move(mine) : this->held) {
    KJ_REQUIRE(!this->node.empty() && this->expected.format && !this->expected.clusterId.empty() &&
        this->marker && this->held);
  }
  KJ_DISALLOW_COPY_AND_MOVE(ControlPeers);

  uint64_t epoch() const { return local ? local->nodeEpoch : 0; }

  bool ended(uint64_t epoch) {
    return local && epoch == local->nodeEpoch && rotate(0);
  }

  bool rotate(uint64_t epoch) {
    if (epoch && epoch <= latest) return false;
    if (epoch) latest = epoch;
    local.reset();
    installed = false;
    peers.clear();
    listeners.clear();
    stops.clear();
    if (epoch) local = std::make_shared<const Member>(Member{node, epoch});
    return true;
  }

  // Check at startup and on each new epoch. A check which was still in
  // flight when another registration won cannot bless the replacement.
  kj::Promise<std::optional<SessionStart>> prepare(uint64_t epoch) {
    if (!local || local->nodeEpoch != epoch) co_return std::nullopt;
    SessionStart start{expected, *local, local};
    co_await marker();
    if (!start.current()) co_return std::nullopt;
    co_return start;
  }

  bool owns(const SessionStart& start) const {
    return start.current() && local && !start.epoch.owner_before(local) && !local.owner_before(start.epoch) &&
        start.local == *local && start.expected == expected;
  }

  void written(const SessionStart& start) {
    if (owns(start)) installed = true;
  }

  bool ready(const Member& member) const {
    return installed && local && *local == member && held(member.nodeEpoch);
  }

  // Enough to go on with what the registration has, also while its lease is in doubt.
  bool keeps(const Member& member) const {
    return installed && local && *local == member && mine(member.nodeEpoch);
  }

  // Each acquisition checks the marker again, including a retry of the
  // same proposal. Lease loss during the read defeats that attempt.
  kj::Promise<void> check(Member member) const {
    KJ_REQUIRE(ready(member), "inactive data registration");
    std::weak_ptr<const Member> original = local;
    co_await marker();
    KJ_REQUIRE(!original.expired() && ready(member), "expired data registration");
  }

  std::weak_ptr<const Member> ticket(const Member& member) const {
    KJ_REQUIRE(ready(member), "inactive data registration");
    return local;
  }

  const state::Bucket& bucket() const { return expected; }

  Watch watch(const Member& owner, PeerEvents::Observe receive) {
    KJ_REQUIRE(ready(owner) && receive);
    auto watch = std::make_shared<const PeerEvents::Observe>(std::move(receive));
    std::erase_if(listeners, [](const auto& item) { return item.expired(); });
    listeners.emplace_back(watch);
    return watch;
  }

  StopWatch watchStops(const Member& owner, Stop receive) {
    KJ_REQUIRE(ready(owner) && receive);
    auto watch = std::make_shared<const Stop>(std::move(receive));
    std::erase_if(stops, [](const auto& item) { return item.expired(); });
    stops.emplace_back(watch);
    return watch;
  }

  // Each subscribed shard decides whether this peer is one of its
  // partners. A synchronous decision can release other subscriptions.
  void stopping(const SessionStart& start, Member sender, std::optional<uint64_t> deadline) {
    KJ_REQUIRE(owns(start) && ready(start.local) && sender.nodeEpoch && sender.nodeId != node &&
        !sender.nodeId.empty() && (!deadline || *deadline), "unrelated stopping notice");
    auto snapshot = stops;
    for (auto& listener: snapshot) {
      if (!owns(start) || !ready(start.local)) break;
      if (auto watch = listener.lock()) (*watch)(sender, deadline);
    }
  }

  std::vector<PeerEvent> active(const Member& owner) const {
    KJ_REQUIRE(ready(owner));
    std::vector<PeerEvent> result;
    for (auto& [_, slot]: peers) {
      if (slot.event.connected && slot.registration.current()) result.push_back(slot.event);
    }
    return result;
  }

  // Share the observations across serving shards. A vacancy needs a
  // connection to candidates before a proposal can select any of them.
  // Neither a connection nor this table supplies a vote or a term.
  std::set<std::string> missing(const Member& owner, const MemberTable& view,
      const std::set<std::string>& partners, size_t fewest) const {
    KJ_REQUIRE(ready(owner));
    std::set<std::string> available;
    for (auto& [id, member]: view.members) {
      if (id == member.id && id != owner.nodeId && member.durableProcesses && member.state == "active" &&
          member.interNodeGeneration == INTER_NODE_GENERATION) available.insert(id);
    }
    if (fewest >= quorum(available.size() + 1).partners)
      std::erase_if(available, [&](const auto& id) { return !partners.contains(id); });
    for (auto& event: active(owner)) available.erase(event.remote.nodeId);
    return available;
  }

  // On a table change revoke the old socket on CONTROL too. In
  // particular do not let a queued 'up' overtake a membership removal.
  void membersChanged() {
    std::vector<PeerEvent> lost;
    std::erase_if(peers, [&](const auto& entry) {
      auto& slot = entry.second;
      if (slot.registration.current()) return false;
      if (slot.event.connected) {
        lost.push_back(slot.event);
        lost.back().connected = false;
      }
      return true;
    });
    for (auto& event: lost) deliver(event);
  }

  void receive(SessionEvent update) {
    auto event = update.event;
    if (!installed || !local || event.local != *local || event.remote.nodeId == node ||
        !event.generation || !update.registration.current()) return;
    auto prior = peers.find(event.remote.nodeId);
    if (prior != peers.end()) {
      auto& old = prior->second.event;
      if (event.generation < old.generation ||
          (event.generation == old.generation && (!old.connected || event.connected))) return;
    }
    peers.insert_or_assign(event.remote.nodeId, std::move(update));
    deliver(event);
  }

private:
  const std::string node;
  const state::Bucket expected;
  Check marker;
  std::function<bool(uint64_t)> held, mine;
  std::shared_ptr<const Member> local;
  uint64_t latest = 0;
  bool installed = false;
  std::map<std::string, SessionEvent> peers;
  std::vector<std::weak_ptr<const PeerEvents::Observe>> listeners;
  std::vector<std::weak_ptr<const Stop>> stops;

  void deliver(const PeerEvent& event) {
    // A synchronous fence may release this shard or another subscription.
    auto snapshot = listeners;
    for (auto& listener: snapshot) {
      if (auto watch = listener.lock()) (*watch)(event);
    }
  }
};

}  // namespace coworkerd::data
