#pragma once

#include "leaving.h"
#include "partner-coverage.h"
#include "control-peers.h"
#include "../membership.h"

#include <capnp/message.h>

#include <algorithm>

namespace coworkerd::data {

// CONTROL keeps one view across the successive OPENs of an owned shard.
// The clock and the reconsideration callback belong to this loop. Feed
// complete bucket views in order. A failed LIST is not a membership event.
class PartnerLinks {
public:
  using Refresh = PartnerRefresh<PartnerView>;
  PartnerLinks(TermRecord open, const MemberTable& membership,
      std::function<uint64_t()> now, std::function<void()> reconsider, PartnerPolicy policy = {})
      : open(std::move(open)), now(std::move(now)), reconsider(std::move(reconsider)),
        tracker(this->now()), view{{}, {}, false,
            1000ull * membership.grantedTtlSeconds + membership.livenessGraceMs, policy} {
    KJ_REQUIRE(membership.grantedTtlSeconds && this->open.number && bool(this->reconsider));
  }
  KJ_DISALLOW_COPY_AND_MOVE(PartnerLinks);

  bool matches(const TermRecord& term) const { return term == open; }

  bool requiredStop() const { return blocked; }

  // Growth fences synchronously at the stability deadline, before
  // change() can wait for writers. Give existing events the same
  // head start as a planned drain. Never advance or defer the fence.
  static constexpr uint64_t QUIESCE_MS = 250;
  bool growthImminent() const {
    if (!growthDelay) return false;
    auto time = now();
    auto elapsed = time > sampledAt ? time - sampledAt : 0;
    return *growthDelay <= elapsed || *growthDelay - elapsed <= QUIESCE_MS;
  }

  // Reachability qualifies at the boundary. Unannounced silence must
  // exceed it. Account for time spent awaiting a change or a failed read.
  std::optional<uint64_t> nextCheckMs() const { return remaining(now()); }

  Refresh bind(uint32_t shardCount, std::function<void(const Refresh::Visit&)> streams) {
    return {open, shardCount, [this, number = open.number]() -> PartnerView& {
      KJ_REQUIRE(open.number == number && !view.members.empty(), "expired partner view");
      // A proposal can sample the crossing before the timer runs.
      // Report it in this turn. The nested coverage read sees the
      // already advanced sample and cannot consume this crossing twice.
      auto time = now();
      bool due = remaining(time) == 0;
      sample(time);
      if (due && coverage) coverage(view.members);
      return view;
    }, std::move(streams)};
  }

  // Subscribe once on adoption. The socket history can predate the
  // shard, so replay current connections on every complete member view.
  void follow(ControlPeers& control, std::vector<Member> members) {
    if (!watch) watch = control.watch(open.owner, [this](PeerEvent event) { connection(event); });
    if (!stopWatch) stopWatch = control.watchStops(open.owner,
        [this](Member peer, std::optional<uint64_t> deadline) { stopping(std::move(peer), deadline); });
    membership(std::move(members), control.active(open.owner));
  }

  // Replay the node's current connections when adopting a shard or
  // adding a member. Duplicates preserve the original connection timer.
  void membership(std::vector<Member> members, std::span<const PeerEvent> active = {}) {
    KJ_REQUIRE(includesOwner(members, open.owner), "incomplete partner membership");
    for (auto& member: members) {
      auto prior = peers.find(member.nodeId);
      KJ_REQUIRE(prior == peers.end() || member.nodeEpoch >= prior->second.epoch,
          "obsolete member epoch");
    }
    auto time = now();
    for (auto& member: members) {
      if (member == open.owner) continue;
      auto& peer = peers[member.nodeId];
      if (member.nodeEpoch != peer.epoch) {
        peer.vacated |= peer.epoch != 0 || missing.contains(member.nodeId);
        peer.epoch = member.nodeEpoch;
        peer.up = peer.first = peer.stopped = false;
        tracker.onReachability(member.nodeId, false, time, peer.epoch);
      }
    }
    view.members = std::move(members);
    prune(time);
    for (auto& event: active) observe(event, false);
    changed();
  }

  // first is true only for a proved first arrival on this shard. Unknown
  // history, including a restart without this observation, waits a window.
  void connection(const PeerEvent& event, bool first = false) {
    if (observe(event, first)) changed();
  }

  // From DataConnection::stopping on an authenticated connection. Classify
  // before any upload or policy check. A duplicate cannot become decisive.
  void stopping(Member sender, std::optional<uint64_t> deadline) {
    if (!included(sender)) return;
    auto& peer = peers.at(sender.nodeId);
    if (peer.stopped) return;
    capnp::MallocMessageBuilder message;
    auto notice = message.initRoot<rpc::Stopping>();
    if (deadline) {
      KJ_REQUIRE(*deadline);
      notice.setRestarting(*deadline);
    } else {
      notice.setLeaving();
    }
    tracker.onStoppingNotice(sender.nodeId, notice, now(), sender.nodeEpoch);
    peer.first = false;
    peer.stopped = true;
    changed();
  }

  void adopted(TermRecord next) {
    KJ_REQUIRE(next.shard == open.shard && next.owner == open.owner && next.instance == open.instance &&
        next.number > open.number, "unrelated partner adoption");
    open = std::move(next);
    for (auto& [_, peer]: peers) peer.vacated = false;
    prune(now());
    changed();
  }

  // Install before scheduling asynchronous work for the next OPEN.
  // Adoption can inherit a newer membership than the one it proposed.
  using Coverage = std::function<void(std::span<const Member>)>;
  void monitor(Coverage observer) {
    coverage = std::move(observer);
    if (!view.members.empty()) coverage(view.members);
  }

  // Called also when the monotonic timer fires or the pending set changes.
  void changed() {
    sample(now());
    if (coverage && !view.members.empty()) coverage(view.members);
    reconsider();
  }

private:
  struct Peer {
    uint64_t epoch = 0, session = 0;
    bool up = false, first = false, stopped = false, vacated = false;
  };
  TermRecord open;
  ControlPeers::Watch watch;
  ControlPeers::StopWatch stopWatch;
  std::function<uint64_t()> now;
  std::function<void()> reconsider;
  Coverage coverage;
  bool blocked = false;
  uint64_t sampledAt = 0;
  std::optional<uint64_t> growthDelay;
  PartnerTracker tracker;
  PartnerView view;
  std::map<std::string, Peer> peers;
  std::map<std::string, uint64_t> missing;

  bool included(const Member& peer) const {
    return peer.nodeId != open.owner.nodeId && std::ranges::find(view.members, peer) != view.members.end();
  }

  bool observe(const PeerEvent& event, bool first) {
    if (event.local != open.owner || !event.generation || !included(event.remote)) return false;
    const auto& id = event.remote.nodeId;
    auto& peer = peers.at(id);
    if (event.generation < peer.session ||
        (event.generation == peer.session && (!peer.up || event.connected))) return false;
    auto time = now();
    // A replacement can reach CONTROL before the old disconnect.
    if (event.connected && peer.up) tracker.onReachability(id, false, time, peer.epoch);
    peer.first = first && event.connected && !peer.vacated && !peer.session && !peer.stopped;
    peer.session = event.generation;
    peer.up = event.connected;
    tracker.onReachability(id, event.connected, time, peer.epoch);
    return true;
  }

  void prune(uint64_t time) {
    std::set<std::string_view> current, recorded;
    for (auto& member: view.members) current.insert(member.nodeId);
    for (auto& id: open.partners) recorded.insert(id);
    std::erase_if(peers, [&](auto& item) {
      return !recorded.contains(item.first) && !current.contains(item.first);
    });
    for (auto& [id, peer]: peers) {
      if (current.contains(id)) continue;
      peer.vacated = true;
      peer.up = peer.first = false;
      tracker.onReachability(id, false, time, peer.epoch);
    }
    // Both adoption and a complete membership update pass here before
    // another stop can arrive. Classify against the actual OPEN slots
    // and epochs, including a dropped partner whose socket is still up.
    tracker.onMembership(open, view.members);
    tracker.pruneDepartedPeers(view.members, open.partners);
    // The predecessor records ids, not epochs. A partner already absent at
    // adoption has no trustworthy epoch to feed to the tracker yet.
    std::erase_if(missing, [&](auto& entry) {
      return !recorded.contains(entry.first) || peers.contains(entry.first);
    });
    for (auto& id: open.partners) {
      if (!peers.contains(id)) missing.try_emplace(id, time);
    }
  }

  std::optional<uint64_t> remaining(uint64_t time) const {
    auto elapsed = time > sampledAt ? time - sampledAt : 0;
    std::optional<uint64_t> delay;
    for (const auto& link: view.links) {
      if (link.announcedStop) continue;
      auto threshold = view.membershipLossMs + (link.reachable ? 0 : 1);
      if (link.unchangedMs >= threshold) continue;
      auto left = threshold - link.unchangedMs;
      left -= std::min(left, elapsed);
      if (!delay || left < *delay) delay = left;
    }
    return delay;
  }

  void sample(uint64_t time) {
    sampledAt = time;
    auto links = tracker.snapshot(time);
    for (auto& link: links) {
      auto& peer = peers.at(link.nodeId);
      link.newToShard = peer.first;
      link.vacated = peer.vacated;
    }
    for (auto& [id, since]: missing)
      links.push_back({id, false, false, time > since ? time - since : 0, false, true});
    view.links = std::move(links);
    view.rememberStops(open);
    // Only an OPEN below its target can grow. An incumbent stabilizing or a
    // silent link timing out does not trigger the growth fence.
    growthDelay.reset();
    if (!view.members.empty() && open.partners.size() < quorum(view.members.size()).partners) {
      for (auto& link: view.links) {
        if (!link.reachable || link.announcedStop || link.unchangedMs >= view.membershipLossMs ||
            std::ranges::find(open.partners, link.nodeId) != open.partners.end()) continue;
        auto delay = view.membershipLossMs - link.unchangedMs;
        if (!growthDelay || delay < *growthDelay) growthDelay = delay;
      }
    }
    // Foreground dispatch reads this between the synchronous notice
    // and the scheduled change. Avoid walking every link per request.
    blocked = std::ranges::any_of(view.links, [&](const auto& link) {
      return link.notice == Connection::Notice::REQUIRED &&
          std::ranges::find(open.partners, link.nodeId) != open.partners.end();
    });
  }
};

}  // namespace coworkerd::data
