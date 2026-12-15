#pragma once

#include "terms.h"
#include "../membership.h"

#include <memory>

namespace coworkerd::data {

// Copy this event from the log loop to the owner's decision loop. A
// connection generation belongs to one remote id in one local process.
struct PeerEvent {
  Member local, remote;
  uint64_t generation;
  bool connected;
  bool operator==(const PeerEvent&) const = default;
};

// One slot in the existing durable-log connection pool. Reusing a socket
// for another append is not a reconnect. A retired registration never
// calls into a replacement observer.
class PeerEvents {
public:
  using Observe = std::function<void(PeerEvent)>;

  std::weak_ptr<const PeerEvent> connected(const std::shared_ptr<Observe>& listener, PeerEvent event) {
    if (observer.lock() == listener && active && *active == event) return active;
    lost();
    active = std::make_shared<PeerEvent>(event);
    std::weak_ptr<const PeerEvent> token = active;
    observer = listener;
    (*listener)(std::move(event));
    return token;
  }

  void lost() {
    if (!active) return;
    auto last = std::move(*active);
    active.reset();  // Revoke queued replies before reporting the loss.
    last.connected = false;
    if (auto listener = observer.lock()) (*listener)(std::move(last));
  }

  // Called on the log loop before it installs the next member table.
  // A temporarily absent registration cannot revive a pending reply
  // just by reappearing with the same id and epoch.
  bool changed(const MemberTable& prior, const MemberTable& next) {
    if (!active) return false;
    auto same = [&](const Member& member) {
      auto a = prior.members.find(member.nodeId), b = next.members.find(member.nodeId);
      if (a == prior.members.end() || b == next.members.end()) return false;
      auto& old = a->second;
      auto& now = b->second;
      return now.id == member.nodeId && now.epoch == std::to_string(member.nodeEpoch) &&
          now.instance == old.instance && now.address == old.address && now.durableProcesses &&
          now.interNodeGeneration == old.interNodeGeneration;
    };
    if (same(active->local) && same(active->remote)) return false;
    lost();
    return true;
  }

private:
  std::weak_ptr<Observe> observer;
  std::shared_ptr<PeerEvent> active;
};

}  // namespace coworkerd::data
