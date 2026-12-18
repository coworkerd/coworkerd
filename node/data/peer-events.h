#pragma once

#include "terms.h"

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

private:
  std::weak_ptr<Observe> observer;
  std::shared_ptr<PeerEvent> active;
};

}  // namespace coworkerd::data
