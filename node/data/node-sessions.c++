#include "node-sessions.h"
#include "../durable-log-peers.h"

namespace coworkerd {

data::NodeSessions DurableLogPeers::dataSessions(state::Bucket expected, uint64_t epoch,
    data::PeerEvents::Observe observe) {
  return data::NodeSessions(std::move(expected), {config.nodeId, epoch}, config.instance, {
    [this]() -> const MemberTable& { return log.members(); },
    [this](std::string id, std::string address, std::string identity) {
      states[id].dataDial = true;
      return session(id, address, identity);
    },
    [this](const std::string& id, const PeerSession& peer) {
      auto found = states.find(id);
      if (found == states.end() || found->second.stale ||
          found->second.generation != peer.getGeneration() ||
          peer.getSigningGeneration() != control.currentSigningGeneration()) return false;
      KJ_IF_SOME(active, found->second.connection) return &*active == &peer;
      return false;
    },
    [this](const std::string& id) -> data::PeerEvents& { return states.at(id).dataEvents; },
    [this](const std::string& id) { return registrations.pair(config.nodeId, id); }
  }, std::move(observe));
}

}  // namespace coworkerd
