#include "node-sessions.h"
#include "../durable-log-peers.h"

namespace coworkerd {

std::unique_ptr<data::NodeSessions> DurableLogPeers::dataSessions(data::SessionStart start,
    std::function<void(data::SessionEvent)> observe) {
  KJ_REQUIRE(start.current() && start.local.nodeId == config.nodeId && start.local.nodeEpoch);
  auto report = [this, observe = std::move(observe)](data::PeerEvent event) {
    auto pair = registrations->pair(config.nodeId, event.remote.nodeId);
    observe({std::move(event), std::move(pair)});
  };
  return std::make_unique<data::NodeSessions>(std::move(start.expected), std::move(start.local),
      config.instance, data::NodeSessions::Hooks{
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
    [this](const std::string& id) { return registrations->pair(config.nodeId, id); },
    [epoch = std::move(start.epoch)] { return !epoch.expired(); }
  }, std::move(report));
}

}  // namespace coworkerd
