#pragma once

#include "append-transfer.h"
#include "owner-transfer.h"
#include "../membership.h"
#include "../peer-session-pool.h"

namespace coworkerd { struct DurableLogChannelTest; }

namespace coworkerd::data {

// The log loop owns this binding for one registration. Outbound data calls
// use the same signed CONNECT, socket budget and liveness watch as the
// durable-log router. Do not derive the remote registration from an RPC.
class NodeSessions {
public:
  struct Hooks {
    std::function<const MemberTable&()> table;
    std::function<kj::Promise<kj::Rc<PeerSession>>(std::string, std::string, std::string)> dial;
    std::function<bool(const std::string&, const PeerSession&)> retained;
    std::function<PeerEvents&(const std::string&)> events;
    std::function<PeerRegistrations::Pair(const std::string&)> registrations;
    std::function<bool()> currentEpoch;
  };

  NodeSessions(state::Bucket expected, Member local, std::string instance, Hooks hooks,
      PeerEvents::Observe observe, uint32_t generation = INTER_NODE_GENERATION)
      : binding(std::make_shared<Binding>(Binding{std::move(expected), std::move(local),
            std::move(instance), std::move(hooks), generation,
            std::make_shared<PeerEvents::Observe>(std::move(observe))})) {
    const auto& installed = binding->hooks;
    KJ_REQUIRE(bool(installed.table) && installed.dial && installed.retained && installed.events &&
        installed.registrations && installed.currentEpoch, "incomplete data session binding");
  }
  KJ_DISALLOW_COPY_AND_MOVE(NodeSessions);

  uint32_t generation() const { return binding->generation; }
  const std::string& instance() const { return binding->instance; }

  kj::Promise<DataSession> connect(PeerIdentity target) const {
    return open(binding, std::move(target));
  }

  kj::Promise<TransferReply> transfer(std::shared_ptr<const OwnerTransfer>, TransferGate,
      std::function<bool()> held) const;

  kj::Promise<FinishReply> finish(std::shared_ptr<const FinishTransfer>, TransferGate,
      std::function<bool()> held) const;

  // LeavingIO supplies a borrowed wire reader. Copy its value before
  // crossing the first wait and address only the owner's original epoch.
  kj::Promise<void> notify(Member owner, PeerIdentity target, rpc::Stopping::Reader notice) const {
    KJ_REQUIRE(owner.nodeId == target.registration.memberId && owner.nodeEpoch == target.epoch);
    std::optional<uint64_t> deadline;
    if (!notice.isLeaving()) {
      KJ_REQUIRE(notice.isRestarting() && notice.getRestarting());
      deadline = notice.getRestarting();
    }
    auto sender = binding->local;
    auto instance = binding->instance;
    auto cluster = binding->expected.clusterId;
    auto peer = co_await connect(std::move(target));
    KJ_REQUIRE(peer.current(), "expired stop destination");
    auto call = peer.client.partnerStoppingRequest();
    auto from = call.initPartner();
    from.setNodeId(sender.nodeId.c_str());
    from.setNodeEpoch(sender.nodeEpoch);
    from.setInstance(instance.c_str());
    from.setDestinationEpoch(owner.nodeEpoch);
    from.setClusterId(cluster.c_str());
    if (deadline) call.initNotice().setRestarting(*deadline);
    else call.initNotice().setLeaving();
    co_await call.send().ignoreResult();
    KJ_REQUIRE(peer.current(), "stale stop response");
  }

private:
  friend struct ::coworkerd::DurableLogChannelTest;
  struct Binding {
    state::Bucket expected;
    Member local;
    std::string instance;
    Hooks hooks;
    uint32_t generation;
    std::shared_ptr<PeerEvents::Observe> observer;

    const coworkerd::Member* lookup(const Member& member) const {
      auto& table = hooks.table().members;
      auto it = table.find(member.nodeId);
      if (it == table.end()) return nullptr;
      auto& entry = it->second;
      if (!member.nodeEpoch || entry.id != member.nodeId || entry.epoch != std::to_string(member.nodeEpoch) ||
          !entry.durableProcesses || entry.instance.empty() || entry.address.empty() ||
          entry.interNodeGeneration != generation) return nullptr;
      return &entry;
    }

    const coworkerd::Member* destination(const Member& remote) const {
      if (!hooks.currentEpoch()) return nullptr;
      auto self = lookup(local);
      if (!self || self->instance != instance || remote.nodeId == local.nodeId) return nullptr;
      return lookup(remote);
    }
  };
  std::shared_ptr<Binding> binding;

  static kj::Promise<DataSession> open(std::weak_ptr<Binding> origin, PeerIdentity target,
      std::weak_ptr<const PeerEvent>* connection = nullptr) {
    auto b = origin.lock();
    Member remote{target.registration.memberId, target.epoch};
    KJ_REQUIRE(bool(b) && target.matches(b->expected, remote.nodeId), "invalid peer registration");
    auto member = b->destination(remote);
    KJ_REQUIRE(member, "no compatible durable member");
    AppendGenerations generations{b->generation, member->interNodeGeneration};
    KJ_REQUIRE(generations.compatible(), "incompatible data protocol");
    auto pair = b->hooks.registrations(remote.nodeId);
    KJ_REQUIRE(pair.current(), "peer registration withdrawn");
    auto address = member->address;
    auto instance = member->instance;
    auto identity = address + "#" + member->epoch + "#" + instance;
    auto dial = b->hooks.dial(remote.nodeId, address, identity);
    b.reset();
    auto session = std::make_shared<kj::Rc<PeerSession>>(co_await dial);
    auto current = [origin, session, remote, address, instance, identity, pair] {
      auto active = origin.lock();
      if (!active || !pair.current() || (*session)->isDisconnected() || (*session)->identity() != identity) return false;
      auto now = active->destination(remote);
      return now && now->address == address && now->instance == instance &&
          active->hooks.retained(remote.nodeId, **session);
    };
    KJ_REQUIRE(current(), "superseded peer connection");
    b = origin.lock();
    auto token = b->hooks.events(remote.nodeId).connected(b->observer,
        {b->local, remote, (*session)->getGeneration(), true});
    if (connection) *connection = token;
    co_return DataSession{std::move(target), (*session)->client().castAs<rpc::DataPeer>(),
        generations, [token, current = std::move(current)] { return !token.expired() && current(); }};
  }
};

}  // namespace coworkerd::data
