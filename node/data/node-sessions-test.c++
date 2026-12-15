#include "node-sessions.h"

#include <capnp/message.h>

namespace coworkerd::data {
namespace {

const state::Bucket bucket{9, std::string(32, 'c')};
const Member local{"owner", 23}, other{"peer", 41};
const PeerIdentity remote{{other.nodeId, bucket.clusterId, {}}, other.nodeEpoch};

template <typename T>
void reject(kj::Promise<T> promise, kj::WaitScope& wait) {
  try {
    promise.wait(wait);
  } catch (const kj::Exception&) {
    return;
  }
  KJ_FAIL_REQUIRE("accepted a stale or unrelated data connection");
}

struct Notices {
  std::vector<uint64_t> received;
  std::function<void()> beforeReply;
};

struct Service final: rpc::DataPeer::Server {
  explicit Service(Notices& notices): notices(notices) {}
  Notices& notices;
  kj::Promise<void> partnerStopping(PartnerStoppingContext context) override {
    auto sender = context.getParams().getPartner();
    KJ_REQUIRE(sender.getNodeId() == "owner" && sender.getNodeEpoch() == local.nodeEpoch &&
        sender.getDestinationEpoch() == other.nodeEpoch && sender.getInstance() == "left" &&
        sender.getClusterId() == bucket.clusterId.c_str());
    auto stop = context.getParams().getNotice();
    notices.received.push_back(stop.isLeaving() ? 0 : stop.getRestarting());
    if (notices.beforeReply) notices.beforeReply();
    return kj::READY_NOW;
  }
};

struct Fixture {
  MemberTable table;
  Notices notices;
  kj::TwoWayPipe pipe = kj::newTwoWayPipe();
  CoarseTwoPartyServer server{kj::heap<Service>(notices)};
  kj::Promise<void> serving = server.accept(*pipe.ends[0]).eagerlyEvaluate(nullptr);
  kj::Maybe<kj::Rc<PeerSession>> session;
  std::function<void()> dialing, onLoss;
  bool retained = true, wrongIdentity = false, currentEpoch = true;
  unsigned calls = 0;
  PeerEvents events;
  PeerRegistrations registrations;
  PeerRegistrations::View delivered;
  PeerRegistrations::Pair pair() const { return delivered.pair(local.nodeId, other.nodeId); }
  std::vector<PeerEvent> changes;
  std::unique_ptr<NodeSessions> peers;
  coworkerd::Member& target() { return table.members.at(other.nodeId); }
  coworkerd::Member& self() { return table.members.at(local.nodeId); }

  explicit Fixture(uint32_t generation = 2) {
    table.members[local.nodeId] = {"owner", "a", "23", 1, "active", 0, 0, 1, "left", 0, generation};
    table.members[other.nodeId] = {"peer", "b", "41", 2, "active", 0, 0, 1, "right", 0, generation};
    delivered = registrations.update(table);
    peers = std::make_unique<NodeSessions>(bucket, local, "left", NodeSessions::Hooks{
      [this]() -> const MemberTable& { return table; },
      [this](std::string id, std::string address, std::string identity) -> kj::Promise<kj::Rc<PeerSession>> {
        ++calls;
        KJ_REQUIRE(id == "peer" && address == "b" && identity == "b#41#right");
        KJ_IF_SOME(found, session) return found.addRef();
        auto rpcSystem = kj::heap<CoarseTwoPartyClient>(*pipe.ends[1]);
        auto peer = rpcSystem->bootstrap().castAs<v1::rpc::PeerServer>();
        if (dialing) dialing();
        if (wrongIdentity) identity += "changed";
        session = kj::rc<PeerSession>(1, 2, 1.0, std::move(identity), nullptr,
            kj::Own<kj::NetworkAddress>(), kj::Own<kj::HttpClient>(),
            kj::mv(pipe.ends[1]), kj::mv(rpcSystem), kj::mv(peer));
        return KJ_ASSERT_NONNULL(session).addRef();
      },
      [this](const std::string& id, const PeerSession& peer) {
        return retained && id == "peer" && &*KJ_ASSERT_NONNULL(session) == &peer;
      },
      [this](const std::string& id) -> PeerEvents& {
        KJ_REQUIRE(id == other.nodeId);
        return events;
      },
      [this](const auto& id) {
        KJ_REQUIRE(id == other.nodeId);
        return pair();
      }, [this] { return currentEpoch; }}, [this](PeerEvent event) {
        if (!event.connected && onLoss) onLoss();
        changes.push_back(std::move(event));
      }, generation);
  }
};

void registration(kj::WaitScope& wait) {
  Fixture f;
  auto wrong = remote;
  wrong.registration.clusterId[1] = 'b';
  reject(f.peers->connect(wrong), wait);
  wrong = remote;
  wrong.registration.role = state::MemberFeatures::TOOL;
  reject(f.peers->connect(wrong), wait);
  wrong = remote;
  ++wrong.epoch;
  reject(f.peers->connect(wrong), wait);
  reject(f.peers->connect({{local.nodeId, bucket.clusterId, {}}, local.nodeEpoch}), wait);
  f.target().interNodeGeneration = 3;
  reject(f.peers->connect(remote), wait);
  f.target().interNodeGeneration = 2;
  f.target().durableProcesses = 0;
  reject(f.peers->connect(remote), wait);
  f.target().durableProcesses = 1;
  f.self().epoch = "24";
  reject(f.peers->connect(remote), wait);
  KJ_REQUIRE(f.calls == 0);
  Fixture old(1);
  reject(old.peers->connect(remote), wait);
  KJ_REQUIRE(old.calls == 0);
}

void sessionLifetime(kj::WaitScope& wait) {
  for (auto action: {"address", "instance", "generation", "epoch", "owner", "rotated", "removed", "replaced",
                     "disconnected", "closed"}) {
    Fixture f;
    auto expire = [&] {
      auto kind = std::string_view(action);
      if (kind == "address") f.target().address = "changed";
      if (kind == "instance") f.target().instance = "new";
      if (kind == "generation") ++f.target().interNodeGeneration;
      if (kind == "epoch") f.target().epoch = "42";
      if (kind == "owner") f.self().instance = "new";
      if (kind == "rotated") f.currentEpoch = false;
      if (kind == "removed") f.table.members.erase(other.nodeId);
      if (kind == "replaced") f.retained = false;
      if (kind == "disconnected") KJ_ASSERT_NONNULL(f.session)->markDisconnected();
      if (kind == "closed") f.peers.reset();
    };
    auto session = f.peers->connect(remote).wait(wait);
    KJ_REQUIRE(session.current());
    expire();
    KJ_REQUIRE(!session.current(), action);
  }
  Fixture wrong;
  wrong.wrongIdentity = true;
  reject(wrong.peers->connect(remote), wait);
  Fixture stale;
  stale.dialing = [&] { stale.target().instance = "other"; };
  reject(stale.peers->connect(remote), wait);
  KJ_REQUIRE(stale.calls == 1 && stale.changes.empty());
  Fixture f;
  auto first = f.peers->connect(remote).wait(wait);
  auto second = f.peers->connect(remote).wait(wait);
  KJ_REQUIRE(first.current() && second.current() &&
      f.changes == std::vector<PeerEvent>({{local, other, 1, true}}));
  auto update = f.table;
  ++update.members.at(other.nodeId).heartbeatUnixMs;
  f.delivered = f.registrations.update(update);
  KJ_REQUIRE(f.pair().current() && first.current() && second.current());
  update.members.erase(other.nodeId);
  f.onLoss = [&] { KJ_REQUIRE(!first.current() && !second.current()); };
  f.registrations.update(update);
  auto restored = f.registrations.update(f.table);
  KJ_REQUIRE(!f.pair().current());
  reject(f.peers->connect(remote), wait);
  KJ_REQUIRE(f.calls == 2);
  f.delivered = std::move(restored);
  KJ_REQUIRE(f.pair().current());
  // No member is missing now. The original calls still have to fail.
  KJ_REQUIRE(!first.current() && !second.current());
  f.events.lost();
  KJ_REQUIRE(f.changes == std::vector<PeerEvent>({{local, other, 1, true}, {local, other, 1, false}}));
  for (auto change: {"epoch", "identity", "instance", "address", "generation", "count", "local"}) {
    Fixture active;
    auto session = active.peers->connect(remote).wait(wait);
    auto next = active.table;
    auto& member = next.members.at(other.nodeId);
    auto kind = std::string_view(change);
    if (kind == "epoch") member.epoch = "42";
    if (kind == "identity") member.id = "another";
    if (kind == "instance") member.instance = "other";
    if (kind == "address") member.address = "changed";
    if (kind == "generation") ++member.interNodeGeneration;
    if (kind == "count") member.durableProcesses = 0;
    if (kind == "local") next.members.erase(local.nodeId);
    active.registrations.update(next);
    active.delivered = active.registrations.update(active.table);
    KJ_REQUIRE(active.pair().current() && !session.current(), change);
  }
  Fixture loss;
  auto original = loss.peers->connect(remote).wait(wait);
  loss.onLoss = [&] { KJ_REQUIRE(!original.current()); };
  loss.events.lost();
  KJ_REQUIRE(!original.current() && loss.pair().current());

  Fixture pending;
  pending.dialing = [&] {
    auto removed = pending.table;
    removed.members.erase(other.nodeId);
    pending.registrations.update(removed);
    pending.delivered = pending.registrations.update(pending.table);
  };
  reject(pending.peers->connect(remote), wait);
  KJ_REQUIRE(pending.changes.empty() && pending.pair().current());
  Fixture closed;
  auto connection = closed.peers->connect(remote).wait(wait);
  closed.peers.reset();
  closed.events.lost();
  KJ_REQUIRE(!connection.current() && closed.changes.size() == 1);
}

void notify(kj::WaitScope& wait) {
  Fixture f;
  capnp::MallocMessageBuilder message;
  auto notice = message.initRoot<rpc::Stopping>();
  notice.setRestarting(0);
  reject(f.peers->notify(other, remote, notice), wait);
  notice.setRestarting(71);
  reject(f.peers->notify({"another", 41}, remote, notice), wait);
  reject(f.peers->notify({"peer", 40}, remote, notice), wait);
  KJ_REQUIRE(f.calls == 0);
  auto sent = f.peers->notify(other, remote, notice);
  notice.setLeaving();
  sent.wait(wait);
  f.peers->notify(other, remote, notice).wait(wait);
  f.notices.beforeReply = [&] { f.retained = false; };
  reject(f.peers->notify(other, remote, notice), wait);
  KJ_REQUIRE(f.notices.received == std::vector<uint64_t>({71, 0, 0}));
}

}  // namespace
}  // namespace coworkerd::data

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  coworkerd::data::registration(wait);
  coworkerd::data::sessionLifetime(wait);
  coworkerd::data::notify(wait);
}
