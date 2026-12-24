#include "node-inbound.h"
#include "node-sessions.h"
#include "local-partner.h"
#include "support.h"
#include "../durable-log-port.h"

namespace coworkerd {

template <> inline constexpr bool crossesLoops<data::IncomingStop> = plainStruct<data::IncomingStop>;
template <> inline constexpr bool crossesLoops<data::IncomingWrite> = plainStruct<data::IncomingWrite>;
template <> inline constexpr bool crossesLoops<data::PartnerAuthority> = plainStruct<data::PartnerAuthority>;
template <> inline constexpr bool crossesLoops<data::IncomingPage> = plainStruct<data::IncomingPage>;
template <> inline constexpr bool crossesLoops<data::PeerIdentity> = plainStruct<data::PeerIdentity>;
template <> inline constexpr bool crossesLoops<data::PartnerPage> = plainStruct<data::PartnerPage>;

namespace data {
namespace {

// One signed CONNECT on LOG. The first sender supplies a lookup key,
// never the membership proof. Keep the original registrations even if
// CONTROL removes and reinstalls identical fields while the dial waits.
class Inbound final: public rpc::DataPeer::Server {
public:
  using Side = DurableLogPort::LogSide;
  Inbound(Side& side, std::shared_ptr<const PeerRegistrations::View> initial,
      std::weak_ptr<const uint8_t> socket, std::function<void()> ping)
      : side(side), start(side.dataStart), initial(std::move(initial)), socket(std::move(socket)),
        ping(std::move(ping)) {}

private:
  Side& side;
  SessionStart start;
  std::shared_ptr<const PeerRegistrations::View> initial;
  std::weak_ptr<const uint8_t> socket;
  std::function<void()> ping;
  PeerRegistrations::Pair pair;
  std::string selected;

  bool current() const {
    return start.current() && !socket.expired() && side.dataSessions &&
        side.requestedEpoch == start.local.nodeEpoch && side.log.holdsDataEpoch(start.local.nodeEpoch) &&
        (initial || pair.current());
  }

  class Receiver final: public FinishReceiver {
    Inbound& route;
  public:
    Receiver(Inbound& route, DataConnection source)
        : FinishReceiver(std::move(source)), route(route),
          appends(AppendReceiver::bindNode(route.side.partner().journal(), {
            binding.expected, binding.remote,
            [this](rpc::Sender::Reader owner) { return accepts(owner); },
            [this](const PartnerPosition&) { return current(); },
            [] { return uint64_t(monotonicTimeMs()); }, binding.generations,
            [this](PartnerPosition pos, std::optional<uint64_t> bytes) {
              return admit(this->route.side, {this->route.start, binding.remote, binding.instance,
                  this->route.pair, this->route.socket, std::move(pos), !bytes}, bytes.value_or(0));
            },
            [this](PartnerPosition pos, PartnerReply::Status result) {
              return checkReply(this->route.side, {this->route.start, binding.remote, binding.instance,
                  this->route.pair, this->route.socket, std::move(pos), false}, result);
            }
          })) {}
    const PeerIdentity& sender() const { return binding.remote; }
    bool matches(rpc::Sender::Reader claim) const { return accepts(claim); }
    AppendReceiver appends;

  private:
    static kj::Promise<bool> checkReply(Side& side, IncomingWrite input, PartnerReply::Status result) {
      // The existing cluster gate holds positive replies after the real
      // flush. Recheck the original session on CONTROL after any delay.
      if (result == PartnerReply::FLUSHED && side.log.peerAckGateClosedForTest())
        co_await side.log.waitForPeerAckGateForTest();
      co_return co_await side.end.ask<bool>(side.shared.toControl,
          [](DurableLogPort& port, IncomingWrite input) {
        return NodeFinishReceiver::admitted(port, input);
      }, std::move(input));
    }

    struct Pending {
      kj::Own<void> charge, scope;
    };
    // Only a position crosses the mailbox. The wire frames stay on LOG.
    // The socket can close while CONTROL is reading the namespace.
    static kj::Promise<kj::Own<void>> admit(Side& side, IncomingWrite write, uint64_t bytes) {
      auto charge = side.peers->holdDataCall(write.sender.registration.memberId, bytes);
      auto auth = co_await side.end.ask<PartnerAuthority>(side.shared.toControl,
          [](DurableLogPort& port, IncomingWrite input) {
        return NodeFinishReceiver::authorizeWrite(port, std::move(input));
      }, std::move(write));
      co_return kj::Own<void>(kj::heap<Pending>(kj::mv(charge), side.partner().hold(auth)));
    }

    kj::Promise<PartnerPage> readPage(FinishRequest request, std::string cursor, uint32_t limit) override {
      auto& side = route.side;
      KJ_REQUIRE(route.current(), "expired partner request");
      IncomingPage page{route.start, side.dataSessions->instance(), binding.remote, route.pair, route.socket,
          std::move(request), std::move(cursor), limit};
      return side.end.ask<PartnerPage>(side.shared.toControl, [](DurableLogPort& port, IncomingPage input) {
        return NodeFinishReceiver::relay(port, std::move(input));
      }, std::move(page));
    }
  };
  std::unique_ptr<Receiver> receiver;

  kj::Promise<void> keepAlive(KeepAliveContext) override {
    KJ_REQUIRE(current(), "expired partner connection");
    ping();
    return kj::READY_NOW;
  }

  kj::Promise<void> identify(std::string id) {
    KJ_REQUIRE(current() && !id.empty() && id != start.local.nodeId, "inactive data peer");
    if (initial) {
      pair = initial->pair(start.local.nodeId, id);
      initial.reset();
      selected = id;
    }
    KJ_REQUIRE(pair.current() && selected == id, "changed data peer");
    if (receiver) co_return;
    auto peer = co_await side.end.ask<PeerIdentity>(side.shared.toControl,
        [](DurableLogPort& port, std::string id) -> kj::Promise<PeerIdentity> {
      auto source = port.dataPeer(id);
      KJ_REQUIRE(source.has_value(), "unadmitted data peer");
      co_return std::move(*source);
    }, id);
    KJ_REQUIRE(current(), "expired data peer");
    // Two simultaneous first calls may both have looked up the sender.
    if (receiver) {
      KJ_REQUIRE(receiver->sender() == peer);
      co_return;
    }
    auto& members = side.log.members().members;
    auto& local = members.at(start.local.nodeId);
    auto& remote = members.at(id);
    auto generation = side.dataSessions->generation();
    KJ_REQUIRE(local.id == start.local.nodeId && local.epoch == std::to_string(start.local.nodeEpoch) &&
        local.instance == side.dataSessions->instance() && local.interNodeGeneration == generation &&
        remote.id == id && remote.epoch == std::to_string(peer.epoch), "unrelated peer epochs");
    // The mailbox rechecks membership, namespace and term on every
    // page, including continuations on a previously admitted session.
    DataConnection source{start.expected, start.local, std::move(peer), remote.instance,
        {generation, remote.interNodeGeneration}, 32, [this] { return current(); }, {}, {},
        [this](FinishRequest proof) -> kj::Promise<bool> {
          return current() && proof.sender.nodeId == selected && proof.partner == start.local.nodeId;
        }, {}, ping};
    receiver = std::make_unique<Receiver>(*this, std::move(source));
  }

  kj::Promise<void> partnerStopping(PartnerStoppingContext context) override {
    auto name = context.getParams().getPartner().getNodeId();
    co_await identify(std::string(name.begin(), name.size()));
    auto params = context.getParams();
    KJ_REQUIRE(receiver->matches(params.getPartner()), "unrelated stopping peer");
    auto notice = params.getNotice();
    IncomingStop stop{start, receiver->sender(), pair, socket, {}};
    if (!notice.isLeaving()) {
      KJ_REQUIRE(notice.isRestarting() && notice.getRestarting(), "invalid restart notice");
      stop.restartBy = notice.getRestarting();
    }
    context.releaseParams();
    auto charge = side.peers->holdDataCall(selected, 0);
    co_await side.end.ask<void>(side.shared.toControl, [](DurableLogPort& port, IncomingStop stop) {
      return NodeFinishReceiver::stopping(port, std::move(stop));
    }, std::move(stop));
    KJ_REQUIRE(current(), "obsolete stopping peer");
  }

  kj::Promise<void> openDataLog(OpenDataLogContext context) override {
    auto name = context.getParams().getOwner().getNodeId();
    co_await identify(std::string(name.begin(), name.size()));
    // AppendReceiver allocates a separate PartnerAttempt for every
    // open, including overlapping sends at the very same position.
    context.getResults().setSink(receiver->appends.open(context.getParams().getOwner()));
  }

  kj::Promise<void> finishTerm(FinishTermContext context) override {
    auto name = context.getParams().getSender().getNodeId();
    co_await identify(std::string(name.begin(), name.size()));
    auto charge = side.peers->holdDataCall(selected, context.getParams().getRequest().getCursor().size());
    co_await receiver->finishTerm(kj::mv(context));
  }
};

}  // namespace
}  // namespace data

v1::rpc::PeerServer::Client DurableLogPort::LogSide::inbound(
    std::shared_ptr<const data::PeerRegistrations::View> view, std::weak_ptr<const uint8_t> socket,
    std::function<void()> ping) {
  KJ_REQUIRE(dataBound && dataSessions && dataStart.current(), "inactive partner listener");
  return data::rpc::DataPeer::Client(kj::heap<data::Inbound>(*this, std::move(view), std::move(socket),
      std::move(ping)));
}

}  // namespace coworkerd
