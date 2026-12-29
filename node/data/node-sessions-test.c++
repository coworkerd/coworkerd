#include "node-sessions.h"
#include "node-finish.h"
#include "owner-delivery.h"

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

const Shard shard{std::string(64, 'a'), 3};
const Database db{{shard.namespaceId, std::string(64, 'b')}, 4};
const Term term{9};
const TermRecord owner{shard, term, local, "left", std::string(32, 'd'), {"peer"}, 1};

const std::string cursor("a\0b", 3);
const Term previous{5};
struct Notices {
  AppendReceiver* receiver = nullptr;
  unsigned incomingFinish = 0;
  std::vector<std::string> pages;
  bool stall = false;
  std::vector<std::vector<bool>> pieces;
  uint64_t uploaded = 0;
  enum Result { VOTE, GAP, DECLINE, NO_ROOM } result = VOTE;
  std::vector<uint64_t> received;
  std::function<void()> beforeReply;
};

struct Sink final: rpc::DataLogSink::Server {
  Sink(Notices& notices, size_t index): notices(notices), index(index) {}
  Notices& notices;
  size_t index;

  kj::Promise<void> append(AppendContext context) override {
    auto part = context.getParams().getPart();
    auto pos = part.getPosition();
    KJ_REQUIRE(pos.getDatabase().getNumber() == db.number && pos.getShard().getShard() == shard.number &&
        pos.getCommit() == 6 && part.getPreChecksum() == 11 && part.getPostChecksum() == 12);
    notices.pieces.at(index).push_back(part.getPrefixInBucket());
    if (notices.beforeReply) notices.beforeReply();
    auto result = context.getResults().initResult();
    if (notices.result == Notices::DECLINE) {
      result.setRefused("full");
    } else if (notices.result == Notices::NO_ROOM) {
      result.setRefused(DISK_FULL);
    } else if (notices.result == Notices::GAP) {
      result.setResumeFrom(pos);
      result.getResumeFrom().setCommit(4);
    } else if (part.getOffset() + part.getFrames().size() != part.getTotalBytes()) {
      result.setPending();
    } else {
      result.setConfirmed(pos);
      result.getConfirmed().setCommit(7);
    }
    return kj::READY_NOW;
  }
  kj::Promise<void> uploaded(UploadedContext context) override {
    auto pos = context.getParams().getThrough();
    KJ_REQUIRE(pos.getShard().getTerm() == term && pos.getShard().getShard() == shard.number &&
        pos.getDatabase().getNumber() == db.number);
    notices.uploaded = pos.getCommit();
    if (notices.beforeReply) notices.beforeReply();
    return kj::READY_NOW;
  }
};

struct Service final: rpc::DataPeer::Server {
  explicit Service(Notices& notices): notices(notices) {}
  Notices& notices;
  kj::Promise<void> openDataLog(OpenDataLogContext context) override {
    auto from = context.getParams().getOwner();
    KJ_REQUIRE(from.getDestinationEpoch() == other.nodeEpoch && from.getClusterId() == bucket.clusterId.c_str());
    if (notices.receiver) {
      context.getResults().setSink(notices.receiver->open(from));
      return kj::READY_NOW;
    }
    context.getResults().setSink(kj::heap<Sink>(notices, notices.pieces.size()));
    notices.pieces.emplace_back();
    return kj::READY_NOW;
  }
  kj::Promise<void> finishTerm(FinishTermContext context) override {
    ++notices.incomingFinish;
    auto params = context.getParams();
    auto from = params.getSender();
    KJ_REQUIRE(from.getNodeId() == "owner" && from.getNodeEpoch() == local.nodeEpoch &&
        from.getDestinationEpoch() == other.nodeEpoch && from.getInstance() == "left" &&
        from.getClusterId() == bucket.clusterId.c_str());
    auto call = params.getRequest();
    auto old = call.getPrevious();
    KJ_REQUIRE(old.getNamespaceId() == shard.namespaceId.c_str() && old.getShard() == shard.number);
    KJ_REQUIRE(old.getTerm() == previous);
    auto raw = call.getCursor().asChars();
    std::string incoming;
    if (raw.size()) incoming.assign(raw.begin(), raw.size());
    KJ_REQUIRE(incoming.empty() || incoming == cursor);
    notices.pages.push_back(incoming);
    if (notices.stall) return kj::NEVER_DONE;
    if (notices.beforeReply) notices.beforeReply();
    auto done = context.getResults().initResult().initFinished();
    done.setPrevious(old);
    auto entry = done.initDatabases(1)[0];
    entry.setObjectId(db.object.objectId.c_str());
    entry.setNumber(incoming.empty() ? 0 : db.number);
    if (incoming.empty()) done.setNext(kj::arrayPtr(cursor.data(), cursor.size()).asBytes());
    return kj::READY_NOW;
  }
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

  explicit Fixture(uint32_t generation = INTER_NODE_GENERATION) {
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
  f.target().interNodeGeneration = 1;
  reject(f.peers->connect(remote), wait);
  f.target().interNodeGeneration = INTER_NODE_GENERATION + 1;
  reject(f.peers->connect(remote), wait);
  f.target().interNodeGeneration = INTER_NODE_GENERATION;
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

struct Delivery: Fixture {
  std::shared_ptr<const Member> epoch = std::make_shared<const Member>(local);
  std::shared_ptr<const uint8_t> attempt = std::make_shared<const uint8_t>(0);
  bool held = true;
  TransferGate gate{epoch, registrations.pair(local.nodeId, other.nodeId), attempt};
  OwnerTransfer request{owner, remote, PartnerPosition{db, shard.number, term, 5}};

  kj::Promise<TransferReply> send() {
    return peers->transfer(std::make_shared<const OwnerTransfer>(request), gate, [this] { return held; });
  }
};

void transfer(kj::WaitScope& wait) {
  auto record = std::make_shared<const Commit>(Commit{db, shard.number, term, 6, 11, 12,
      {123, 4096, std::string((4u << 20) + 1, 'x')}});
  Delivery f;
  auto notice = f.send().wait(wait);
  KJ_REQUIRE(notice.current() && notice.kind == TransferReply::NONE && !notice.through && f.notices.uploaded == 5);
  f.request.message = OwnerTransfer::Append{record, true};
  auto ack = f.send().wait(wait);
  KJ_REQUIRE(ack.current() && ack.kind == TransferReply::CONFIRMED && ack.through == 7);
  f.request.message = OwnerTransfer::Append{record, false};
  f.notices.result = Notices::GAP;
  auto gap = f.send().wait(wait);
  KJ_REQUIRE(gap.kind == TransferReply::RESUME && gap.through == 4);
  f.notices.result = Notices::DECLINE;
  auto refused = f.send().wait(wait);
  KJ_REQUIRE(refused.kind == TransferReply::NONE && !refused.through && !refused.diskFull);
  f.notices.result = Notices::NO_ROOM;
  auto noRoom = f.send().wait(wait);
  KJ_REQUIRE(noRoom.kind == TransferReply::NONE && noRoom.diskFull);
  KJ_REQUIRE(f.notices.pieces == std::vector<std::vector<bool>>({{}, {true, true}, {false}, {false}, {false}}));
  KJ_REQUIRE(f.changes.size() == 1 && ack.current());
  f.events.lost();
  KJ_REQUIRE(!ack.current() && !gap.current() && !notice.current());

  Delivery queued;
  auto answer = queued.send().wait(wait);
  auto update = queued.table;
  update.members.erase(other.nodeId);
  queued.registrations.update(update);
  queued.delivered = queued.registrations.update(queued.table);
  KJ_REQUIRE(!answer.current() && queued.pair().current() && !queued.gate.current());
  reject(queued.send(), wait);
  KJ_REQUIRE(queued.calls == 1);
  for (std::string_view fault: {"attempt", "epoch", "lease", "owner", "instance", "shard", "missing"}) {
    Delivery bad;
    if (fault == "attempt") bad.attempt.reset();
    if (fault == "epoch") bad.epoch.reset();
    if (fault == "lease") bad.held = false;
    if (fault == "owner") ++bad.request.owner.owner.nodeEpoch;
    if (fault == "instance") bad.request.owner.instance = "superseded";
    if (fault == "shard") ++std::get<PartnerPosition>(bad.request.message).shard;
    if (fault == "missing") bad.request.message = OwnerTransfer::Append{nullptr, true};
    reject(bad.send(), wait);
    KJ_REQUIRE(!bad.calls, fault.data());
  }
  Delivery absent;
  KJ_REQUIRE(!absent.registrations.pair("other", other.nodeId).current() &&
      !absent.registrations.pair(local.nodeId, "other").current());
  for (std::string_view fault: {"dial", "attempt", "epoch", "lease", "connection", "membership"}) {
    Delivery pending;
    pending.request.message = OwnerTransfer::Append{record, false};
    if (fault == "dial") pending.dialing = [&] { pending.attempt.reset(); };
    pending.notices.beforeReply = [&] {
      if (fault == "attempt") pending.attempt.reset();
      if (fault == "epoch") pending.epoch.reset();
      if (fault == "lease") pending.held = false;
      if (fault == "connection") pending.events.lost();
      if (fault == "membership") pending.registrations.update({});
    };
    reject(pending.send(), wait);
    auto& pieces = pending.notices.pieces;
    KJ_REQUIRE(fault == "dial" ? pieces.empty() : pieces.size() == 1 && pieces.front().size() == 1);
  }
  for (std::string_view fault: {"attempt", "lease", "retained", "closed"}) {
    Delivery pending;
    pending.notices.beforeReply = [&] {
      if (fault == "attempt") pending.attempt.reset();
      if (fault == "lease") pending.held = false;
      if (fault == "retained") pending.retained = false;
      if (fault == "closed") pending.peers.reset();
    };
    reject(pending.send(), wait);
    KJ_REQUIRE(pending.notices.uploaded == 5);
  }
}

// Run both ends of the append protocol over one NodeSessions connection.
// Pause the first reply after the journal confirms position 6. The retry
// sees that same durable position. A send skipping 7 gets a gap instead.
struct PausedJournal {
  struct Attempt {
    bool closed = false;
    void abandon() { closed = true; }
  };
  Attempt* pending = nullptr;
  unsigned opens = 0, appends = 0, notices = 0;

  kj::Promise<PartnerReply> append(rpc::Append::Reader part, uint64_t, Attempt* attempt) {
    KJ_REQUIRE(!attempt->closed && !part.getPrefixInBucket() &&
        part.getOffset() == 0 && part.getFrames().size() == part.getTotalBytes());
    PartnerPosition durable{db, shard.number, term, 6};
    if (++appends == 1) pending = attempt;
    else KJ_REQUIRE(pending != attempt, "reused an outstanding attempt");
    if (part.getPosition().getCommit() == 8) {
      return PartnerReply{PartnerReply::OUT_OF_ORDER, {}, durable};
    }
    KJ_REQUIRE(part.getPosition().getCommit() == 6);
    return PartnerReply{PartnerReply::FLUSHED, durable};
  }
  kj::Promise<void> uploaded(PartnerPosition p, uint64_t) {
    KJ_REQUIRE(p.database == db && p.shard == shard.number && p.term == term && p.through == 6);
    ++notices;
    return kj::READY_NOW;
  }
};

void overlappingTransfers(kj::WaitScope& wait) {
  for (bool withdraw: {false, true}) {
    PausedJournal journal;
    auto release = kj::newPromiseAndFulfiller<void>();
    unsigned checks = 0;
    auto receiver = AppendReceiver::bind<PausedJournal::Attempt>(journal, {
      bucket, {{local.nodeId, bucket.clusterId, {}}, local.nodeEpoch},
      [&](rpc::Sender::Reader sender) {
        ++journal.opens;
        return sender.getDestinationEpoch() == other.nodeEpoch && sender.getInstance() == "left";
      },
      [](const PartnerPosition& p) { return p.database == db && p.shard == shard.number && p.term == term; },
      [] { return 27; }, {2, 2}, {},
      [&](PartnerPosition p, PartnerReply::Status result) -> kj::Promise<bool> {
        KJ_REQUIRE(result == (p.through == 6 ? PartnerReply::FLUSHED : PartnerReply::OUT_OF_ORDER));
        if (++checks == 1) co_await release.promise;
        co_return true;
      }
    });
    Delivery f;
    f.notices.receiver = &receiver;
    auto record = std::make_shared<const Commit>(Commit{db, shard.number, term, 6, 11, 12,
        {123, 4096, std::string(4096 + 24, 'x')}});
    f.request.message = OwnerTransfer::Append{record, false};
    auto first = f.send();
    KJ_REQUIRE(!first.poll(wait) && checks == 1, "first reply was not held");
    auto original = std::exchange(f.attempt, std::make_shared<const uint8_t>(1));
    f.gate.attempt = f.attempt;
    auto retry = f.send().wait(wait);
    KJ_REQUIRE(retry.current() && retry.kind == TransferReply::CONFIRMED && retry.through == 6,
        "retry lost its confirmation");
    auto later = std::make_shared<const Commit>(Commit{db, shard.number, term, 8, 13, 14,
        {125, 4096, std::string(4096 + 24, 'y')}});
    f.request.message = OwnerTransfer::Append{later, false};
    auto gap = f.send().wait(wait);
    KJ_REQUIRE(gap.current() && gap.kind == TransferReply::RESUME && gap.through == 6,
        "gap was acknowledged");
    f.request.message = PartnerPosition{db, shard.number, term, 6};
    auto notice = f.send().wait(wait);
    KJ_REQUIRE(notice.current() && notice.kind == TransferReply::NONE && !notice.through &&
        journal.notices == 1 && journal.appends == 3 && checks == 3 && journal.opens == 4 && f.changes.size() == 1,
        "notice shared a sink or acknowledged the append");
    KJ_REQUIRE(!first.poll(wait), "another send completed the paused append");
    if (withdraw) original.reset();
    release.fulfiller->fulfill();
    if (withdraw) {
      reject(kj::mv(first), wait);
    } else {
      auto ack = first.wait(wait);
      KJ_REQUIRE(ack.current() && ack.kind == TransferReply::CONFIRMED && ack.through == 6,
          "late confirmation crossed sends");
    }
    KJ_REQUIRE(retry.current() && gap.current() && notice.current(), "a retired attempt closed the shared connection");
  }
}

void relay(kj::WaitScope& wait) {
  Delivery f;
  auto commit = Commit{db, shard.number, term, 6, 11, 12, {123, 4096, std::string(4096 + 24, 'x')}};
  bool accepting = true, serving = true;
  std::optional<PeerIdentity> resolved = remote;
  std::vector<std::pair<TransferReply::Kind, uint64_t>> answers;
  std::vector<uint64_t> notices;
  std::vector<std::string> full;
  std::vector<std::weak_ptr<const Commit>> copies;
  std::function<void()> afterAnswer, atReply;
  bool fail = false;
  auto retry = kj::newPromiseAndFulfiller<void>();
  auto notified = kj::newPromiseAndFulfiller<void>();
  auto both = kj::newPromiseAndFulfiller<void>();
  auto failedNotice = kj::newPromiseAndFulfiller<void>();
  OwnerDelivery delivery(db, owner, bucket, {
    [&](const std::string& name) { KJ_REQUIRE(name == other.nodeId); return resolved; },
    [&](bool admitting) { return serving && (!admitting || accepting); },
    [&](std::shared_ptr<const OwnerTransfer> job) -> kj::Promise<TransferReply> {
      if (auto append = std::get_if<OwnerTransfer::Append>(&job->message)) {
        copies.push_back(append->record);
        if (copies.size() == 2) both.fulfiller->fulfill();
      } else {
        notices.push_back(std::get<PartnerPosition>(job->message).through);
        if (fail) {
          failedNotice.fulfiller->fulfill();
          KJ_FAIL_REQUIRE("lost upload notice");
        }
      }
      auto result = co_await f.peers->transfer(job, f.gate, [&] { return f.held; });
      if (afterAnswer) afterAnswer();
      if (f.notices.uploaded == 9 && notified.fulfiller->isWaiting()) notified.fulfiller->fulfill();
      co_return result;
    },
    [&](std::string name, TransferReply::Kind kind, rpc::Position::Reader pos) {
      auto scope = pos.getShard();
      KJ_REQUIRE(name == other.nodeId && scope.getNamespaceId() == shard.namespaceId.c_str() &&
          scope.getShard() == shard.number &&
          scope.getTerm() == term && pos.getDatabase().getNumber() == db.number &&
          pos.getDatabase().getObjectId() == db.object.objectId.c_str());
      answers.emplace_back(kind, pos.getCommit());
      if (atReply) atReply();
    },
    [&] { return kj::mv(retry.promise); },
    [&](const std::string& name) { full.push_back(name); }
  });
  auto send = [&] { return delivery.send(other.nodeId, commit, true); };
  resolved.reset();
  reject(send(), wait);
  resolved = remote;
  resolved->registration.clusterId[0] = 'd';
  reject(send(), wait);
  resolved = remote;
  auto wrong = commit;
  ++wrong.database.number;
  reject(delivery.send(other.nodeId, wrong, true), wait);
  wrong = commit;
  ++wrong.term;
  reject(delivery.send(other.nodeId, wrong, true), wait);
  wrong = commit;
  ++wrong.shard;
  reject(delivery.send(other.nodeId, wrong, true), wait);
  KJ_REQUIRE(copies.empty());
  // A process writer resolves the registered peer on CONTROL. Its
  // opening must still admit the append when that answer reaches LOG.
  auto stale = send();
  accepting = false;
  reject(kj::mv(stale), wait);
  KJ_REQUIRE(copies.empty());
  accepting = true;
  auto first = send();
  auto second = delivery.send(other.nodeId, commit, false);
  both.promise.wait(wait);
  KJ_REQUIRE(copies.size() == 2 && !copies[0].expired() && copies[0].lock() == copies[1].lock());
  first.wait(wait);
  second.wait(wait);
  KJ_REQUIRE(copies.front().expired() && answers.size() == 2 &&
      answers.front() == std::make_pair(TransferReply::CONFIRMED, uint64_t(7)) &&
      f.notices.pieces == std::vector<std::vector<bool>>({{true}, {false}}));
  f.notices.result = Notices::DECLINE;
  send().wait(wait);
  KJ_REQUIRE(answers.size() == 2 && full.empty());
  f.notices.result = Notices::NO_ROOM;
  send().wait(wait);
  KJ_REQUIRE(answers.size() == 2 && full == std::vector{other.nodeId});
  f.notices.result = Notices::GAP;
  // OwnerLog::resume can cancel the operation whose reply it is handling.
  auto called = kj::newPromiseAndFulfiller<void>();
  kj::Maybe<kj::Promise<void>> operation;
  atReply = [&] {
    operation = kj::none;
    called.fulfiller->fulfill();
  };
  operation = send().eagerlyEvaluate(nullptr);
  called.promise.wait(wait);
  atReply = {};
  KJ_REQUIRE(operation == kj::none && answers.size() == 3 &&
      answers.back() == std::make_pair(TransferReply::RESUME, uint64_t(4)));
  afterAnswer = [&] { f.events.lost(); };
  reject(send(), wait);
  afterAnswer = [&] { accepting = false; };
  reject(send(), wait);
  afterAnswer = {};
  auto submitted = copies.size();
  reject(send(), wait);
  KJ_REQUIRE(answers.size() == 3 && copies.size() == submitted);
  // Notices drain after admission closes. One failed call races two
  // newer publications. The retry sends only the greatest proven prefix.
  fail = true;
  delivery.uploaded(other.nodeId, db, term, 7);
  delivery.uploaded(other.nodeId, db, term, 9);
  delivery.uploaded(other.nodeId, db, term, 8);
  failedNotice.promise.wait(wait);
  KJ_REQUIRE(notices == std::vector<uint64_t>{7});
  fail = false;
  retry.fulfiller->fulfill();
  notified.promise.wait(wait);
  KJ_REQUIRE(notices == std::vector<uint64_t>({7, 9}) && answers.size() == 3);
  auto refuse = [&](Database scope, Term epoch, uint64_t through) {
    KJ_REQUIRE(kj::runCatchingExceptions([&] {
      delivery.uploaded(other.nodeId, scope, epoch, through);
    }) != kj::none);
  };
  refuse(db, term, 0);
  refuse({db.object, db.number + 1}, term, 10);
  refuse(db, term + 1, 10);
  serving = false;
  refuse(db, term, 10);
}

struct Recovery: Delivery {
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  bool candidate = true;
  unsigned resolves = 0, submissions = 0;
  std::optional<PeerIdentity> identity = remote;
  NodeFinish transport{timer, 2 * kj::SECONDS,
    [this](const std::string& id) {
      KJ_REQUIRE(id == other.nodeId);
      ++resolves;
      return identity;
    }};

  kj::Promise<FinishReply> submit(std::shared_ptr<const FinishTransfer> req) {
    ++submissions;
    return peers->finish(std::move(req), gate, [this] { return held; });
  }
  PartnerRound round() {
    return {owner, bucket, 4, timer, transport.timeout, transport.bind(owner, bucket,
      [&](const TermRecord& next) { return candidate && next == owner; },
      [](Shard, Term, Term, std::string) -> kj::Promise<PartnerPage> { KJ_UNREACHABLE; },
      [&](std::shared_ptr<const FinishTransfer> req) { return submit(std::move(req)); })};
  }
};

void finish(kj::WaitScope& wait) {
  for (unsigned change = 0; change < 5; ++change) {
    Recovery f;
    auto round = f.round();
    auto old = owner;
    old.number = previous;
    old.owner = {"prior", 4};
    old.instance = "left-cluster";
    auto hint = kj::newPromiseAndFulfiller<void>();
    std::vector<uint32_t> written;
    std::vector<bool> answers;
    auto pending = round.finish(old, owner, [&](Shard scope, Term next, std::vector<Database> page)
        -> kj::Promise<void> {
      KJ_REQUIRE(scope == shard && next == term && page.size() == 1 && page[0].object == db.object);
      if (!page[0].number) co_await hint.promise;
      written.push_back(page[0].number);
    }, [&](const std::string& id, bool complete) {
      KJ_REQUIRE(id == other.nodeId);
      answers.push_back(complete);
    });
    KJ_REQUIRE(!pending.poll(wait) && f.notices.pages == std::vector<std::string>{""} &&
        written.empty() && answers.empty());
    if (change == 1) f.events.lost();
    if (change == 2) {
      auto missing = f.table;
      missing.members.erase(other.nodeId);
      f.registrations.update(missing);
      f.delivered = f.registrations.update(f.table);
      f.gate.registrations = f.pair();
    }
    if (change == 3) f.held = false;
    if (change == 4) {
      { auto cancelled = kj::mv(pending); }
      hint.fulfiller->fulfill();
      kj::evalLater([] {}).wait(wait);
      KJ_REQUIRE(answers.empty() && written.empty() && f.notices.pages.size() == 1);
      continue;
    }
    hint.fulfiller->fulfill();
    pending.wait(wait);
    KJ_REQUIRE(f.resolves == 1 && answers == std::vector<bool>{change == 0});
    if (!change) {
      KJ_REQUIRE(f.notices.pages == std::vector<std::string>({"", cursor}) &&
          written == std::vector<uint32_t>({0, db.number}) && f.changes.size() == 1);
    } else {
      KJ_REQUIRE(f.notices.pages.size() == 1 && written == std::vector<uint32_t>{0});
      if (change != 3) { KJ_REQUIRE(f.submissions == 1); }
    }
  }
  for (unsigned change = 0; change < 9; ++change) {
    Recovery f;
    if (!change) f.identity.reset();
    if (change == 1) f.identity->registration.memberId = "wrong";
    if (change == 2) f.identity->registration.clusterId += "x";
    if (change == 3) f.dialing = [&] { f.held = false; };
    if (change == 4) f.dialing = [&] { f.attempt.reset(); };
    if (change == 5) f.notices.beforeReply = [&] { f.held = false; };
    if (change == 6) f.notices.beforeReply = [&] { f.attempt.reset(); };
    if (change == 7) f.notices.beforeReply = [&] { f.events.lost(); };
    if (change == 8) f.notices.stall = true;
    auto round = f.round();
    auto first = round.finishPage(other.nodeId, shard, previous, term, {});
    if (change == 8) {
      KJ_REQUIRE(!first.poll(wait));
      f.timer.advanceTo(f.timer.now() + f.transport.timeout + kj::MILLISECONDS);
    }
    KJ_REQUIRE(!first.wait(wait) && f.notices.pages.size() == size_t(change >= 5));
    if (change < 3) { KJ_REQUIRE(!f.submissions); }
    reject(round.finishPage(other.nodeId, shard, previous, term, cursor), wait);
  }

  // Two valid sockets to the same node and epoch are not interchangeable.
  Recovery one, two;
  FinishTransfer job{owner, remote, previous, {}, {}};
  auto call = [&](Recovery& f) { return f.submit(std::make_shared<const FinishTransfer>(job)); };
  auto answer = call(one).wait(wait);
  job.prior = answer.link;
  job.cursor = answer.page.next;
  reject(call(two), wait);
  KJ_REQUIRE(two.notices.pages.empty() && answer.link.current());
  job.cursor.clear();
  reject(call(one), wait);
  job.prior.reset();
  job.previous = owner.number;
  reject(call(one), wait);
  job.previous = previous;
  job.successor.owner.nodeEpoch++;
  reject(call(one), wait);
  job.successor = owner;
  job.successor.instance = "other";
  reject(call(one), wait);
  KJ_REQUIRE(one.notices.incomingFinish == 1);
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
  coworkerd::data::finish(wait);
  coworkerd::data::notify(wait);
  coworkerd::data::transfer(wait);
  coworkerd::data::overlappingTransfers(wait);
  coworkerd::data::relay(wait);
}
