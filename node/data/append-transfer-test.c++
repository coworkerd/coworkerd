#include "append-transfer.h"

#include <capnp/message.h>
#include <kj/debug.h>

#include <algorithm>
#include <stdexcept>
#include <string_view>

namespace {
using namespace coworkerd::data;
namespace state = coworkerd::state;

const state::Bucket expected{37, std::string(32, 'a')};

constexpr uint32_t pieceBytes = 4u << 20;
constexpr AppendGenerations compatible{2, 2};
const Shard shard{std::string(64, 'a'), 3};
const Database db{{shard.namespaceId, "0000000000000003" + std::string(48, 'b')}, 4};
const Term term{9};
const TermRecord owner{shard, term, {"owner", 15}, "instance", std::string(32, 'd'), {"peer"}, 1};

void expect(bool ok, const char* why) {
  if (!ok) throw std::runtime_error(why);
}

void reject(kj::Promise<void> promise, kj::WaitScope& wait) {
  try {
    promise.wait(wait);
  } catch (const kj::Exception&) {
    return;
  }
  throw std::runtime_error("accepted an unrelated append or response");
}

Commit record(bool split, bool reverse = false) {
  constexpr uint32_t pageSize = 4096, frame = 24 + pageSize;
  const uint32_t count = split ? (pieceBytes + frame - 1) / frame + 2 : 2;
  std::string bytes(count * frame, '\0');
  auto write = [](char* out, uint32_t n) {
    for (int i = 3; i >= 0; --i) {
      out[i] = char(n);
      n >>= 8;
    }
  };
  // The first piece is identical. The final two pages have the same
  // images but can travel in either order on a retry.
  for (uint32_t i = 0; i < count; ++i) {
    auto page = i + 3;
    if (i >= count - 2) page = reverse ? count - i : i + 3 - count;
    auto data = bytes.data() + i * frame;
    write(data, page);
    write(data + 24, page);
    if (i == count - 1) write(data + 4, count);
  }
  return {db, shard.number, term, 2, (uint64_t{1} << 63) + 1, (uint64_t{1} << 63) + 2,
      {123, pageSize, std::move(bytes)}};
}

enum class Fault { NONE, REFUSE, RESUME, PENDING, COVERED, WRONG_DB, WRONG_OBJECT, WRONG_NS,
    WRONG_SHARD, OVERFLOW_TERM, WRONG_TERM, LOW, STALE, WRONG_PEER, WRONG_EPOCH, OPEN_EXPIRED,
    HIGH_RESUME, FOREIGN_RESUME, STALE_RESUME, OTHER_CLUSTER, TOOL };

struct State {
  Fault fault = Fault::NONE;
  AppendGenerations generations = compatible;
  bool live = true, hold = false, replied = false;
  unsigned incarnation = 1, checks = 0, replaceAt = 0;
  unsigned opens = 0, confirms = 0, resumes = 0, notices = 0;
  std::function<void()> beforeDelivery, onReply, beforeOpen, opened;
  std::vector<unsigned> order;
  std::vector<std::string> received;
  std::vector<std::vector<bool>> flags;
  kj::PromiseFulfillerPair<void> gate = kj::newPromiseAndFulfiller<void>();
};

class Sink final: public rpc::DataLogSink::Server {
public:
  Sink(State& state, unsigned id): state(state), id(id) {}

  kj::Promise<void> uploaded(UploadedContext context) override {
    auto pos = context.getParams().getThrough();
    auto scope = pos.getShard();
    auto database = pos.getDatabase();
    KJ_REQUIRE(state.received[id].empty() && scope.getNamespaceId() == shard.namespaceId.c_str() &&
        scope.getShard() == shard.number &&
        scope.getTerm() == term && database.getObjectId() == db.object.objectId.c_str() &&
        database.getNumber() == db.number && pos.getCommit() == 2);
    ++state.notices;
    return kj::READY_NOW;
  }

  kj::Promise<void> append(AppendContext context) override {
    auto part = context.getParams().getPart();
    auto pos = part.getPosition();
    auto scope = pos.getShard();
    auto database = pos.getDatabase();
    KJ_REQUIRE(scope.getNamespaceId() == shard.namespaceId.c_str() && scope.getShard() == shard.number &&
         scope.getTerm() == term &&
        database.getObjectId() == db.object.objectId.c_str() && database.getNumber() == db.number &&
        pos.getCommit() == 2);
    KJ_REQUIRE(part.getUnixMs() == 123 && part.getPageSize() == 4096 &&
        part.getPreChecksum() == (uint64_t{1} << 63) + 1 && part.getPostChecksum() == (uint64_t{1} << 63) + 2);
    auto bytes = part.getFrames().asChars();
    KJ_REQUIRE(bytes.size() && bytes.size() <= pieceBytes && part.getOffset() == state.received[id].size());
    state.received[id].append(bytes.begin(), bytes.size());
    state.flags[id].push_back(part.getPrefixInBucket());
    state.order.push_back(id);
    if (state.hold && id == 0 && !part.getOffset()) co_await state.gate.promise;
    state.replied = true;
    auto result = context.getResults().initResult();
    if (state.fault == Fault::REFUSE) {
      result.setRefused("full");
    } else if (state.fault == Fault::RESUME || state.fault == Fault::HIGH_RESUME ||
        state.fault == Fault::FOREIGN_RESUME || state.fault == Fault::STALE_RESUME) {
      result.setResumeFrom(pos);
      auto resume = result.getResumeFrom();
      if (state.fault != Fault::HIGH_RESUME) resume.setCommit(0);
      if (state.fault == Fault::FOREIGN_RESUME) resume.getDatabase().setNumber(5);
      if (state.fault == Fault::STALE_RESUME) state.live = false;
    } else if (state.fault == Fault::PENDING ||
        (state.received[id].size() < part.getTotalBytes() && state.fault != Fault::COVERED)) {
      result.setPending();
    } else {
      result.setConfirmed(pos);
      auto ack = result.getConfirmed();
      switch (state.fault) {
        case Fault::WRONG_DB: ack.getDatabase().setNumber(5); break;
        case Fault::WRONG_OBJECT: ack.getDatabase().setObjectId(std::string(64, 'e').c_str()); break;
        case Fault::WRONG_NS: ack.getShard().setNamespaceId(std::string(64, 'e').c_str()); break;
        case Fault::WRONG_SHARD: ack.getShard().setShard(8); break;
        case Fault::OVERFLOW_TERM: ack.getShard().setTerm(uint64_t{UINT32_MAX} + 1); break;
        case Fault::WRONG_TERM: ack.getShard().setTerm(8); break;
        case Fault::LOW: ack.setCommit(1); break;
        case Fault::STALE: state.live = false; break;
        default: break;
      }
    }
  }
private:
  State& state;
  unsigned id;
};

class Peer final: public rpc::DataPeer::Server {
public:
  explicit Peer(State& state): state(state) {}
  kj::Promise<void> openDataLog(OpenDataLogContext context) override {
    auto sender = context.getParams().getOwner();
    KJ_REQUIRE(sender.getNodeId() == "owner" && sender.getNodeEpoch() == 15 && sender.getInstance() == "instance" &&
        sender.getDestinationEpoch() == 28 && sender.getClusterId() == expected.clusterId.c_str());
    auto id = state.opens++;
    if (state.opened) state.opened();
    state.received.emplace_back();
    state.flags.emplace_back();
    context.getResults().setSink(kj::heap<Sink>(state, id));
    if (state.fault == Fault::OPEN_EXPIRED) state.live = false;
    return kj::READY_NOW;
  }
private:
  State& state;
};

struct Case {
  State state;
  rpc::DataPeer::Client peer = kj::heap<Peer>(state);
  AppendSender transport{owner, expected, {
    [this](std::string name) -> kj::Promise<AppendSender::Peer> {
      if (state.fault == Fault::WRONG_PEER) name = "other";
      state::MemberFeatures registered{name, expected.clusterId, {}};
      if (state.fault == Fault::OTHER_CLUSTER) registered.clusterId[0] = 'b';
      if (state.fault == Fault::TOOL) registered.role = state::MemberFeatures::TOOL;
      PeerIdentity identity{registered, state.fault == Fault::WRONG_EPOCH ? 0u : 28u};
      auto original = state.incarnation;
      if (state.beforeOpen) state.beforeOpen();
      return AppendSender::Peer{identity, peer, state.generations,
          [this, original] { return state.incarnation == original; }};
    },
    [this](const TermRecord& record, const Member& partner) {
      if (++state.checks == state.replaceAt) ++state.incarnation;
      if (state.replied && state.beforeDelivery) std::exchange(state.beforeDelivery, {})();
      return state.live && record.number == owner.number && partner.nodeEpoch == 28;
    },
    [this](std::string name, rpc::Position::Reader ack) {
      ++state.confirms;
      if (state.onReply) state.onReply();
      expect(name == "peer" && ack.getCommit() == 2, "wrong acknowledgement");
    },
    [this](std::string name, rpc::Position::Reader pos) {
      ++state.resumes;
      if (state.onReply) state.onReply();
      expect(name == "peer" && pos.getCommit() == 0, "wrong resume");
    }
  }};
};

void overlap(kj::WaitScope& wait) {
  auto first = record(true), second = record(true, true);
  expect(first.payload.frames != second.payload.frames &&
      !first.payload.frames.compare(0, pieceBytes, second.payload.frames, 0, pieceBytes), "bad retry fixture");
  for (bool covered: {false, true}) {
    Case test;
    auto& s = test.state;
    s.hold = true;
    auto old = test.transport.send("peer", first, false);
    expect(!old.poll(wait) && s.opens == 1 && s.order == std::vector<unsigned>{0}, "missing held piece");
    test.transport.send("peer", second, covered).wait(wait);
    expect(s.opens == 2 && s.confirms == 1 && s.received[1] == second.payload.frames, "mixed retry");
    s.gate.fulfiller->fulfill();
    old.wait(wait);
    expect(s.order == std::vector<unsigned>{0, 1, 1, 0} && s.received[0] == first.payload.frames,
        "late final piece reached the wrong sink");
    expect(s.flags[0] == std::vector<bool>{false, false} && s.flags[1] == std::vector<bool>{covered, covered},
        "prefix proof leaked across sends");
    expect(s.confirms == 2 && !s.resumes, "missing complete replies");
  }
}

void uploadNotices(kj::WaitScope& wait) {
  Case test;
  auto commit = record(false);
  test.transport.send("peer", commit, false).wait(wait);
  test.transport.uploaded("peer", db, term, 2).wait(wait);
  test.transport.uploaded("peer", db, term, 2).wait(wait);
  expect(test.state.opens == 3 && test.state.notices == 2 && test.state.confirms == 1 &&
      test.state.resumes == 0, "used an append capability or counted a notice");
  auto other = db;
  other.object.namespaceId[0] = 'd';
  reject(test.transport.uploaded("peer", other, term, 2), wait);
  reject(test.transport.uploaded("peer", db, term, 0), wait);
  reject(test.transport.uploaded("peer", db, uint64_t{UINT32_MAX} + 1, 2), wait);
  reject(test.transport.uploaded("peer", db, 8, 2), wait);
  reject(test.transport.uploaded("another", db, term, 2), wait);
  test.state.fault = Fault::OPEN_EXPIRED;
  reject(test.transport.uploaded("peer", db, term, 2), wait);
  expect(test.state.opens == 4 && test.state.notices == 2, "sent notice after lease loss");
}

void replaced(kj::WaitScope& wait) {
  auto commit = record(false);
  for (bool before: {false, true}) {
    Case test;
    auto& s = test.state;
    (before ? s.beforeOpen : s.opened) = [&] { ++s.incarnation; };
    reject(test.transport.uploaded("peer", db, term, 2), wait);
    expect(s.opens == (before ? 0u : 1u) && !s.notices &&
        s.checks == (before ? 1u : 2u), "handed a stale sink to the caller");
  }
  for (bool upload: {false, true}) {
    Case test;
    test.state.replaceAt = 3;  // After the sink arrives, before its first use.
    if (upload) reject(test.transport.uploaded("peer", db, term, 2), wait);
    else reject(test.transport.send("peer", commit, false), wait);
    expect(test.state.opens == 1 && !test.state.notices && test.state.order.empty(),
        "dispatched a call to a replaced session");
  }
  {
    Case test;
    test.state.fault = Fault::REFUSE;
    test.state.replaceAt = 4;
    reject(test.transport.send("peer", commit, false), wait);
    expect(test.state.replied, "missed stale refusal");
  }
  for (auto fault: {Fault::NONE, Fault::RESUME}) {
    for (bool queued: {false, true}) {
      Case test;
      auto& s = test.state;
      s.fault = fault;
      s.hold = true;
      auto old = test.transport.send("peer", commit, true);
      expect(!old.poll(wait), "missing pending reply");
      kj::Promise<void> replacement{nullptr};
      if (queued) {
        s.beforeDelivery = [&] {
          replacement = kj::evalLater([&] { ++s.incarnation; }).eagerlyEvaluate(nullptr);
        };
      } else {
        ++s.incarnation;
      }
      s.gate.fulfiller->fulfill();
      reject(kj::mv(old), wait);
      expect(s.live && !s.confirms && !s.resumes, "delivered a previous connection's reply");
      test.transport.send("peer", commit, false).wait(wait);
      expect(s.confirms + s.resumes == 1, "discarded the replacement's reply");
    }
  }
}

void cancelFromReply(kj::WaitScope& wait) {
  auto commit = record(false);
  for (auto fault: {Fault::NONE, Fault::RESUME}) {
    Case test;
    test.state.fault = fault;
    auto delivered = kj::newPromiseAndFulfiller<void>();
    kj::Promise<void> flight{nullptr};
    test.state.onReply = [&] {
      flight = nullptr;  // OwnerLog can replace the original during resume.
      delivered.fulfiller->fulfill();
    };
    flight = test.transport.send("peer", commit, true).eagerlyEvaluate(nullptr);
    delivered.promise.wait(wait);
    expect(test.state.confirms + test.state.resumes == 1, "lost or duplicated a replacing reply");
  }
}

void cancelQueuedReply(kj::WaitScope& wait) {
  auto commit = record(false);
  for (auto fault: {Fault::NONE, Fault::RESUME}) {
    for (bool expire: {false, true}) {
      Case test;
      test.state.fault = fault;
      bool interrupted = false;
      kj::Promise<void> flight{nullptr}, cancel{nullptr};
      // Schedule on receipt, ahead of the independent delivery task.
      test.state.beforeDelivery = [&] {
        cancel = kj::evalLater([&] {
          interrupted = true;
          if (expire) test.state.live = false;
          else flight = nullptr;
        }).eagerlyEvaluate(nullptr);
      };
      flight = test.transport.send("peer", commit, true).eagerlyEvaluate(nullptr);
      auto drained = kj::newPromiseAndFulfiller<void>();
      expect(!drained.promise.poll(wait) && interrupted && !test.state.confirms && !test.state.resumes,
          "delivered a queued reply after cancellation or expiry");
    }
  }
}

void replies(kj::WaitScope& wait) {
  auto commit = record(false);
  for (auto fault: {Fault::NONE, Fault::REFUSE, Fault::RESUME, Fault::PENDING}) {
    Case test;
    test.state.fault = fault;
    test.transport.send("peer", commit, true).wait(wait);
    expect(test.state.confirms == (fault == Fault::NONE) && test.state.resumes == (fault == Fault::RESUME),
        "wrong reply route");
  }
  for (auto fault: {Fault::WRONG_DB, Fault::WRONG_OBJECT, Fault::WRONG_NS, Fault::WRONG_SHARD,
           Fault::OVERFLOW_TERM, Fault::WRONG_TERM, Fault::LOW, Fault::STALE, Fault::WRONG_PEER,
           Fault::WRONG_EPOCH, Fault::OPEN_EXPIRED, Fault::HIGH_RESUME, Fault::FOREIGN_RESUME, Fault::STALE_RESUME}) {
    Case test;
    test.state.fault = fault;
    reject(test.transport.send("peer", commit, true), wait);
    expect(!test.state.confirms && !test.state.resumes, "delivered a stale or unrelated reply");
    if (fault == Fault::WRONG_PEER || fault == Fault::WRONG_EPOCH) expect(!test.state.opens, "wrong session");
    if (fault == Fault::OPEN_EXPIRED) expect(test.state.order.empty(), "sent after lease loss");
  }
  for (auto fault: {Fault::OTHER_CLUSTER, Fault::TOOL}) {
    Case test;
    test.state.fault = fault;
    reject(test.transport.send("peer", commit, true), wait);
    expect(!test.state.opens, "sent to a different cluster or role");
  }
  Case test;
  reject(test.transport.send("other", commit, true), wait);
  ++commit.term;
  reject(test.transport.send("peer", commit, true), wait);
  expect(!test.state.opens, "unrelated send opened a sink");
  auto split = record(true);
  test.state.fault = Fault::COVERED;
  test.transport.send("peer", split, false).wait(wait);
  expect(test.state.confirms == 1 && test.state.order.size() == 1, "ignored an already uploaded position");
}

// One byte stands for a frame here. Only the partner log understands
// frames. This double records which input the transport gave each piece.
struct Attempt {
  std::string bytes;
  bool abandoned = false;
  std::function<void()> release;
  void abandon() {
    if (!abandoned && release) release();
    abandoned = true;
    bytes.clear();
  }
};

struct Partner {
  bool live = true, accept = true, hold = false;
  unsigned calls = 0, released = 0, notices = 0, checks = 0;
  std::optional<PartnerReply> reply;
  size_t diskBytes = 0;
  std::vector<std::string> records;
  std::vector<uintptr_t> inputs;
  kj::PromiseFulfillerPair<void> gate = kj::newPromiseAndFulfiller<void>();

  PeerIdentity ownerSession{{"owner", expected.clusterId, {}}, 15};
  unsigned accepted = 0;
  decltype(AppendReceiver::Hooks::prepare) prepare;
  decltype(AppendReceiver::Hooks::admitted) admitted;
  AppendReceiver receiver(AppendGenerations generations = compatible) {
    return AppendReceiver::bind<Attempt>(*this, {
      expected, ownerSession,
      [this](rpc::Sender::Reader) { ++accepted; return accept; },
      [this](const PartnerPosition& p) {
        ++checks;
        return live && p.database == db && p.shard == shard.number && p.term == term && p.through == 2;
      },
      [] { return 27; }, generations, prepare, admitted
    });
  }

  kj::Promise<PartnerReply> append(rpc::Append::Reader part, uint64_t now, Attempt* attempt) {
    ++calls;
    KJ_REQUIRE(attempt != nullptr && !attempt->abandoned && now == 27 && (!hold || calls == 1));
    auto chunk = part.getFrames().asChars();
    auto pos = part.getPosition();
    KJ_REQUIRE(pos.getShard().getTerm() == term && pos.getDatabase().getNumber() == db.number &&
        pos.getCommit() == 2 && chunk.size() == 1);
    inputs.push_back(reinterpret_cast<uintptr_t>(attempt));
    if (!part.getOffset()) {
      attempt->release = [this] { ++released; };
      attempt->bytes.clear();
    }
    if (notices || attempt->bytes.size() != part.getOffset()) return PartnerReply{PartnerReply::INVALID, {}};
    attempt->bytes.push_back(chunk[0]);
    if (part.getTotalBytes() != attempt->bytes.size()) return PartnerReply{PartnerReply::PENDING, {}};
    records.push_back(attempt->bytes);
    PartnerReply answer{PartnerReply::FLUSHED, PartnerPosition{db, shard.number, term, 2}};
    if (reply) return *reply;
    if (!hold) return answer;
    // The disk owns the complete record independently of the input.
    diskBytes += attempt->bytes.size();
    return gate.promise.then([this, answer, size = attempt->bytes.size()] {
      diskBytes -= size;
      return answer;
    });
  }

  kj::Promise<void> uploaded(PartnerPosition p, uint64_t now) {
    KJ_REQUIRE(p.database == db && p.shard == shard.number && p.term == term && p.through == 2 && now == 27);
    ++notices;
    return kj::READY_NOW;
  }
};

rpc::DataLogSink::Client open(AppendReceiver& receiver, std::string cluster = expected.clusterId,
    const char* id = "owner", uint64_t epoch = 15) {
  capnp::MallocMessageBuilder message;
  auto sender = message.initRoot<rpc::Sender>();
  sender.setNodeId(id);
  sender.setNodeEpoch(epoch);
  sender.setClusterId(kj::StringPtr(cluster.data(), cluster.size()));
  return receiver.open(sender);
}

void setPosition(rpc::Position::Builder out, uint32_t number) {
  auto scope = out.initShard();
  scope.setNamespaceId(shard.namespaceId.c_str());
  scope.setShard(shard.number);
  scope.setTerm(term);
  auto database = out.initDatabase();
  database.setObjectId(db.object.objectId.c_str());
  database.setNumber(number);
  out.setCommit(2);
}

kj::Promise<rpc::AppendResult::Which> piece(rpc::DataLogSink::Client& sink, std::string_view order,
    size_t offset, uint32_t number = db.number, std::string* why = nullptr) {
  auto call = sink.appendRequest();
  auto part = call.initPart();
  setPosition(part.initPosition(), number);
  part.setOffset(offset);
  part.setTotalBytes(order.size());
  part.setFrames(kj::arrayPtr(order.data() + offset, 1).asBytes());
  return call.send().then([why](auto reply) {
    auto result = reply.getResult();
    if (why && result.isRefused()) *why = result.getRefused().cStr();
    return result.which();
  });
}

void generations(kj::WaitScope& wait) {
  auto commit = record(true);
  for (AppendGenerations pair: {AppendGenerations{}, {1, 1}, {2, 0}, {2, 1}, {1, 2}, {2, 3}}) {
    Case test;
    test.state.generations = pair;
    reject(test.transport.send("peer", commit, false), wait);
    expect(!test.state.opens, "opened a sink on an incompatible peer");

    Partner log;
    auto receiver = log.receiver(pair);
    reject(kj::evalLater([&] { open(receiver); }), wait);
    expect(!log.calls && !log.checks, "older sender reached append admission");
  }
}

void secondStart(kj::WaitScope& wait) {
  using R = rpc::AppendResult;
  Partner log;
  auto receiver = log.receiver();
  auto sink = open(receiver);
  expect(piece(sink, "312", 0).wait(wait) == R::PENDING, "missing first piece");
  expect(piece(sink, "321", 0).wait(wait) == R::REFUSED, "restarted a used sink with an equal prefix");
  expect(log.calls == 1 && log.released == 1, "second start reached the log or left a live attempt");
  reject(piece(sink, "312", 1).ignoreResult(), wait);
  auto fresh = open(receiver);
  expect(piece(fresh, "312", 1).wait(wait) == R::REFUSED && log.calls == 1, "tail started a new sink");
}

void lossScopes(kj::WaitScope& wait) {
  using R = rpc::AppendResult;
  for (bool closeOne: {false, true}) {
    Partner log;
    auto receiver = log.receiver();
    auto first = open(receiver), retry = open(receiver);
    expect(piece(first, "312", 0).wait(wait) == R::PENDING &&
        piece(retry, "321", 0).wait(wait) == R::PENDING &&
        piece(first, "312", 1).wait(wait) == R::PENDING, "missing overlapping inputs");
    if (closeOne) {
      // Close the input but retain its capability to deliver a late tail.
      expect(piece(first, "321", 0).wait(wait) == R::REFUSED && log.released == 1,
          "closing one input affected its sibling");
    }
    expect(piece(retry, "321", 1).wait(wait) == R::PENDING, "lost the concurrent retry");
    receiver.disconnect();
    expect(log.released == 2, "connection loss retained unfinished inputs");
    reject(piece(first, "312", 2).ignoreResult(), wait);
    reject(piece(retry, "321", 2).ignoreResult(), wait);
    expect(log.calls == 4 && log.records.empty(), "late tail reached the log");
  }
}

void dropSink(kj::WaitScope& wait) {
  using R = rpc::AppendResult;
  Partner log;
  auto receiver = log.receiver();
  auto sibling = open(receiver);
  {
    auto dropped = open(receiver);
    expect(piece(dropped, "312", 0).wait(wait) == R::PENDING &&
        piece(sibling, "321", 0).wait(wait) == R::PENDING, "missing equal prefixes");
  }
  kj::evalLater([] {}).wait(wait);
  expect(log.released == 1 && piece(sibling, "321", 1).wait(wait) == R::PENDING,
      "dropping one sink did not release just its own input");
  auto independent = log.receiver();
  auto other = open(independent);
  expect(piece(other, "312", 0).wait(wait) == R::PENDING, "missing independent input");
  receiver.disconnect();
  expect(log.released == 2, "disconnect crossed session boundaries");
  reject(piece(sibling, "321", 2).ignoreResult(), wait);
  expect(piece(other, "312", 1).wait(wait) == R::PENDING &&
      piece(other, "312", 2).wait(wait) == R::CONFIRMED && log.records == std::vector<std::string>{"312"},
      "disconnect affected another connection");
}

void interleave(kj::WaitScope& wait) {
  using R = rpc::AppendResult;
  for (bool common: {false, true}) {
    std::string a = common ? "312" : "12", b = common ? "321" : "21";
    // Every interleaving of the two ordered streams, including a late
    // original tail after the retry has delivered its reordered pages.
    const std::string alternating = common ? "ababab" : "abab";
    auto schedule = alternating;
    do {
      Partner log;
      auto receiver = log.receiver();
      auto first = open(receiver), retry = open(receiver);
      size_t left = 0, right = 0;
      std::vector<std::string> expected;
      for (char step: schedule) {
        auto& data = step == 'a' ? a : b;
        auto& offset = step == 'a' ? left : right;
        auto reply = piece(step == 'a' ? first : retry, data, offset++).wait(wait);
        bool complete = offset == data.size();
        if (complete) expected.push_back(data);
        expect(log.records == expected, "assembled a tail with bytes from another send");
        expect(reply == (complete ? R::CONFIRMED : R::PENDING), "wrong reply before or after completion");
      }
      expect(log.inputs[schedule.find('a')] != log.inputs[schedule.find('b')], "shared an attempt");
      expect(log.released == 2, "leaked an attempt");
      reject(piece(first, a, 0).ignoreResult(), wait);
      std::next_permutation(schedule.begin(), schedule.end());
    } while (schedule != alternating);
  }
}

void coverage(kj::WaitScope& wait) {
  using R = rpc::AppendResult;
  Partner log;
  auto receiver = log.receiver();
  auto a = open(receiver), b = open(receiver);
  piece(a, "12", 0).wait(wait);
  piece(b, "21", 0).wait(wait);
  auto notice = open(receiver).uploadedRequest();
  setPosition(notice.initThrough(), db.number);
  notice.send().wait(wait);
  expect(log.notices == 1 && piece(a, "12", 1).wait(wait) == R::REFUSED &&
      piece(b, "21", 1).wait(wait) == R::REFUSED && log.records.empty(), "late tail after coverage");
  auto stale = open(receiver);
  reject(piece(stale, "12", 0, 5).ignoreResult(), wait);
  expect(log.calls == 4, "forwarded an unrelated position");
}

void admissionWait(kj::WaitScope& wait) {
  for (bool notice: {true, false}) {
    for (bool disconnect: {true, false}) {
      Partner log;
      unsigned asked = 0, dropped = 0;
      auto gate = kj::newPromiseAndFulfiller<void>();
      log.prepare = [&](PartnerPosition pos, std::optional<uint64_t> bytes) {
        ++asked;
        KJ_REQUIRE(pos.database == db && pos.term == term && pos.shard == shard.number && pos.through == 2);
        KJ_REQUIRE((notice ? !bytes : bytes == 1));
        return gate.promise.then([&]() -> kj::Own<void> {
          return kj::heap(kj::defer([&] { ++dropped; }));
        });
      };
      auto receiver = log.receiver();
      auto sink = open(receiver);
      auto deliver = [&]() -> kj::Promise<void> {
        if (!notice) return piece(sink, "1", 0).ignoreResult();
        auto call = sink.uploadedRequest();
        setPosition(call.initThrough(), db.number);
        return call.send().ignoreResult();
      };
      auto pending = deliver();
      expect(!pending.poll(wait) && asked == 1 && !log.calls && !log.notices, "delivery outran admission");
      if (disconnect) receiver.disconnect();
      else log.live = false;
      gate.fulfiller->fulfill();
      reject(kj::mv(pending), wait);
      expect(!log.calls && !log.notices && dropped == 1, "stale approval reached the journal");
    }
  }

  Partner log;
  log.hold = true;
  unsigned dropped = 0;
  log.prepare = [&](PartnerPosition, std::optional<uint64_t>) -> kj::Promise<kj::Own<void>> {
    return kj::Own<void>(kj::heap(kj::defer([&] { ++dropped; })));
  };
  auto receiver = log.receiver();
  auto sink = open(receiver);
  auto ack = piece(sink, "1", 0);
  expect(!ack.poll(wait) && log.calls == 1 && !dropped, "lost admission during flush");
  log.gate.fulfiller->fulfill();
  expect(ack.wait(wait) == rpc::AppendResult::CONFIRMED && dropped == 1, "leaked admission after flush");
}

void withdrawnReply(kj::WaitScope& wait) {
  for (bool removed: {true, false}) {
    Partner log;
    log.hold = true;
    auto gate = kj::newPromiseAndFulfiller<bool>();
    unsigned checks = 0;
    log.admitted = [&](PartnerPosition pos, PartnerReply::Status result) {
      KJ_REQUIRE(result == PartnerReply::FLUSHED);
      ++checks;
      KJ_REQUIRE(pos.database == db && pos.term == term && pos.through == 2);
      return kj::mv(gate.promise);
    };
    auto receiver = log.receiver();
    auto sink = open(receiver);
    auto pending = piece(sink, "1", 0);
    expect(!pending.poll(wait) && log.diskBytes && !checks, "admission sampled before the flush");
    log.gate.fulfiller->fulfill();
    expect(!pending.poll(wait) && checks == 1 && !log.diskBytes, "answered before the final admission check");
    if (!removed) receiver.disconnect();
    gate.fulfiller->fulfill(!removed);
    expect(pending.wait(wait) == rpc::AppendResult::REFUSED && log.records.size() == 1,
        "acknowledged a withdrawn registration or changed the durable record");
  }
}

void sessionIdentity(kj::WaitScope& wait) {
  Partner log;
  auto receiver = log.receiver();
  reject(kj::evalLater([&] { open(receiver, std::string(32, 'b')); }), wait);
  reject(kj::evalLater([&] { open(receiver, expected.clusterId + std::string("\0x", 2)); }), wait);
  reject(kj::evalLater([&] { open(receiver, expected.clusterId, "other"); }), wait);
  reject(kj::evalLater([&] { open(receiver, expected.clusterId, "owner", 16); }), wait);
  for (auto invalid: {PeerIdentity{{"owner", std::string(32, 'b'), {}}, 15},
           PeerIdentity{{"owner", expected.clusterId, {}, state::MemberFeatures::TOOL}, 15}}) {
    log.ownerSession = invalid;
    auto wrong = log.receiver();
    reject(kj::evalLater([&] { open(wrong); }), wait);
  }
  expect(!log.accepted && !log.calls, "checked an unrelated sender against the live log");
  open(receiver);
  expect(log.accepted == 1, "lost the original connection identity");
}

void partnerReplies(kj::WaitScope& wait) {
  using R = rpc::AppendResult;
  Partner log;
  std::optional<PartnerReply::Status> replyKind;
  log.admitted = [&](PartnerPosition, PartnerReply::Status result) -> kj::Promise<bool> {
    replyKind = result;
    return true;
  };
  auto receiver = log.receiver();
  log.accept = false;
  reject(kj::evalLater([&] { open(receiver); }), wait);
  log.accept = true;
  auto incomplete = open(receiver).appendRequest();
  incomplete.initPart().initPosition().initShard().setNamespaceId("incomplete");
  reject(incomplete.send().ignoreResult(), wait);
  expect(!log.checks, "used malformed identity for a session lookup");
  PartnerPosition pos{db, shard.number, term, 0};
  log.reply = PartnerReply{PartnerReply::OUT_OF_ORDER, {}, pos};
  auto resume = open(receiver);
  expect(piece(resume, "1", 0).wait(wait) == R::RESUME_FROM && replyKind == PartnerReply::OUT_OF_ORDER,
      "treated a gap as a vote");
  // Only a full disk is named. The other end tells the operator whose it is.
  for (auto status: {PartnerReply::FULL, PartnerReply::DISK_FULL}) {
    log.reply = PartnerReply{status, {}};
    auto sink = open(receiver);
    std::string why;
    expect(piece(sink, "1", 0, db.number, &why).wait(wait) == R::REFUSED &&
        (why == DISK_FULL.cStr()) == (status == PartnerReply::DISK_FULL), "wrong reason of a refusal");
  }
  auto invalid = [&](PartnerReply reply) {
    log.reply = reply;
    auto sink = open(receiver);
    reject(piece(sink, "1", 0).ignoreResult(), wait);
  };
  invalid({PartnerReply::FLUSHED, {}});
  invalid({PartnerReply::FLUSHED, pos});
  pos.through = 2;
  invalid({PartnerReply::OUT_OF_ORDER, {}, pos});
  ++pos.term;
  invalid({PartnerReply::FLUSHED, pos});
  auto notice = open(receiver).uploadedRequest();
  setPosition(notice.initThrough(), 5);
  reject(notice.send().ignoreResult(), wait);
  expect(!log.notices, "forwarded an unrelated upload");
}

void delayed(kj::WaitScope& wait) {
  using R = rpc::AppendResult;
  for (bool disconnect: {false, true}) {
    Partner log;
    auto receiver = log.receiver();
    log.hold = true;
    auto old = open(receiver);
    auto pending = piece(old, "1", 0);
    expect(!pending.poll(wait) && log.calls == 1, "missing held append");
    reject(piece(old, "1", 0).ignoreResult(), wait);
    expect(log.calls == 1, "forwarded concurrent pieces on one sink");
    old = nullptr;
    if (disconnect) receiver.disconnect();
    expect(log.released == unsigned(disconnect), "wrong lifetime of outstanding sink");
    expect(log.diskBytes == 1, "lost a pending disk charge when its sink disappeared");
    log.hold = false;
    auto replacement = log.receiver();
    auto fresh = open(replacement);
    expect(piece(fresh, "21", 0).wait(wait) == R::PENDING && log.inputs[0] != log.inputs[1],
        "recycled attempt before old callback");
    log.live = disconnect;
    log.gate.fulfiller->fulfill();
    expect(pending.wait(wait) == R::REFUSED && log.released == 1, "delivered an expired flush");
    expect(!log.diskBytes, "settled disk write still charged");
    log.live = true;
    expect(piece(fresh, "21", 1).wait(wait) == R::CONFIRMED && log.records.back() == "21",
        "old callback affected a new send");
  }
}

}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  generations(wait);
  secondStart(wait);
  lossScopes(wait);
  dropSink(wait);
  overlap(wait);
  uploadNotices(wait);
  replaced(wait);
  cancelFromReply(wait);
  replies(wait);
  cancelQueuedReply(wait);
  interleave(wait);
  coverage(wait);
  admissionWait(wait);
  withdrawnReply(wait);
  sessionIdentity(wait);
  partnerReplies(wait);
  delayed(wait);
}
