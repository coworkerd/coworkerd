#include "partner-round.h"

#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <stdexcept>

namespace {
using namespace coworkerd::data;
namespace state = coworkerd::state;

const state::Bucket expected{37, std::string(32, 'a')};
using NodeIds = std::vector<std::string>;

const Shard shard{std::string(64, 'a'), 3};
const Object object{shard.namespaceId, "0000000000000003" + std::string(48, 'b')};
const Term from{1, 4}, to{1, 7};
const std::string token("p\0q", 3);

void expect(bool condition, const char* message) {
  if (!condition) throw std::runtime_error(message);
}

TermRecord candidate() {
  return {shard, 7, {"self", 42}, "instance", std::string(32, 'a'), "timeout",
      50, Member{"prior", 12}, 6, {"new"}, 1};
}

enum class Fault {
  NONE, REFUSE_LAST, STALL, WRONG_TERM, WRONG_SHARD, WRONG_GENERATION, STUCK, MISPLACED,
  WRONG_NODE, NO_EPOCH, OTHER_CLUSTER, TOOL, EMPTY_ID
};

struct Trace {
  Fault fault = Fault::NONE;
  unsigned calls = 0;
  bool current = true, live = true;
  AppendGenerations generations{2, 2};
  std::function<void()> beforeReply;
  NodeIds connections;
};

// A capability with the real DataPeer wire contract. No log contents or
// legacy tail operations are available to the successor.
class Peer final: public rpc::DataPeer::Server {
public:
  explicit Peer(Trace& trace): trace(trace) {}

  kj::Promise<void> finishTerm(FinishTermContext context) override {
    ++trace.calls;
    auto sender = context.getParams().getSender();
    KJ_REQUIRE(sender.getNodeId() == "self" && sender.getNodeEpoch() == 42 &&
        sender.getInstance() == "instance" && sender.getClusterId() == expected.clusterId.c_str() &&
        sender.getDestinationEpoch() == 93);
    auto request = context.getParams().getRequest();
    auto old = request.getPrevious(), next = request.getSuccessor();
    for (auto scope : {old, next}) {
      KJ_REQUIRE(scope.getNamespaceId() == shard.namespaceId.c_str() && scope.getShard() == shard.number &&
          scope.getGeneration() == 1);
    }
    KJ_REQUIRE(old.getTerm() == 4 && next.getTerm() == 7);
    auto cursor = request.getCursor().asChars();
    bool last = cursor.size() != 0;
    KJ_REQUIRE(!last || std::string(cursor.begin(), cursor.size()) == token);
    if (trace.fault == Fault::STALL) return kj::NEVER_DONE;
    auto result = context.getResults().initResult();
    if (last && trace.fault == Fault::REFUSE_LAST) {
      result.setRefused("unavailable");
      return kj::READY_NOW;
    }
    if (trace.beforeReply) trace.beforeReply();
    auto page = result.initFinished();
    page.setPrevious(old);
    if (trace.fault == Fault::WRONG_TERM) page.getPrevious().setTerm(5);
    if (trace.fault == Fault::WRONG_GENERATION) page.getPrevious().setGeneration(2);
    if (trace.fault == Fault::WRONG_SHARD) page.getPrevious().setShard(4);
    auto db = page.initDatabases(1)[0];
    db.setObjectId(trace.fault == Fault::MISPLACED ? std::string(64, '0').c_str() : object.objectId.c_str());
    db.setNumber(last ? 0 : 19);
    if (!last || trace.fault == Fault::STUCK) page.setNext(kj::arrayPtr(token.data(), token.size()).asBytes());
    return kj::READY_NOW;
  }

private:
  Trace& trace;
};

struct Case {
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  Trace trace;
  PartnerRound::Hooks hooks{
    [this](const TermRecord& candidate) { return trace.current && candidate.number == 7; },
    [](Shard scope, Term old, Term next, std::string cursor) -> kj::Promise<PartnerPage> {
      KJ_REQUIRE(scope == shard && old == from && next == to && cursor.empty());
      return PartnerPage{"self", scope, old, {{object, 11}}, {}};
    },
    [this](std::string id) -> kj::Promise<FinishPeer> {
      trace.connections.push_back(id);
      if (id == "absent") return KJ_EXCEPTION(DISCONNECTED, "connection failed");
      if (trace.fault == Fault::WRONG_NODE) id = "another";
      state::MemberFeatures peer{id, expected.clusterId, {}};
      if (trace.fault == Fault::OTHER_CLUSTER) peer.clusterId[0] = 'b';
      if (trace.fault == Fault::TOOL) peer.role = state::MemberFeatures::TOOL;
      return FinishPeer{{peer, trace.fault == Fault::NO_EPOCH ? 0u : 93u}, kj::heap<Peer>(trace),
          trace.generations, [this] { return trace.live; }};
    }
  };

  PartnerRound round() {
    return PartnerRound(candidate(), expected, 1024, timer, 2 * kj::SECONDS, hooks);
  }
};

using Reply = kj::Promise<std::optional<PartnerPage>>;

void reject(Reply reply, kj::WaitScope& wait) {
  try {
    reply.wait(wait);
  } catch (const kj::Exception&) {
    return;
  }
  throw std::runtime_error("accepted an invalid or stale reply");
}

void localAndRemote(kj::WaitScope& wait) {
  Case test;
  auto round = test.round();
  expect(!round.finishPage("absent", shard, from, to, {}).wait(wait), "unreachable peer answered");
  auto first = round.finishPage("peer", shard, from, to, {}).wait(wait);
  expect(first && first->databases == std::vector<Database>{{object, 19}} && first->next == token,
      "lost a facet or opaque cursor");
  auto last = round.finishPage("peer", shard, from, to, first->next).wait(wait);
  expect(last && last->databases == std::vector<Database>{{object, 0}} && last->next.empty(),
      "lost the root database");
  auto local = round.finishPage("self", shard, from, to, {}).wait(wait);
  expect(local && local->databases == std::vector<Database>{{object, 11}}, "local partner not consulted");
  expect(test.trace.connections == NodeIds{"absent", "peer"} && test.trace.calls == 2,
      "used another session or sent the local request over the network");
}

void concurrentPages(kj::WaitScope& wait) {
  Case test;
  auto round = test.round();
  auto old = candidate();
  old.number = from.number;
  old.partners = {"first", "second", "self"};
  auto hold = kj::newPromiseAndFulfiller<void>();
  unsigned facets = 0, roots = 0;
  NodeIds finished;
  auto pending = round.finish(old, candidate(),
      [&](Shard scope, Term term, std::vector<Database> dbs) -> kj::Promise<void> {
        expect(scope == shard && term == to && dbs.size() == 1, "unrelated hints");
        if (dbs[0].number == 19 && !facets++) return kj::mv(hold.promise);
        if (!dbs[0].number) ++roots;
        return kj::READY_NOW;
      }, [&](const std::string& id, bool complete) {
        expect(complete, "lost concurrent answer");
        finished.push_back(id);
      });
  expect(!pending.poll(wait) && facets == 2 && roots == 1 && finished.size() == 2 &&
      test.trace.calls == 3, "one partner blocked the other");
  hold.fulfiller->fulfill();
  pending.wait(wait);
  std::sort(finished.begin(), finished.end());
  expect(finished == old.partners && roots == 2 && test.trace.calls == 4 &&
      test.trace.connections == NodeIds{"first", "second"}, "lost an independent continuation");
}

void sessionChanges(kj::WaitScope& wait) {
  for (auto generations: {AppendGenerations{1, 1}, AppendGenerations{2, 1}, AppendGenerations{2, 3}}) {
    Case test;
    test.trace.generations = generations;
    auto round = test.round();
    expect(!round.finishPage("peer", shard, from, to, {}).wait(wait) && !test.trace.calls,
        "sent finish before checking generation");
  }
  for (bool atReply: {false, true}) {
    Case test;
    auto round = test.round();
    auto page = round.finishPage("peer", shard, from, to, {}).wait(wait);
    if (atReply) test.trace.beforeReply = [&] { test.trace.live = false; };
    else test.trace.live = false;
    expect(page && !round.finishPage("peer", shard, from, to, page->next).wait(wait) &&
        test.trace.calls == (atReply ? 2u : 1u), "used an expired finish session");
  }
  Case test;
  auto round = test.round();
  test.trace.fault = Fault::STALL;
  {
    auto pending = round.finishPage("peer", shard, from, to, {});
    expect(!pending.poll(wait), "unexpected answer");
    auto overlap = round.finishPage("peer", shard, from, to, {});
    expect(overlap.poll(wait) && test.trace.connections.size() == 1 && test.trace.calls == 1,
        "opened a second page while the first was pending");
    reject(kj::mv(overlap), wait);
  }
  test.trace.fault = Fault::NONE;
  expect(round.finishPage("peer", shard, from, to, {}).wait(wait).has_value(),
      "cancellation left a busy partner");
}

void unavailable(kj::WaitScope& wait) {
  Case test;
  auto round = test.round();
  test.trace.fault = Fault::REFUSE_LAST;
  auto page = round.finishPage("peer", shard, from, to, {}).wait(wait);
  expect(page && !page->next.empty(), "missing first page");
  expect(!round.finishPage("peer", shard, from, to, token).wait(wait), "partial answer counted");
  reject(round.finishPage("peer", shard, from, to, token), wait);
  test.trace.fault = Fault::STALL;
  auto pending = round.finishPage("peer", shard, from, to, {});
  expect(!pending.poll(wait) && test.trace.calls == 3, "stalled partner answered");
  test.timer.advanceTo(test.timer.now() + 2 * kj::SECONDS);
  expect(pending.poll(wait) && !pending.wait(wait), "stalled peer blocked the next answer");
  test.trace.fault = Fault::NONE;
  expect(round.finishPage("peer", shard, from, to, {}).wait(wait).has_value(), "could not start again");

  Case stalled;
  stalled.hooks.connect = [](std::string) -> kj::Promise<FinishPeer> { return kj::NEVER_DONE; };
  auto dialing = stalled.round();
  auto dial = dialing.finishPage("peer", shard, from, to, {});
  expect(!dial.poll(wait), "unconnected partner answered");
  stalled.timer.advanceTo(stalled.timer.now() + 2 * kj::SECONDS);
  expect(dial.poll(wait) && !dial.wait(wait), "stalled dial blocked the next partner");
}

void invalidPages(kj::WaitScope& wait) {
  for (auto fault : {Fault::WRONG_NODE, Fault::NO_EPOCH, Fault::OTHER_CLUSTER, Fault::TOOL, Fault::EMPTY_ID}) {
    Case test;
    test.trace.fault = fault;
    auto round = test.round();
    reject(round.finishPage(fault == Fault::EMPTY_ID ? "" : "peer", shard, from, to, {}), wait);
    expect(test.trace.calls == 0, "sent finish on an unrelated partner session");
  }
  for (auto fault : {Fault::WRONG_TERM, Fault::WRONG_GENERATION, Fault::WRONG_SHARD,
            Fault::MISPLACED, Fault::STUCK}) {
    Case test;
    test.trace.fault = fault;
    auto round = test.round();
    std::string cursor;
    if (fault == Fault::STUCK) {
      auto page = round.finishPage("peer", shard, from, to, {}).wait(wait);
      expect(page && !page->next.empty(), "missing continuation");
      cursor = page->next;
    }
    reject(round.finishPage("peer", shard, from, to, cursor), wait);
  }
  for (unsigned change = 0; change < 4; ++change) {
    Case test;
    auto round = test.round();
    auto page = round.finishPage("peer", shard, from, to, {}).wait(wait);
    expect(page && page->next == token, "missing cursor");
    reject(round.finishPage(change == 0 ? "another" : "peer", shard,
        change == 1 ? Term{1, 3} : from, change == 2 ? Term{1, 8} : to,
        change == 3 ? "p" : token), wait);
    expect(test.trace.calls == 1, "sent a cursor to the wrong session or term");
  }
  Case test;
  auto round = test.round();
  reject(round.finishPage("peer", shard, to, to, {}), wait);
  reject(round.finishPage("peer", shard, {1, 0}, to, {}), wait);
  reject(round.finishPage("peer", shard, {0, 4}, to, {}), wait);
  reject(round.finishPage("peer", shard, from, {2, 7}, {}), wait);
  reject(round.finishPage("peer", {shard.namespaceId, 4}, from, to, {}), wait);
  expect(test.trace.connections.empty(), "contacted a peer for an ineligible term");
}

// Every order of two delayed boundaries and revocation. The local partner
// may receive its reply before or after the guard first checks authority.
void lateAnswers(kj::WaitScope& wait) {
  enum Event { START, PAGE, REVOKE };
  std::array order{START, PAGE, REVOKE};
  do {
    Case test;
    auto reply = kj::newPromiseAndFulfiller<PartnerPage>();
    bool called = false;
    test.hooks.local = [&](Shard, Term, Term, std::string) {
      called = true;
      return kj::mv(reply.promise);
    };
    auto round = test.round();
    std::optional<Reply> pending;
    bool ready = false;
    for (auto event : order) {
      if (event == START) {
        pending.emplace(round.finishPage("self", shard, from, to, {}));
        expect(called == test.trace.current, "started an expired local finish");
      } else if (event == PAGE) {
        reply.fulfiller->fulfill(PartnerPage{"self", shard, from, {{object, 0}}, {}});
        ready = true;
      } else {
        test.trace.current = false;
      }
      if (!pending) continue;
      expect(pending->poll(wait) == (ready || !called), "answered before the partner finished");
      if (ready || !called) {
        if (test.trace.current) expect(pending->wait(wait).has_value(), "lost a current answer");
        else reject(kj::mv(*pending), wait);
        pending.reset();
      }
    }
  } while (std::next_permutation(order.begin(), order.end()));

  Case test;
  auto connection = kj::newPromiseAndFulfiller<FinishPeer>();
  test.hooks.connect = [&](std::string) { return kj::mv(connection.promise); };
  auto round = test.round();
  auto pending = round.finishPage("peer", shard, from, to, {});
  expect(!pending.poll(wait), "answered before connection");
  test.trace.current = false;
  PeerIdentity identity{{"peer", expected.clusterId, {}}, 93};
  connection.fulfiller->fulfill(FinishPeer{identity, kj::heap<Peer>(test.trace), {2, 2}, [] { return true; }});
  reject(kj::mv(pending), wait);
  expect(test.trace.calls == 0, "sent finish after losing the candidate");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  localAndRemote(wait);
  concurrentPages(wait);
  sessionChanges(wait);
  unavailable(wait);
  invalidPages(wait);
  lateAnswers(wait);
}
