#include "partner-round.h"

#include <kj/debug.h>

#include <utility>

namespace coworkerd::data {
namespace {

void setTerm(rpc::ShardTerm::Builder out, const Shard& shard, Term term) {
  out.setNamespaceId(shard.namespaceId.c_str());
  out.setShard(shard.number);
  out.setGeneration(term.generation);
  out.setTerm(term.number);
}

}  // namespace

kj::Promise<PartnerPage> requestFinishPage(FinishPeer& peer, const std::string& clusterId,
    const TermRecord& successor, Term previous, const std::string& cursor) {
  auto call = peer.client.finishTermRequest();
  auto sender = call.initSender();
  sender.setClusterId(clusterId.c_str());
  sender.setNodeId(successor.owner.nodeId.c_str());
  sender.setNodeEpoch(successor.owner.nodeEpoch);
  sender.setInstance(successor.instance.c_str());
  sender.setDestinationEpoch(peer.identity.epoch);
  auto request = call.initRequest();
  setTerm(request.initPrevious(), successor.shard, previous);
  setTerm(request.initSuccessor(), successor.shard, {WRITE_GENERATION, successor.number});
  request.setCursor(kj::arrayPtr(cursor.data(), cursor.size()).asBytes());

  auto response = co_await call.send();
  auto result = response.getResult();
  KJ_REQUIRE(result.isFinished(), "partner did not finish the term");
  auto page = result.getFinished();
  auto scope = page.getPrevious();
  auto ns = scope.getNamespaceId();
  PartnerPage answer{peer.identity.registration.memberId, {{ns.begin(), ns.size()}, scope.getShard()},
      {scope.getGeneration(), scope.getTerm()}, {}, {}};
  for (auto db : page.getDatabases()) {
    auto id = db.getObjectId();
    answer.databases.push_back({{answer.shard.namespaceId, {id.begin(), id.size()}}, db.getNumber()});
  }
  auto next = page.getNext().asChars();
  if (next.size()) answer.next.assign(next.begin(), next.size());
  co_return answer;
}

PartnerRound::PartnerRound(TermRecord successor, state::Bucket expected, uint32_t shardCount,
    kj::Timer& timer, kj::Duration peerTimeout, Hooks hooks)
    : PagedTermPartners([shardCount](const Object& object, const Shard& scope) {
        return object.namespaceId == scope.namespaceId && shardCount &&
            shardOf(object.objectId, shardCount) == scope.number;
      }), successor(std::move(successor)), expected(std::move(expected)), shardCount(shardCount),
      timer(timer), peerTimeout(peerTimeout), hooks(std::move(hooks)) {
  KJ_REQUIRE(bool(this->hooks.connect) != bool(this->hooks.forward), "ambiguous finish transport");
}

kj::Promise<std::optional<PartnerPage>> PartnerRound::finishPage(
    std::string id, Shard shard, Term previous, Term next, std::string cursor) {
  KJ_REQUIRE(shard == successor.shard && shard.number < shardCount &&
      previous.generation == WRITE_GENERATION && previous.number > 0 && previous < next &&
      next.generation == WRITE_GENERATION && next.number == successor.number, "invalid finish scope");
  auto check = [&] { KJ_REQUIRE(hooks.current(successor), "takeover no longer current"); };
  check();

  // A continuation stays on the original connection. On failure or
  // cancellation discard it. Never send another peer the opaque cursor.
  KJ_REQUIRE(active.insert(id).second, "overlapping finish pages for one partner");
  KJ_DEFER(active.erase(id));
  auto saved = continuations.extract(id);
  std::optional<FinishPeer> peer;
  ReadPage read;
  if (!cursor.empty()) {
    KJ_REQUIRE(!saved.empty() && saved.mapped().previous == previous &&
        saved.mapped().cursor == cursor, "unrelated partner continuation");
    peer = std::move(saved.mapped().peer);
    read = std::move(saved.mapped().read);
  } else if (id != successor.owner.nodeId && !hooks.forward) {
    try {
      peer.emplace(co_await timer.timeoutAfter(peerTimeout, hooks.connect(id)));
    } catch (const kj::Exception&) {
      co_return std::nullopt;
    }
    check();
    KJ_REQUIRE(peer->identity.matches(expected, id), "wrong partner session");
  }

  auto connected = [&] {
    return !peer || (peer->generations.compatible() && peer->current && peer->current());
  };
  if (!connected()) co_return std::nullopt;
  PartnerPage page;
  try {
    if (peer) {
      page = co_await timer.timeoutAfter(peerTimeout,
          requestFinishPage(*peer, expected.clusterId, successor, previous, cursor));
    } else if (id != successor.owner.nodeId) {
      if (cursor.empty()) read = hooks.forward(id);
      KJ_REQUIRE(bool(read), "missing partner channel");
      check();
      page = co_await timer.timeoutAfter(peerTimeout, read(previous, cursor));
    } else {
      page = co_await hooks.local(shard, previous, next, cursor);
    }
  } catch (const kj::Exception&) {
    // The partner may already have uploaded. Only a completed answer can
    // stand in for that partner, and a retry can safely ask it again.
    co_return std::nullopt;
  }
  check();
  if (!connected()) co_return std::nullopt;
  KJ_REQUIRE(page.nodeId == id && page.shard == shard && page.term == previous, "unrelated partner answer");
  KJ_REQUIRE(page.next.empty() || page.next != cursor, "stalled partner continuation");
  for (const auto& db : page.databases) {
    KJ_REQUIRE(db.object.namespaceId == shard.namespaceId &&
        shardOf(db.object.objectId, shardCount) == shard.number, "misplaced partner database");
  }
  if (!page.next.empty()) {
    continuations.emplace(id, Continuation{page.next, previous, std::move(peer), std::move(read)});
  }
  co_return std::move(page);
}

}  // namespace coworkerd::data
