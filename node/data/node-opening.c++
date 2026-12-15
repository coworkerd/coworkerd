#include "node-opening.h"
#include "node-grant.h"
#include "../durable-log-port.h"

namespace coworkerd::data {

namespace {
using OpeningKey = std::pair<std::string, uint32_t>;

struct JoinedOpen {
  LocalDatabase* slot;
  std::optional<FacetName> facet;
  uint32_t pageSize;
  kj::ForkedPromise<void> work;
};
}  // namespace

// Owned by CONTROL across retries, even when the caller that chose the
// name goes away. A branch keeps the original slot and callbacks alive.
// The table holds only weak references so the last waiter can cancel.
struct OpenedShard {
  TermRecord winner;
  Term term;
  ShardOpenings cuts;
  std::map<OpeningKey, std::weak_ptr<JoinedOpen>> pending;

  OpenedShard(const TermRecord& winner, uint32_t shards)
      : winner(winner), term{WRITE_GENERATION, winner.number}, cuts(winner.shard, shards, term) {}
};

void NodeControl::releaseOpenings() {
  for (auto& [_, held]: openings) {
    held->cuts.release();
    dispatch.release(held->winner.shard, held->term);
  }
  openings.clear();
}

bool NodeControl::rotate(uint64_t epoch) {
  if (!peers.rotate(epoch)) return false;
  releaseOpenings();
  return true;
}

void NodeControl::ended(uint64_t epoch) {
  if (peers.ended(epoch)) releaseOpenings();
}

void NodeGrant::rememberOpen(const TermRecord& proposal) {
  auto& held = node->openings[{shard.namespaceId, shard.number}];
  if (held) {
    if (held->winner == proposal) return;
    KJ_REQUIRE(held->term.number < proposal.number, "stale or competing OPEN");
    held->cuts.release();
  }
  held = std::make_shared<OpenedShard>(proposal, record.shards);
}

void NodeGrant::release(Term term) {
  auto it = node->openings.find({shard.namespaceId, shard.number});
  if (it != node->openings.end() && it->second->term == term && it->second->winner.owner == local) {
    it->second->cuts.release();
    node->openings.erase(it);
  }
  node->dispatch.release(shard, term);
}

kj::Promise<void> NodeGrant::openDatabase(NodeOpen request) {
  auto it = node->openings.find({shard.namespaceId, shard.number});
  KJ_REQUIRE(live() && it != node->openings.end() && request.slot && request.prepare &&
      bool(request.db.number) == request.facet.has_value(), "missing OPEN or database binding");
  auto held = it->second;
  KJ_REQUIRE(held->winner.owner == local && held->cuts.owns(request.db, request.term) &&
      request.slot->openAndLeased(request.term), "foreign or expired opening");
  OpeningKey key{request.db.object.objectId, request.db.number};
  auto& pending = held->pending[key];
  auto opening = pending.lock();
  if (!opening) {
    // A second grant may outlive this caller. Keep the original eligibility
    // predicate and registration until all joined callers have left.
    auto copy = std::unique_ptr<NodeGrant>(new NodeGrant(node, shard, local, objects, eligible, record));
    opening = std::make_shared<JoinedOpen>(JoinedOpen{request.slot.get(), request.facet, request.emptyPageSize,
        copy->recover(held, std::move(request)).attach(std::move(copy)).fork()});
    pending = opening;
  } else {
    KJ_REQUIRE(opening->slot == request.slot.get() && opening->facet == request.facet &&
        opening->pageSize == request.emptyPageSize, "conflicting local opening");
  }
  KJ_DEFER({
    auto pos = held->pending.find(key);
    if (pos != held->pending.end() && opening.use_count() == 1 && pos->second.lock() == opening)
      held->pending.erase(pos);
  });
  co_await opening->work.addBranch();
}

kj::Promise<void> NodeGrant::recover(std::shared_ptr<OpenedShard> held, NodeOpen request) {
  const auto& db = request.db;
  auto term = request.term;
  auto alive = [&] {
    return live() && held->cuts.owns(db, term) && request.slot->openAndLeased(term);
  };
  auto termsStore = terms({.live = alive});
  std::optional<catalog::NamespaceOwner> owner;
  auto admitted = [&] {
    return alive() && owner && owner->registration == record &&
        node->dispatch.alarm(*owner, shard, term, db.object, record.tenantId);
  };
  auto latest = [&](Term expected) -> kj::Promise<bool> {
    if (expected != term || !alive() || !co_await termsStore.active(shard)) co_return false;
    if (co_await readRetirement(objects, local.nodeId, node->peers.bucket().format)) co_return false;
    if (co_await termsStore.start(shard, term.number) != Start::OPEN ||
        co_await termsStore.release(shard, term.number) ||
        co_await termsStore.latest(shard) != held->winner) co_return false;
    auto resolved = co_await node->dispatch.resolve(shard.namespaceId);
    auto current = std::get_if<catalog::NamespaceOwner>(&resolved);
    if (!current) co_return false;
    owner = std::move(*current);
    co_return admitted();
  };
  auto marker = [&]() -> kj::Promise<void> {
    co_await termsStore.checkMarker();
    KJ_REQUIRE(co_await latest(term), "inactive first open");
    if (request.facet) {
      FacetRegistry<ObjectStore> registry(objects, db.object, node->peers.bucket(), admitted);
      auto found = co_await registry.resolve(*request.facet, FacetAccess::LOOKUP);
      KJ_REQUIRE(found == db && admitted(), "changed facet binding");
    }
  };
  BucketOpenStore<ObjectStore> store(objects, *request.slot, db, term, node->peers.bucket(), latest, held->cuts);
  OpenBoundary boundary(db, term, held->cuts, *request.slot, marker, std::move(request.observe));
  auto directory = co_await boundary.select(store);
  auto cut = held->cuts.answeredCut(db);
  KJ_REQUIRE(cut.has_value() && admitted(), "missing opening cut");
  if (!request.slot->continuousSinceCut() && cut->term == term) {
    request.slot->rememberCut(*cut);
    request.slot->acknowledgeCut(*cut);
  }

  auto attempt = std::make_shared<const Database>(db);
  auto job = std::make_shared<const ReplayJob>(ReplayJob{db, term, local, node->peers.ticket(local),
      attempt, request.emptyPageSize, std::move(directory)});
  auto staged = co_await node->port.stageDatabase(job);
  KJ_REQUIRE(co_await latest(term) && admitted(), "expired database replay");
  if (db.number) {
    auto deleted = co_await store.facetDeleted({db, true});
    KJ_REQUIRE(!deleted && admitted(), "deleted during replay");
  }
  auto served = std::make_shared<bool>(false);
  auto current = [served, weak = std::weak_ptr(node), grant = std::weak_ptr(held),
      slot = std::weak_ptr(request.slot), selected = *owner, local = local, eligible = eligible,
      shard = shard, db, term] {
    auto control = weak.lock();
    auto open = grant.lock();
    auto active = slot.lock();
    return *served && control && open && active && control->peers.ready(local) && eligible() &&
        open->cuts.owns(db, term) && active->openAndLeased(term) &&
        control->dispatch.alarm(selected, shard, term, db.object, selected.registration.tenantId);
  };
  NodeImage image{staged, std::shared_ptr<ShardOpenings>(held, &held->cuts), *cut, held->winner,
      node->peers.bucket(), std::move(current)};
  image.facet = request.facet;
  co_await request.prepare(std::move(image), job->directory.objects);
  KJ_REQUIRE(admitted(), "lost database while preparing local storage");
  auto& position = staged->recovered.database;
  request.slot->save({term, position.through, position.checksum});
  co_await boundary.serve(store, staged->history, admitted);
  *served = true;
}

}  // namespace coworkerd::data
