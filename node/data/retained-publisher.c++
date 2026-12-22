#include "owner-restart.h"
#include "owner-handover.h"
#include "retained-put.h"
#include "replay-job.h"
#include "../durable-log-port.h"

#include <map>

namespace coworkerd::data {

kj::Promise<void> RetainedPublisher::publishDatabase(Handover::Stream stream,
    const OwnerInventory::Retained& retained, bool onlyTerm) {
  auto& db = stream.database;
  auto term = stream.term;
  KJ_REQUIRE(db.object.namespaceId == old.shard.namespaceId &&
      shardOf(db.object.objectId, grant.record.shards) == old.shard.number &&
      term == (Term{old.number}) && stream.through, "wrong database at handover");
  auto epoch = grant.node->peers.ticket(grant.local);
  auto live = [&] {
    return !epoch.expired() && grant.live() && !grant.node->revocations->isNamespaceDeleted(old.shard.namespaceId);
  };
  auto local = [&](OwnerAction action) {
    KJ_REQUIRE(live());
    return grant.node->port.ownerFiles(std::make_shared<const OwnerFileJob>(OwnerFileJob{
        grant.local, epoch, grant.record, db, term, old.shard.number, std::move(action)}));
  };
  auto budget = grant.uploadBudget();
  auto attempt = std::make_shared<const Database>(db);
  auto capture = [&]() -> kj::Promise<std::shared_ptr<const PriorHistory>> {
    ReplayJob job{db, term, grant.local, epoch, attempt};
    job.prior = true;
    auto reply = co_await grant.node->port.stageDatabase(std::make_shared<const ReplayJob>(std::move(job)));
    KJ_REQUIRE(live() && reply, "missing restart replay");
    co_return reply->prior;
  };
  auto formatBody = state::formatOnlyBody(grant.node->peers.bucket().format);
  auto hints = grant.node->revocations->makeHintStore(grant.objects, old.shard.namespaceId,
      formatBody, live, grant.record.shards);
  auto uploads = makeUploadStore(grant.objects, formatBody);
  auto hint = [&](AlarmHint value) -> kj::Promise<void> {
    co_await send([&] {
      KJ_REQUIRE(live());
      return hints->createOnce(value);
    });
  };
  RetainedPut put(*uploads, grant.objects, stream, live, send, afterPut);
  auto verifyFacet = [&](const Database& facet, const ReadPlan& plan) {
    return put.verifyFacet(facet, plan, grant.node->peers.bucket().format);
  };
  RetainedOwner recovery{*budget, put, policy, local, capture, hint, live, verifyFacet};
  co_await recovery.recover(stream, retained, frozen);
  if (onlyTerm) grant.node->pendingSizes.erase(databasePrefix(db));
}

kj::Promise<void> RetainedPublisher::publishDatabases(const OwnerInventory& inventory) {
  KJ_REQUIRE(bool(send) && grant.live() && grant.node->revocations && old.shard == grant.shard &&
      old.owner.nodeId == grant.local.nodeId && old.owner.nodeEpoch && old.owner.nodeEpoch <= grant.local.nodeEpoch &&
      frozen.shardCount == grant.record.shards, "unrelated retained publisher");
  // The debt identifies work. Completion requires independent proof.
  struct Debt { const OwnerInventory::Retained* retained = nullptr; bool elsewhere = false; };
  std::map<std::string, Debt> databases;
  for (auto& record: inventory.streams) {
    auto& db = record.evidence.database;
    if (record.bytes.empty() || db.object.namespaceId != old.shard.namespaceId ||
        shardOf(db.object.objectId, grant.record.shards) != old.shard.number) continue;
    auto& due = databases[databasePrefix(db)];
    if (record.evidence.term == Term{old.number}) {
      KJ_REQUIRE(!due.retained && record.shard == old.shard.number, "misplaced retained database");
      due.retained = &record;
    } else {
      due.elsewhere = true;
    }
  }
  if (databases.empty()) co_return;
  for (size_t offset = 0;;) {
    auto page = co_await frozen.page(old, offset);
    KJ_REQUIRE(page.has_value() && offset <= page->total && page->streams.size() <= page->total - offset &&
        (!page->streams.empty() || !page->total), "unavailable owner roster");
    for (auto& stream: page->streams) {
      auto due = databases.find(databasePrefix(stream.database));
      if (due == databases.end() || !due->second.retained) continue;
      co_await publishDatabase(stream, *due->second.retained, !due->second.elsewhere);
      databases.erase(due);
    }
    offset += page->streams.size();
    if (offset == page->total) break;
  }
  for (auto& row: databases) KJ_REQUIRE(!row.second.retained, "missing retained database");
}

}  // namespace coworkerd::data
