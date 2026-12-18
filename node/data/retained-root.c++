#include "owner-restart.h"
#include "owner-handover.h"
#include "replay-job.h"
#include "../durable-log-port.h"

#include <map>

namespace coworkerd::data {
namespace {

// The encoder can suspend between reading a record and dispatching a
// conditional PUT. Authorize that PUT after encoding and the hint, at
// the only write boundary this old-term adapter exposes.
class RetainedPut final: public UploadStore {
public:
  RetainedPut(UploadStore& store, const RetainedPublisher& publisher,
      const Handover::Stream& target, std::function<bool()> live)
      : store(store), publisher(publisher), target(target), live(std::move(live)) {}

  kj::Promise<CreateResult> createSmallLog(FileKey file, std::string bytes) override {
    check(file);
    CreateResult result;
    co_await publisher.send([&]() -> kj::Promise<void> {
      KJ_REQUIRE(live());
      result = co_await store.createSmallLog(file, std::move(bytes));
    });
    if (result.created && publisher.afterPut) co_await publisher.afterPut(file);
    co_return result;
  }
  kj::Promise<std::optional<ListedObject>> probe(FileKey file) override {
    check(file);
    return store.probe(std::move(file));
  }

  kj::Promise<ObjectListingPage> list(Database, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<ListedObject>> replacement(FileKey) override { KJ_UNREACHABLE; }
  kj::Promise<std::string> range(FileKey, uint64_t, uint64_t, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<std::string> begin(FileKey) override { KJ_UNREACHABLE; }
  kj::Promise<std::string> part(FileKey, std::string, uint32_t, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<void> complete(FileKey, std::string, std::vector<std::string> etags) override { KJ_UNREACHABLE; }
  kj::Promise<bool> abort(FileKey, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<MultipartCandidates> multipart(Database, std::string,
      std::string) override { KJ_UNREACHABLE; }
  kj::Promise<void> remove(FileKey) override { KJ_UNREACHABLE; }
  kj::Promise<CreateResult> markFacetIntent(FacetIntentKey) override { KJ_UNREACHABLE; }
  kj::Promise<bool> facetIntentPresent(FacetIntentKey) override { KJ_UNREACHABLE; }
  kj::Promise<void> removeFacetIntent(FacetIntentKey) override { KJ_UNREACHABLE; }
  kj::Promise<CreateResult> markFacetDeleted(FacetKey) override { KJ_UNREACHABLE; }
  kj::Promise<bool> facetDeleted(FacetKey) override { KJ_UNREACHABLE; }
  kj::Promise<void> removeFacetObject(Database, std::string) override { KJ_UNREACHABLE; }

private:
  void check(const FileKey& file) const {
    KJ_REQUIRE(live() && file.database == target.database && file.file.term == target.term &&
        file.file.kind == File::SMALL_LOG && file.file.start && file.file.start <= file.file.end &&
        file.file.end <= target.through, "outside retained root");
  }
  UploadStore& store;
  const RetainedPublisher& publisher;
  const Handover::Stream& target;
  std::function<bool()> live;
};

}  // namespace

kj::Promise<void> RetainedPublisher::publishRoot(Handover::Stream stream,
    const OwnerInventory::Retained& retained, bool onlyTerm) {
  auto& db = stream.database;
  auto term = stream.term;
  KJ_REQUIRE(!db.number && db.object.namespaceId == old.shard.namespaceId &&
      shardOf(db.object.objectId, grant.record.shards) == old.shard.number &&
      term == (Term{WRITE_GENERATION, old.number}) && stream.through, "wrong root at handover");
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
  RetainedPut put(*uploads, *this, stream, live);
  RetainedOwner recovery{*budget, put, policy, local, capture, hint, live};
  co_await recovery.recover(stream, retained, frozen);
  if (onlyTerm) grant.node->pendingSizes.erase(databasePrefix(db));
}

kj::Promise<void> RetainedPublisher::publishRoots(const OwnerInventory& inventory) {
  KJ_REQUIRE(bool(send) && grant.live() && grant.node->revocations && old.shard == grant.shard &&
      old.owner.nodeId == grant.local.nodeId && old.owner.nodeEpoch && old.owner.nodeEpoch <= grant.local.nodeEpoch &&
      frozen.shardCount == grant.record.shards, "unrelated retained publisher");
  // The debt identifies work. Completion requires independent proof.
  struct Debt { const OwnerInventory::Retained* retained = nullptr; bool elsewhere = false; };
  std::map<std::string, Debt> roots;
  for (auto& record: inventory.streams) {
    auto& db = record.evidence.database;
    if (db.number || record.bytes.empty() || db.object.namespaceId != old.shard.namespaceId ||
        shardOf(db.object.objectId, grant.record.shards) != old.shard.number) continue;
    auto& due = roots[databasePrefix(db)];
    if (record.evidence.term == Term{WRITE_GENERATION, old.number}) {
      KJ_REQUIRE(!due.retained && record.shard == old.shard.number, "misplaced retained root");
      due.retained = &record;
    } else {
      due.elsewhere = true;
    }
  }
  if (roots.empty()) co_return;
  for (size_t offset = 0;;) {
    auto page = co_await frozen.page(old, offset);
    KJ_REQUIRE(page.has_value() && offset <= page->total && page->streams.size() <= page->total - offset &&
        (!page->streams.empty() || !page->total), "unavailable owner roster");
    for (auto& stream: page->streams) {
      if (stream.database.number) continue;
      auto due = roots.find(databasePrefix(stream.database));
      if (due == roots.end() || !due->second.retained) continue;
      co_await publishRoot(stream, *due->second.retained, !due->second.elsewhere);
      roots.erase(due);
    }
    offset += page->streams.size();
    if (offset == page->total) break;
  }
  for (auto& row: roots) KJ_REQUIRE(!row.second.retained, "missing retained root");
}

}  // namespace coworkerd::data
