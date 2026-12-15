#include "owner-restart.h"
#include "owner-files.h"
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
  RetainedPut(UploadStore& store, OwnerRestart::Holder& holder, const TermRecord& old,
      const FileKey& target, std::function<bool()> live, const OwnerRestart::Work& work)
      : store(store), holder(holder), old(old), target(target), live(std::move(live)), work(work) {}

  kj::Promise<CreateResult> createSmallLog(FileKey file, std::string bytes) override {
    KJ_REQUIRE(file == target && live());
    CreateResult result;
    co_await holder.dispatch(old, OwnerRestart::Holder::Operation::UPLOAD,
        [&](TermRecord verified) -> kj::Promise<void> {
      KJ_REQUIRE(verified == old && live());
      result = co_await store.createSmallLog(file, std::move(bytes));
    });
    if (result.created && work.afterPut) co_await work.afterPut(file);
    co_return result;
  }
  kj::Promise<std::optional<ListedObject>> probe(FileKey file) override {
    KJ_REQUIRE(file == target && live());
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
  UploadStore& store;
  OwnerRestart::Holder& holder;
  const TermRecord& old;
  const FileKey& target;
  std::function<bool()> live;
  const OwnerRestart::Work& work;
};

// A retained commit has already passed admission. It cannot be handed to
// the uploader until we have verified its predecessor, recovered its
// original charge and synced possible exposure of this exact record.
class RetainedRoot final: public RecoveryPublisher, public UploadSource {
public:
  RetainedRoot(const Commit& entry, const VerifiedHistory& prefix, SubmitOwnerFile submit,
      std::function<bool()> live)
      : entry(entry), prefix(prefix), submit(std::move(submit)), live(std::move(live)),
        charge{entry.database, entry.term, entry.number, ownerRecordBytes(entry.payload.frames.size())},
        file{entry.database, {File::SMALL_LOG, entry.number, entry.number, entry.term}} {
    KJ_REQUIRE(!entry.database.number && prefix.database() == entry.database && entry.number &&
        entry.number - 1 == prefix.plan().through && prefix.checksum() == entry.preChecksum,
        "unrelated predecessor of recovered write");
  }

  kj::Promise<PrefixEvidence> publishable(UploadRecord record) override {
    KJ_REQUIRE(record == charge && live());
    return PrefixEvidence{true, false};
  }
  kj::Promise<void> persistExposure(UploadRecord record) override {
    KJ_REQUIRE(record == charge && live());
    auto reply = co_await submit(RetainedCommit{entry.number, true});
    const auto& reread = reply->retained.value();
    KJ_REQUIRE(live() && reply->evidence.exposed >= entry.number &&
        reply->evidence.published == entry.number - 1 && reread.preChecksum == entry.preChecksum &&
        reread.postChecksum == entry.postChecksum && reread.payload.unixMs == entry.payload.unixMs &&
        reread.payload.pageSize == entry.payload.pageSize && reread.payload.frames == entry.payload.frames &&
        reread.payload.alarmDueUnixMs == entry.payload.alarmDueUnixMs, "changed owner commit");
    exposed = true;
  }

  uint64_t monotonicMs() const override { return 0; }  // No periodic work on this uploader.
  bool leaseValid(Term term) const override { return term == entry.term && live(); }
  bool cutAnswered(const Database& db, Term term) const override {
    // A durable registered owner record follows preparation of the
    // answered cut. The worker has replayed its chain or covering snapshot.
    return db == entry.database && leaseValid(term) && exposed;
  }
  bool prefixInBucket(const Database& db, Term term, uint64_t through) const override {
    return cutAnswered(db, term) && through == prefix.plan().through;
  }
  kj::Promise<void> ensureHint(AlarmHint hint) override {
    KJ_REQUIRE(live() && sent == hint, "missing recovered alarm hint");
    return kj::READY_NOW;
  }
  void commits(const FileKey& wanted, const std::function<void(const Commit&)>& consume) override {
    KJ_REQUIRE(wanted == file && live() && exposed);
    consume(entry);
  }
  uint64_t chainChecksum(const Database& db, uint64_t number) override {
    KJ_REQUIRE(db == entry.database && number == prefix.plan().through);
    return prefix.checksum();
  }
  uint32_t chainPageSize(const Database& db, uint64_t number) override {
    KJ_REQUIRE(db == entry.database && number && number == prefix.plan().through);
    return prefix.boundary().value().pageSize;
  }
  void published(const FileKey& accepted) override {
    KJ_REQUIRE(accepted == file && live() && !answered);
    answered = true;
  }
  std::optional<std::string> localLog(const FileKey&) override { return {}; }
  void cacheLog(const FileKey&, std::string) override {}
  void evictLog(const FileKey&) override {}
  bool abandoned(const MultipartCandidate&) const override { return false; }
  kj::Promise<bool> latest(Term) override { KJ_UNREACHABLE; }
  void snapshot(const Database&, const std::function<void(const ltx::Header&, const ltx::Pages&)>&) override {
    KJ_UNREACHABLE;
  }

private:
  const Commit& entry;
  const VerifiedHistory& prefix;
  SubmitOwnerFile submit;
  std::function<bool()> live;
  bool exposed = false;

public:
  UploadRecord charge;
  FileKey file;
  std::optional<AlarmHint> sent;
  bool answered = false;
};

}  // namespace

kj::Promise<void> OwnerRestart::publishRoot(Handover::Stream stream, bool onlyTerm) {
  auto& db = stream.database;
  auto term = stream.term;
  KJ_REQUIRE(!db.number && db.object.namespaceId == old.shard.namespaceId &&
      shardOf(db.object.objectId, grant.record.shards) == old.shard.number &&
      term == (Term{WRITE_GENERATION, old.number}) && stream.through, "wrong root at handover");
  auto live = [&] {
    return leaseValid() && !claim.revocations->isNamespaceDeleted(old.shard.namespaceId);
  };
  auto local = [&](OwnerAction action) {
    KJ_REQUIRE(live());
    return grant.node->port.ownerFiles(std::make_shared<const OwnerFileJob>(OwnerFileJob{
        grant.local, epoch, grant.record, db, term, old.shard.number, std::move(action)}));
  };
  auto budget = grant.uploadBudget();
  auto evidence = co_await frozen->read(db, term);
  KJ_REQUIRE(live() && !evidence.settled && evidence.published <= stream.through &&
      evidence.exposed <= stream.through, "unexpected root settlement");
  KJ_REQUIRE(work.policy.singleRequestBytes, "missing old owner upload policy");
  auto attempt = std::make_shared<const Database>(db);
  auto capture = [&]() -> kj::Promise<std::shared_ptr<const PriorHistory>> {
    ReplayJob job{db, term, grant.local, epoch, attempt};
    job.prior = true;
    auto reply = co_await grant.node->port.stageDatabase(std::make_shared<const ReplayJob>(std::move(job)));
    KJ_REQUIRE(live() && reply->prior && reply->prior->history.database() == db &&
        reply->prior->history.plan().through >= evidence.published &&
        reply->prior->history.plan().through <= stream.through, "wrong restart replay boundary");
    co_return reply->prior;
  };
  auto formatBody = state::formatOnlyBody(grant.node->peers.bucket().format);
  auto hints = makeHintStore(grant.objects, formatBody, live, grant.record.shards, claim.revocations);
  auto uploads = makeUploadStore(grant.objects, formatBody);
  auto prefix = co_await capture();
  for (;;) {
    auto& plan = prefix->history.plan();
    if (plan.through > evidence.published) {
      // This also reconciles a lost PUT reply. Use only files on the
      // verified chain and match the stored endpoint before trimming.
      auto record = co_await local(RetainedCommit{plan.through, false});
      KJ_REQUIRE(record->retained->postChecksum == prefix->history.checksum() &&
          record->retained->payload.pageSize == prefix->history.boundary().value().pageSize,
          "different uploaded owner suffix");
    }
    auto cover = [&](File file) -> kj::Promise<void> {
      if (file.term != term) co_return;
      FileKey accepted{db, file};
      if (file.end > evidence.published) {
        KJ_REQUIRE(file.start - 1 <= evidence.published && file.end <= evidence.exposed,
            "unproven recovered publication");
        evidence = (co_await local(OwnerCoverage{accepted, evidence.published}))->evidence;
      }
      // A cancelled worker reply may already have saved the endpoint.
      budget->covered(accepted);
    };
    if (plan.snapshot) co_await cover(*plan.snapshot);
    for (auto& file: plan.logs) co_await cover(file);
    KJ_REQUIRE(live() && evidence.published == plan.through, "gap in recovered coverage");
    if (plan.through == stream.through) break;

    auto record = co_await local(RetainedCommit{plan.through + 1, false});
    const auto& entry = record->retained.value();
    // The source borrows this verified predecessor until the writer
    // has been destroyed, including during cancellation.
    auto predecessor = prefix;
    RetainedRoot source(entry, predecessor->history, local, live);
    RecordBorrows borrows;
    auto borrow = co_await borrowRecovered(borrows, *budget, source.charge, source);
    if (auto due = entry.payload.alarmDueUnixMs) {
      AlarmHint hint{old.shard, db.object.objectId, term, entry.number, *due};
      co_await holder->dispatch(old, Holder::Operation::UPLOAD, [&](TermRecord verified) {
        KJ_REQUIRE(verified == old && live());
        return hints->createOnce(hint);
      });
      source.sent = hint;
    }
    RetainedPut put(*uploads, *holder, old, source.file, live, work);
    Uploader writer(db, term, work.policy, put, source, ltx::codec(), bucketReadRules(), ltx::checksums());
    writer.firstOpen(predecessor->listing, plan);
    co_await writer.upload(source.file, {});
    KJ_REQUIRE(source.answered && live(), "unanswered retained upload");
    borrow.reset();
    co_await borrows.close();
    evidence = co_await frozen->read(db, term);
    auto refreshed = co_await capture();
    requireStorage(refreshed->history.plan().through >= entry.number, "pending recovered upload");
    prefix = std::move(refreshed);
  }
  if (onlyTerm) grant.node->pendingSizes.erase(databasePrefix(db));
}

kj::Promise<void> OwnerRestart::publishRoots() {
  // Startup debt identifies work, never evidence of completion. The
  // holder independently verifies every row after this pass.
  struct Debt { uint64_t through = 0; bool elsewhere = false; };
  std::map<std::string, Debt> roots;
  auto inventory = grant.retainedOwners();
  for (auto& record: inventory->streams) {
    auto& db = record.evidence.database;
    if (db.number || record.bytes.empty() || db.object.namespaceId != old.shard.namespaceId ||
        shardOf(db.object.objectId, grant.record.shards) != old.shard.number) continue;
    auto& due = roots[databasePrefix(db)];
    if (record.evidence.term == Term{WRITE_GENERATION, old.number}) {
      KJ_REQUIRE(!due.through && record.bytes.size() <= UINT64_MAX - record.evidence.published);
      due.through = record.evidence.published + record.bytes.size();
    } else {
      due.elsewhere = true;
    }
  }
  if (roots.empty()) co_return;
  for (size_t offset = 0;;) {
    auto page = co_await frozen->page(old, offset);
    KJ_REQUIRE(page.has_value() && offset <= page->total && page->streams.size() <= page->total - offset &&
        (!page->streams.empty() || !page->total), "unavailable owner roster");
    for (auto& stream: page->streams) {
      if (stream.database.number) continue;
      auto due = roots.find(databasePrefix(stream.database));
      if (due == roots.end() || !due->second.through) continue;
      KJ_REQUIRE(stream.through == due->second.through, "retained root boundary changed");
      co_await publishRoot(stream, !due->second.elsewhere);
      roots.erase(due);
    }
    offset += page->streams.size();
    if (offset == page->total) break;
  }
  for (auto& row: roots) KJ_REQUIRE(!row.second.through, "missing retained root");
}

}  // namespace coworkerd::data
