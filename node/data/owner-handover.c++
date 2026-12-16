#include "owner-handover.h"
#include "replay-job.h"

namespace coworkerd::data {
namespace {

using Record = std::shared_ptr<const OwnerFileReply>;

void checkJournal(const Handover::Stream& stream, const OwnerEvidence& saved) {
  saved.requireStream(stream.database, stream.term);
  KJ_REQUIRE(saved.registered && !saved.settled && saved.published <= stream.through &&
      saved.exposed <= stream.through, "unexpected root settlement");
}

const Commit& checkRecord(const Record& reply, const Handover::Stream& stream,
    const OwnerInventory::Retained& startup, uint64_t number) {
  KJ_REQUIRE(bool(reply) && reply->retained.has_value(), "missing retained owner record");
  checkJournal(stream, reply->evidence);
  const auto& entry = *reply->retained;
  KJ_REQUIRE(entry.database == stream.database && entry.term == stream.term && entry.shard == startup.shard &&
      entry.number == number && number > startup.evidence.published && number <= stream.through,
      "different startup record");
  auto i = number - startup.evidence.published - 1;
  KJ_REQUIRE(ownerRecordBytes(entry.payload.frames.size()) == startup.bytes.at(i) &&
      OwnerInventory::Retained::Image::from(entry) == startup.images.at(i), "changed retained image");
  return entry;
}

// The uploader splits on page-size changes and the encoded byte limit.
// Only its conditional answers advance sent. Neither those answers nor
// this in-memory cursor release any of the recovered charges.
class RetainedBatch final: public RecoveryPublisher, public UploadSource {
public:
  RetainedBatch(const RetainedOwner& owner, const Handover::Stream& stream,
      const OwnerInventory::Retained& startup, const VerifiedHistory& prefix)
      : owner(owner), stream(stream), startup(startup), base(prefix.plan().through), sent(base),
        checksum(prefix.checksum()), pageSize(prefix.boundary() ? prefix.boundary()->pageSize : 0) {}

  kj::Promise<void> upload(const PriorHistory& prefix) {
    auto& db = stream.database;
    auto term = stream.term;
    Uploader writer(db, term, owner.policy, owner.store, *this,
        ltx::codec(), bucketReadRules(), ltx::checksums());
    writer.firstOpen(prefix.listing, prefix.history.plan());
    FileKey range{db, {File::SMALL_LOG, sent + 1, stream.through, term}};
    co_await writer.upload(range, {});
    KJ_REQUIRE(sent == stream.through && owner.live(), "unanswered retained upload");
  }

  kj::Promise<PrefixEvidence> publishable(UploadRecord record) override {
    auto& entry = checkRecord(current, stream, startup, record.number);
    KJ_REQUIRE(owner.live() && record.database == entry.database && record.term == entry.term &&
        record.recordBytes == ownerRecordBytes(entry.payload.frames.size()));
    return PrefixEvidence{true, false};
  }

  kj::Promise<void> persistExposure(UploadRecord record) override {
    auto& entry = checkRecord(current, stream, startup, record.number);
    auto reply = co_await owner.local(RetainedCommit{entry.number, true});
    auto& saved = checkRecord(reply, stream, startup, entry.number);
    KJ_REQUIRE(owner.live() && reply->evidence.exposed >= entry.number &&
        reply->evidence.published == base && saved.preChecksum == entry.preChecksum &&
        saved.postChecksum == entry.postChecksum && saved.payload.unixMs == entry.payload.unixMs &&
        saved.payload.pageSize == entry.payload.pageSize && saved.payload.frames == entry.payload.frames &&
        saved.payload.alarmDueUnixMs == entry.payload.alarmDueUnixMs, "changed owner commit");
  }

  uint64_t monotonicMs() const override { return 0; }
  bool leaseValid(Term term) const override { return term == stream.term && owner.live(); }
  bool cutAnswered(const Database& db, Term term) const override {
    return db == stream.database && leaseValid(term);
  }
  bool prefixInBucket(const Database& db, Term term, uint64_t through) const override {
    return cutAnswered(db, term) && through == sent;
  }
  kj::Promise<void> ensureHint(AlarmHint hint) override {
    KJ_REQUIRE(owner.live() && hint.commit > sent && hint.commit <= prepared);
    auto reply = co_await owner.local(RetainedCommit{hint.commit, false});
    auto& entry = checkRecord(reply, stream, startup, hint.commit);
    auto& object = entry.database.object;
    KJ_REQUIRE(owner.live() && entry.payload.alarmDueUnixMs.has_value() &&
        hint == (AlarmHint{{object.namespaceId, entry.shard}, object.objectId,
            entry.term, entry.number, *entry.payload.alarmDueUnixMs}), "wrong recovered alarm");
    co_await owner.hint(std::move(hint));
  }
  void commits(const FileKey&, const std::function<void(const Commit&)>&) override { KJ_UNREACHABLE; }

  kj::Promise<void> packCommits(const FileKey& wanted, std::function<void(const Commit&)> consume) override {
    auto& file = wanted.file;
    KJ_REQUIRE(file.kind == File::SMALL_LOG && file.start && file.start <= file.end &&
        file.end <= stream.through && prefixInBucket(wanted.database, file.term, file.start - 1));
    // Rewrites of the same page cost one encoded page, however many
    // WALs they span. Keep just the current record on loan. If the
    // encoder splits, reread the sealed records without exposing twice.
    for (auto n = file.start;; ++n) {
      current = co_await owner.local(RetainedCommit{n, false});
      KJ_DEFER(current.reset());
      auto& entry = checkRecord(current, stream, startup, n);
      KJ_REQUIRE(owner.live() && entry.preChecksum == chainChecksum(stream.database, n - 1),
          "unrelated predecessor of recovered write");
      if (n > prepared) {
        UploadRecord charge{stream.database, stream.term, n, ownerRecordBytes(entry.payload.frames.size())};
        KJ_REQUIRE(co_await owner.budget.prepareExposure(charge, *this), "recovered record unavailable");
        prepared = n;
      }
      consume(entry);
      if (n == file.end) break;
    }
  }
  uint64_t chainChecksum(const Database& db, uint64_t number) override {
    KJ_REQUIRE(db == stream.database);
    return number == base ? checksum : image(number).checksum;
  }
  uint32_t chainPageSize(const Database& db, uint64_t number) override {
    KJ_REQUIRE(db == stream.database && number);
    return number == base ? pageSize : image(number).pageSize;
  }
  void published(const FileKey& accepted) override {
    auto& file = accepted.file;
    KJ_REQUIRE(file.kind == File::SMALL_LOG && file.start && file.start <= file.end &&
        prefixInBucket(accepted.database, file.term, file.start - 1) && file.end <= prepared,
        "unexpected retained log reply");
    sent = file.end;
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
  const RetainedOwner& owner;
  const Handover::Stream& stream;
  const OwnerInventory::Retained& startup;
  uint64_t base, sent, checksum;
  uint32_t pageSize;
  uint64_t prepared = base;
  Record current;

  const OwnerInventory::Retained::Image& image(uint64_t number) const {
    KJ_REQUIRE(number > base && number <= prepared, "outside retained upload");
    return startup.images.at(number - startup.evidence.published - 1);
  }
};

}  // namespace

kj::Promise<void> RetainedOwner::recover(const Handover::Stream& stream,
    const OwnerInventory::Retained& startup, const Handover& frozen) const {
  const auto& db = stream.database;
  auto term = stream.term;
  checkJournal(stream, startup.evidence);
  auto credited = startup.evidence.published;
  KJ_REQUIRE(live() && !db.number && startup.shard.has_value() && policy.singleRequestBytes &&
      !startup.bytes.empty() && stream.through - credited == startup.bytes.size() &&
      startup.images.size() == startup.bytes.size(),
      "retained root boundary changed");

  // Reconcile a previous attempt first, including a lost file-worker
  // reply. The second pass verifies all new PUTs together, after the
  // uploader and its last borrowed frame are gone.
  bool uploaded = false;
  for (;;) {
    auto saved = co_await frozen.read(db, term);
    checkJournal(stream, saved);
    KJ_REQUIRE(live() && saved.published >= credited, "lost owner settlement");
    auto prefix = co_await capture();
    KJ_REQUIRE(live() && prefix && prefix->history.database() == db, "wrong owner replay");
    auto& history = prefix->history;
    auto& plan = history.plan();
    KJ_REQUIRE(plan.through >= saved.published && plan.through <= stream.through &&
        (plan.through <= saved.published || plan.through <= saved.exposed),
        "wrong restart replay boundary");
    requireStorage(!uploaded || plan.through == stream.through, "pending recovered upload");
    if (plan.through > credited) {
      // A lost trim reply can leave no file to read. The immutable
      // startup position still identifies the image that was owed.
      if (plan.through > saved.published) {
        auto reply = co_await local(RetainedCommit{plan.through, false});
        (void)checkRecord(reply, stream, startup, plan.through);
      }
      auto& image = startup.images.at(plan.through - startup.evidence.published - 1);
      KJ_REQUIRE(live() && history.boundary().has_value() && history.boundary()->term == term &&
          image.checksum == history.checksum() && image.pageSize == history.boundary()->pageSize &&
          image.pageCount == history.boundary()->pageCount,
          "different uploaded owner suffix");
    }

    auto cover = [&](const File& file) -> kj::Promise<void> {
      if (file.end <= credited) co_return;
      KJ_REQUIRE(live() && file.term == term && file.start && file.start - 1 <= credited &&
          file.end <= saved.exposed, "unproven recovered publication");
      // Even a visible journal update may have lost the directory
      // sync or stopped before unlinking. Retry the covered range.
      FileKey accepted{db, file};
      auto reply = co_await local(OwnerCoverage{accepted, credited});
      KJ_REQUIRE(bool(reply) && live(), "missing settlement reply");
      checkJournal(stream, reply->evidence);
      KJ_REQUIRE(reply->evidence.published >= file.end && reply->evidence.published <= plan.through,
          "unsaved recovered publication");
      budget.covered(accepted);
      credited = file.end;
    };
    if (plan.snapshot) co_await cover(*plan.snapshot);
    for (auto& file: plan.logs) {
      if (file.end > credited) co_await cover(file);
    }
    KJ_REQUIRE(live() && credited == plan.through, "gap in recovered coverage");
    if (credited == stream.through) co_return;
    RetainedBatch batch(*this, stream, startup, history);
    co_await batch.upload(*prefix);
    uploaded = true;
  }
}

}  // namespace coworkerd::data
