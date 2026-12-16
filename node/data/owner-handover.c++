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

// The uploader can split a window at size changes and between commits.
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
    while (sent < stream.through) {
      // Size the window by frame bytes. Owner journal framing is
      // absent from LTX. Always try the next pair together, even if
      // rewriting one page compresses two large WALs into one PUT.
      uint64_t bytes = 0;
      auto end = sent;
      do {
        auto next = co_await owner.local(RetainedCommit{++end, false});
        auto& entry = checkRecord(next, stream, startup, end);
        KJ_REQUIRE(owner.live() && entry.preChecksum == chainChecksum(db, end - 1),
            "unrelated predecessor of recovered write");
        auto size = ownerRecordBytes(entry.payload.frames.size());
        KJ_REQUIRE(entry.payload.frames.size() <= UINT64_MAX - bytes);
        bytes += entry.payload.frames.size();
        window.push_back(std::move(next));
        UploadRecord charge{db, term, end, size};
        KJ_REQUIRE(co_await owner.budget.prepareExposure(charge, *this), "recovered record unavailable");
      } while (end < stream.through && (window.size() < 2 || bytes < owner.policy.singleRequestBytes));
      FileKey range{db, {File::SMALL_LOG, sent + 1, end, term}};
      co_await writer.upload(range, {});
      KJ_REQUIRE(sent == end && owner.live(), "unanswered retained upload");
      checksum = at(end).postChecksum;
      pageSize = at(end).payload.pageSize;
      base = end;
      window.clear();
    }
  }

  kj::Promise<PrefixEvidence> publishable(UploadRecord record) override {
    auto& entry = at(record.number);
    KJ_REQUIRE(owner.live() && record.database == entry.database && record.term == entry.term &&
        record.recordBytes == ownerRecordBytes(entry.payload.frames.size()));
    return PrefixEvidence{true, false};
  }

  kj::Promise<void> persistExposure(UploadRecord record) override {
    auto& entry = at(record.number);
    auto reply = co_await owner.local(RetainedCommit{entry.number, true});
    auto& saved = checkRecord(reply, stream, startup, entry.number);
    KJ_REQUIRE(owner.live() && reply->evidence.exposed >= entry.number &&
        reply->evidence.published == initial && saved.preChecksum == entry.preChecksum &&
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
    const auto& entry = at(hint.commit);
    auto& object = entry.database.object;
    KJ_REQUIRE(owner.live() && entry.payload.alarmDueUnixMs.has_value() &&
        hint == (AlarmHint{{object.namespaceId, entry.shard}, object.objectId,
            entry.term, entry.number, *entry.payload.alarmDueUnixMs}), "wrong recovered alarm");
    return owner.hint(std::move(hint));
  }
  void commits(const FileKey& wanted, const std::function<void(const Commit&)>& consume) override {
    auto& file = wanted.file;
    KJ_REQUIRE(file.kind == File::SMALL_LOG && file.start && file.start <= file.end &&
        prefixInBucket(wanted.database, file.term, file.start - 1));
    for (auto n = file.start;; ++n) {
      consume(at(n));
      if (n == file.end) break;
    }
  }
  uint64_t chainChecksum(const Database& db, uint64_t number) override {
    KJ_REQUIRE(db == stream.database);
    return number == base ? checksum : at(number).postChecksum;
  }
  uint32_t chainPageSize(const Database& db, uint64_t number) override {
    KJ_REQUIRE(db == stream.database && number);
    return number == base ? pageSize : at(number).payload.pageSize;
  }
  void published(const FileKey& accepted) override {
    auto& file = accepted.file;
    KJ_REQUIRE(file.kind == File::SMALL_LOG && file.start && file.start <= file.end &&
        prefixInBucket(accepted.database, file.term, file.start - 1) && file.end - base <= window.size(),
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
  const uint64_t initial = base;
  std::vector<Record> window;

  const Commit& at(uint64_t number) const {
    KJ_REQUIRE(number > base && number - base <= window.size(), "outside retained upload");
    return *window[number - base - 1]->retained;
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
