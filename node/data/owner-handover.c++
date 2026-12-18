#include "owner-handover.h"
#include "replay-job.h"

#include <ranges>
#include <set>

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
    co_await measure();
    auto& plan = prefix.history.plan();
    KJ_REQUIRE(plan.logs.size() + plan.excluded.size() <= MAX_PLANNING_RECORDS);
    auto slots = MAX_PLANNING_RECORDS - plan.logs.size() - plan.excluded.size();
    for (auto end: partition(slots)) {
      FileKey range{db, {File::SMALL_LOG, sent + 1, end, term}};
      co_await writer.upload(range, {}, [&](auto visit) { return pack(range.file, visit); });
      KJ_REQUIRE(sent == end && owner.live(), "unanswered retained split");
    }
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

  struct Frame {
    uint32_t page, bytes;
  };
  std::vector<std::vector<Frame>> lengths;
  std::map<uint32_t, std::string> packed;

  kj::Promise<void> measure() {
    // Keep two integers per frame. Neither WAL contents nor encoded
    // blocks survive this pass, even if the tail spans many requests.
    for (auto n = base + 1;; ++n) {
      current = co_await owner.local(RetainedCommit{n, false});
      KJ_DEFER(current.reset());
      auto& entry = checkRecord(current, stream, startup, n);
      KJ_REQUIRE(owner.live() && entry.preChecksum == chainChecksum(stream.database, n - 1),
          "unrelated predecessor of recovered write");
      UploadRecord charge{stream.database, stream.term, n, ownerRecordBytes(entry.payload.frames.size())};
      KJ_REQUIRE(co_await owner.budget.prepareExposure(charge, *this), "recovered record unavailable");
      prepared = n;
      auto size = entry.payload.pageSize;
      auto& row = lengths.emplace_back();
      std::string_view frames(entry.payload.frames);
      row.reserve(frames.size() / (size + 24));
      while (!frames.empty()) {
        auto p = reinterpret_cast<const unsigned char*>(frames.data());
        auto page = uint32_t(p[0]) << 24 | uint32_t(p[1]) << 16 | uint32_t(p[2]) << 8 | p[3];
        auto block = ltx::compressPage(frames.substr(24, size));
        row.push_back({page, uint32_t(block.size())});
        frames.remove_prefix(size + 24);
      }
      if (n == stream.through) break;
    }
  }

  // Adding a commit can shrink a log. Find the furthest fitting end
  // within each page-size run, including after an oversized prefix.
  // Starting the next log later can only remove pages from it, so this
  // uses no more slots than any other partition. Decide before any PUT.
  std::vector<uint64_t> partition(size_t slots) const {
    // A page never rewritten or truncated in the rest of its size run
    // contributes at least its compressed bytes to every later end. Stop
    // there instead of scanning a large disjoint suffix for every split.
    std::vector<uint64_t> fixed(lengths.size());
    std::set<uint32_t> later;
    uint32_t through = UINT32_MAX;
    for (auto n = stream.through; n > base; --n) {
      if (n < stream.through && image(n).pageSize != image(n + 1).pageSize) {
        later.clear();
        through = UINT32_MAX;
      }
      through = std::min(through, image(n).pageCount);
      auto i = n - base - 1;
      for (auto& frame: std::views::reverse(lengths[i])) {
        if (frame.page <= through && later.insert(frame.page).second) fixed[i] += frame.bytes;
      }
    }
    later.clear();
    std::vector<uint64_t> ends;
    auto start = base;
    while (start < stream.through) {
      auto end = start;
      auto width = image(start + 1).pageSize;
      ltx::LogSize layout;
      uint64_t minimum = 0;
      for (auto n = start + 1;; ++n) {
        if (image(n).pageSize != width) break;
        minimum += fixed[n - base - 1];
        if (minimum > owner.policy.singleRequestBytes) break;
        for (auto frame: lengths[n - base - 1]) layout.put(frame.page, frame.bytes);
        layout.truncate(image(n).pageCount);
        if (layout.fits(owner.policy.singleRequestBytes)) end = n;
        if (n == stream.through) break;
      }
      if (end == start || ends.size() == slots)
        kj::throwFatalException(storageFailure(kj::Exception::Type::OVERLOADED,
            kj::str("retained logs exceed request or replay limit")));
      ends.push_back(end);
      start = end;
    }
    return ends;
  }

  kj::Promise<ltx::Pages> pack(const File& file, std::function<void(const Commit&)> consume) {
    KJ_REQUIRE(file.start == sent + 1 && file.end <= prepared && packed.empty());
    std::map<uint32_t, const Frame*> winners;
    for (auto n = file.start;; ++n) {
      for (auto& frame: lengths[n - base - 1]) winners[frame.page] = &frame;
      winners.erase(winners.upper_bound(image(n).pageCount), winners.end());
      if (n == file.end) break;
    }
    auto remaining = owner.policy.singleRequestBytes;
    auto width = image(file.start).pageSize;
    for (auto n = file.start;; ++n) {
      auto reply = co_await owner.local(RetainedCommit{n, false});
      auto& entry = checkRecord(reply, stream, startup, n);
      KJ_REQUIRE(owner.live() && entry.payload.pageSize == width);
      consume(entry);
      std::string_view data(entry.payload.frames);
      for (auto& frame: lengths[n - base - 1]) {
        auto found = winners.find(frame.page);
        if (found != winners.end() && found->second == &frame) {
          auto block = ltx::compressPage(data.substr(24, width));
          KJ_REQUIRE(block.size() == frame.bytes && frame.bytes <= remaining, "changed retained block");
          remaining -= frame.bytes;
          packed.emplace(frame.page, std::move(block));
        }
        data.remove_prefix(width + 24);
      }
      if (n == file.end) break;
    }
    co_return ltx::Pages([this, width](const ltx::Page& sink) {
      // Release each compressed block as the writer produces its output.
      while (!packed.empty()) {
        auto page = packed.extract(packed.begin());
        sink(page.key(), ltx::expandPage(page.mapped(), width));
      }
    });
  }

  const OwnerInventory::Retained::Image& image(uint64_t number) const {
    KJ_REQUIRE(number > base && number <= prepared, "outside retained upload");
    return startup.images.at(number - startup.evidence.published - 1);
  }
};

}  // namespace

kj::Promise<void> settleReplayedOwner(const OwnerInventory::Retained& startup, Term serving, const File& answered,
    const VerifiedHistory& history, std::span<const ReplayedFile> replay, NodeUploadBudget& budget,
    SubmitOwnerFile local, std::function<bool()> live) {
  auto& saved = startup.evidence;
  auto& plan = history.plan();
  auto& db = history.database();
  KJ_REQUIRE(saved.database == db && saved.term < serving && saved.registered && !saved.settled &&
      !startup.bytes.empty() && startup.bytes.size() <= UINT64_MAX - saved.published &&
      startup.images.size() == startup.bytes.size() &&
      replay.size() == plan.logs.size() + plan.snapshot.has_value(), "unresolved earlier owner");
  const auto last = saved.published + startup.bytes.size();
  auto through = std::max(saved.published, startup.trimmed);
  KJ_REQUIRE(last >= saved.exposed && through <= last && through <= plan.through &&
      (through == saved.published || through <= saved.exposed), "invalid earlier owner prefix");
  // Check the complete selection before the first durable trim. An
  // inconsistent later endpoint must leave even the first charge intact.
  auto verified = through;
  const size_t snapshots = plan.snapshot.has_value();
  for (size_t i = 0; i < replay.size(); ++i) {
    auto& [file, image] = replay[i];
    const auto& selected = i < snapshots ? *plan.snapshot : plan.logs.at(i - snapshots);
    KJ_REQUIRE(file == selected, "different replay selection");
    if (file.term != saved.term || file.end <= through) continue;
    KJ_REQUIRE(file.start && file.start - 1 <= verified && file.end <= saved.exposed &&
        image == startup.images.at(file.end - saved.published - 1), "different earlier owner image");
    verified = file.end;
  }
  std::optional<SelectedOwnerCut> excluded;
  if (verified < last) {
    auto prefix = saved;
    prefix.published = verified;
    excluded = SelectedOwnerCut::verify(history, serving, answered, std::move(prefix), last);
  } else {
    KJ_REQUIRE(verified == saved.exposed && plan.through >= saved.exposed, "missing earlier owner coverage");
  }
  KJ_REQUIRE(live(), "expired earlier owner replay");
  if (startup.pendingTrim) {
    const auto& pending = startup.pendingTrim->accepted.file;
    KJ_REQUIRE(pending.end > through && pending.end <= verified &&
        std::ranges::any_of(replay, [&](auto& item) { return item.first == pending; }),
        "different interrupted owner trim");
  }
  auto trim = [&](OwnerCoverage proof) -> kj::Promise<void> {
    auto& file = proof.accepted.file;
    KJ_REQUIRE(live() && proof.accepted.database == db && file.term == saved.term &&
        proof.previous == through && file.start && file.start - 1 <= through &&
        through < file.end && file.end <= saved.exposed, "unproven earlier range");
    startup.pendingTrim = proof;
    auto reply = co_await local(proof);
    KJ_REQUIRE(bool(reply) && live(), "missing earlier owner receipt");
    auto& receipt = reply->evidence;
    receipt.requireStream(db, saved.term);
    KJ_REQUIRE(receipt.registered && !receipt.settled && receipt.exposed == saved.exposed &&
        receipt.published == file.end, "different earlier owner receipt");
    budget.covered(proof.accepted);
    startup.trimmed = through = file.end;
    startup.pendingTrim.reset();
  };
  // The first attempt may have persisted the journal but lost the
  // directory sync. Repeat exactly its trim before advancing.
  if (startup.pendingTrim) co_await trim(*startup.pendingTrim);
  for (auto& [file, image]: replay) {
    if (file.term == saved.term && file.end > through) {
      OwnerCoverage proof{{db, file}, through};
      co_await trim(proof);
    }
  }
  KJ_REQUIRE(through == verified && live(), "missing earlier owner coverage");
  if (excluded) {
    auto reply = co_await local(*excluded);
    KJ_REQUIRE(live() && reply && reply->evidence == excluded->receipt(), "unconfirmed owner settlement");
    budget.recoverSuperseded(reply->evidence);
  }
}

kj::Promise<void> RetainedOwner::recover(const Handover::Stream& stream,
    const OwnerInventory::Retained& startup, const Handover& frozen) const {
  const auto& db = stream.database;
  auto term = stream.term;
  checkJournal(stream, startup.evidence);
  auto credited = std::max(startup.evidence.published, startup.trimmed);
  KJ_REQUIRE(live() && !db.number && startup.shard.has_value() && policy.singleRequestBytes &&
      !startup.bytes.empty() && stream.through - startup.evidence.published == startup.bytes.size() &&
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
    if (plan.through > startup.evidence.published) {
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
      OwnerCoverage trim{{db, file}, credited};
      startup.pendingTrim = trim;
      auto reply = co_await local(trim);
      KJ_REQUIRE(bool(reply) && live(), "missing settlement reply");
      checkJournal(stream, reply->evidence);
      KJ_REQUIRE(reply->evidence.published >= file.end && reply->evidence.published <= plan.through,
          "unsaved recovered publication");
      budget.covered(trim.accepted);
      startup.trimmed = credited = file.end;
      startup.pendingTrim.reset();
    };
    if (startup.pendingTrim) {
      // A longer log may now win selection. Finish the original unlink
      // sequence first, including a retry of the directory sync.
      auto pending = *startup.pendingTrim;
      KJ_REQUIRE(pending.previous == credited && pending.accepted.database == db &&
          pending.accepted.file.end > credited && pending.accepted.file.end <= plan.through,
          "different interrupted trim");
      co_await cover(pending.accepted.file);
    }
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
