#include "owner-handover.h"
#include "replay-job.h"
#include "small-logs.h"

#include <ranges>
#include <set>

namespace coworkerd::data {
namespace {

using Record = std::shared_ptr<const OwnerFileReply>;

void checkJournal(const Handover::Stream& stream, const OwnerEvidence& saved) {
  saved.requireStream(stream.database, stream.term);
  KJ_REQUIRE(saved.registered && !saved.settled && saved.published <= stream.through &&
      saved.exposed <= stream.through, "unexpected owner settlement");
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
    if (db.number) {
      KJ_REQUIRE(bool(owner.verifyFacet), "missing retained facet check");
      co_await owner.verifyFacet(db, prefix.history.plan());
      KJ_REQUIRE(owner.live());
      bindingVerified = true;
    }
    co_await measure();
    auto& plan = prefix.history.plan();
    KJ_REQUIRE(plan.logs.size() + plan.excluded.size() <= MAX_PLANNING_RECORDS);
    auto slots = MAX_PLANNING_RECORDS - plan.logs.size() - plan.excluded.size();
    for (auto end: logs.partition(ltx::codec(), slots)) {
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
    return PrefixEvidence{true, bindingVerified};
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
  RecordReader records(const FileKey&) override { KJ_UNREACHABLE; }
  std::optional<AlarmHint> lastAlarm(const FileKey&) override { KJ_UNREACHABLE; }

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
  bool bindingVerified = false;
  const Handover::Stream& stream;
  const OwnerInventory::Retained& startup;
  uint64_t base, sent, checksum;
  uint32_t pageSize;
  uint64_t prepared = base;
  Record current;

  SmallLogs logs{base, owner.policy.singleRequestBytes};

  kj::Promise<void> measure() {
    // Keep only frame metadata. Neither WAL contents nor encoded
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
      logs.measure(entry);
      if (n == stream.through) break;
    }
  }

  kj::Promise<ltx::Pages> pack(const File& file, std::function<void(const Commit&)> consume) {
    KJ_REQUIRE(file.start == sent + 1 && file.end <= prepared);
    SmallLogs::Request request(logs, file);
    for (auto n = file.start;; ++n) {
      auto reply = co_await owner.local(RetainedCommit{n, false});
      auto& entry = checkRecord(reply, stream, startup, n);
      KJ_REQUIRE(owner.live());
      consume(entry);
      request.add(entry);
      if (n == file.end) break;
    }
    co_return request.pages();
  }

  const OwnerInventory::Retained::Image& image(uint64_t number) const {
    KJ_REQUIRE(number > base && number <= prepared, "outside retained upload");
    return startup.images.at(number - startup.evidence.published - 1);
  }
};

// Prefer the inputs already replayed, then contiguous small logs.
// Keep a larger file in reserve only for a hole. A lost trim reply
// always needs the original name, even if a different file now wins.
using ListedOwnerFile = std::pair<File, ListedObject>;
std::vector<const ListedOwnerFile*> missingInputs(
    const std::vector<ListedOwnerFile>& files, const std::vector<ReplayedFile>& replayed,
    const ReadPlan& plan, const OwnerInventory::Retained& startup, uint64_t through) {
  std::set<std::string> skip;
  for (auto& excluded: plan.excluded) {
    if (excluded.file.term == startup.evidence.term) skip.insert(fileName(excluded.file));
  }
  for (auto& [file, image]: replayed) skip.insert(fileName(file));
  std::vector<const ListedOwnerFile*> candidates, needed;
  for (auto& input: files) {
    auto& file = input.first;
    if (file.end <= through || skip.contains(fileName(file))) continue;
    if (startup.pendingTrim && startup.pendingTrim->accepted.file == file) {
      needed.push_back(&input);
      through = file.end;
    } else {
      candidates.push_back(&input);
    }
  }
  std::ranges::sort(candidates, {}, [](auto input) { return input->first.start; });
  auto next = candidates.begin();
  auto selected = replayed.begin();
  const ListedOwnerFile* small = nullptr;
  const ListedOwnerFile* large = nullptr;
  for (;;) {
    while (selected != replayed.end() && selected->first.start - 1 <= through) {
      through = std::max(through, selected->first.end);
      ++selected;
    }
    while (next != candidates.end() && (*next)->first.start - 1 <= through) {
      auto input = *next++;
      auto& best = input->first.kind == File::SMALL_LOG ? small : large;
      if (!best || input->first.end > best->first.end ||
          (input->first.end == best->first.end && input->second.size < best->second.size)) best = input;
    }
    auto input = small && small->first.end > through ? small : large;
    if (!input || input->first.end <= through) {
      // Files of later terms can settle a missing range, but not a
      // disagreement. Compare every eligible original beyond the hole.
      auto later = [&](const File& file) { return file.term > startup.evidence.term; };
      if ((plan.snapshot && later(*plan.snapshot)) || std::ranges::any_of(plan.logs, later)) {
        needed.insert(needed.end(), next, candidates.end());
      }
      return needed;
    }
    needed.push_back(input);
    through = input->first.end;
  }
}

}  // namespace

void RetainedListing::add(const Database& db, const ObjectListingPage& page, bool first) {
  complete = false;
  if (first) {
    count = 0;
    for (auto& [term, stream]: streams) {
      stream.files.clear();
      stream.higherSnapshot.reset();
    }
  }
  auto prefix = databasePrefix(db);
  for (auto& item: page.objects) {
    KJ_REQUIRE(item.key.starts_with(prefix), "foreign database key");
    auto file = parseFileName(std::string_view(item.key).substr(prefix.size()));
    if (!file || file->kind == File::CUT) continue;
    // Even a snapshot that does not win replay draws a line. Store it
    // once at the nearest lower pending term, then propagate downwards.
    auto it = streams.lower_bound(file->term);
    if (file->kind == File::SNAPSHOT && it != streams.begin()) {
      auto& line = std::prev(it)->second.higherSnapshot;
      if (!line || file->end < line->end) line = file;
    }
    if (it == streams.end() || it->first != file->term ||
        file->end <= it->second.published || file->start > it->second.exposed) continue;
    KJ_REQUIRE(count < MAX_PLANNING_RECORDS, "too many retained owner inputs");
    it->second.files.emplace_back(*file, item);
    ++count;
  }
  if (page.nextToken.empty()) {
    std::optional<File> lowest;
    for (auto& [term, stream]: std::views::reverse(streams)) {
      auto& line = stream.higherSnapshot;
      if (lowest && (!line || lowest->end < line->end)) line = lowest;
      lowest = line;
    }
    complete = true;
  }
}

kj::Promise<void> settleReplayedOwner(const OwnerInventory::Retained& startup, Term serving, const ShardOpenings& holder,
    const VerifiedHistory& history, std::span<const ReplayedFile> replay, NodeUploadBudget& budget,
    SubmitOwnerFile local, std::function<bool()> live, const RetainedListing* listing) {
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
  // Check the complete selection before the first durable trim. Reuse
  // verified inputs and never credit a late file fenced out by the planner.
  std::vector<ReplayedFile> originals;
  const size_t snapshots = plan.snapshot.has_value();
  for (size_t i = 0; i < replay.size(); ++i) {
    auto& file = replay[i].first;
    const auto& selected = i < snapshots ? *plan.snapshot : plan.logs.at(i - snapshots);
    KJ_REQUIRE(file == selected, "different replay selection");
    if (file.term != saved.term || file.end <= through || file.start > last) continue;
    originals.push_back(replay[i]);
  }
  if (listing) {
    KJ_REQUIRE(listing->complete, "incomplete retained listing");
    auto& files = listing->streams.at(saved.term).files;
    for (auto input: missingInputs(files, originals, plan, startup, through)) {
      auto& [file, item] = *input;
      KJ_REQUIRE(live() && file.term == saved.term && file.kind != File::CUT &&
          file.end <= plan.through && key(FileKey{db, file}) == item.key, "different retained input");
      auto result = co_await listing->read({db, file}, item);
      KJ_REQUIRE(live() && result && result->header.first == file.start &&
          result->header.last == file.end, "wrong retained LTX header");
      // For an overlap starting before the retained suffix, rely on
      // the create-only old-term name, verified file checksum and equal
      // end image. Inside the suffix we also know the predecessor.
      if (file.start > saved.published) {
        auto offset = file.start - saved.published - 1;
        auto before = offset ? startup.images.at(offset - 1).checksum : startup.firstPreChecksum;
        KJ_REQUIRE(result->header.preChecksum == before, "different earlier owner predecessor");
      }
      originals.push_back({file, {result->header.pageSize, result->header.pageCount,
          result->trailer.postChecksum}});
    }
  }
  std::ranges::sort(originals, {}, [](const ReplayedFile& item) {
    return std::pair(item.first.end, item.first.start);
  });
  // After a loss of power the bucket can have more of this term than what is
  // left here, from the partners. There is no image to compare with then.
  auto covers = [&](const File& file) { return std::min(file.end, last); };
  auto verified = through;
  if (startup.pendingTrim) {
    // Compared before it was sent. A later owner may have removed it since.
    const auto& pending = startup.pendingTrim->accepted.file;
    KJ_REQUIRE(startup.pendingTrim->previous == through && pending.end > through,
        "different interrupted owner trim");
    verified = covers(pending);
  }
  for (auto& [file, image]: originals) {
    KJ_REQUIRE(file.start && (file.end > last ||
        image == startup.images.at(file.end - saved.published - 1)), "different earlier owner image");
    // Originals beyond a hole can veto settlement, never advance publication.
    if (file.start - 1 <= verified) verified = covers(file);
  }
  std::optional<SelectedOwnerCut> excluded;
  if (verified < last) {
    auto prefix = saved;
    prefix.published = verified;
    excluded = SelectedOwnerCut::verify(history, serving, holder, std::move(prefix), last,
        listing ? listing->streams.at(saved.term).higherSnapshot : std::nullopt);
  } else {
    KJ_REQUIRE(verified == saved.exposed && plan.through >= saved.exposed, "missing earlier owner coverage");
  }
  KJ_REQUIRE(live(), "expired earlier owner replay");
  auto trim = [&](OwnerCoverage proof) -> kj::Promise<void> {
    auto& file = proof.accepted.file;
    KJ_REQUIRE(live() && proof.accepted.database == db && file.term == saved.term &&
        proof.previous == through && file.start && file.start - 1 <= through &&
        through < file.end, "unproven earlier range");
    startup.pendingTrim = proof;
    auto reply = co_await local(proof);
    KJ_REQUIRE(bool(reply) && live(), "missing earlier owner receipt");
    auto& receipt = reply->evidence;
    receipt.requireStream(db, saved.term);
    KJ_REQUIRE(receipt.registered && !receipt.settled && receipt.exposed == saved.exposed &&
        receipt.published == file.end, "different earlier owner receipt");
    budget.covered(proof.accepted);
    startup.trimmed = through = covers(file);
    startup.pendingTrim.reset();
  };
  // The first attempt may have persisted the journal but lost the
  // directory sync. Repeat exactly its trim before advancing.
  if (startup.pendingTrim) co_await trim(*startup.pendingTrim);
  for (auto& [file, image]: originals) {
    if (through < last && file.end > through && covers(file) <= verified) {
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
  KJ_REQUIRE(live() && startup.shard.has_value() && policy.singleRequestBytes &&
      !startup.bytes.empty() && stream.through - startup.evidence.published == startup.bytes.size() &&
      startup.images.size() == startup.bytes.size(),
      "retained database boundary changed");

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
