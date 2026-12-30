#pragma once

#include "bucket-history.h"
#include "bucket-open.h"
#include "facet-registry.h"
#include "replay-job.h"

#include <algorithm>
#include <deque>

namespace coworkerd::data {

// A registration check returns no binding during a retry. The immutable
// parent and name, exact number and original lease all have to match.
struct LiveFacet {
  Database database;
  Term term;
  FacetName name;
};

// Keep the verified position metadata separately from the evictable WAL.
// The index belongs to one verified history (including inherited positions)
// under the opening term, not to the original producer of each file.
struct PublicationPoint {
  PageBoundary image;
  uint64_t checksum;
};

struct OwnerCoverage;
struct OwnerEvidence;

// On the serialized owner file worker, in the same directory as the
// journal. Individual answers release charges only. Neither a lookup nor
// a union of saved ranges can prove the contiguous published position.
class PublicationRanges {
public:
  PublicationRanges(const kj::Directory& ownerRecords, Database, Term);
  // Called by SettlementHooks::recordCoverage with a fresh store proof.
  // An exception leaves that charge outstanding.
  void record(FileKey);
  // Run after the journal advances and at startup. Apply the returned
  // credits only after importing the complete suffix into the budget.
  std::vector<FileKey> restore();
  void remove();

private:
  const kj::Directory& directory;
  Database db;
  Term term;
  std::string name;
  std::vector<FileKey> read(uint64_t exposed) const;
  void save(std::span<const FileKey>) const;
};

struct PublicationHooks {
  // optional: only facets require proof. RegisteredOwner supplies it at open.
  std::function<std::optional<LiveFacet>()> registration;
  // optional: live writers resolve positions from verified ends and the released WAL.
  std::function<PublicationPoint(uint64_t)> point;
  std::function<kj::Promise<void>(AlarmHint)> hint;
  // optional: synchronous source for a caller with an explicit point index.
  std::function<void(const std::function<void(const ltx::Header&, const ltx::Pages&)>&)> snapshot;
  std::function<kj::Promise<bool>(Term)> latest;
  // optional: the same question for an upload that confirms no write any more.
  std::function<kj::Promise<bool>(Term)> settling;
  // optional: only a live writer removes covered files. It hands them to the
  // node's queue. `owns` answers without the store while the lease is beyond doubt.
  struct Removal {
    std::function<kj::Promise<bool>(Term)> owns;
    std::function<bool(const FileKey&)> remove;
    std::function<bool()> waiting;
    std::function<void(uint64_t listed, uint64_t removed, bool more)> removed;
  };
  std::optional<Removal> removal = {};
  // optional: only the cleanup recording fixture classifies abandoned uploads.
  std::function<bool(const MultipartCandidate&)> abandoned;
  // Pin a confirmed position at or after the request. The actual read
  // transaction may start later. Return an empty visitor to defer.
  // Invoke the header visitor on LOG. The supplied Pages function must
  // own its immutable pin through the last worker read, even on cancel.
  std::function<kj::Promise<UploadSource::Snapshot>(uint64_t)> prepareSnapshot = {};
  std::string tenantId = {};
  // optional: reports unfinished uploads only when recording is enabled.
  UploadCleanup cleanup = {};
  std::function<kj::Promise<std::shared_ptr<const PriorHistory>>()> verifyHistory = {};
  std::function<kj::Promise<void>(uint64_t)> reconcile = {};
  std::function<void(SmallLogWarning)> warnSmallLogs = {};
  std::function<void()> snapshotSlotDenied = {};
  std::function<bool()> compactionAllowed = {};

  // The live writer always pins asynchronously, even when a particular
  // kernel or open must defer the request.
  void requireComplete(bool recordCleanup) const {
    KJ_REQUIRE(bool(latest), "missing PublicationHooks.latest");
    KJ_REQUIRE(bool(hint), "missing PublicationHooks.hint");
    KJ_REQUIRE(removal.has_value() && removal->owns && removal->remove && removal->waiting && removal->removed,
        "missing PublicationHooks.removal");
    KJ_REQUIRE(bool(reconcile), "missing PublicationHooks.reconcile");
    KJ_REQUIRE(bool(prepareSnapshot), "missing PublicationHooks.prepareSnapshot");
    KJ_REQUIRE(bool(verifyHistory), "missing PublicationHooks.verifyHistory");
    KJ_REQUIRE(bool(warnSmallLogs), "missing PublicationHooks.warnSmallLogs");
    KJ_REQUIRE(bool(snapshotSlotDenied), "missing PublicationHooks.snapshotSlotDenied");
    KJ_REQUIRE(bool(compactionAllowed), "missing PublicationHooks.compactionAllowed");
    if (recordCleanup) {
      KJ_REQUIRE(bool(abandoned), "missing PublicationHooks.abandoned");
      KJ_REQUIRE(bool(cleanup.expire), "missing PublicationHooks.cleanup.expire");
    }
  }
};

// A current, verified owner has fenced earlier terms. In the same term
// require evidence from this uploader. A quiet connection proves nothing.
inline bool expiredOwnerUpload(Term current, const MultipartCandidate& item) {
  constexpr uint64_t day = 24 * 60 * 60 * 1000;
  auto term = item.key.file.term;
  return validTerm(term) && (term < current || (term == current && item.stoppedBeforeComplete)) &&
      item.initiatedUnixMs && item.pageDateUnixMs >= item.initiatedUnixMs &&
      item.pageDateUnixMs - item.initiatedUnixMs >= day;
}

// One source per open owner log. The holder, log and local I/O outlive
// the source. Stop publication on lease loss even during a listing.
class OwnerPublication final: public UploadSource {
public:
  OwnerPublication(Database db, TermRecord record, std::optional<FacetName> name,
      const RecoveredDatabase& recovered, ShardOpenings& holder, OwnerLog& log, OwnerIO& io,
      PublicationHooks hooks)
      : db(std::move(db)), term{record.number}, record(std::move(record)),
        name(std::move(name)), holder(holder), log(log), io(io), hooks(std::move(hooks)),
        through(recovered.through), recoveredEnd{recovered.pageSize, recovered.checksum} {
    KJ_REQUIRE(!this->name || this->hooks.registration, "missing PublicationHooks.registration");
    cleanup = std::move(this->hooks.cleanup);
    KJ_REQUIRE(bool(this->db.number) == this->name.has_value(), "missing or unexpected facet binding");
  }

  // Pass the complete verified plan, including its cut chain, before
  // publishing or starting maintenance. A reopen may have no local tail.
  template <class Writer>
  void firstOpen(Writer& writer, std::span<const ListedObject> logs, const ReadPlan& plan,
      const FileEnds& inherited = {}) {
    auto cut = holder.answeredCut(db);
    KJ_REQUIRE(!opened && leaseValid(term) && cut && through == plan.through, "unverified opening");
    // Retention can prune the answered cut within the same term. Only a
    // covering snapshot can replace it, and a conflicting cut still fails.
    if (!plan.cutChain.empty() && plan.cutChain.front().term >= cut->term) {
      KJ_REQUIRE(plan.cutChain.front() == *cut, "wrong opening cut");
    } else {
      KJ_REQUIRE(plan.snapshot.has_value() && snapshotCoversCut(*plan.snapshot, *cut, term) &&
          plan.snapshot->end <= through, "missing answered cut");
    }
    ends = inherited;
    if (through) {
      auto [it, added] = ends.emplace(through, recoveredEnd);
      KJ_REQUIRE(it->second.agrees(recoveredEnd) && ends.rbegin()->first == through, "wrong recovered endpoint");
    }
    writer.firstOpen(logs, plan);
    opened = true;
  }

  // PublicationSwitch runs this only after stopping admission and
  // settling old callbacks. last includes every successful late flush.
  // Leave splitting to the old uploader under the old request bound.
  template <class Writer>
  kj::Promise<void> drain(Writer& writer, uint64_t last) {
    // An idle facet has no registration task and needs no publication.
    if (last == through && log.drained() && cutAnswered(db, term)) co_return;
    KJ_REQUIRE(prefixInBucket(db, term, through) && last >= through);
    if (last > through) {
      KJ_REQUIRE(co_await (log.confirming() ? latest(term) : settling(term)), "superseded owner before drain");
      // A concurrent upload may have settled part of this range.
      if (last > through)
        co_await writer.upload(FileKey{db, {File::SMALL_LOG, through + 1, last, term}}, {});
    }
    co_await saveCoverage();
    KJ_REQUIRE(through == last && log.drained(), "incomplete owner drain");
  }

  // Upload what has landed so far, whatever may follow.
  template <class Writer>
  kj::Promise<void> publish(Writer& writer) {
    if (!co_await ensureReady()) co_return;
    auto last = publication().released;
    if (last > through) {
      KJ_REQUIRE(co_await latest(term), "superseded owner before the last upload");
      if (last > through)
        co_await writer.upload(FileKey{db, {File::SMALL_LOG, through + 1, last, term}}, {});
    }
    co_await saveCoverage();
  }

  bool compactionAllowed() const override { return hooks.compactionAllowed && hooks.compactionAllowed(); }
  bool removes() const override { return hooks.removal.has_value(); }
  kj::Promise<bool> owns(Term epoch) override {
    return hooks.removal ? hooks.removal->owns(epoch) : latest(epoch);
  }
  bool remove(const FileKey& file) override { return hooks.removal->remove(file); }
  bool removalsWaiting() const override { return hooks.removal->waiting(); }
  void removedCovered(uint64_t listed, uint64_t removed, bool more) override {
    hooks.removal->removed(listed, removed, more);
  }
  uint64_t monotonicMs() const override { return io.monotonicMs(); }
  OwnerLog::Publication publication() const { return log.publication(); }
  void resample(uint64_t& bytes, uint64_t& committed, uint64_t& written) const override {
    auto state = publication();
    bytes = state.databaseBytes;
    committed = state.released;
    written = state.lastWriteMs;
  }
  std::string_view stagingTenant() const override { return hooks.tenantId; }
  void warnSmallLogs(SmallLogWarning warning) override {
    if (hooks.warnSmallLogs) hooks.warnSmallLogs(warning);
  }
  void snapshotSlotDenied() override {
    if (hooks.snapshotSlotDenied) std::exchange(hooks.snapshotSlotDenied, {})();
  }
  kj::Promise<void> stage(std::function<void()> work) override;
  Dispose disposeScratch() const override;
  bool ready() const { return prefixInBucket(db, term, through); }
  const FileEnds& fileEnds() const { return ends; }
  // A successful PUT can still be waiting for its local coverage sync.
  bool settledAt(uint64_t last) const {
    return atRest(last) && ready();
  }
  // The same after the term has ended, when nobody may publish any more.
  bool atRest(uint64_t last) const { return !saving && pending.empty() && through == last; }
  // An idle reopened facet has no flush to initiate this verification.
  kj::Promise<bool> ensureReady() {
    if (name && cutAnswered(db, term) && !registered()) co_await io.ensureFacet(db, term);
    co_return ready();
  }

  using Persist = std::function<kj::Promise<void>(const FileKey&, uint64_t)>;
  void persistWith(Persist persist) { this->persist = std::move(persist); }
  kj::Promise<void> saveCoverage() override {
    // Keep the answer and all its charges until the file worker has
    // synced both names. A concurrent publisher appends behind this one.
    if (saving) co_return;
    saving = true;
    KJ_DEFER(saving = false);
    while (!pending.empty()) {
      auto& [file, previous] = pending.front();
      co_await persist(file, previous);
      KJ_REQUIRE(leaseValid(term), "lost owner during coverage sync");
      log.uploaded(file);
      pending.pop_front();
    }
  }
  kj::Promise<void> reconcileAlarms() {
    if (!db.number && hooks.reconcile && !saving && pending.empty() && ready() &&
        publication().confirmed >= through) return hooks.reconcile(through);
    return kj::READY_NOW;
  }
  bool cleanupEnabled() const { return bool(hooks.abandoned); }
  void stopMaintenance() {
    maintenanceStopped = true;
    if (stopReplay) stopReplay->fulfill(nullptr);
  }
  kj::Promise<bool> current() { return latest(term); }
  bool cutAnswered(const Database& scope, Term epoch) const override {
    return opened && scope == db && leaseValid(term) && holder.cutAnswered(db, epoch);
  }
  bool prefixInBucket(const Database& scope, Term epoch, uint64_t position) const override {
    return epoch == term && cutAnswered(scope, epoch) && position <= through && registered();
  }
  kj::Promise<void> ensureHint(AlarmHint hint) override {
    KJ_REQUIRE(!db.number && leaseValid(term));
    return hooks.hint(std::move(hint));
  }
  Index uploadIndex(const FileKey& file) override {
    const auto& f = file.file;
    KJ_REQUIRE(f.kind == File::SMALL_LOG && f.start > through && f.end >= f.start &&
        prefixInBucket(file.database, f.term, f.start - 1), "unreleased owner range");
    return log.uploadIndex(f.start, f.end);
  }
  kj::Promise<void> packLogs(std::function<void()> work) override;
  void commits(const FileKey& file, const std::function<void(const Commit&)>& visit) override {
    auto& f = file.file;
    KJ_REQUIRE(f.kind == File::SMALL_LOG && f.start > through && f.end >= f.start &&
        prefixInBucket(file.database, f.term, f.start - 1), "unreleased owner range");
    for (auto cursor = f.start - 1; cursor < f.end;) {
      // Bound the borrow to a single released record, even for large merges.
      auto batch = log.unuploaded(cursor, 1);
      KJ_REQUIRE(!batch.empty(), "owner flush or registration pending");
      auto& item = batch.front();
      KJ_REQUIRE(item.database == db && item.term == term && item.number == cursor + 1);
      visit(item);
      cursor = item.number;
    }
  }
  // A cache miss uses the store's pinned ranges. No entry outlives its
  // charge and a missing local log never supplies evidence of coverage.
  std::optional<std::string> localLog(const FileKey&) override { return {}; }
  void cacheLog(const FileKey&, std::string) override {}
  void evictLog(const FileKey&) override {}
  bool canCompactWithoutReplay(const File& target, std::span<const File> inputs) const override {
    if (target.kind == File::MERGED_LOG) return hasMergeEnds(target.start - 1, inputs);
    // A reused tip can lack its commit time. A new WAL commit already
    // supplies its own time even when the opening skipped older logs.
    return hooks.point || target.end > through ||
        (ends.contains(target.end) && ends.at(target.end).unixMs.has_value());
  }
  kj::Promise<bool> prepareMerge(uint64_t predecessor, std::span<const File> inputs) override;
  uint64_t chainChecksum(const Database& scope, uint64_t position) override {
    if (!position) {
      KJ_REQUIRE(scope == db && leaseValid(term));
      return 0;
    }
    return chainEnd(scope, position).checksum;
  }
  uint32_t chainPageSize(const Database& scope, uint64_t position) override {
    return chainEnd(scope, position).pageSize;
  }
  void snapshot(const Database& scope,
      const std::function<void(const ltx::Header&, const ltx::Pages&)>& visit) override {
    KJ_REQUIRE(prefixInBucket(scope, term, through), "snapshot before registration");
    KJ_REQUIRE(bool(hooks.snapshot), "no snapshot provider");
    hooks.snapshot(visit);
  }
  kj::Promise<Snapshot> prepareSnapshot(const Database& scope, uint64_t minimum) override {
    KJ_REQUIRE(scope == db && ready(), "snapshot outside open owner");
    if (!hooks.point && !hooks.prepareSnapshot) co_return Snapshot{};
    auto position = publication().confirmed;
    if (position < minimum && hooks.point) co_return Snapshot{};
    position = std::max(position, minimum);
    if (!hooks.point) {
      // The kernel may choose a later commit. While the handoff is
      // outstanding a small PUT can retire it inside a larger range.
      KJ_REQUIRE(!handoff);
      handoff = position;
      KJ_DEFER(handoff.reset(); retired.clear());
      auto live = co_await hooks.prepareSnapshot(position);
      if (!live) co_return Snapshot{};
      ltx::Header h{};
      live([&](const ltx::Header& header, const ltx::Pages&) { h = header; });
      KJ_REQUIRE(ready() && h.last && h.last >= position && h.last <= publication().confirmed,
          "unconfirmed live snapshot");
      auto end = retired.contains(h.last) ? retired.at(h.last) : chainEnd(db, h.last);
      if (!end.unixMs) {
        KJ_REQUIRE(bool(hooks.verifyHistory));
        auto history = co_await hooks.verifyHistory();
        KJ_REQUIRE(ready() && history && history->history.database() == db);
        auto& files = history->history.fileEnds();
        KJ_REQUIRE(files.contains(h.last) && files.at(h.last).agrees(end), "unverified snapshot time");
        end = files.at(h.last);
      }
      KJ_REQUIRE(end.unixMs.has_value() && end.pageCount == h.pageCount && end.pageSize == h.pageSize,
          "different pinned image");
      h.timestampMs = *end.unixMs;
      pinnedEnd = std::pair{h.last, end};
      co_return [this, h, live = std::move(live)](const Visit& visit) {
        KJ_REQUIRE(ready(), "lost owner before snapshot");
        live([&](const ltx::Header&, const ltx::Pages& pages) { visit(h, pages); });
      };
    }
    Snapshot pinned = hooks.snapshot;
    if (hooks.prepareSnapshot) pinned = co_await hooks.prepareSnapshot(position);
    if (!pinned) co_return Snapshot{};
    co_return [this, position, pinned = std::move(pinned)](const Visit& visit) {
      KJ_REQUIRE(ready(), "lost owner during snapshot preparation");
      pinned([&](const ltx::Header& header, const ltx::Pages& pages) {
        KJ_REQUIRE(header.last >= position && header.last <= publication().confirmed,
            "unconfirmed snapshot position");
        auto image = point(db, header.last).image;
        KJ_REQUIRE(header.pageCount == image.pageCount &&
            header.pageSize == image.pageSize, "different pinned snapshot");
        visit(header, pages);
      });
    };
  }
  bool leaseValid(Term epoch) const override {
    return epoch == term && holder.owns(db, epoch) && io.leaseHeld(record);
  }
  kj::Promise<bool> latest(Term epoch) override {
    if (!leaseValid(epoch)) co_return false;
    bool current = co_await hooks.latest(epoch);
    co_return current && leaseValid(epoch);
  }
  kj::Promise<bool> settling(Term epoch) {
    if (!hooks.settling) co_return co_await latest(epoch);
    if (!leaseValid(epoch)) co_return false;
    bool current = co_await hooks.settling(epoch);
    co_return current && leaseValid(epoch);
  }
  // The uploader calls this for a successful create or for an exact
  // contiguous file discovered after a lost reply. Both retire the same
  // owner entries. A replacement of an already published range is a no-op.
  void published(const FileKey& file) override {
    (void)key(file);
    auto& f = file.file;
    KJ_REQUIRE(f.kind != File::CUT && prefixInBucket(file.database, f.term, f.start - 1),
        "unrelated or discontinuous publication");
    if (f.end <= through) {
      if (f.kind == File::SNAPSHOT) {
        if (pinnedEnd && pinnedEnd->first == f.end) ends.emplace(*pinnedEnd);
        if (ends.contains(f.end)) ends.erase(ends.begin(), ends.lower_bound(f.end));
      }
      return;
    }
    ChainEnd next;
    if (!hooks.point && f.kind == File::SNAPSHOT) {
      next = chainEnd(db, f.end);
    } else if (f.kind == File::SNAPSHOT) {
      // A snapshot answer (including a completed listing after a lost
      // PUT) can precede local flush. Verify the admitted endpoint and
      // let the log defer confirmation and the refund until that flush.
      auto verified = point(db, f.end);
      next = {verified.image.pageSize, verified.checksum};
    } else {
      auto last = log.releasedEnd(db, term, f.end);
      // uploaded() can retire the last record before the uploader
      // packs the suffix. Save exactly this boundary, not the newest
      // flushed WAL position, which may be several commits ahead.
      next = {last.pageSize, last.checksum, last.pageCount, last.unixMs};
      if (handoff && *handoff < f.end) {
        for (auto n = std::max(through + 1, *handoff); n < f.end; ++n) {
          retired.emplace(n, chainEnd(db, n));
        }
      }
    }
    auto [at, added] = ends.emplace(f.end, next);
    KJ_REQUIRE(at->second.agrees(next), "different published endpoint");
    if (persist) pending.emplace_back(file, through);
    else log.uploaded(file);
    KJ_REQUIRE(leaseValid(term), "lost lease during publication");
    if (f.kind == File::SNAPSHOT) ends.erase(ends.begin(), ends.lower_bound(f.end));
    through = f.end;
  }
  bool abandoned(const MultipartCandidate& candidate) const override {
    return candidate.key.database == db && leaseValid(term) && hooks.abandoned && hooks.abandoned(candidate);
  }

private:
  Database db;
  Term term;
  TermRecord record;
  std::optional<FacetName> name;
  ShardOpenings& holder;
  OwnerLog& log;
  OwnerIO& io;
  PublicationHooks hooks;
  // Borrowed from the single active prepareMerge coroutine on LOG.
  kj::PromiseFulfiller<std::shared_ptr<const PriorHistory>>* stopReplay = nullptr;
  uint64_t through;
  ChainEnd recoveredEnd;
  FileEnds ends;
  std::optional<uint64_t> handoff;
  FileEnds retired;
  std::optional<std::pair<uint64_t, ChainEnd>> pinnedEnd;
  Persist persist;
  bool saving = false;
  std::deque<std::pair<FileKey, uint64_t>> pending;
  bool opened = false;

  bool hasMergeEnds(uint64_t predecessor, std::span<const File> inputs) const {
    return hooks.point || ((!predecessor || ends.contains(predecessor)) &&
        std::ranges::all_of(inputs, [&](const File& file) { return ends.contains(file.end); }));
  }

  bool registered() const {
    if (!name) return true;
    auto proof = hooks.registration();
    return proof && proof->database == db && proof->term == term && proof->name == *name;
  }
  ChainEnd chainEnd(const Database& scope, uint64_t position) const {
    if (hooks.point) {
      auto value = point(scope, position);
      return {value.image.pageSize, value.checksum};
    }
    KJ_REQUIRE(position && prefixInBucket(scope, term, std::min(position, through)),
        "inactive publication boundary");
    if (pinnedEnd && pinnedEnd->first == position) return pinnedEnd->second;
    if (position <= through) {
      auto it = ends.find(position);
      KJ_REQUIRE(it != ends.end(), "missing verified publication boundary");
      return it->second;
    }
    auto tail = log.releasedEnd(db, term, position);
    return {tail.pageSize, tail.checksum, tail.pageCount, tail.unixMs};
  }
  PublicationPoint point(const Database& scope, uint64_t position) const {
    KJ_REQUIRE(scope == db && leaseValid(term) && position && hooks.point);
    auto value = hooks.point(position);
    (void)value.image.sizeAt(db, term, position);
    return value;
  }
};

}  // namespace coworkerd::data
