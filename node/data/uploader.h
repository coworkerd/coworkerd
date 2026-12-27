#pragma once

#include "owner-log.h"
#include "read-rules.h"
#include "object-store.h"

#include <kj/async.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <variant>
#include <vector>

// docs/durable-data-format.md §§2, 4, 5, 6.5, 8, 10–12. Defaults are a
// 30 s upload interval, 64 small logs or 32 MiB for a merge, and a snapshot
// at max(database bytes, 4 MiB) of selected logs or more than 128 selected
// small logs (selected logs of either kind while there is no snapshot)
// for a database of at most 256 MiB. Idle delay defaults to
// five minutes. Retention defaults to zero or 7 days for D1.
// Idleness makes a merge of small logs due and merges only those. Merged
// logs are merged with each other by count or bytes alone.
namespace coworkerd::data {

class UploadScratch;

struct UploadPolicy {
  uint64_t intervalMs, mergeCount, mergeBytes, snapshotFloorBytes, idleMs, retentionMs;
  uint64_t singleRequestBytes;  // encoded small log, split only between commits
};
struct UploadState {
  uint64_t databaseBytes, smallCount, smallBytes, selectedLogBytes;
  uint64_t mergedCount, mergedBytes;  // merged logs beyond the snapshot
  uint64_t sinceUploadMs, idleMs;
  bool dirty, mergeOrSnapshotActive;
  // Small logs or, while there is no snapshot, logs of either kind.
  // Independent of the eligible merge window.
  uint64_t selectedSmallLogs = 0;
  bool compactionAllowed = true;
};
enum class UploadAction { NONE, SMALL_LOG, MERGE, SNAPSHOT };
UploadAction nextUpload(const UploadPolicy&, const UploadState&);

struct SmallLogWarning {
  uint64_t count;
  const char* decision;
  const char* reason;
};

struct MultipartCandidate {
  FileKey key;
  std::string id;
  uint64_t initiatedUnixMs;
  uint64_t pageDateUnixMs = 0;
  // Set only for the exact local attempt after it stopped before Complete.
  bool stoppedBeforeComplete = false;
};
struct MultipartCandidates {
  std::vector<MultipartCandidate> uploads;
  std::string nextKeyMarker, nextUploadIdMarker;
};

// Background cleanup only. A writer still resolves its own uncertain PUT,
// and an explicit facet deletion still removes its marked directory.
struct UploadCleanup {
  bool recordOnly = true;
  // Only this open stream remembers completed reports. Eviction releases
  // both sets. Reopening can report the same names once again.
  struct Reports {
    std::set<std::string> files;
    std::set<std::pair<std::string, std::string>> uploads;  // file name and upload ID
  } reported;
  bool reportedFile(const File& file) const {
    return recordOnly && !reported.files.empty() && reported.files.contains(fileName(file));
  }

  // Emit proofs incrementally for wide ranges. Only the final call (null
  // witness) identifies a candidate that passed every check.
  std::function<void(const FileKey&, const File*)> prune;
  std::function<void(const MultipartCandidate&)> expire;
  // A record-only stream without reporters has no proof work.
  bool enabled() const { return !recordOnly || prune || expire; }
};

class UploadSource {
public:
  UploadCleanup cleanup;
  bool maintenanceStopped = false;
  virtual ~UploadSource() = default;
  // Only scheduled work needs a current view of the other owners.
  virtual bool compactionAllowed() const { return false; }
  virtual uint64_t monotonicMs() const = 0;
  // Confirm the opening cut and all commits preceding the proposed small
  // log. No database file write or prune until the cut is answered (§6.5).
  // An answered earlier cut suffices only for this process with unbroken
  // ownership across partner changes. Restart and release both require a new cut.
  // When queried about a prior term, return true only for the exact term
  // of the cut this process remembers answering under that ownership.
  virtual bool cutAnswered(const Database&, Term) const = 0;
  // For a numbered facet also require its exact registration to have
  // been confirmed, including on reopen with an already durable prefix.
  virtual bool prefixInBucket(const Database&, Term, uint64_t through) const = 0;
  virtual kj::Promise<void> ensureHint(AlarmHint) = 0;
  // Expose only a contiguous publishable prefix. A facet's records stay
  // unavailable until its exact registration is confirmed.
  virtual void commits(const FileKey&, const std::function<void(const Commit&)>&) = 0;
  using Index = std::vector<std::weak_ptr<const Commit>>;
  virtual Index uploadIndex(const FileKey&) { return {}; }
  virtual kj::Promise<void> packLogs(std::function<void()> work) { return stage(std::move(work)); }
  // Budget pressure evicts local logs before databases. Fetch misses from
  // the bucket. Cache eviction cannot invalidate the unmerged file list.
  virtual std::optional<std::string> localLog(const FileKey&) = 0;
  virtual void cacheLog(const FileKey&, std::string bytes) = 0;
  virtual void evictLog(const FileKey&) = 0;
  // A local restart can skip decoding a selected prefix. Resolve any
  // missing ends before the first merge that needs them.
  virtual bool canCompactWithoutReplay(const File&, std::span<const File>) const { return true; }
  // False when a completed replay no longer supplies these ends.
  // Transient failures throw and remain eligible for retry.
  virtual kj::Promise<bool> prepareMerge(uint64_t, std::span<const File>) { return true; }
  virtual uint64_t chainChecksum(const Database&, uint64_t position) = 0;
  // Same verified chain as chainChecksum, after a nonzero commit, even
  // for an empty database. Fail if unavailable. The WAL may be retired.
  virtual uint32_t chainPageSize(const Database&, uint64_t through) = 0;
  // Page count and commit position are fixed by a single read transaction.
  virtual void snapshot(const Database&, const std::function<void(const ltx::Header&, const ltx::Pages&)>&) = 0;
  // The process may need an asynchronous handoff to pin a single read
  // transaction. An empty result defers scheduled work without coverage.
  using Visit = std::function<void(const ltx::Header&, const ltx::Pages&)>;
  using Snapshot = std::function<void(const Visit&)>;
  virtual kj::Promise<Snapshot> prepareSnapshot(const Database& db, uint64_t minimum) {
    co_return [this, db](const Visit& visit) { snapshot(db, visit); };
  }
  // Judge the owner's epoch on its lease clock. Stop mutations on learning
  // of namespace deletion. A missing term fails latest just like replacement.
  virtual bool leaseValid(Term) const = 0;
  virtual kj::Promise<bool> latest(Term) = 0;
  // Deliver exact coverage only on the store's answer under a live epoch,
  // including new contiguous files found by a completed snapshot listing.
  // A late completion cannot confirm commits for a replaced owner.
  virtual void published(const FileKey&) = 0;
  // A live owner can advance (or shrink) during any store request.
  virtual void resample(uint64_t& bytes, uint64_t& committed, uint64_t& written) const {}
  // Live owners share staging limits across streams. Offline sources
  // can consume a borrowed page visitor inline.
  virtual std::string_view stagingTenant() const { return {}; }
  // A cancelled operation may drop the last reference between jobs.
  // Its close dispatcher must outlive the source and accept no borrowed state.
  using Dispose = void (*)(std::function<void()>);
  virtual Dispose disposeScratch() const { return nullptr; }
  virtual kj::Promise<void> stage(std::function<void()> work) {
    work();
    return kj::READY_NOW;
  }
  virtual kj::Promise<void> saveCoverage() { return kj::READY_NOW; }
  virtual void warnSmallLogs(SmallLogWarning) {}
  virtual void snapshotSlotDenied() {}
  // Require positive evidence of expiry and inactivity for this exact id.
  virtual bool abandoned(const MultipartCandidate&) const = 0;
};

// One operation per call. The ObjectStore adapter must not replay mutations
// internally. Check the lease immediately before each one, including retries.
// Fakes can race a conditional create, lose completion, deliver it late, or
// change an ETag between ranges. Check expiry policy for abandoned uploads.
class UploadStore {
public:
  virtual ~UploadStore() = default;
  virtual kj::Promise<ObjectListingPage> list(Database, std::string continuation) = 0;
  virtual kj::Promise<std::optional<ListedObject>> probe(FileKey) = 0;  // HEAD for initial size and ETag
  // Refresh missing or invalidated listing evidence even at zero retention.
  // Use listPage(key, 1) and require exact key equality. Keep that page's
  // store time and the listed modification time. Do not use HEAD for age.
  // A prefix collision or missing clock cannot authorize deletion. Fail I/O
  // errors and share a lookup among files covered by the same replacement.
  virtual kj::Promise<std::optional<ListedObject>> replacement(FileKey) = 0;
  virtual kj::Promise<std::string> range(FileKey, uint64_t offset, uint64_t size, std::string etag) = 0;
  virtual kj::Promise<CreateResult> createSmallLog(FileKey, std::string bytes) = 0;
  virtual kj::Promise<std::string> begin(FileKey) = 0;
  virtual kj::Promise<std::string> part(FileKey, std::string id, uint32_t number, std::string bytes) = 0;
  virtual kj::Promise<void> complete(FileKey, std::string id, std::vector<std::string> etags) = 0;
  virtual kj::Promise<bool> abort(FileKey, std::string id) = 0;  // false only for NoSuchUpload
  virtual kj::Promise<MultipartCandidates> multipart(Database, std::string keyMarker,
      std::string uploadIdMarker) = 0;
  // Check the hypothetical survivors without reserving a DELETE.
  virtual void previewRemoval(const File&) {}
  virtual kj::Promise<void> remove(FileKey) = 0;

  // A request is scoped to one numbered facet and one term (§2.1).
  // Create only if absent, with the same format-only body as the mark.
  // Confirm or remove only this exact name, never a whole request prefix.
  virtual kj::Promise<CreateResult> markFacetIntent(FacetIntentKey) = 0;
  virtual kj::Promise<bool> facetIntentPresent(FacetIntentKey) = 0;
  virtual kj::Promise<void> removeFacetIntent(FacetIntentKey) = 0;

  // Facets only. Both operations require FacetKey{database, true} with a
  // nonzero number. The body carries just the format number. Presence
  // alone decides. Create only if absent. Probe that exact immutable mark
  // after a conflict or lost reply. Only a definite absence returns false.
  virtual kj::Promise<CreateResult> markFacetDeleted(FacetKey) = 0;
  virtual kj::Promise<bool> facetDeleted(FacetKey) = 0;
  // One full listed key under this nonzero database's exact slash-terminated
  // databasePrefix. Reject any other path. Preserve the key verbatim, even
  // when it cannot be parsed as a FileKey. Never remove registry entries.
  virtual kj::Promise<void> removeFacetObject(Database, std::string listedKey) = 0;
};

// The ObjectStore outlives the adapter and its operations. Supply the same
// state::formatOnlyBody as the alarm adapter for immutable deletion marks.
std::unique_ptr<UploadStore> makeUploadStore(ObjectStore&, std::string formatBody);

// The first file of a D1 restore is an already checked image, not a
// sequence of local commits. Keep the multipart id with this destination
// across retries. A returned publication still needs a full destination
// read and digest check before activation (bucket-format.md section 9).
class RestoreUploader {
public:
  RestoreUploader(UploadStore&, const ltx::Codec&, const ltx::Checksums&);
  ~RestoreUploader();

  using Stage = std::function<kj::Promise<void>(std::function<void()>)>;
  struct Access {
    std::string tenant;
    // current checks the local grant, epoch, lease and answered cut without
    // yielding. confirm also reads the live reservation and owner term.
    std::function<bool()> current;
    std::function<kj::Promise<void>()> confirm;
    Stage stage;
    std::shared_ptr<UploadScratch> scratch = {};
  };
  kj::Promise<void> publish(FileKey, ltx::Header, uint64_t checksum, ltx::Pages, Access);
  // Before releasing this term, resolve an interrupted multipart attempt.
  // True means the interrupted operation left a visible file. Its bytes
  // still require a fresh verified read on retry.
  kj::Promise<bool> settle(FileKey, std::function<bool()> live);

private:
  struct State;
  std::unique_ptr<State> state;
};

// One instance per database and owner term. A 409, 412 or unknown write
// outcome requires a probe by exact name. If the multipart target is
// absent, await abort (success or NoSuchUpload), then probe again. Only absence
// after that answer permits another attempt under the same name for the
// same logical commits. A still later completion is harmless. Every range
// uses the original ETag. Restart the whole read on If-Match failure.
// Verify both merge endpoints and the snapshot checksum against the
// chain before making the object visible.
// Compute the latter independently with Checksums from the same transaction
// as the snapshot pages. A trailer echoing the supplied checksum proves nothing.
class Uploader {
public:
  Uploader(Database, Term, UploadPolicy, UploadStore&, UploadSource&, const ltx::Codec&,
      const ReadRules&, const ltx::Checksums&, std::shared_ptr<UploadScratch> = {});
  ~Uploader();
  // Reuse the opener's uncovered logs and plan. Serialize merge and snapshot.
  // The opening turn leaves the directory sweep to the regular timer.
  void firstOpen(std::span<const ListedObject>, const ReadPlan&);
  // What the next stream of this owner goes on with instead of a listing: the
  // selected files and the window of logs. Or why not. While an answer of the
  // store is open the directory may differ from what is known here.
  struct Selected {
    ReadPlan plan;
    std::vector<ListedObject> logs;
    bool sweep;
  };
  std::variant<Selected, const char*> selected() const;
  // This owner has already listed the directory, under a former term.
  void swept();
  // The database is open in its process again. A snapshot that was put off
  // while it was closed can be taken now.
  void reopened();
  // Selected small logs after the most recent snapshot or merge.
  uint64_t smallLogs() const;
  void checkSmallLogs();
  // Use the monotonic clock, the last write and the maintained log window.
  // A second merge combines accumulated merged logs under the log1- prefix.
  enum class Trigger { ON_DEMAND, INTERVAL, CLEANUP, COMPACTION_ONLY };
  bool due(uint64_t databaseBytes, uint64_t committedThrough, uint64_t lastWriteMonotonicMs,
      Trigger trigger = Trigger::INTERVAL) const;
  kj::Promise<void> tick(uint64_t databaseBytes, uint64_t committedThrough,
      uint64_t lastWriteMonotonicMs, Trigger trigger = Trigger::ON_DEMAND);
  // Only an unavailable reader or staging slot re-arms the opening turn.
  bool takeOpeningRetry();
  // A late snapshot, listing or cleanup must not block the next log.
  kj::Promise<void> uploadDue(uint64_t committedThrough, Trigger trigger = Trigger::ON_DEMAND);
  // Refresh the directory even when no further writes trigger compaction.
  kj::Promise<void> sweep();
  bool active(const MultipartCandidate&) const;
  // Publish small logs in commit order, awaiting each create or proof of
  // earlier coverage. Before publishing a small log, merged log or snapshot,
  // await ensureHint for the last newly covered alarm-setting commit (database
  // zero only), with its term, number and due time. Use the snapshot read
  // transaction's actual endpoint, including any unlogged tail. A failed
  // hint blocks publication. Replacing published history preserves active
  // alarms without recreating hints retired under §11.
  // A retained small log has already been measured. Visit the original
  // commits in order for chain, resize and hint checks, lending each only
  // during its callback. Supply the winning pages in ascending order.
  using RetainedPack = std::function<kj::Promise<ltx::Pages>(std::function<void(const Commit&)>)>;
  kj::Promise<void> upload(FileKey, std::vector<File> inputs, RetainedPack retained = {});
  // List candidates by page. Before each abort check that the upload is
  // abandoned and the lease still holds. Probe after NoSuchUpload.
  // A rejected continuation fails the pass. Start from the beginning
  // on the next scheduled call, without retrying inside this call.
  kj::Promise<void> expire();
  // Retention elapsed, replacement present, latest term freshly confirmed,
  // then delete. Never remove a higher-term or unrecognized file.
  // For every contributor compare its modification time with the store
  // time on its own listing page. Keep both across pages in CoverageState,
  // even at zero retention. Require coverage of the entire range. Off-chain
  // cuts alone bypass retention. Check our cut against the same listing
  // and discard the pass on a validator change (§§5, 6.5, 10).
  // Recheck lease before each deletion. Await before reusing carry.
  kj::Promise<void> prune(std::vector<ListedObject> page, CoverageState& carry);

  // The owner requests deletion of this instance's assigned facet. Reject
  // database zero before I/O. Close admission and settle admitted work
  // before calling. Confirm our request before checking the latest term
  // and publishing .deleted. Uncertainty leaves the number closed to writes.
  // Confirm the .deleted mark before any cleanup.
  // Missing or uncertain evidence stops the sweep. Unlike ordinary pruning,
  // the mark covers the entire directory, including unknown and late names.
  // List without a delimiter, one page at a time. Confirm the latest term
  // after the mark and before deletion. Check the lease immediately before
  // every mutation, including the mark and retries. Preserve the mark and
  // registration so a repeat can sweep late arrivals under the same number.
  kj::Promise<void> deleteFacet();

private:
  struct State;
  std::unique_ptr<State> state;
};

}  // namespace coworkerd::data
