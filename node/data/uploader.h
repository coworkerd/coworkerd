#pragma once

#include "owner-log.h"
#include "read-rules.h"
#include "object-store.h"

#include <kj/async.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

// docs/durable-data-format.md §§2, 4.2, 4.4, 5, 6.5, 8, 10, 12. Defaults are a
// 30 s upload interval, 64 small logs or 32 MiB for a merge, and a snapshot
// at max(database bytes, 4 MiB) of logs selected by the reader.
namespace coworkerd::data {

struct UploadPolicy {
  uint64_t intervalMs, mergeCount, mergeBytes, snapshotFloorBytes, idleMs, retentionMs;
  uint64_t singleRequestBytes;  // encoded small log, split only between commits
};
struct UploadState {
  uint64_t databaseBytes, smallCount, smallBytes, selectedLogBytes;
  uint64_t mergedCount, mergedBytes;  // log/1/ still beyond the snapshot
  uint64_t sinceUploadMs, idleMs;
  bool dirty, mergeOrSnapshotActive;
};
enum class UploadAction { NONE, SMALL_LOG, MERGE, SNAPSHOT };
UploadAction nextUpload(const UploadPolicy&, const UploadState&);

struct MultipartCandidate {
  FileKey key;
  std::string id;
  uint64_t initiatedUnixMs;
};
struct MultipartCandidates {
  std::vector<MultipartCandidate> uploads;
  std::string nextKeyMarker, nextUploadIdMarker;
};

class UploadSource {
public:
  virtual ~UploadSource() = default;
  virtual uint64_t monotonicMs() const = 0;
  virtual uint64_t nowUnixMs() const = 0;
  virtual void commits(const FileKey&, const std::function<void(const Commit&)>&) = 0;
  // Budget pressure evicts local logs before databases. Fetch misses from
  // the bucket. Cache eviction cannot invalidate the unmerged file list.
  virtual std::optional<std::string> localLog(const FileKey&) = 0;
  virtual void cacheLog(const FileKey&, std::string bytes) = 0;
  virtual void evictLog(const FileKey&) = 0;
  virtual uint64_t chainChecksum(const Database&, uint64_t position) = 0;
  // Page count and commit position are fixed by a single read transaction.
  virtual void snapshot(const Database&, const std::function<void(const ltx::Header&, const ltx::Pages&)>&) = 0;
  // Judge the owner's epoch on its lease clock. Stop mutations on learning
  // of namespace deletion. A missing term fails latest just like replacement.
  virtual bool leaseValid(Term) const = 0;
  virtual kj::Promise<bool> latest(Term) = 0;
  virtual void published(const FileKey&) = 0;
  virtual std::optional<uint64_t> retentionStartUnixMs(const Covered&) const = 0;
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
  virtual kj::Promise<std::optional<ListedObject>> probe(FileKey) = 0;  // initial size and ETag
  virtual kj::Promise<std::string> range(FileKey, uint64_t offset, uint64_t size, std::string etag) = 0;
  virtual kj::Promise<CreateResult> createSmallLog(FileKey, std::string bytes) = 0;
  virtual kj::Promise<std::string> begin(FileKey) = 0;
  virtual kj::Promise<std::string> part(FileKey, std::string id, uint32_t number, std::string bytes) = 0;
  virtual kj::Promise<void> complete(FileKey, std::string id, std::vector<std::string> etags) = 0;
  virtual kj::Promise<bool> abort(FileKey, std::string id) = 0;  // false only for NoSuchUpload
  virtual kj::Promise<MultipartCandidates> multipart(Database, std::string keyMarker,
      std::string uploadIdMarker) = 0;
  virtual kj::Promise<void> remove(FileKey) = 0;

  // Facets only. Both operations require FacetKey{database, true} with a
  // nonzero number. Create only if absent. Probe that exact immutable mark
  // after a conflict or lost reply. Only a definite absence returns false.
  virtual kj::Promise<CreateResult> markFacetDeleted(FacetKey) = 0;
  virtual kj::Promise<bool> facetDeleted(FacetKey) = 0;
  // One full listed key under this nonzero database's exact slash-terminated
  // databasePrefix. Reject any other path. Preserve the key verbatim, even
  // when it cannot be parsed as a FileKey. Never remove registry entries.
  virtual kj::Promise<void> removeFacetObject(Database, std::string listedKey) = 0;
};

// The ObjectStore outlives the adapter and its operations.
std::unique_ptr<UploadStore> makeUploadStore(ObjectStore&);

// One instance per database and owner term. A 409 or unknown write outcome
// requires a probe by name. If completion is uncertain and the key is absent,
// abort before retrying. On NoSuchUpload probe again for a late completion.
// Every range uses the original ETag. Verify both merge endpoints and the
// snapshot checksum against the chain before making the object visible.
// Compute the latter independently with Checksums from the same transaction
// as the snapshot pages. A trailer echoing the supplied checksum proves nothing.
class Uploader {
public:
  Uploader(Database, Term, UploadPolicy, UploadStore&, UploadSource&, const ltx::Codec&,
      const ReadRules&, const ltx::Checksums&);
  ~Uploader();
  // Reuse the opener's uncovered logs and plan. Serialize merge and snapshot.
  // Include late partner files by listing again after snapshot publication.
  void firstOpen(std::span<const ListedObject>, const ReadPlan&);
  // Use the monotonic clock, the last write and the maintained log window.
  // A second merge combines accumulated merged logs within log/1/.
  kj::Promise<void> tick(uint64_t databaseBytes, uint64_t committedThrough,
      uint64_t lastWriteMonotonicMs);
  kj::Promise<void> upload(FileKey, std::vector<File> inputs);
  // List candidates by page. Before each abort check that the upload is
  // abandoned and the lease still holds. Probe after NoSuchUpload.
  kj::Promise<void> expire();
  // Retention elapsed, replacement present, latest term freshly confirmed,
  // then delete. Never remove a higher-term or unrecognized file.
  // A nonzero retention period requires a reliable start time. Zero needs
  // none. Recheck lease before each deletion. Await before reusing carry.
  kj::Promise<void> prune(std::vector<ListedObject> page, CoverageState& carry);

  // The owner requests deletion of this instance's assigned facet. Reject
  // database zero before I/O. Confirm the .deleted mark before any cleanup.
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
