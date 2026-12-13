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

// docs/durable-data-format.md §§4.2, 4.4, 5, 8, 10, 12. Defaults are a
// 30 s upload interval, 64 small logs or 32 MiB for a merge, and a snapshot
// at max(database bytes, 4 MiB) of logs selected by the reader.
namespace coworkerd::data {

struct UploadPolicy {
  uint64_t intervalMs, mergeCount, mergeBytes, snapshotFloorBytes, idleMs, retentionMs;
  uint64_t singleRequestBytes;  // encoded small log, split only between commits
};
struct UploadState {
  uint64_t databaseBytes, smallCount, smallBytes, selectedLogBytes;
  uint64_t sinceUploadMs, idleMs;
  bool dirty, mergeOrSnapshotActive;
};
enum class UploadAction { NONE, SMALL_LOG, MERGE, SNAPSHOT };
UploadAction nextUpload(const UploadPolicy&, const UploadState&);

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
  virtual bool leaseValid(Term) const = 0;
  virtual kj::Promise<bool> latest(Term) = 0;
  virtual void published(const FileKey&) = 0;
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
  virtual kj::Promise<void> remove(FileKey) = 0;
};

// One instance per database and owner term. A 409 or unknown write outcome
// requires a probe by name. If completion is uncertain and the key is absent,
// abort before retrying. On NoSuchUpload probe again for a late completion.
// Every range uses the original ETag. Verify both merge endpoints and the
// snapshot checksum against the chain before making the object visible.
class Uploader {
public:
  Uploader(Database, Term, UploadPolicy, UploadStore&, UploadSource&, const ltx::Codec&, const ReadRules&);
  ~Uploader();
  // Reuse the opener's paged listing and plan. Serialize merge and snapshot.
  // Include late partner files by listing again after snapshot publication.
  void firstOpen(std::span<const ListedObject>, const ReadPlan&);
  kj::Promise<void> upload(FileKey, std::vector<File> inputs);
  // Retention elapsed, replacement present, latest term freshly confirmed,
  // then delete. Never remove a higher-term or unrecognized file.
  kj::Promise<void> prune(std::vector<Covered>);

private:
  struct State;
  std::unique_ptr<State> state;
};

}  // namespace coworkerd::data
