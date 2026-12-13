#pragma once

#include "keys.h"
#include "ltx.h"
#include "owner-log.h"
#include "read-rules.h"

#include <kj/async.h>

#include <cstdint>
#include <optional>
#include <functional>
#include <string>
#include <vector>

namespace coworkerd {
class ObjectStore;
}

// docs/durable-data-format.md §§4.2, 4.4, 5, 8, 10, 12. Defaults are a
// 30 s upload interval, 64 small logs or 32 MiB for a merge, and a snapshot
// at max(database bytes, 4 MiB) of logs selected by the reader.
namespace coworkerd::data {

struct UploadPolicy {
  uint64_t intervalMs, mergeCount, mergeBytes, snapshotFloorBytes, idleMs, retentionMs;
};
struct UploadState {
  uint64_t databaseBytes, smallCount, smallBytes, selectedLogBytes;
  uint64_t sinceUploadMs, idleMs;
  bool dirty, mergeOrSnapshotActive;
};
enum class UploadAction { NONE, SMALL_LOG, MERGE, SNAPSHOT };
UploadAction nextUpload(const UploadPolicy&, const UploadState&);

// Tests vary disk pressure, transaction boundaries, chain checksums, lease
// loss between operations and the result of the latest-term read. Local
// small logs may be evicted first. A miss falls back to the bucket.
class UploadSource {
public:
  virtual ~UploadSource() = default;
  virtual void commits(const FileKey&, const std::function<void(const Commit&)>&) = 0;
  virtual std::optional<std::string> localLog(const FileKey&) = 0;
  virtual uint64_t chainChecksum(const Database&, uint64_t position) = 0;
  // Page count and commit position are fixed by a single read transaction.
  virtual void snapshot(const Database&, const std::function<void(const ltx::Header&, const ltx::Pages&)>&) = 0;
  virtual bool leaseValid() const = 0;
  virtual kj::Promise<bool> latest(Term) = 0;
  virtual void published(const FileKey&) = 0;
};

// The multipart fake can lose completion replies and refuse a changed ETag.
// Resolve an ambiguous completion by name and abandon the old upload before
// retrying an absent object. Shared small logs use one conditional request.
class LargeFileIO {
public:
  virtual ~LargeFileIO() = default;
  virtual kj::Promise<void> publish(FileKey, ltx::Pages, ltx::Header, uint64_t postChecksum) = 0;
  virtual kj::Promise<std::string> range(FileKey, uint64_t offset, uint64_t size, std::string etag) = 0;
};

// Verify both ends of a merge and the snapshot's database checksum before
// publication. List by pages after a snapshot, including late partner logs.
// Before deletion require retention elapsed, replacement present, then a
// fresh latest-term check. No higher-term or unknown file may be removed.
kj::Promise<void> upload(ObjectStore&, LargeFileIO&, UploadSource&, FileKey, std::vector<File> inputs);
kj::Promise<void> prune(ObjectStore&, UploadSource&, Database, Term, UploadPolicy, std::vector<Covered>);

}  // namespace coworkerd::data
