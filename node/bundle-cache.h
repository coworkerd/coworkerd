#pragma once

#include "config.h"
#include "object-store.h"
#include "state/keys.h"
#include <kj/async.h>

#include <atomic>
#include <deque>
#include <map>
#include <memory>
#include <optional>

namespace coworkerd {

// What the node reports of its cache. Read from any thread.
struct BundleCacheStats {
  std::atomic<uint64_t> bytes = 0, hits = 0, misses = 0, fetchStarted = 0, fetchSucceeded = 0, fetchedBytes = 0,
      singleFlightMerged = 0, evictions = 0, notKept = 0;
  std::string json(uint64_t maxBytes) const;
};

// All immutable files on the local disk, including definitions and package
// directories. A file's name identifies its tenant, kind and content hash.
// What is not there is fetched, and stays until the directory
// reaches its bound and the least recently used files go. Nothing is listed
// in memory and nothing gets old. One tenant's request never reads another
// tenant's file, even one with the same hash. One thread owns this object,
// its client and its timer.
class BundleCache final: private kj::TaskSet::ErrorHandler {
public:
  BundleCache(ObjectStore& storage, BundleCacheConfig config, kj::Timer& timer, BundleCacheStats& stats);
  struct File {
    std::string tenantId, hash;
    uint64_t length;
    state::CodeKey::Kind kind = state::CodeKey::MODULE;
  };
  // Bytes with this length that matched the hash when they came from the
  // bucket, or the reason why there are none. With `check` the bytes from
  // the disk are hashed again. A damaged copy is fetched again. A file that
  // cannot be kept is served all the same.
  struct Read { std::string bytes; std::string reason; };
  kj::Promise<Read> read(File file, bool check, double remainingMs);
  // Fetches the file unless it is on the disk. The reason if that fails.
  kj::Promise<std::string> ensure(File file, double remainingMs);

  // The exact bytes for validation by the catalog. Only a confirmed
  // NoSuchKey is an absence. Never keep a bad reply on disk.
  kj::Promise<std::optional<std::string>> metadata(state::CodeKey key, double remainingMs);

private:
  struct Fetched {
    std::shared_ptr<const std::string> bytes;
    std::string reason;
    bool absent = false;
    unsigned httpStatus = 0;
  };
  // Downloads at once. The others wait for their turn, and each request only
  // until its own deadline. A download goes on without its request.
  static constexpr unsigned DOWNLOADS = 32;

  ObjectStore& storage;
  const BundleCacheConfig settings;
  kj::Timer& timer;
  BundleCacheStats& stats;
  std::optional<uint64_t> used;  // unknown until the first file is kept
  bool writeFailed = false;
  unsigned downloads = 0;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> turns;
  std::map<std::string, std::unique_ptr<kj::ForkedPromise<Fetched>>> flights;
  kj::TaskSet tasks;

  void taskFailed(kj::Exception&& error) override;
  void makeRoom(uint64_t size);
  void keep(const std::string& name, const std::string& content);
  kj::Promise<Fetched> fetch(File file);
  kj::Promise<Fetched> download(File file, double remainingMs);
};
}  // namespace coworkerd
