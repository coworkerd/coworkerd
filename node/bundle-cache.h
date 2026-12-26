#pragma once

#include "config.h"
#include "object-store.h"
#include <kj/async.h>

#include <atomic>
#include <deque>
#include <list>
#include <map>
#include <memory>

namespace coworkerd {

// What the node reports of its cache. Read from any thread.
struct BundleCacheStats {
  std::atomic<uint64_t> entries = 0, bytes = 0, hits = 0, misses = 0, fetchStarted = 0, fetchSucceeded = 0,
      fetchedBytes = 0, singleFlightMerged = 0, evictions = 0, notKept = 0;
  std::string json(uint64_t maxBytes) const;
};

// Static files on the local disk, one cache with one bound for the whole
// node. A file is fetched at its first request and stays until its space is
// needed, the least recently used one goes first. Its name is the hash of its
// bytes, so a file never gets old and nothing is ever fetched again to check
// it. The hash is checked when a file comes from the bucket, and once more
// when a later process first reads it, not at every answer. One tenant's
// request never reads another tenant's file, even one with the same hash.
// One thread owns this object, its client and its timer.
class BundleCache final: private kj::TaskSet::ErrorHandler {
public:
  BundleCache(ObjectStore& storage, BundleCacheConfig config, kj::Timer& timer, BundleCacheStats& stats);
  // Bytes that match the hash, or the reason why there are none. A damaged
  // copy is fetched again. A file that cannot be kept is served all the same.
  struct Read { std::string bytes; std::string reason; };
  kj::Promise<Read> read(std::string tenantId, std::string hash, double remainingMs);

private:
  struct Entry {
    uint64_t length;
    bool verified;  // by this process
    std::list<std::string>::iterator used;
  };
  struct Fetched { std::shared_ptr<const std::string> bytes; std::string reason; };
  // Downloads at once. The others wait for their turn, and each request only
  // until its own deadline. A download goes on without its request.
  static constexpr unsigned DOWNLOADS = 32;

  ObjectStore& storage;
  const BundleCacheConfig settings;
  kj::Timer& timer;
  BundleCacheStats& stats;
  std::map<std::string, Entry> index;  // by the name on the disk, <tenant>.<hash>
  std::list<std::string> lru;
  uint64_t bytes = 0;
  bool writeFailed = false;
  unsigned downloads = 0;
  std::deque<kj::Own<kj::PromiseFulfiller<void>>> turns;
  std::map<std::string, std::unique_ptr<kj::ForkedPromise<Fetched>>> flights;
  kj::TaskSet tasks;

  void taskFailed(kj::Exception&& error) override;
  void add(std::string name, uint64_t length, bool verified);
  void drop(const std::string& name);
  void makeRoom(uint64_t size);
  void keep(const std::string& name, const std::string& content);
  kj::Promise<Fetched> fetch(std::string tenantId, std::string hash);
};
}  // namespace coworkerd
