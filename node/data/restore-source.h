#pragma once

#include "node-restore.h"

#include <kj/filesystem.h>
#include <kj/io.h>

#include <filesystem>

namespace coworkerd::data {

// Off the tenant loop. Each worker owns its ObjectStore, event loop and
// private files. Only a fully selected image crosses the worker boundary.
struct RestoreBucket {
  std::function<kj::Promise<ObjectListingPage>(std::string, std::string)> list;
  std::function<kj::Promise<std::optional<ListedObject>>(std::string)> head;
  std::function<kj::Promise<ObjectResponse>(std::string, uint64_t, uint64_t, std::string)> range;

  template <class Store>
  static RestoreBucket from(Store& s) {
    return {
      [&s](auto prefix, auto token) { return s.listPage(std::move(prefix), 1000, std::move(token)); },
      [&s](auto name) { return s.headObject(std::move(name)); },
      [&s](auto name, auto at, auto n, auto tag) {
        return s.getRange(std::move(name), at, n, std::move(tag));
      }
    };
  }
};

struct RestoreSnapshot {
  RestoreRequest request;
  RestoreImage image;
  std::shared_ptr<const kj::OwnFd> file;
  // Read one window on the file worker. Page numbers start at one.
  std::string read(uint32_t first) const;
};

using RestoreSelection = std::shared_ptr<const RestoreSnapshot>;
kj::Promise<RestoreSelection> lookupRestore(RestoreBucket, const kj::Directory& scratch,
    Database, std::variant<int64_t, Bookmark>, uint64_t retentionMs, std::function<bool()> current);

// Keep the snapshot alive until the last page has been consumed. A missing
// point never starts an image. Supply worker reads, even for the first page.
using RestoreWindow = std::function<kj::Promise<std::string>(RestoreSelection, uint32_t)>;
kj::Promise<bool> streamRestore(RestoreSelection, Bookmark, RestorePages&, RestoreWindow);

// Marshal only owned arguments to a recovery worker. The caller supplies
// cancellation and deadline checks there, including while the worker reads.
using RestoreAddress = std::variant<int64_t, Bookmark>;
RestoreSelection runRestoreLookup(ObjectStoreConfig, const std::filesystem::path&, Database,
    RestoreAddress, uint64_t retentionMs, std::function<bool()> current);

using ScheduleRestore = std::function<kj::Promise<RestoreSelection>(Database, RestoreAddress)>;
NodeRestoreSelector bucketRestoreSelector(ScheduleRestore);
kj::Promise<bool> readRestoreSource(ScheduleRestore, RestoreWindow, Bookmark, RestorePages&);

OpenRestoreCopy bucketRestoreCopy(ScheduleRestore, RestoreWindow, OpenRestoreTarget);

// One pool shared by the tenant writer's selections and page reads.
// A serial copy needs one slot at a time. Two slots allow an unrelated
// copy to progress while one source is slow. Saturation is retryable and
// never queues more images or windows than the configured concurrency.
class RestoreWorkers {
public:
  using Lookup = std::function<RestoreSelection(Database, RestoreAddress, std::function<bool()>)>;
  RestoreWorkers(uint32_t concurrency, ObjectStoreConfig, std::filesystem::path scratch, uint64_t retentionMs);
  RestoreWorkers(uint32_t concurrency, Lookup);
  KJ_DISALLOW_COPY_AND_MOVE(RestoreWorkers);

  // The callbacks cannot extend the pool's lifetime. Dropping a pending
  // promise asks its worker to stop at the next I/O boundary.
  ScheduleRestore schedule() const;
  RestoreWindow window() const;

private:
  struct Pool;
  std::shared_ptr<Pool> workers;
};

}  // namespace coworkerd::data
