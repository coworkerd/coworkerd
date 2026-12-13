#pragma once

#include "keys.h"
#include "read-rules.h"

#include <kj/async.h>

#include <cstdint>
#include <optional>
#include <span>
#include <string>

// docs/durable-data-format.md §10 and docs/bucket-format.md §§6.1, 8–9.
// Restore only at kept file ends. The last commit's wall time selects files,
// and the normal chain and checksum rules still apply. A restore is a copy.
namespace coworkerd::data {

struct Bookmark {
  Database database;
  uint64_t through, checksum;
};
struct KeptFile {
  File file;
  int64_t unixMs;
  uint64_t postChecksum;
};
std::optional<Bookmark> restorePoint(const Database&, std::span<const KeptFile>, int64_t targetUnixMs);

// Fake a lost answer at every step. reserve registers a random target and
// commits the restoring entry before any data is written. A retry recovers
// that same id from the manifest. Publish the completed target only after
// replay and verification have reached the requested bookmark.
class RestoreIO {
public:
  virtual ~RestoreIO() = default;
  virtual kj::Promise<Database> reserve(std::string tenantId, std::string name, Bookmark) = 0;
  virtual kj::Promise<void> copy(Bookmark, Database target) = 0;
  virtual kj::Promise<void> activate(Database target) = 0;
};

kj::Promise<Database> restore(RestoreIO&, std::string tenantId, std::string name, Bookmark);

}  // namespace coworkerd::data
