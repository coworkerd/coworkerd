#pragma once

#include "keys.h"
#include "read-rules.h"

#include <kj/async.h>

#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <variant>

// docs/durable-data-format.md §10 and docs/bucket-format.md §§6.1, 8–9.
// Restore only at kept file ends. The last commit's wall time selects files,
// and the normal chain and checksum rules still apply. A restore is a copy.
namespace coworkerd::data {

struct Bookmark {
  Database database;
  uint64_t through, checksum;
};
struct RestoreRequest {
  std::string sourceNamespaceId;
  std::variant<int64_t, Bookmark> requested;  // Unix milliseconds or bookmark
  Bookmark resolved;
};
struct KeptFile {
  File file;
  int64_t unixMs;
  uint64_t postChecksum;
};
// Fold one page of eligible file ends at a time. The caller resolves the
// retained chain including later boundaries first. Never cross a gap or
// interpolate inside a file. Carry only the best eligible end so far.
std::optional<Bookmark> restorePoint(const Database&, std::span<const KeptFile> page, int64_t targetUnixMs,
    std::optional<Bookmark> best);

// Require two successive complete listings with identical names. Exclude
// covered files once retention expires, even when they are still listed.
// A copy can include an unconfirmed commit that arrived before a successor's
// cut and is excluded from the source by that cut later (§10). The copy
// describes the observed state and never changes the source.
// Fake a lost answer at every step. Require source and target in the
// same tenant. Register a random target and commit the restoring entry
// before writing any data. A retry recovers its id and resolved position
// for the same source and request. Reject a different intent
// and recheck the reservation before activation. Never serve an entry marked as
// restoring. Only after replay and verification reach the bookmark may
// activate remove that mark in a later revision. Abandon via normal deletion.
class RestoreIO {
public:
  virtual ~RestoreIO() = default;
  struct Reservation {
    Database target;
    Bookmark resolved;
  };
  virtual kj::Promise<Reservation> reserve(std::string tenantId, std::string name, RestoreRequest) = 0;
  virtual kj::Promise<void> copy(Bookmark, Database target) = 0;
  virtual kj::Promise<void> activate(Database target) = 0;
};

kj::Promise<Database> restore(RestoreIO&, std::string tenantId, std::string name, RestoreRequest);

}  // namespace coworkerd::data
