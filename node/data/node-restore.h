#pragma once

#include "restore-copy.h"

namespace coworkerd::data {

// The tenant writer can retain this callable as control::SelectRestore.
// Each selection owns its lookup, including the listing and replay scratch.
using OpenRestoreSource = std::function<std::unique_ptr<RestoreSource>(const Database&)>;
using NodeRestoreSelector = std::function<kj::Promise<std::optional<RestoreRequest>>(
    Database, std::variant<int64_t, Bookmark>)>;
NodeRestoreSelector nodeRestoreSelector(OpenRestoreSource, uint64_t retentionMs);

// Open a private copy adapter only for a validated pending reservation.
// Only the destination's durable grant authority is shared across copies.
// Take both values by ownership: selection can be skipped on any retry.
using OpenRestoreCopy = std::function<std::unique_ptr<RestoreCopy>(RestoreCall, RestoreIO::Reservation)>;

// The destination owner binds one port to the exact call and reservation.
// Every port for the same destination sees one durable head, including after
// owner replacement. No grant is required to serve an activated database.
class RestoreTarget {
public:
  virtual ~RestoreTarget() = default;
  struct Head {
    RestoreCopy::Grant grant = 0;
    std::optional<RestoreImage> image;
    uint32_t next = 1;
    int64_t firstFileMs = 0;
    bool operator==(const Head&) const = default;
  };

  virtual kj::Promise<Head> load() = 0;
  // Compare the entire durable head and check the current owner epoch,
  // live reservation and deletion at the write boundary. Install the replacement
  // together with the page at expected.next, or finish through the LTX uploader
  // when firstFileMs becomes positive. A grant advance changes only grant.
  // Before returning the settled head, settle or exclude all earlier
  // admitted writes, including those of a stopped owner. A missing result
  // means definite refusal with no effect. Throw on an unknown outcome.
  virtual kj::Promise<std::optional<Head>> replace(Head expected, Head replacement,
      std::string page) = 0;
  // Read staged bytes or the completed destination at exactly this head.
  virtual kj::Promise<std::string> read(Head, uint32_t number) = 0;
};

using OpenRestoreTarget = std::function<std::unique_ptr<RestoreTarget>(RestoreCall, RestoreIO::Reservation)>;
using ReadRestorePoint = std::function<kj::Promise<bool>(Bookmark, RestorePages&)>;
OpenRestoreCopy nodeRestoreCopy(ReadRestorePoint, OpenRestoreTarget);

// Borrow the tenant adapters on their owning event loop through completion.
// Neither a completed receipt nor an invalid reservation opens a copy.
kj::Promise<Database> restoreDatabase(RestoreIO&, RestoreActivation&, state::NamespaceReader&,
    RestoreCall, OpenRestoreCopy, std::function<int64_t()> wallClockMs);

}  // namespace coworkerd::data
