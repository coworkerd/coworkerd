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
// The owner issues grants locally for copies of this destination.
// Take both values by ownership: selection can be skipped on any retry.
using OpenRestoreCopy = std::function<std::unique_ptr<RestoreCopy>(RestoreCall, RestoreIO::Reservation)>;

// The destination owner binds one port to the exact call and reservation.
// Ports on that owner share a local restore head. If the owner is lost,
// its replacement verifies any published first snapshot or copies again
// from the reserved bookmark. Serving an activated database needs no grant.
class RestoreTarget {
public:
  virtual ~RestoreTarget() = default;
  struct Head {
    RestoreCopy::Grant grant = 0;
    std::optional<RestoreImage> image;
    uint32_t next = 1;
    int64_t firstFileMs = 0;
    uint64_t ownerEpoch = 0;
    Term firstTerm{};
    bool operator==(const Head&) const = default;
  };

  // Resolve any uncertain publication before returning a writable prefix.
  // Recover the original snapshot term and header time if it landed. Fail
  // closed if its absence cannot be established, even on a replacement node.
  virtual kj::Promise<Head> load() = 0;
  // Grant advance or staging only. Compare the entire head, reservation
  // and deletion at the write boundary. Settle or exclude older admitted
  // operations before advancing the grant. Preserve a completed first file.
  // Missing means definite refusal. Throw on an unknown outcome.
  virtual kj::Promise<std::optional<Head>> replace(Head expected, Head replacement,
      std::string page) = 0;

  // One acquisition for this reservation and grant. Check eligibility,
  // lease and cut as for ordinary ownership. Install only the owner epoch
  // in the expected head. Until activation serve no requests or other
  // writes. Cancellation leaves settlement with the owning service.
  struct Attempt {
    const Head acquired;
    const Term term;
    Attempt(Head acquired, Term term): acquired(std::move(acquired)), term(term) {}
    virtual ~Attempt() = default;
    // At the uploader boundary recheck authority and the entire acquired
    // head, including ownerEpoch. Return the settled result as for replace.
    virtual kj::Promise<std::optional<Head>> publish(Head expected, Head completed, FileKey first) = 0;
    // Retire only this failed attempt. Settle unknown uploads first. Never
    // revoke a successor, discard a completed file or undo activation.
    virtual kj::Promise<void> release() = 0;
  };
  virtual kj::Promise<std::unique_ptr<Attempt>> acquireForRestore(Head expected) = 0;
  // Read staged bytes or the completed destination at exactly this head.
  virtual kj::Promise<std::string> read(Head, uint32_t number) = 0;
};

using OpenRestoreTarget = std::function<std::unique_ptr<RestoreTarget>(RestoreCall, RestoreIO::Reservation)>;
using ReadRestorePoint = std::function<kj::Promise<bool>(Bookmark, RestorePages&)>;
OpenRestoreCopy nodeRestoreCopy(ReadRestorePoint, OpenRestoreTarget);

// The internal request identifies the reservation, never its source
// pages or position. Resolve those exclusively from the live manifest.
// Return the verified first file time to the tenant writer for activation.
kj::Promise<int64_t> copyReservedDatabase(state::NamespaceReader&, ReadRestoreManifest,
    std::string tenant, std::string name, std::string destination, std::string operation,
    OpenRestoreCopy, std::function<int64_t()> wallClockMs);

// Borrow the tenant adapters on their owning event loop through completion.
// Neither a completed receipt nor an invalid reservation opens a copy.
kj::Promise<Database> restoreDatabase(RestoreIO&, RestoreActivation&, state::NamespaceReader&,
    RestoreCall, OpenRestoreCopy, std::function<int64_t()> wallClockMs);

}  // namespace coworkerd::data
