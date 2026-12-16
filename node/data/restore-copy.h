#pragma once

#include "restore.h"
#include "state/manifest.h"
#include "state/namespaces.h"

#include <kj/async.h>

#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>

// docs/durable-data-format.md §§3, 10 and docs/bucket-format.md §§4.1, 5, 6.1, 9.
// Copy only the reserved bookmark into the reserved destination, verify the
// complete target and activate it while the same reservation is live. A
// restore never changes its source. Fakes lose any reply and restart.
namespace coworkerd::data {

// What a copy declares and verification compares. The ordered digest binds
// the page size and count. through and checksum identify the copied commit.
struct RestoreImage {
  uint32_t pageSize = 0, pageCount = 0;
  uint64_t through = 0, checksum = 0;
  bool operator==(const RestoreImage&) const = default;
};

// Receives one image: begin, then pages in increasing order from 1 without
// the SQLite lock page (§10). Page views live only for the call.
class RestorePages {
public:
  virtual ~RestorePages() = default;
  virtual kj::Promise<void> begin(const RestoreImage&) = 0;
  virtual kj::Promise<void> page(uint32_t number, std::string_view bytes) = 0;
};

// The copy adapter: the source history and the destination database 0.
class RestoreCopy {
public:
  virtual ~RestoreCopy() = default;

  // Look up exactly this bookmark as §10 does, with two identical listings,
  // retention, the chain and its checksums, then stream that image. Return
  // false before begin when the history is unavailable. Never substitute
  // another point. Throw on an uncertain read and when the sink throws.
  virtual kj::Promise<bool> readSource(const Bookmark&, RestorePages&) = 0;

  // Grants order copy writers on the destination owner. A new local grant
  // blocks further writes under earlier grants and waits for admitted writes
  // to settle or be fenced, even if the caller cancelled or the process
  // stopped. The grant and staged pages are lost with that owner. Only the
  // owner holding the restore term and a live lease may publish.
  using Grant = uint64_t;
  virtual kj::Promise<Grant> fence(const Database&) = 0;

  struct Progress {
    std::optional<RestoreImage> image;  // declared by the staged page 1
    uint32_t next = 1;  // first page number not staged, after the lock page
    bool complete = false;  // finish succeeded for the declared image
    int64_t timestampMs = 0;  // once complete: the first file's header time
  };
  // Settled state only. A write still in flight is not part of it.
  virtual kj::Promise<Progress> progress(const Database&) = 0;
  // Stream what the destination holds: its declared image, then the pages
  // below past. Report the image as stored, not as declared by the caller.
  // UINT32_MAX reads every page: SQLite's largest page is 4,294,967,294.
  virtual kj::Promise<void> readTarget(const Database&, uint32_t past, RestorePages&) = 0;

  // Only the latest grant writes, and only while the destination namespace
  // is registered without a deleted mark. False means refused. Throw when
  // the outcome is uncertain. Page 1 starts a new staged image with this
  // declaration. Every other page must be the next one of the declared
  // image. Pages stay unserved until finish.
  virtual kj::Promise<bool> stage(const Database&, Grant, const RestoreImage&, uint32_t number,
      std::string_view bytes) = 0;
  // Complete the staged image through the LTX upload path once every page
  // is staged, under the same rules as stage. The database then holds
  // exactly that image at that commit. An image without pages stages
  // nothing, so finish declares it. The grant stays open after finish. The
  // owner samples wallClockMs after acquisition, just before it writes the
  // first file. Recovery keeps the time in that header (decision 131, §10).
  virtual kj::Promise<bool> finish(const Database&, Grant, const RestoreImage&,
      std::function<int64_t()> wallClockMs) = 0;
};

// The activation adapter: the tenant writer and its reads.
class RestoreActivation {
public:
  virtual ~RestoreActivation() = default;
  // The live revision under §5: read the hinted revision, list after it to
  // the end, read the largest and repeat. Check the permanent tenant mark.
  // Throw unless the revision is proven current. Never answer from memory.
  virtual kj::Promise<state::Manifest> live(std::string tenantId) = 0;
  // One change computed against the latest revision (§6.1). Only while
  // that name still has this id, status restoring and exactly this Restore
  // object, and only with a first file's time above zero, move the object
  // unchanged into restoreReceipt, record that time in restoredAtUnixMs
  // (decision 136), set restore to null and the status to active. In any
  // other state commit nothing. When the entry
  // holds this receipt, resolve only once it is published (§6.1 step 3:
  // current and the change entry). Keep publication state per binding (name,
  // id and Restore object): a receipt this process failed to publish is
  // published by its next call for that binding, concurrent calls for one
  // binding share one publication, and without a record for the binding
  // publish its activation again. Throw when uncertain or when publication
  // fails.
  virtual kj::Promise<void> activate(std::string tenantId, std::string name, std::string targetId,
      state::RestoreIntent, int64_t firstFileMs) = 0;
};

// The destination owner receives an existing reservation. It can read
// the live tenant and verify the copy, but cannot reserve or activate.
// Return the first file's verified timestamp only for this pending copy.
// An already active entry must be resolved by the tenant writer.
using ReadRestoreManifest = std::function<kj::Promise<state::Manifest>(std::string tenantId)>;
kj::Promise<int64_t> verifyReservedRestore(RestoreCopy&, state::NamespaceReader&, ReadRestoreManifest,
    RestoreCall, RestoreIO::Reservation, std::function<int64_t()> wallClockMs);

// Reserve, then answer only from the live entry. A receipt matching the call,
// destination and resolved position exactly completes a retry without copying
// once activate has published it. Otherwise take a grant, then read the staged
// progress, recheck the namespaces and the live reservation, with an active
// source entry while source pages are needed. Resume from the staged prefix and
// finish only when that prefix and the rest of the reserved image match the
// recorded digest. Then, also for a target found complete, take another grant,
// which settles or fences delayed writes under every earlier grant. Read the
// complete target and its first file's time, recheck the destination and the
// live reservation, then activate with that time. Any failure returns success
// only for a matching live receipt once published. A failed read of the live
// state leaves the outcome unknown and is the error returned. Never reselect a
// point or write another binding. Missing history fails and leaves the target
// unserved. Abandonment is the namespace deletion flow. Each finish reads
// wallClockMs (milliseconds since the epoch) just before it writes. Activation
// records the first file's time, and a time request on the destination below it
// is refused (decision 136).
kj::Promise<Database> restore(RestoreIO&, RestoreCopy&, RestoreActivation&, state::NamespaceReader&,
    RestoreCall, std::function<int64_t()> wallClockMs);

}  // namespace coworkerd::data
