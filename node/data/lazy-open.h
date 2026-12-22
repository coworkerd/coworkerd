#pragma once

#include "keys.h"
#include "ltx.h"
#include "object-store.h"
#include "read-rules.h"

#include <kj/async.h>

#include <cstdio>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>

namespace coworkerd::data {

enum class Handoff { RELEASED, SAME_PROCESS, PROCESS_RESTART, MACHINE_RESTART, TAKEOVER };
// The term of the selected file ending at through, independent of the
// serving grant. At commit zero all fields are zero and nothing is reused.
struct LocalPosition {
  Term term;
  uint64_t through, checksum;
  bool operator==(const LocalPosition&) const = default;
};
struct OpenedDatabase {
  LocalPosition position;
  File cut;
  uint32_t pageSize, pageCount;  // no history: 0, 0. Use the configured initial size.
};

// Independently retained evidence of a previously verified file. Keep
// the LIST validator with the verified endpoint, never derive its page
// size or checksum from the local position being tested.
struct VerifiedEndpoint {
  FileKey key;
  std::string etag;
  uint64_t bytes, checksum;
  uint32_t pageSize, pageCount;
};
struct LocalCheckpoint {
  LocalPosition position;
  std::optional<VerifiedEndpoint> endpoint;
};
struct PinnedImage {
  uint32_t pageSize, pageCount;
  // Fetch count page numbers starting at first (one-based) from a
  // stable view, in order, omitting the lock page. Do blocking I/O
  // on the recovery worker. Return callbacks to the holder's loop.
  std::function<kj::Promise<void>(uint32_t first, uint32_t count, ltx::Page)> pages;
};

// One pool per node. Configure its capacity from space reserved on the
// scratch volume, and a per-tenant limit for all namespaces combined.
// The factory returns a fresh anonymous file on a worker. Keep the pool
// alive through cancellation and destroy it only at node shutdown.
class OpenScratch {
public:
  using Create = std::function<std::FILE*(std::string_view tenant)>;
  OpenScratch(uint64_t bytes, uint64_t perTenant, Create create = {});
  ~OpenScratch();
  uint64_t reserved() const;

private:
  friend class ListingCapture;
  struct Impl;
  std::unique_ptr<Impl> impl;
};

struct ListingSpace {
  OpenScratch& pool;
  std::string tenantId;  // from the validated namespace registration
};

enum class FacetOpening;
// One checked bucket and grant. The adapter checks the original grant again
// at dispatch, including after queueing. LIST returns full keys in order.
class OpenStore {
public:
  virtual ~OpenStore() = default;
  virtual ListingSpace listingSpace() const = 0;
  virtual void planned(size_t files) {}
  virtual kj::Promise<ObjectListingPage> list(Database, std::string continuation) = 0;
  virtual kj::Promise<bool> facetDeleted(FacetKey) = 0;
  // #582 resolveFacetBeforeCut with this holder's facetOwnership slot.
  virtual kj::Promise<FacetOpening> beforeFirstCut() = 0;
  virtual kj::Promise<bool> latest(Term) = 0;
  // A retry can carry an earlier term. Require the holder's exact pending
  // name under the current live grant, including across partner changes.
  virtual kj::Promise<CreateResult> createCutOnce(FileKey) = 0;
  // Pin the selected entry by HEAD, checking LIST size and opaque ETag.
  // Decode on the worker with If-Match on every range. A changed validator
  // returns nullopt so the opener can discard staging and start at
  // byte zero with fresh evidence. Propagate every other read failure.
  virtual kj::Promise<std::optional<ltx::Metadata>> read(
      FileKey, ListedObject, const ltx::Codec&, ltx::Page) = 0;
};

struct Opening;
// One instance per database on the holder's event loop. Back the cut
// methods with shard state, outside the local image. Losing ownership
// invalidates outstanding adapters and drops the decisions. A change of
// partners keeps both pending and answered names. sentCut(currentGrant)
// returns the outstanding file even if sent under an earlier grant.
class LocalDatabase {
public:
  virtual ~LocalDatabase() = default;
  virtual bool openAndLeased(Term) const = 0;
  virtual std::optional<File> sentCut(Term) const = 0;
  virtual void rememberCut(File) = 0;
  virtual void acknowledgeCut(File) = 0;
  virtual std::optional<File> answeredCut() const = 0;
  // Apply durable exclusions before returning a candidate. No evidence,
  // an unsafe tail or a failed exclusive reopen returns nullopt. Pin the
  // *recovered* image through the last page callback, never a sidecar.
  virtual std::optional<LocalCheckpoint> recorded() = 0;
  virtual kj::Promise<std::optional<PinnedImage>> truncateAndVerify(LocalPosition) = 0;
  // Only stage unpublished bytes. Discard them on cancellation or failure.
  // A full replacement supplies all non-lock pages. Clear the lock page
  // and truncate the image to the exact length in finishFile().
  virtual void reset() = 0;
  virtual void stagePage(uint32_t number, std::string_view bytes) = 0;
  virtual void finishFile(uint32_t pageSize, uint32_t pageCount) = 0;
  // Flush the staged image before atomically publishing its position.
  // A cancelled/failed checkpoint must never install a later position.
  virtual kj::Promise<void> checkpoint() = 0;
  virtual void save(LocalCheckpoint, ltx::Sidecar) = 0;
  virtual void evict() = 0;  // image only, keep ownership and pending cuts
  bool openingNow() const { return !opening.expired(); }
  virtual void serve() = 0;

private:
  friend struct Opening;
  std::weak_ptr<Opening> opening;
};

// Take the cache inventory and evict synchronously on the same loop.
// No idle time while pinned by a session, checkpoint or pending write.
// published must prove the exact last change including its term.
struct CachedDatabase {
  LocalDatabase& local;
  uint64_t bytes;
  std::optional<uint64_t> idleSinceMs;
  LocalPosition last;
  std::optional<LocalPosition> published;
};
// Drop expired images first, then least recently used clean images under
// pressure. Return remaining bytes, possibly above budget if all are busy.
uint64_t evictDatabases(std::span<const CachedDatabase>, uint64_t nowMs, uint64_t idleMs,
    uint64_t budgetBytes);

// Check cluster identity and obtain OPEN before entry. Borrow dependencies
// through the last waiter. Concurrent requests and alarms share the first
// caller's installation callback. It copies the selected log window and
// plan before returning. Serialize deletion and eviction with installation.
using FirstOpen = std::function<void(std::span<const ListedObject>, const ReadPlan&)>;
kj::Promise<LocalPosition> openDatabase(OpenStore&, LocalDatabase&, Database, Term, Handoff,
    const ReadRules&, const ltx::Codec&, FirstOpen, const ltx::Checksums& = ltx::checksums());

// Resolve the same cut and stream the same verified history. No SQLite,
// local image writes or uploader installation for cold siblings.
kj::Promise<OpenedDatabase> measureDatabase(OpenStore&, LocalDatabase&, Database, Term, Handoff,
    const ReadRules&, const ltx::Codec&, const ltx::Checksums& = ltx::checksums());

}  // namespace coworkerd::data
