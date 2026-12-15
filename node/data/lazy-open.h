#pragma once

#include "keys.h"
#include "ltx.h"
#include "object-store.h"
#include "read-rules.h"

#include <kj/async.h>

#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>

namespace coworkerd::data {

enum class Handoff { RELEASED, SAME_PROCESS, PROCESS_RESTART, MACHINE_RESTART, TAKEOVER };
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

enum class FacetOpening;
// One checked bucket and grant. The adapter checks the original grant again
// at dispatch, including after queueing. LIST returns full keys in order.
class OpenStore {
public:
  virtual ~OpenStore() = default;
  virtual kj::Promise<ObjectListingPage> list(Database, std::string continuation) = 0;
  virtual kj::Promise<bool> facetDeleted(FacetKey) = 0;
  // #582 resolveFacetBeforeCut with this holder's facetOwnership slot.
  virtual kj::Promise<FacetOpening> beforeFirstCut() = 0;
  virtual kj::Promise<bool> latest(Term) = 0;
  virtual kj::Promise<CreateResult> createCutOnce(FileKey) = 0;
  // Pin the selected entry by HEAD, checking LIST size and opaque ETag.
  // Decode on the worker with If-Match on every range. A changed validator
  // fails the attempt. Never deliver a second version to the same sink.
  virtual kj::Promise<ltx::Metadata> read(FileKey, ListedObject, const ltx::Codec&, ltx::Page) = 0;
};

struct Opening;
// One instance per database on the holder's event loop. Back the cut
// methods with shard state, outside the local image. Losing ownership
// invalidates outstanding adapters and drops the decisions. A change of
// partners keeps the answered cut. A retry takes the exact pending name.
class LocalDatabase {
public:
  virtual ~LocalDatabase() = default;
  virtual bool openAndLeased(Term) const = 0;
  virtual std::optional<File> sentCut(Term) const = 0;
  virtual void rememberCut(File) = 0;
  virtual void acknowledgeCut(File) = 0;
  virtual std::optional<File> answeredCut() const = 0;
  virtual std::optional<LocalPosition> recorded() = 0;
  virtual bool truncateAndVerify(LocalPosition) = 0;
  // Only stage unpublished bytes. Discard them on cancellation or failure.
  // A full replacement supplies all non-lock pages. Clear the lock page
  // and truncate the image to the exact length in finishFile().
  virtual void reset() = 0;
  virtual void stagePage(uint32_t number, std::string_view bytes) = 0;
  virtual void finishFile(uint32_t pageSize, uint32_t pageCount) = 0;
  virtual void save(LocalPosition) = 0;
  virtual void serve() = 0;

private:
  friend struct Opening;
  std::weak_ptr<Opening> opening;
};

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
