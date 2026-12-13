#pragma once

#include "keys.h"
#include "read-rules.h"
#include "ltx.h"
#include "object-store.h"

#include <kj/async.h>

#include <cstdint>
#include <functional>
#include <optional>
#include <span>
#include <string>

// docs/durable-data-format.md §§2–3, 5, 6.3, 6.5, 7, 11. After OPEN, only a
// request or an alarm opens a database. Check cluster identity first.
namespace coworkerd::data {

enum class Handoff { RELEASED, SAME_PROCESS, PROCESS_RESTART, MACHINE_RESTART, TAKEOVER };
struct LocalPosition {
  Term term;
  uint64_t through, checksum;
};

// A fake can insert a late file behind a page boundary, lose the answer
// to a cut create or reject a range after the object's ETag changes.
class OpenStore {
public:
  virtual ~OpenStore() = default;
  virtual kj::Promise<ObjectListingPage> list(Database, std::string continuation) = 0;
  virtual kj::Promise<bool> facetDeleted(FacetKey) = 0;
  virtual kj::Promise<CreateResult> createCutOnce(FileKey) = 0;
};

// Fake kernel and local disk. Truncate any local tail beyond the durable
// position before reuse. Simulate a stale checksum or a failed truncation.
// A machine restart always rebuilds. A process restart may reuse a verified
// prefix, including when more logs must still be applied.
class LocalDatabase {
public:
  virtual ~LocalDatabase() = default;
  virtual bool openAndLeased(Term) const = 0;
  // Remember the exact sent name before dispatch, across cancellation,
  // eviction and retries in this process. An answered cut also records
  // uninterrupted ownership through subsequent changes of partners.
  virtual std::optional<File> sentCut(Term) const = 0;
  virtual void rememberCut(File) = 0;
  virtual void acknowledgeCut(File) = 0;
  virtual bool continuousSinceCut() const = 0;
  virtual std::optional<LocalPosition> recorded() = 0;
  virtual bool truncateAndVerify(LocalPosition) = 0;
  virtual void reset() = 0;
  // Pin the strong ETag across ranges. On mismatch restart the file (§8).
  virtual kj::Promise<Verification> apply(FileKey, const ltx::Codec&) = 0;
  virtual void save(LocalPosition) = 0;
  virtual void serve() = 0;
};

// A facet deletion mark overrides its whole directory (§2). Never reopen
// the old number, even if a late upload recreated part of the directory.
// Share a first open between concurrent callers. Recheck authority after
// waits and before creating the cut or serving. Feed the planner a page
// at a time. On a gap relist from the beginning before failing. Never
// serve a broken chain or two distinct cuts for the same term.
//
// At first open, even after release or restart, cut at the next commit.
// Link the highest counting term whose cut starts strictly before ours,
// otherwise use the zero pair. Only an answered cut and continuous shard
// ownership by this process through partner changes excuse another cut.
// Reuse a listed cut of our term. Retry a lost create under exactly the
// remembered name regardless of intervening changes. Never send a second
// name in that term. A listing showing the cut also answers the create.
//
// Until answered with the epoch live, do not serve, write other files of
// the term, prune or remove hints. Verify the history with that exact cut
// present before serving. Pass only the uncovered log window and verified
// plan to the uploader. It copies what it retains.
using FirstOpen = std::function<void(std::span<const ListedObject>, const ReadPlan&)>;
kj::Promise<LocalPosition> openDatabase(OpenStore&, LocalDatabase&, Database, Term, Handoff,
    const ReadRules&, const ltx::Codec&, FirstOpen);

}  // namespace coworkerd::data
