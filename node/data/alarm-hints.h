#pragma once

#include "keys.h"
#include "object-store.h"

#include <kj/async.h>

#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <unordered_set>
#include <vector>

// docs/durable-data-format.md §§2, 4.1, 6.3 steps 5–6, 11. The database decides
// whether an alarm fires. A stale hint can only cause an extra wake-up.
// Resolve cold tenants by registration (docs/bucket-format.md §§7.2, 9).
// Maintain an alarm-wake/by-owner/ locator for each shard with hints.
// Its successor can discover work without a request. A locator never
// grants ownership. Check the term before publishing or dispatching.
namespace coworkerd::data {

// Fakes delay one create or delete across a term change. Each name is
// immutable. Its body carries only the format number. A create that finds
// its exact name already present succeeds. Never overwrite another hint.
class HintStore {
public:
  virtual ~HintStore() = default;
  virtual kj::Promise<void> createOnce(AlarmHint) = 0;
  virtual kj::Promise<ObjectListingPage> list(Shard, std::string continuation) = 0;
  virtual kj::Promise<bool> latest(Shard, Term) = 0;
  virtual kj::Promise<void> remove(AlarmHint) = 0;
  // Optional object-scoped listing to avoid rescanning the entire shard during
  // per-object reconciliation. Default delegates to list(shard, continuation).
  virtual kj::Promise<ObjectListingPage> listObject(Shard, std::string objectId,
      std::string continuation);
  // Returns true once this store has observed a namespace `.deleted` mark so
  // subsequent scans stop before opening or dispatching any database (§10).
  virtual bool namespaceDeleted(const std::string& namespaceId) const;
};

// The store outlives the adapter. Supply state::formatOnlyBody for the
// supported format, as for facet deletion. No alarm data lives in the body.
// Uses single-attempt ObjectStore::createOnce (never replaying PUT internally)
// and requires a non-empty `leaseValid` callback checked before every write or
// delete attempt (§6.5).
std::unique_ptr<HintStore> makeHintStore(ObjectStore&, std::string formatBody,
    std::function<bool()> leaseValid);

struct AlarmState {
  uint64_t commit;  // last commit both read and in the bucket at this position
  std::optional<uint64_t> dueUnixMs;  // zero means due now, nullopt means unset
  // True when local commits (such as an unuploaded cancellation or a just-fired
  // alarm commit) still wait for upload beyond `commit`. While true, hint
  // removal must preserve protection at the uploaded bucket position (§11).
  bool unuploadedLocalCommits = false;
};
class AlarmSource {
public:
  virtual ~AlarmSource() = default;
  // Open only database zero after OPEN. The database decides whether to
  // fire. A failed read leaves all hints for retry. Fakes can race a clear
  // with a late hint. Recheck authority after every await.
  virtual kj::Promise<AlarmState> readAlarm(Object, Term) = 0;
  virtual bool stillOwner(const Shard&, Term) const = 0;
  virtual bool cutAnswered(const Object&, Term) const = 0;
  // Invoked when the bucket reveals that this shard's namespace is deleted or
  // this term is no longer latest (§10, bucket §9), so the authority shared
  // with opening and dispatch immediately revokes subsequent scans and wakes.
  virtual void noteAuthorityLost(const Shard&, Term, bool namespaceDeleted) {}
};

// Validates that an object belongs to `shard` under `shardCount` (1,024 in 0.7).
bool objectOnShard(const Object&, const Shard&, uint32_t shardCount);

// Maximum concurrent hint creates issued by markDue for one partner page.
// Ordinary traffic reaches this bound during takeover when a shard has many
// databases written within the last upload intervals.
inline constexpr size_t MARK_DUE_MAX_IN_FLIGHT = 16;

// Default page budget per resumable wakeDuePage pass so sparse listings with
// arbitrary numbers of unknown-name pages can always make progress via cursor
// resumption without hitting a hard scan limit (§§11, 12).
inline constexpr size_t DEFAULT_WAKE_SCAN_PAGE_BUDGET = 1000;

// Bounded-memory continuation cycle tracker carried inside WakeScanCursor so
// resumed wakeDuePage calls detect repeating tokens across pass boundaries
// without capping the number of unique sparse pages (§12).
struct ContinuationCycleState {
  std::deque<std::string> recentQueue;
  std::unordered_set<std::string> recentSet;
  bool hasTortoise = false;
  std::string tortoise;
  uint64_t power = 1;
  uint64_t steps = 0;
};

struct WakeScanCursor {
  std::string continuation;
  std::optional<std::string> pendingObjectId;
  uint64_t pendingMinDueUnixMs = 0;
  bool done = false;
  ContinuationCycleState cycleState;
};

// Before uploading a log, await the owner's exact hints or the partner's
// due-now hint at the last commit uploaded (§4.1). Requires `shardCount > 0`
// matching object placement (§2) and a non-empty `leaseValid` check (§6.5).
kj::Promise<void> publishHint(HintStore&, AlarmHint, uint32_t shardCount,
    std::function<bool()> leaseValid);

// Publish an owner's alarm hint only while still owning the shard/term.
// Requires `shardCount > 0` matching object placement. Returns false without
// mutating the store if ownership was already lost.
kj::Promise<bool> publishOwnerHint(HintStore&, const AlarmSource&, AlarmHint,
    uint32_t shardCount);

// Before a partner uploads commits of a database on its own (§§4.1, 11), write
// a due-now (dueUnixMs = 0) hint under the records' term and last uploaded
// commit. Skips facet databases (number != 0). Requires `shardCount > 0` and
// a non-empty `leaseValid` check.
kj::Promise<void> publishPartnerHint(HintStore&, Shard, Database, Term recordsTerm,
    uint64_t lastCommit, uint32_t shardCount, std::function<bool()> leaseValid);

// One alarm-setting commit on database zero covered by a log or snapshot upload.
struct AlarmCommit {
  Term term;
  uint64_t commit;
  uint64_t dueUnixMs;
};

// Publish all hints required before a small log, merged log, or snapshot is
// made visible (§11):
// - Copies database identity by value before awaiting any store call.
// - Writes hints strictly for alarm-setting commits newly covered by this file
//   (`alreadyPublishedThrough < commit <= fileEndCommit`).
// - Never reconstructs or recreates hints for already-published history
//   (`commit <= alreadyPublishedThrough`), preserving whatever protection the
//   removal rule currently holds without resurrecting cancelled or retired hints.
// - Skips facet databases (number != 0), requires `shardCount > 0`, and checks
//   `source.stillOwner` before every mutation.
kj::Promise<bool> publishHintsBeforeUpload(HintStore&, const AlarmSource&, Shard,
    Database, Term ownerTerm, uint64_t fileEndCommit, uint64_t alreadyPublishedThrough,
    std::vector<AlarmCommit> alarmSets, uint32_t shardCount);

// Before OPEN write under the successor's term, commit 0, due 0 for each
// object's own database in the page. Skip facets. Never open a database.
// Requires `shardCount > 0` and a non-empty `leaseValid` checked before every
// individual create attempt (§§2, 6.5).
kj::Promise<void> markDue(HintStore&, Shard, Term successor, std::vector<Database> page,
    uint32_t shardCount, std::function<bool()> leaseValid,
    size_t maxInFlight = MARK_DUE_MAX_IN_FLIGHT);

// Resumable bounded-page scan over `alarms/` for one shard (§§11, 12).
// Processes up to `maxPages` pages per call, returning a cursor when more pages
// remain so arbitrarily long runs of unknown names never starve due alarms.
kj::Promise<WakeScanCursor> wakeDuePage(HintStore&, AlarmSource&, Shard, Term,
    uint64_t nowUnixMs, uint32_t shardCount, WakeScanCursor cursor = {},
    size_t maxPages = DEFAULT_WAKE_SCAN_PAGE_BUDGET);

// Ignore unknown names. Across pages wake on the earliest due time among
// all hints of an object, independently of the ordering of their positions.
// Resumes across arbitrarily many nonfinal pages while detecting repeating
// continuation tokens with bounded memory.
kj::Promise<void> wakeDue(HintStore&, AlarmSource&, Shard, Term, uint64_t nowUnixMs,
    uint32_t shardCount);

// Only after the cut for database zero is answered, and only when no local
// commits wait for upload beyond `state.commit` (`!state.unuploadedLocalCommits`).
// Streams per-object pages in bounded memory: ensures the exact hint if set,
// confirms latest in the bucket (revoking authority via `noteAuthorityLost` if
// false), then deletes only OTHER hints at or below that position.
kj::Promise<void> reconcileHints(HintStore&, AlarmSource&, Shard, Object, Term, AlarmState,
    uint32_t shardCount);

// Cold tenant lookup via namespace registration (docs/bucket-format.md §§7.2, 9).
struct ResolvedNamespace {
  std::string tenantId;
  uint32_t shards = 0;
};
class TenantResolver {
public:
  virtual ~TenantResolver() = default;
  virtual std::optional<std::string> loadedTenant(const std::string& namespaceId) const = 0;
  // Reads namespaces/<namespaceId> and checks namespaces/<namespaceId>.deleted.
  // Returns nullopt if unregistered or marked deleted.
  virtual kj::Promise<std::optional<ResolvedNamespace>> resolveRegistration(std::string namespaceId) = 0;
};
kj::Promise<std::optional<std::string>> resolveAlarmTenant(TenantResolver&, std::string namespaceId);

// Winning owner identity recorded in a shard term file (§6.1, §11).
struct TermOwner {
  std::string nodeId;
  uint64_t memberEpoch = 0;
  bool operator==(const TermOwner&) const = default;
};

// Owner-keyed shard alarm locators (alarm-wake/by-owner/..., §11).
// Locators are clues for discovering a lost or released owner's shards when
// no request arrives; discovery alone never confers ownership.
class LocatorStore {
public:
  virtual ~LocatorStore() = default;
  virtual kj::Promise<void> createLocator(AlarmLocator) = 0;
  virtual kj::Promise<ObjectListingPage> listLocators(std::string prefix, std::string continuation,
      std::string delimiter = {}) = 0;
  virtual kj::Promise<bool> locatorPresent(AlarmLocator) = 0;
  virtual kj::Promise<void> removeLocator(AlarmLocator) = 0;
};

// Uses only List and Write permissions on alarm-wake/by-owner/* (never GET/HEAD),
// with single-attempt PUT, continuation-following exact-key listing confirmation,
// and a required non-empty `leaseValid` check before every mutation.
std::unique_ptr<LocatorStore> makeLocatorStore(ObjectStore&, std::function<bool()> leaseValid);

// Confirms lease, winning term, live namespace, AND that `(locator.nodeId,
// locator.memberEpoch)` matches the winning owner recorded for `(shard, term)`
// via `readTermOwner`, then publishes and confirms the exact locator name.
kj::Promise<bool> publishLocator(LocatorStore&, HintStore&, AlarmSource&, AlarmLocator,
    std::function<kj::Promise<std::optional<TermOwner>>(Shard, Term)> readTermOwner);

// Incrementally scans lost or released owners under alarm-wake/by-owner/
// (skipping healthy live owners via delimiter listing) and delivers each
// candidate to `onCandidate` before fetching the next page. Isolates per-owner
// listing errors and candidate failures so one failing owner never blocks
// discovery of other owners on the same root page; propagates the first saved
// error at the end so an incomplete pass is never reported complete.
kj::Promise<void> discoverLostOwnerLocators(LocatorStore&,
    std::function<bool(const std::string& nodeId, uint64_t memberEpoch)> shouldScanOwner,
    std::function<kj::Promise<void>(AlarmLocator)> onCandidate);

// Retires obsolete lower-term locators for `shard` ONLY after confirming ALL of:
// (a) `currentTerm` is confirmed OPEN via `confirmTermOpen`,
// (b) `confirmedReplacement` matches `shard`, `currentTerm`, AND the winning
//     owner identity `(nodeId, memberEpoch)` returned by `readTermOwner`,
// (c) `confirmedReplacement` is confirmed present in `locStore`, and
// (d) `hintStore.latest(shard, currentTerm)` confirms a live namespace and
//     latest term.
// Rechecks `source.stillOwner(shard, currentTerm)` before every removal and
// leaves equal-term, higher-term, and other-shard locators untouched.
kj::Promise<void> retireObsoleteLocators(LocatorStore& locStore, HintStore& hintStore,
    AlarmSource& source, Shard shard, Term currentTerm,
    std::optional<AlarmLocator> confirmedReplacement,
    std::function<kj::Promise<bool>(Shard, Term)> confirmTermOpen,
    std::function<kj::Promise<std::optional<TermOwner>>(Shard, Term)> readTermOwner,
    std::vector<AlarmLocator> previous);

}  // namespace coworkerd::data
