#pragma once

#include "keys.h"
#include "object-store.h"

#include <kj/async.h>

#include <array>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <tuple>
#include <type_traits>
#include <vector>

// docs/durable-data-format.md §§2, 4.1, 6.3 steps 5–6, 11. The database decides
// whether an alarm fires. A stale hint can only cause an extra wake-up.
// Resolve cold tenants by registration (docs/bucket-format.md §§7.2, 9).
// Maintain an alarm-wake/ locator for each shard with hints.
// Its successor can discover work without a request. A locator never
// grants ownership. Check the term before publishing or dispatching.
namespace coworkerd::catalog { class NamespaceDispatch; }

namespace coworkerd::data {

class NamespaceRevocations;
class AlarmSource;

// Fakes delay one create or delete across a term change. Each name is
// immutable. Its body carries only the format number. A create that finds
// its exact name already present succeeds. Never overwrite another hint.
class HintStore {
public:
  virtual ~HintStore() = default;
  virtual kj::Promise<void> createOnce(AlarmHint) = 0;
  virtual kj::Promise<ObjectListingPage> list(Shard, std::string continuation) = 0;
  // Confirms that an acquired term is still latest in a live namespace (§§6.1, 10, 11).
  // Revokes the namespace on `.deleted`, and revokes `term` on the shared registry
  // whenever a higher term exists OR the acquired term is absent from the bucket (§10).
  virtual kj::Promise<bool> latest(Shard, Term) = 0;
  // A cold firing also owns a catalog pin. Notify its source in the same
  // turn as discovery, before cancellation can discard the negative reply.
  // Adapters without synchronous notification cannot authorize a firing.
  virtual kj::Promise<bool> latestForWake(Shard, Term, AlarmSource&);
  // Candidate-term probe before a term's create has landed (§6.1): revokes on
  // `.deleted` or a strictly higher term, but returns false WITHOUT revoking
  // `term` when `term` itself is not yet present. Default delegates to latest().
  virtual kj::Promise<bool> probeCandidateLatest(Shard, Term);
  virtual kj::Promise<void> remove(AlarmHint) = 0;
  // Optional object-scoped listing to avoid rescanning the entire shard during
  // per-object reconciliation. Default delegates to list(shard, continuation).
  virtual kj::Promise<ObjectListingPage> listObject(Shard, std::string objectId,
      std::string continuation);
  // Returns true once this store has observed a namespace `.deleted` mark so
  // subsequent scans stop before opening or dispatching any database (§10).
  virtual bool namespaceDeleted(const std::string& namespaceId) const;
  // Shared revocation state backing this store when constructed over an
  // ObjectStore adapter; operations enforce that AlarmSource shares the exact
  // same NamespaceRevocations instance across adapters and dispatch (§10).
  virtual std::shared_ptr<NamespaceRevocations> sharedRevocations() const;

protected:
  void loseAuthority(const Shard&, Term, bool deleted, AlarmSource* observer);
};

// Shared namespace-deletion and lost-term authority revocation state shared
// across all adapters and shards on a node (both HintStore and every shard's
// AlarmSource / dispatch path, §§6.5, 10, 11).
class NamespaceRevocations: public std::enable_shared_from_this<NamespaceRevocations> {
public:
  NamespaceRevocations();
  KJ_DISALLOW_COPY_AND_MOVE(NamespaceRevocations);

  // The node creates its adapters here. The store outlives the adapter.
  // Supply state::formatOnlyBody and a lease check for every mutation.
  std::unique_ptr<HintStore> makeHintStore(ObjectStore&, const std::string& namespaceId, std::string formatBody,
      std::function<bool()> leaseValid, uint32_t shardCount);

  // Acquire before the first wait. Copies share one registration through
  // grant, use and release. A proof from another node or term never matches.
  class Ticket;
  using Proof = std::shared_ptr<const Ticket>;
  // A watch keeps deletion visible across I/O or a loop handoff.
  // begin() registers a candidate. hold() retains the exact revocation
  // for an already admitted owner until its last consumer stops.
  Proof watch(const std::string& namespaceId);
  Proof begin(const Shard&, Term);
  Proof hold(const Shard&, Term);
  bool valid(const Proof&, const Shard&, Term) const;
  // Bind the first confirmed term validator to this candidate and all
  // holders of its authority. Never advance it to a replacement object.
  bool confirmValidator(const Proof&, std::string_view validator);
  size_t tracked() const;

  void revokeNamespaceDeleted(const std::string& namespaceId);
  void revokeTerm(const Shard& shard, Term term);

  // Both lookups return false after the entry retires, even if it was
  // revoked. Rely on a negative answer only while keeping a watch on
  // that namespace or a hold on that exact term. A pending grant must
  // check valid() on its original proof, which can outlive the entry.
  bool isNamespaceDeleted(const std::string& namespaceId) const;
  bool isRevoked(const Shard& shard, Term term) const;

private:
  friend class catalog::NamespaceDispatch;
  // CONTROL alone observes deletions and owns the catalog. LOG only
  // reads the synchronized state and publishes hints.
  const std::thread::id control = std::this_thread::get_id();
  std::function<void(const std::string&)> deleted;
  struct Records;
  std::shared_ptr<Records> records;
};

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
  // with a late hint. Recheck shared namespace/shard authority after every
  // await and before dispatching.
  virtual kj::Promise<AlarmState> readAlarm(Object, Term) = 0;
  virtual bool stillOwner(const Shard&, Term) const = 0;
  virtual bool cutAnswered(const Object&, Term) const = 0;
  // Invoked when the bucket reveals that this shard's namespace is deleted or
  // this term is no longer latest (§10, bucket §9), so the authority shared
  // across the namespace immediately revokes subsequent scans and dispatches.
  virtual void noteAuthorityLost(const Shard&, Term, bool namespaceDeleted) = 0;
  // Returns the node's shared revocation registry checked by this source's
  // dispatch and ownership paths; must match HintStore::sharedRevocations()
  // whenever the store carries a shared registry (§10).
  virtual std::shared_ptr<NamespaceRevocations> sharedRevocations() const;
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

// §12 requires stopping on the first repeat, even across empty pages and
// ticks. Keep one SHA-256 digest per nonfinal page until this pass ends.
// A collision fails the pass conservatively, as in ListingProgress.
using ContinuationHistory = std::set<std::array<unsigned char, 32>>;

struct WakeScanCursor {
  std::string continuation;
  std::optional<std::string> pendingObjectId;
  uint64_t pendingMinDueUnixMs = 0;
  bool done = false;
  ContinuationHistory history;
  // Until a first-page probe succeeds, retain the token, partial object,
  // and token history. Only lastName crosses into a new pass, as its
  // temporary stopping boundary. An empty boundary requires a first name.
  std::string lastName;
  bool probeFirst = false;
  std::optional<std::string> resumePast;
  // A single interrupted catch-up can still pause on the next pass.
  // On a second interruption, alternating slow and fast probes could
  // otherwise keep pausing at the same name forever.
  enum class RetryBudget { NORMAL, INTERRUPTED_ONCE, FINISH_PASS };
  RetryBudget retryBudget = RetryBudget::NORMAL;
};

// Result of one bounded-page wakeDuePage pass. Returns BOTH the updated
// resumable cursor AND any first per-object read/reconcile error so a caller
// with a small page budget never loses progress past a failing object (§11).
struct WakePageResult {
  WakeScanCursor cursor;
  kj::Maybe<kj::Exception> firstError;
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
// - Queries `publishedThrough()` right before EVERY individual hint create so
//   hints for commits newly covered by a concurrent partner upload and
//   reconciliation (including cancellations) are never freshly created after
//   having been retired (§11).
// - Skips facet databases (number != 0), requires `shardCount > 0` and a
//   non-empty `publishedThrough` callback, and checks `source.stillOwner`
//   before every mutation.
kj::Promise<bool> publishHintsBeforeUpload(HintStore&, const AlarmSource&, Shard,
    Database, Term ownerTerm, uint64_t fileEndCommit,
    std::function<uint64_t()> publishedThrough,
    std::vector<AlarmCommit> alarmSets, uint32_t shardCount);

// Before OPEN write under the successor's term, commit 0, due 0 for each
// object's own database in the page. Skip facets. Never open a database.
// Requires `shardCount > 0` and a non-empty `leaseValid` checked before every
// individual create attempt (§§2, 6.5).
kj::Promise<void> markDue(HintStore&, Shard, Term successor, std::vector<Database> page,
    uint32_t shardCount, std::function<bool()> leaseValid,
    size_t maxInFlight = MARK_DUE_MAX_IN_FLIGHT);

// Both resumable scans (§§11–12) retain progress even on a failed
// continuation LIST. Keep the cursor for the next visit. maxPages
// normally bounds each visit. After a successful probe, do not pause until
// passing the old pass's last name or reaching the end, even on an object
// error. After two interrupted catch-ups, scan to the end unless a
// request fails or authority is lost. A completed pass resets the budget.
// With a one-page budget and every saved token rejected, N pages
// can take N(N+1)/2 successful LISTs and N-1 rejected requests.
kj::Promise<WakePageResult> wakeDuePage(HintStore&, AlarmSource&, Shard, Term,
    uint64_t nowUnixMs, uint32_t shardCount, WakeScanCursor cursor = {},
    size_t maxPages = DEFAULT_WAKE_SCAN_PAGE_BUDGET);

// The scheduling pass visits each object at its earliest hint, including
// future wakes. It shares the split-object cursor with wakeDuePage but
// never opens a database or reconciles hints. Report the first scheduler
// failure at the next permitted pause or as context on a failed LIST.
using ScheduleHint = std::function<void(const Object&, uint64_t)>;
// Give the scan exclusive access to the cursor until completion or
// cancellation. Each fully scheduled page advances it in place.
kj::Promise<kj::Maybe<kj::Exception>> scheduleHintPage(HintStore&, AlarmSource&, Shard, Term,
    uint32_t shardCount, WakeScanCursor&, size_t maxPages, ScheduleHint);

// Ignore unknown names. Across pages wake on the earliest due time among
// all hints of an object, independently of the ordering of their positions.
// The scan retains token digests across visits without imposing a page cap.
kj::Promise<void> wakeDue(HintStore&, AlarmSource&, Shard, Term, uint64_t nowUnixMs,
    uint32_t shardCount);

// A record-only pass stops at each exact removal. LOG delegates the
// bucket check to CONTROL, which owns namespace deletion observations.
using RecordRemoval = std::function<void(const std::string&)>;
struct HintCleanup {
  std::function<kj::Promise<bool>()> latest;
  enum class Action { ENSURE, REMOVE };
  std::function<void(Action, const std::string&)> record;
};

// Only after the cut for database zero is answered, and only when no local
// commits wait for upload beyond `state.commit` (`!state.unuploadedLocalCommits`).
// Streams one page at a time, retaining token digests. Ensures the exact hint if set,
// confirms latest in the bucket (revoking authority via `noteAuthorityLost` if
// false), then deletes only OTHER hints at or below that position.
kj::Promise<void> reconcileHints(HintStore&, AlarmSource&, Shard, Object, Term, AlarmState,
    uint32_t shardCount, HintCleanup cleanup = {});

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

// Owner-keyed shard alarm locators (alarm-wake/..., §11).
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

// Uses only List and Write permissions on alarm-wake/* (never GET/HEAD),
// with single-attempt PUT, continuation-following exact-key listing confirmation,
// and a required non-empty `leaseValid` check before every mutation.
std::unique_ptr<LocatorStore> makeLocatorStore(ObjectStore&, std::function<bool()> leaseValid);

// Confirms lease, winning term, live namespace, AND that `(locator.nodeId,
// locator.memberEpoch)` matches the winning owner recorded for `(shard, term)`
// via `readTermOwner`, then publishes and confirms the exact locator name.
kj::Promise<bool> publishLocator(LocatorStore&, HintStore&, AlarmSource&, AlarmLocator,
    std::function<kj::Promise<std::optional<TermOwner>>(Shard, Term)> readTermOwner);

// Type-erased implementation backing discoverLostOwnerLocators().
kj::Promise<void> discoverLostOwnerLocatorsImpl(LocatorStore&,
    std::function<bool(const std::string& nodeId, uint64_t memberEpoch)> shouldScanOwner,
    std::function<void(AlarmLocator)> scheduleTakeover);

// Incrementally scans lost or released owners under alarm-wake/
// (skipping healthy live owners via delimiter listing) and synchronously hands
// each candidate to `scheduleTakeover` WITHOUT awaiting takeover completion,
// so a takeover waiting on a missing partner for tenant A (§6.3) never blocks
// discovering and scheduling tenant B's locators. Isolates per-owner listing
// errors and scheduler exceptions; propagates the first saved error at the end.
// Constrained to `void`-returning callbacks so old promise-returning callbacks
// cannot have their returned promises silently discarded by std::function<void(...)>.
template <typename ScheduleFn>
  requires std::invocable<ScheduleFn&, AlarmLocator> &&
           std::is_void_v<std::invoke_result_t<ScheduleFn&, AlarmLocator>>
kj::Promise<void> discoverLostOwnerLocators(LocatorStore& store,
    std::function<bool(const std::string& nodeId, uint64_t memberEpoch)> shouldScanOwner,
    ScheduleFn&& scheduleTakeover) {
  return discoverLostOwnerLocatorsImpl(store, std::move(shouldScanOwner),
      std::function<void(AlarmLocator)>(std::forward<ScheduleFn>(scheduleTakeover)));
}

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
    std::vector<AlarmLocator> previous, RecordRemoval record = {});

}  // namespace coworkerd::data
