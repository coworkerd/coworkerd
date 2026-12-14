#pragma once

#include "keys.h"
#include "object-store.h"

#include <kj/async.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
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
};

// The store outlives the adapter. Supply state::formatOnlyBody for the
// supported format, as for facet deletion. No alarm data lives in the body.
// Defined once ObjectStore::createOnce (common/object-store.h) lands; callers
// using a single-attempt backend directly use the overload below so no write
// ever retries internally without renewing the lease.
std::unique_ptr<HintStore> makeHintStore(ObjectStore&, std::string formatBody);

// Single-attempt object-store contract for hint adapters (matches the
// single-attempt ObjectStore::createOnce contract without internal retries so
// the caller renews its lease check before every actual write/delete attempt).
class SingleAttemptHintBackend {
public:
  virtual ~SingleAttemptHintBackend() = default;
  virtual kj::Promise<CreateResult> createOnce(std::string key, std::string bytes) = 0;
  virtual kj::Promise<bool> exists(std::string key) = 0;
  virtual kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t maxKeys,
      std::string token, std::string delimiter, std::string startAfter) = 0;
  virtual kj::Promise<void> remove(std::string key) = 0;
};

// Builds a HintStore over a single-attempt backend, verifying `leaseValid`
// immediately before every write/delete attempt and never replaying internally
// after a 503 or transport failure.
std::unique_ptr<HintStore> makeHintStore(SingleAttemptHintBackend&, std::string formatBody,
    std::function<bool()> leaseValid = {});

struct AlarmState {
  uint64_t commit;  // last commit both read and in the bucket at this position
  std::optional<uint64_t> dueUnixMs;  // zero means due now, nullopt means unset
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
};

// Validates that an object belongs to `shard` under `shardCount` (1,024 in 0.7).
bool objectOnShard(const Object&, const Shard&, uint32_t shardCount);

// Before uploading a log, await the owner's exact hints or the partner's
// due-now hint at the last commit uploaded (§4.1). No facet can set an alarm.
kj::Promise<void> publishHint(HintStore&, AlarmHint);
// Before OPEN write under the successor's term, commit 0, due 0 for each
// object's own database in the page. Skip facets. Never open a database.
kj::Promise<void> markDue(HintStore&, Shard, Term successor, std::vector<Database> page);
// Ignore unknown names. Across pages wake on the earliest due time among
// all hints of an object, independently of the ordering of their positions.
kj::Promise<void> wakeDue(HintStore&, AlarmSource&, Shard, Term, uint64_t nowUnixMs);
// Only after the cut for database zero is answered. At the owner's term and
// last commit read from the bucket, first ensure the exact hint if set,
// then confirm latest in the bucket, then delete only OTHER hints at or
// below that position. Leave later positions alone. Check the lease before
// every mutation. A hint at another position with equal time cannot stand in.
kj::Promise<void> reconcileHints(HintStore&, AlarmSource&, Shard, Object, Term, AlarmState);

// Maximum concurrent hint creates issued by markDue for one partner page.
// Ordinary traffic reaches this bound during takeover when a shard has many
// databases written within the last upload intervals.
inline constexpr size_t MARK_DUE_MAX_IN_FLIGHT = 16;

// Bounded-concurrency and lease-checked overload of markDue. Checks
// `leaseValid` before every individual create attempt; when `shardCount > 0`,
// rejects objects not placed on `shard`.
kj::Promise<void> markDue(HintStore&, Shard, Term successor, std::vector<Database> page,
    size_t maxInFlight, std::function<bool()> leaseValid = {}, uint32_t shardCount = 0);

// Publish an owner's alarm hint only while still owning the shard/term.
// Returns false without mutating the store if ownership was already lost.
kj::Promise<bool> publishOwnerHint(HintStore&, const AlarmSource&, AlarmHint,
    uint32_t shardCount = 0);

// Before a partner uploads commits of a database on its own (§§4.1, 11), write
// a due-now (dueUnixMs = 0) hint under the records' term and last uploaded
// commit. Skips facet databases (number != 0).
kj::Promise<void> publishPartnerHint(HintStore&, Shard, Database, Term recordsTerm,
    uint64_t lastCommit, uint32_t shardCount = 0);

// One alarm-setting commit on database zero covered by a log or snapshot upload.
struct AlarmCommit {
  Term term;
  uint64_t commit;
  uint64_t dueUnixMs;
};

// Publish all hints required before a small log, merged log, or snapshot is
// made visible (§11):
// - Copies database identity by value before awaiting any store call.
// - Writes hints for alarm-setting commits newly published by this file
//   (alreadyPublishedThrough < commit <= fileEndCommit).
// - For replacement files (alreadyPublishedThrough > 0), never recreates
//   retired hints for cancelled or reconciled-past setters; if `survivingAlarm`
//   is set and no hint at or above its position protects it in the bucket,
//   writes the protecting hint at `(ownerTerm, fileEndCommit, dueUnixMs)`.
// - Skips facet databases (number != 0) and checks stillOwner before every
//   mutation. Returns false if ownership is lost before publication may proceed.
kj::Promise<bool> publishHintsBeforeUpload(HintStore&, const AlarmSource&, Shard,
    Database, Term ownerTerm, uint64_t fileEndCommit, uint64_t alreadyPublishedThrough,
    std::vector<AlarmCommit> alarmSets, std::optional<AlarmCommit> survivingAlarm = std::nullopt,
    uint32_t shardCount = 0);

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

// Owner-keyed shard alarm locators (alarm-wake/by-owner/..., §11).
// Locators are clues for discovering a lost owner's pending-alarm shards when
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
// with single-attempt PUT and exact-key listing confirmation on uncertain replies.
std::unique_ptr<LocatorStore> makeLocatorStore(ObjectStore&, std::function<bool()> leaseValid = {});

// Confirms lease, winning term, and live namespace via `hintStore.latest`, then
// publishes and confirms the exact locator name. May be called before OPEN.
kj::Promise<bool> publishLocator(LocatorStore&, HintStore&, const AlarmSource&, AlarmLocator);

// Incrementally scans lost or released owners under alarm-wake/by-owner/
// (skipping healthy live owner prefixes via delimiter listing) and delivers
// each candidate to `onCandidate` before fetching the next page. Bounds
// per-scan page count and rejects repeated continuation tokens across pages.
kj::Promise<void> discoverLostOwnerLocators(LocatorStore&,
    std::function<bool(const std::string& nodeId, uint64_t memberEpoch)> shouldScanOwner,
    std::function<kj::Promise<void>(AlarmLocator)> onCandidate);

// Retires obsolete lower-term locators for `shard` ONLY after confirming ALL of:
// (a) `currentTerm` is confirmed OPEN via `confirmTermOpen`,
// (b) `confirmedReplacement` (matching `shard` and `currentTerm`) is confirmed
//     present in `locStore`, and
// (c) `hintStore.latest(shard, currentTerm)` confirms a live namespace and
//     latest term.
// An empty hint listing alone is never sufficient for a live namespace (an
// alarm may be confirmed on partners before any hint reaches the bucket).
// Rechecks `source.stillOwner(shard, currentTerm)` before every removal and
// leaves equal-term, higher-term, and other-shard locators untouched.
kj::Promise<void> retireObsoleteLocators(LocatorStore& locStore, HintStore& hintStore,
    const AlarmSource& source, Shard shard, Term currentTerm,
    std::optional<AlarmLocator> confirmedReplacement,
    std::function<kj::Promise<bool>(Shard, Term)> confirmTermOpen,
    std::vector<AlarmLocator> previous);

}  // namespace coworkerd::data
