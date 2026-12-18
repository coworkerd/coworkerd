#pragma once

#include "keys.h"

#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

// docs/durable-data-format.md §§4.1, 4.3, 8. Refuse while SQLite can roll
// back. A refusal leaves no committed frames, number, checksum or message.
// NOT_CONFIRMED is a separate, post-commit outcome.
namespace coworkerd::data {

struct PendingLimits {
  uint64_t bytes, count, ageMs;
};
// Per database. Defaults are 128 MiB of whole records, 1,024 records and
// confirmTimeoutMs. Large writes behind slow flushes hit bytes, tiny writes
// behind one stall hit count, and a single missing reply can hit age.
PendingLimits defaultPendingLimits(uint64_t confirmTimeoutMs);
struct Pending {
  uint64_t bytes, count, oldestAgeMs;
};
enum class Refusal { QUOTA, OBJECT_SIZE, RECORD_SIZE, PENDING_BYTES, PENDING_COUNT, PENDING_AGE,
                     NODE_UNUPLOADED_BYTES, TERM_INACTIVE };

// The owner alone accounts for pending work. Include concurrent reservations
// in the atomic limit check. A ticket carries no commit number. Destroying an
// unused ticket returns the charge once, including on cancellation. Only the
// issuing log may transfer a live ticket to its pending commits. Bind the
// ticket to the log, term and whole-record byte allowance. Validate that
// binding and size before permitting SQLite to commit. A late destructor
// must be safe even after teardown and must never release another charge.
// Timeout or cancellation after consumption cannot undo a pending commit.
class PendingAdmission;
class PendingReservation {
public:
  virtual ~PendingReservation() = default;
  // A read-only pre-commit check, including issuer lifetime and term.
  virtual bool covers(const PendingAdmission& issuer, uint64_t recordBytes) const = 0;
};
using Ticket = std::unique_ptr<PendingReservation>;
using Admission = std::variant<Ticket, Refusal>;
class PendingAdmission {
public:
  virtual ~PendingAdmission() = default;
  virtual Admission reserve(uint64_t recordBytes) = 0;
};

// Default single-request encoded small-log bound (docs/durable-data-format.md §§4.1, 4.2, 8).
// Ordinary traffic reaches this bound when recordLimit is raised and a bulk
// commit touches enough incompressible pages that its encoded single-commit
// LTX small log (header, compressed pages, page index, trailer) exceeds one
// object-store create-if-absent request.
inline constexpr uint64_t DEFAULT_ENCODED_SMALL_LOG_LIMIT = 68ull << 20;  // 71,303,168 bytes

// Worst-case encoded byte size of a single-commit LTX v0.5.2 small log for
// `distinctPages` incompressible pages of `pageSize` bytes, including header,
// LZ4 block expansion, page headers, end-of-pages marker, varint page index,
// end-of-index marker, and trailer (§8). When `maxPageNumber == 0`, assumes
// worst-case 32-bit page numbers in the index.
uint64_t maxEncodedSmallLogBytes(uint32_t pageSize, uint32_t distinctPages,
    uint32_t maxPageNumber = 0);

struct CommitBudget {
  // Saturating headroom including other databases and reserved growth.
  uint64_t tenantBytesFree, objectBytesFree, recordLimit;
  // Single-request encoded small-log limit (§§4.1, 4.2, 8; 68 MiB default).
  uint64_t encodedSmallLogLimit = DEFAULT_ENCODED_SMALL_LOG_LIMIT;
};
struct ProposedCommit {
  uint64_t previousBytes, recordBytes;  // whole record including framing and metadata
  uint32_t pageSize, finalPageCount;
  // Single-commit encoded LTX small-log bound in bytes (including header,
  // compressed pages, index, and trailer). When 0, beforeCommit computes a
  // conservative upper bound from `distinctPages` (if > 0) or from `recordBytes`
  // and `pageSize` (refusing if `pageSize == 0` leaves the bound indeterminate).
  uint64_t encodedSmallLogBytes = 0;
  uint32_t distinctPages = 0;
};
// Pure size check. Charge positive growth only. Shrinks and resets remain
// possible over quota. The pending ledger is consulted only by reserve.
std::optional<Refusal> beforeCommit(const CommitBudget&, const ProposedCommit&);

// A fake shared quota account models two facets and other tenant objects.
// Commit growth once on SQLite success, or destroy the hold to roll back.
class GrowthHold {
public:
  virtual ~GrowthHold() = default;
  virtual void commit() = 0;
};
class GrowthBudget {
public:
  virtual ~GrowthBudget() = default;
  virtual CommitBudget available(const Database&) const = 0;
  virtual std::variant<std::unique_ptr<GrowthHold>, Refusal> hold(const Database&, uint64_t growth) = 0;
  // Publishes a reduced final database size on commit (shrink/reset) while
  // retaining the previous charge on rollback. Returns Refusal::OBJECT_SIZE if
  // the object was absorbed into cold balance and requires restore/retry first.
  // Default returns a no-op hold for fakes that only model positive growth.
  virtual std::variant<std::unique_ptr<GrowthHold>, Refusal> holdFinalBytes(
      const Database&, uint64_t finalBytes);
};
// Pins a verified object in memory so background cold-object absorption cannot
// fold or drop it between available() and reserveCommit().
class VerificationPin {
public:
  virtual ~VerificationPin() = default;
};
struct ReservedCommit {
  std::unique_ptr<GrowthHold> growth;
  Ticket pending;
};
// The single PendingAdmission::reserve obtains both the per-database
// allowance and node upload headroom. Never debit the node again here.
// Reserve both resources or return neither. Pass pending to the owner only
// once SQLite commits. Refusal, cancellation and rollback release both.
std::variant<ReservedCommit, Refusal> reserveCommit(const Database&, const ProposedCommit&,
    GrowthBudget&, PendingAdmission&);

struct GrowthLimits {
  // Ordinary traffic reaches objectBytes when one long-lived object
  // accumulates a customer's full event history (0 means unlimited).
  uint64_t objectBytes = 10ull << 30;
  // Ordinary traffic reaches recordLimit when one bulk transaction changes
  // enough pages to fill a peer record (including framing and metadata),
  // even if the database hardly grows.
  uint64_t recordLimit = 67104768;
  // Ordinary traffic reaches encodedSmallLogLimit when recordLimit is raised
  // and one commit touches enough incompressible pages that its encoded
  // single-commit small log exceeds one store request (68 MiB default, §§4.1, 4.2, 8).
  uint64_t encodedSmallLogLimit = DEFAULT_ENCODED_SMALL_LOG_LIMIT;
};

// Shared local growth and quota account across an object's databases (root and
// facets) and a tenant's objects on this node. Object limits include resident,
// evicted, and reserved bytes for the object; tenant quotas add this node's
// exact local usage (resident, evicted, and reserved) to the last published
// remote-node estimate. Growth on an unbound namespace is refused until its
// immutable tenant binding is installed via bindNamespace(). Accounting entries
// are prepared before SQLite commits so Hold::commit() and Hold::~Hold() never
// allocate.
class GrowthAccount final: public GrowthBudget {
public:
  struct Stats {
    size_t residentDatabases = 0;
    size_t residentObjects = 0;
    size_t evictedDatabases = 0;
    size_t evictedObjects = 0;
    size_t trackedObjects = 0;
    uint64_t databaseTableTouches = 0;
    uint64_t evictedDatabaseTableTouches = 0;
    uint64_t objectTableTouches = 0;
    uint64_t namespaceIndexTouches = 0;
  };

  explicit GrowthAccount(GrowthLimits limits = {});
  ~GrowthAccount() override;
  GrowthAccount(const GrowthAccount&) = delete;
  GrowthAccount& operator=(const GrowthAccount&) = delete;

  // Installs a namespace -> tenant binding in O(1) expected time without
  // touching unrelated databases (immutable once bound per bucket-format §9).
  void bindNamespace(std::string namespaceId, std::string tenant);
  // Settles and removes a deleted namespace under bucket-format §9 (resident,
  // evicted, and absorbed cold bytes for that namespace only, leaving sibling
  // namespaces of the same tenant intact). Throws if active holds remain.
  void removeNamespace(const std::string& namespaceId);
  // Ordinary traffic reaches quotaBytes when many individually small databases
  // of a tenant grow together (0 means unlimited).
  void setTenantQuota(std::string tenant, uint64_t quotaBytes);
  // Updates OTHER nodes' estimated storage for `tenant`. Never overwrites this
  // node's local resident, evicted, or absorbed cold baseline bytes.
  void setRemoteTenantBytes(std::string tenant, uint64_t estimatedRemoteBytes);
  void setDatabaseBytes(const Database&, uint64_t bytes);
  // Removes a deleted database (resident or evicted) and settles its exact
  // bytes from object and tenant totals exactly once.
  void removeDatabase(const Database&);
  // Evicts a cold database from resident tracking while preserving its exact
  // per-database charge for object-size enforcement, deletion, or reopen (§7).
  void evictDatabase(const Database&);
  // Reopens a previously evicted cold database into resident tracking, settling
  // that database's exact prior evicted charge once without touching siblings.
  void reopenEvictedDatabase(const Database&, uint64_t bytes);
  // Folds completely idle verified evicted objects of `tenant` (complete inventory
  // loaded, zero resident databases, and zero active growth/shrink/verification pins)
  // out of per-object/per-database
  // tables into per-namespace and per-tenant `absorbedCold` balances (separate
  // from remote estimates) with bounded per-namespace identity summaries and a
  // monotonic `coldVersion` that survives cleanup.
  void absorbIdleColdObjects(const std::string& tenant);
  // Monotonic per-namespace cold-absorption version surviving cleanup (0 if unbound).
  // Capture before reading a cold object's bucket image and pass to restoreAbsorbedObject().
  uint64_t coldVersion(const std::string& namespaceId) const;
  // Restores a cold object whose databases were previously absorbed into the
  // namespace's `absorbedCold` balance back into verified per-object/per-database
  // tracking. Validates against `expectedColdVersion` (surviving cleanup) and
  // the namespace's bounded absorbed identity summary. Returns false without
  // mutating balances if the version is stale or the object is not absorbed.
  [[nodiscard]] bool restoreAbsorbedObject(const Object& object,
      const std::vector<std::pair<uint32_t, uint64_t>>& absorbedDatabases,
      uint64_t expectedColdVersion);
  // Installs a verified complete live database set for an object that was NOT
  // part of this node's absorbed cold balance (e.g., a brand-new empty object
  // or a cold shard taken over from another node, including after registering
  // a single root database on takeover), without debiting `absorbedCold`.
  void loadVerifiedObject(const Object& object,
      const std::vector<std::pair<uint32_t, uint64_t>>& liveDatabases);
  // Pins a verified (or non-absorbed) object so absorbIdleColdObjects() cannot
  // absorb it between available() and reserveCommit(). Returns nullptr if the
  // object's namespace has absorbed cold bytes and the object is unverified.
  std::unique_ptr<VerificationPin> pinVerifiedObject(const Object& object);

  uint64_t databaseBytes(const Database&) const;
  uint64_t objectBytes(const Object&) const;
  uint64_t reservedObjectBytes(const Object&) const;
  // One sample for the node's periodic usage report. Never republish
  // other nodes' estimates or reservations that can still roll back.
  struct TenantUsage { uint64_t localBytes, quotaBytes; };
  std::map<std::string, TenantUsage> tenantUsage() const;
  uint64_t localTenantBytes(const std::string& tenant) const;
  uint64_t absorbedColdTenantBytes(const std::string& tenant) const;
  uint64_t absorbedColdNamespaceBytes(const std::string& namespaceId) const;
  uint64_t reservedTenantBytes(const std::string& tenant) const;
  Stats stats() const;

  CommitBudget available(const Database&) const override;
  std::variant<std::unique_ptr<GrowthHold>, Refusal> hold(const Database&, uint64_t growth) override;
  std::variant<std::unique_ptr<GrowthHold>, Refusal> holdFinalBytes(
      const Database&, uint64_t finalBytes) override;

private:
  struct State;
  std::shared_ptr<State> state;
};

}  // namespace coworkerd::data
