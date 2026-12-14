#pragma once

#include "keys.h"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <variant>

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

// Default single-request encoded small-log bound (docs/durable-data-format.md §§8, 12).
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
  // Single-request encoded small-log limit (§§8, 12; 68 MiB default).
  uint64_t encodedSmallLogLimit = DEFAULT_ENCODED_SMALL_LOG_LIMIT;
};
struct ProposedCommit {
  uint64_t previousBytes, recordBytes;  // whole record including framing and metadata
  uint32_t pageSize, finalPageCount;
  // Single-commit encoded LTX small-log bound in bytes (including header,
  // compressed pages, index, and trailer). When 0 and distinctPages > 0,
  // beforeCommit computes maxEncodedSmallLogBytes(pageSize, distinctPages, finalPageCount).
  // When both are 0, recordBytes is checked against encodedSmallLogLimit as a lower bound.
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
  // retaining the previous charge on rollback. Default returns a no-op hold
  // for fakes that only model positive growth.
  virtual std::unique_ptr<GrowthHold> holdFinalBytes(const Database&, uint64_t finalBytes);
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
  // single-commit small log exceeds one store request (68 MiB default, §§8, 12).
  uint64_t encodedSmallLogLimit = DEFAULT_ENCODED_SMALL_LOG_LIMIT;
};

// Shared local growth and quota account across an object's databases (root and
// facets) and a tenant's objects on this node. Object limits use exact local
// database sizes plus concurrent holds; tenant quotas add this node's exact
// local usage (resident and evicted cold databases) and holds to the last
// published remote-node estimate. Growth on an unbound namespace is refused
// until its tenant binding is installed via bindNamespace().
class GrowthAccount final: public GrowthBudget {
public:
  struct Stats {
    size_t residentDatabases = 0;
    size_t residentObjects = 0;
    uint64_t databaseTableTouches = 0;
  };

  explicit GrowthAccount(GrowthLimits limits = {});
  ~GrowthAccount() override;
  GrowthAccount(const GrowthAccount&) = delete;
  GrowthAccount& operator=(const GrowthAccount&) = delete;

  // Installs or updates a namespace -> tenant binding in O(1) without scanning
  // unrelated databases, transferring both committed (resident + evicted) and
  // reserved bytes for this namespace.
  void bindNamespace(std::string namespaceId, std::string tenant);
  // Ordinary traffic reaches quotaBytes when many individually small databases
  // of a tenant grow together (0 means unlimited).
  void setTenantQuota(std::string tenant, uint64_t quotaBytes);
  void setRemoteTenantBytes(std::string tenant, uint64_t estimatedRemoteBytes);
  void setDatabaseBytes(const Database&, uint64_t bytes);
  // Removes a deleted database and subtracts its bytes from object and tenant totals.
  void removeDatabase(const Database&);
  // Evicts a cold database from resident memory while preserving its bytes in
  // the namespace/tenant durable totals so resident memory remains bounded (§7).
  void evictDatabase(const Database&);
  // Reopens a previously evicted cold database back into resident tracking,
  // transferring its prior bytes out of evicted totals without double-counting.
  void reopenEvictedDatabase(const Database&, uint64_t bytes);

  uint64_t databaseBytes(const Database&) const;
  uint64_t objectBytes(const Object&) const;
  uint64_t reservedObjectBytes(const Object&) const;
  uint64_t localTenantBytes(const std::string& tenant) const;
  uint64_t reservedTenantBytes(const std::string& tenant) const;
  Stats stats() const;

  CommitBudget available(const Database&) const override;
  std::variant<std::unique_ptr<GrowthHold>, Refusal> hold(const Database&, uint64_t growth) override;
  std::unique_ptr<GrowthHold> holdFinalBytes(const Database&, uint64_t finalBytes) override;

private:
  struct State;
  std::shared_ptr<State> state;
};

}  // namespace coworkerd::data
