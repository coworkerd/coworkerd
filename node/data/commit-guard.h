#pragma once

#include "keys.h"

#include <cstdint>
#include <memory>
#include <optional>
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

struct CommitBudget {
  // Saturating headroom including other databases and reserved growth.
  uint64_t tenantBytesFree, objectBytesFree, recordLimit;
};
struct ProposedCommit {
  uint64_t previousBytes, recordBytes;  // whole record including framing and metadata
  uint32_t pageSize, finalPageCount;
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

}  // namespace coworkerd::data
