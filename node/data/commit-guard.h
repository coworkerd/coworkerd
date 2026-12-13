#pragma once

#include <cstdint>
#include <optional>

// docs/durable-data-format.md §§4.1, 4.3, 8. The kernel asks before SQLite
// commits. None of these refusals may leave a write or consume a number.
// A timeout after acceptance is a distinct, possibly written outcome.
namespace coworkerd::data {

struct PendingLimits {
  uint64_t bytes, count, ageMs;
};
struct Pending {
  uint64_t bytes, count, oldestAgeMs;
};

struct CommitBudget {
  uint64_t tenantBytesFree, objectBytesFree, recordLimit;
  PendingLimits pending;
};
struct ProposedCommit {
  uint64_t growthBytes, recordBytes;
  Pending pending;
};
enum class Refusal { QUOTA, OBJECT_SIZE, RECORD_SIZE, PENDING_BYTES, PENDING_COUNT, PENDING_AGE };

// Pure boundary checks. Fake the proposed size, outstanding writes and
// clock at, below and above each bound, including uint64_t overflow.
std::optional<Refusal> beforeCommit(const CommitBudget&, const ProposedCommit&);

}  // namespace coworkerd::data
