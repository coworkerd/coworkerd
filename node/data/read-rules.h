#pragma once

#include "keys.h"

#include <cstdint>
#include <functional>
#include <optional>
#include <span>
#include <string_view>
#include <variant>
#include <vector>

// docs/durable-data-format.md §§3, 5. Pure decisions on one database.
// Tests permute listings and supply verification results by file, including
// corrupt files, missing positions, overlapping ranges and late old terms.
namespace coworkerd::data {

struct Excluded {
  File file;
  File boundary;  // cut at start or snapshot after end, strictly higher term
};
struct ReadPlan {
  std::optional<File> snapshot;
  std::vector<File> logs;
  std::vector<Excluded> excluded;
  uint64_t through;  // 0 for an empty database
};
struct ReadFailure {
  enum Reason { GAP, INVALID_FILE, PRE_CHECKSUM, POST_CHECKSUM };
  Reason reason;
  uint64_t through;
  File file;
};
struct Verification {
  bool valid;
  uint64_t preChecksum, postChecksum, actualAfterApply;
};

// Supply snapshot and cut names, then logs from the selected snapshot's
// position onward, including any log overlapping the next position (§2).
// Ordinary traffic reaches N names when a database has that many logs not
// covered by a snapshot. The snapshot policy in §4.2 bounds this window.
// Skip unknown names. Apply the higher-term boundaries before choosing the
// largest snapshot end and then the preferred covering log at each step.
// A gap before a remaining eligible file fails the whole read.
std::variant<ReadPlan, ReadFailure> resolve(std::span<const std::string_view> relativeNames);
// Check the file itself, then pre only on exact joins, then post on every
// apply (including a log applied from its middle).
std::optional<ReadFailure> verify(const ReadPlan&, const std::function<Verification(const File&)>&);

// Structural eligibility only. The caller still checks retention, lease and
// latest term after publishing the replacement and before removing the file.
struct Covered {
  File obsolete, replacement;
};
// Work on one page per call. Seed the scan with the selected snapshot
// and advance a covering merged range in start order alongside small logs.
// Keep no past pages. Emit at most one replacement per input name and
// leave a file alone when coverage is uncertain.
struct CoverageState {
  std::optional<File> snapshot, merged;
};
std::vector<Covered> coveredFiles(std::span<const std::string_view> page, Term owner, CoverageState&);

// Supply a directory model to opening and compaction tests independently of
// the file codec. No I/O or LTX implementation is required by this interface.
class ReadRules {
public:
  virtual ~ReadRules() = default;
  virtual std::variant<ReadPlan, ReadFailure> resolve(std::span<const std::string_view>) const = 0;
  virtual std::optional<ReadFailure> verify(const ReadPlan&,
      const std::function<Verification(const File&)>&) const = 0;
  virtual std::vector<Covered> coveredFiles(std::span<const std::string_view> page, Term,
      CoverageState&) const = 0;
};

}  // namespace coworkerd::data
