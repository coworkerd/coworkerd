#pragma once

#include "keys.h"
#include "terms.h"

#include <kj/async.h>

#include <cstdint>
#include <optional>
#include <vector>

namespace coworkerd {
class ObjectStore;
}

// docs/durable-data-format.md §§2, 6.3 step 6, 11. The database decides
// whether an alarm fires. A stale hint can only cause an extra wake-up.
namespace coworkerd::data {

// The fake opener records each database visited and supplies the actual
// alarm, including cancellation and a commit immediately before takeover.
class AlarmSource {
public:
  virtual ~AlarmSource() = default;
  virtual kj::Promise<std::optional<int64_t>> readAlarm(Database) = 0;
  virtual bool stillOwner(const Shard&, Term) = 0;
};

kj::Promise<void> publishHint(ObjectStore&, AlarmSource&, AlarmHint, Term, std::optional<int64_t> unixMs);
// Deduplicate databases across partners and pages. Reopen each once and
// reconcile its object's hint before normal lazy service resumes.
kj::Promise<void> repairHints(ObjectStore&, AlarmSource&, Shard, Term, std::vector<PartnerAnswer>);

}  // namespace coworkerd::data
