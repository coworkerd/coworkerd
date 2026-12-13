#pragma once

#include "keys.h"

#include <kj/async.h>

#include <cstdint>
#include <optional>
#include <vector>

namespace coworkerd {
class ObjectStore;
}

// docs/durable-data-format.md §§2, 4.1, 6.3 steps 5–6, 11. The database decides
// whether an alarm fires. A stale hint can only cause an extra wake-up.
// Resolve cold tenants by registration (docs/bucket-format.md §§7.2, 9).
// Maintain an alarm-wake/by-owner/ locator for each shard with hints.
// Its successor can discover work without a request. A locator never
// grants ownership. Check the term before publishing or dispatching.
namespace coworkerd::data {

// After OPEN the fake records each database visited and supplies the actual
// alarm, including cancellation and a commit immediately before takeover.
class AlarmSource {
public:
  virtual ~AlarmSource() = default;
  // Resolve the namespace before opening. An unavailable database fails
  // the promise and leaves its hint for retry. Recheck ownership on return.
  virtual kj::Promise<std::optional<int64_t>> readAlarm(Database) = 0;
  virtual bool stillOwner(const Shard&, Term) = 0;
};

// The full database number identifies the alarm, including for facets.
// Zero is due immediately. Only nullopt removes the hint. Keep this
// distinction through publication, discovery and dispatch. The legacy
// root-only path clears or rejects zero and cannot carry these hints.
kj::Promise<void> publishHint(ObjectStore&, AlarmSource&, Shard, Database, Term, std::optional<int64_t> unixMs);
// Before OPEN, durably write atUnixMs = 0 for each database in this page.
// Bound concurrent writes. Replays may overwrite later hints. Preserve
// separate alarms for different facets of the same object.
// Never open databases here. After OPEN, normal alarm processing reads the
// actual alarm and rewrites or removes the hint.
kj::Promise<void> markDue(ObjectStore&, Shard, std::vector<Database> page);

}  // namespace coworkerd::data
