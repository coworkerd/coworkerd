#pragma once

#include "keys.h"
#include "object-store.h"

#include <kj/async.h>

#include <cstdint>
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
};

// The store outlives the adapter. Supply state::formatOnlyBody for the
// supported format, as for facet deletion. No alarm data lives in the body.
std::unique_ptr<HintStore> makeHintStore(ObjectStore&, std::string formatBody);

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

}  // namespace coworkerd::data
