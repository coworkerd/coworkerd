#pragma once

#include "terms.h"
#include "peer-messages.capnp.h"

#include <kj/async.h>

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

// docs/durable-data-format.md §§6.1, 6.3–6.5. A planned restart keeps
// ownership until its deadline (five minutes by default). Return with new
// terms, partner uploads and cuts. After expiry use the ordinary loss rules.
namespace coworkerd::data {

enum class StopReason { RESTART, MAINTENANCE, PERMANENT };
struct StopPlan {
  Member member;
  StopReason reason;
  std::optional<uint64_t> backByUnixMs;
  std::vector<TermRecord> owned;
  std::vector<Member> ownersToNotify;
};

// Fakes record ordering and advance the clock across expiry. Notify every
// owner before stopping as a partner. Only an owner short of confirmations
// changes partners immediately. A crash without notice follows silence rules.
class LeavingIO: public OwnerDrain {
public:
  virtual kj::Promise<void> notify(Member owner, rpc::Stopping::Reader notice) = 0;
  // Publish the deadline in membership. It protects shard ownership only.
  virtual kj::Promise<void> markRestart(Member, uint64_t backByUnixMs) = 0;
  virtual kj::Promise<bool> releaseIfHighest(Release) = 0;
  // On return, consult the bucket even if no peer can be reached.
  virtual kj::Promise<std::optional<TermRecord>> latest(Shard) = 0;
  virtual kj::Promise<void> releasePrevious(Release) = 0;
  virtual kj::Promise<void> uploadPartnerRecords() = 0;
  virtual kj::Promise<void> retire(Member) = 0;
};

// On return as the sole holder, upload the retained log under its original
// term in order, including hints first. If a later term exists write the
// old term's release only after that upload. Otherwise return REOPEN so
// the holder itself takes a new term, without inviting another successor.
// Never release on behalf of a different holder or after retirement.
enum class ReturnAction { RELEASED, REOPEN };
kj::Promise<ReturnAction> recoverSoleHolder(LeavingIO&, TermRecord previous);

// Starting a restart does not release. For a long absence stop confirmation and upload
// everything before writing a release on the highest term of each shard.
// Permanent departure also drains all records held for other owners before
// retirement. Temporary maintenance leaves the membership id reusable.
kj::Promise<void> leave(LeavingIO&, StopPlan);
bool restartProtected(uint64_t nowUnixMs, uint64_t backByUnixMs);

}  // namespace coworkerd::data
