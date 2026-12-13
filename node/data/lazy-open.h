#pragma once

#include "keys.h"
#include "read-rules.h"

#include <kj/async.h>

#include <cstdint>
#include <optional>

namespace coworkerd {
class ObjectStore;
}

// docs/durable-data-format.md §§3, 6.3, 6.5, 7. Open only for a request,
// an alarm or repair of a partner's hints. Check cluster identity first.
namespace coworkerd::data {

enum class Handoff { RELEASED, SAME_PROCESS, PROCESS_RESTART, MACHINE_RESTART, TAKEOVER };
struct LocalPosition {
  Term term;
  uint64_t through, checksum;
};

// Fake kernel and local disk. Truncate any local tail beyond the durable
// position before reuse. Simulate a stale checksum or a failed truncation.
// A machine restart always rebuilds. A process restart may reuse a verified
// prefix, including when more logs must still be applied.
class LocalDatabase {
public:
  virtual ~LocalDatabase() = default;
  virtual std::optional<LocalPosition> recorded() = 0;
  virtual bool truncateAndVerify(LocalPosition) = 0;
  virtual void reset() = 0;
  virtual kj::Promise<Verification> apply(FileKey) = 0;
  virtual void save(LocalPosition) = 0;
  virtual void serve() = 0;
};

// Verify the chain before serving. Create a cut at the next commit unless
// released or changed by the same process. A restart still requires a cut.
// A corrupt chain or rejected cut must leave the database unavailable.
kj::Promise<LocalPosition> openDatabase(ObjectStore&, LocalDatabase&, Database, Term, Handoff);

}  // namespace coworkerd::data
