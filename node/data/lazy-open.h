#pragma once

#include "keys.h"
#include "read-rules.h"
#include "ltx.h"
#include "object-store.h"

#include <kj/async.h>

#include <cstdint>
#include <functional>
#include <optional>
#include <span>

// docs/durable-data-format.md §§2–3, 5, 6.3, 6.5, 7, 11. After OPEN, only a
// request or an alarm opens a database. Check cluster identity first.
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
  virtual bool openAndLeased(Term) const = 0;
  virtual std::optional<LocalPosition> recorded() = 0;
  virtual bool truncateAndVerify(LocalPosition) = 0;
  virtual void reset() = 0;
  virtual kj::Promise<Verification> apply(FileKey, const ltx::Codec&) = 0;
  virtual void save(LocalPosition) = 0;
  virtual void serve() = 0;
};

// A facet deletion mark overrides its whole directory (§2). Never reopen
// the old number, even if a late upload recreated part of the directory.
// Share a first open between concurrent callers. Recheck authority after
// waits and before creating the cut or serving. Verify the chain and
// create a cut at the next commit unless released or changed by the same
// process. A restart still requires a cut.
// A corrupt chain or rejected cut must leave the database unavailable.
// Page through the directory once. Give the uploader only the outstanding
// log window and verified plan before serving. It copies what it retains.
using FirstOpen = std::function<void(std::span<const ListedObject>, const ReadPlan&)>;
kj::Promise<LocalPosition> openDatabase(ObjectStore&, LocalDatabase&, Database, Term, Handoff,
    const ReadRules&, const ltx::Codec&, FirstOpen);

}  // namespace coworkerd::data
