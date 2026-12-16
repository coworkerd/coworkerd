#pragma once

#include "../usage.h"
#include "tenant-accounting.h"

namespace coworkerd::catalog {

// One per node on CONTROL, from admission through the drain sample.
// Neither the process pool nor the log drainer needs a resident tenant.
class UsageSampler {
public:
  UsageSampler(TenantAccounting& ledger, TenantUsage::Sources sources, const kj::MonotonicClock& clock,
      std::function<uint64_t()> wallMs)
      : ledger(ledger), sources(std::move(sources)), clock(clock), wallMs(std::move(wallMs)), last(clock.now()) {}
  KJ_DISALLOW_COPY_AND_MOVE(UsageSampler);

  void request(const std::string& tenant);
  void egress(const std::string& tenant, uint64_t bytes);
  // A failed or cancelled drainer query leaves the process sample charged.
  // The next successful query still includes the unsampled log lines.
  kj::Promise<void> sample();

private:
  TenantAccounting& ledger;
  TenantUsage::Sources sources;
  const kj::MonotonicClock& clock;
  std::function<uint64_t()> wallMs;
  kj::TimePoint last;
  bool sampling = false;
  std::optional<uint64_t> drainer;
  uint64_t generation = 0;
  std::map<std::string, LogCursor> logs;
};

}  // namespace coworkerd::catalog
