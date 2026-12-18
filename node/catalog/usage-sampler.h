#pragma once

#include "../usage.h"
#include "tenant-accounting.h"

namespace coworkerd::catalog {

// One per node on CONTROL, from admission through the drain sample.
// Neither the process pool nor the log drainer needs a resident tenant.
class UsageSampler {
public:
  UsageSampler(TenantAccounting& ledger, UsageSources sources, const kj::MonotonicClock& clock,
      std::function<uint64_t()> wallMs)
      : UsageSampler(&ledger, std::move(sources), clock, std::move(wallMs)) {}
  KJ_DISALLOW_COPY_AND_MOVE(UsageSampler);

  void request(const std::string& tenant);
  void egress(const std::string& tenant, uint64_t bytes);
  // A failed or cancelled drainer query leaves the process sample charged.
  // The next successful query still includes the unsampled log lines.
  kj::Promise<void> sample();

private:
  friend class UsageDriver;
  UsageSampler(TenantAccounting* ledger, UsageSources sources, const kj::MonotonicClock& clock,
      std::function<uint64_t()> wallMs)
      : ledger(ledger), sources(std::move(sources)), clock(clock), wallMs(std::move(wallMs)), last(clock.now()) {}

  // The management view holds only this process's observations for the
  // current and previous hours. It never supplies a writer baseline.
  void charge(const std::string&, const std::string&, UsageCounts);
  void observed(const std::string&, const std::string&, UsageCounts);
  std::string currentHour();
  std::string hoursJson() const;
  std::map<std::string, std::map<std::string, std::optional<UsageCounts>>> hours;
  std::string previousHour;
  TenantAccounting* const ledger;
  UsageSources sources;
  const kj::MonotonicClock& clock;
  std::function<uint64_t()> wallMs;
  kj::TimePoint last;
  bool sampling = false;
  std::optional<uint64_t> drainer;
  uint64_t generation = 0;
  std::map<std::string, LogCursor> logs;
};

}  // namespace coworkerd::catalog
