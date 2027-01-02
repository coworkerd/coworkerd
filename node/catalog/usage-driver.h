#pragma once

#include "usage-sampler.h"

#include <kj/timer.h>

namespace coworkerd::catalog {

// Serial writes and retention under the NodeUsage fence. Sampling continues
// on CONTROL while a row or a sweep is waiting on storage. The owner holds
// membership and the writer through flushNow(), including on cancellation.
class UsageDriver {
public:
  // Only file membership has no bucket writer. Failure to admit a store
  // writer must fail startup, never select this constructor.
  UsageDriver(const MembershipConfig&, UsageSettings, UsageSources, kj::Timer&, std::function<uint64_t()> wallMs);

  struct Recovery {
    std::function<bool()> pending;
    std::function<kj::Promise<void>()> settle;
  };

  template <typename Writer> requires requires(Writer& w) { w.ledger(); }
  UsageDriver(Writer& writer, UsageSettings settings, UsageSources sources, kj::Timer& timer,
      std::function<uint64_t()> wallMs, Recovery recovery = {})
      : UsageDriver(&writer.ledger(), [&writer](uint64_t now) { return writer.sweep(now); },
            settings, std::move(sources), timer, std::move(wallMs)) { this->recovery = std::move(recovery); }
  KJ_DISALLOW_COPY_AND_MOVE(UsageDriver);

  void chargeResidentHttp(const std::string& tenant, uint64_t n, uint64_t cpu) {
    if (closing) return;
    sampler.charge(tenant, sampler.currentHour(), {.requests = n, .cpuMs = double(cpu) / 1e6});
  }
  void request(const std::string& tenant) { if (!closing) sampler.request(tenant); }
  void egress(const std::string& tenant, uint64_t bytes) { if (!closing) sampler.egress(tenant, bytes); }
  // A pending intent pauses publication only. Keep collecting charges.
  bool admitsLoad() const { return !closing && (!ledger || recovering() || ledger->admitsLoad()); }
  kj::Promise<void> run();
  // Called after the pool closes. Stop both timers, join any outstanding
  // work, take the last sample and try every dirty identity.
  kj::Promise<std::string> flushNow();
  // Identity loss is terminal. The external writer fence also guards the
  // individual operations inside a suspended flush or sweep.
  void stop();
  std::string json() const;
  std::string memoryJson() const;

private:
  using Sweep = std::function<kj::Promise<void>(uint64_t)>;
  UsageDriver(TenantAccounting*, Sweep, UsageSettings, UsageSources, kj::Timer&,
      std::function<uint64_t()>);
  size_t dirtyCount() const { return ledger ? ledger->dirtyCount() : 0; }
  std::string backend() const { return ledger ? "objectStore" : "none"; }

  TenantAccounting* const ledger;
  Sweep sweep;
  Recovery recovery;
  bool recovering() const { return recovery.pending && recovery.pending(); }
  UsageSettings settings;
  kj::Timer& timer;
  std::function<uint64_t()> wallMs;
  UsageSampler sampler;

  kj::Own<kj::PromiseFulfiller<void>> wake;
  kj::ForkedPromise<void> closingSignal = nullptr;
  bool started = false, closing = false, lost = false;
  uint64_t samples = 0, sampleFailures = 0, flushes = 0, flushFailures = 0, sweeps = 0, sweepFailures = 0;
  std::string sweptHour;
  std::optional<kj::ForkedPromise<void>> joined;
  std::optional<kj::ForkedPromise<std::string>> draining;

  void close();
  kj::Promise<std::string> finish();
  kj::Promise<void> samplesLoop();
  kj::Promise<void> writerLoop();
  kj::Promise<void> sample();
  kj::Promise<void> write(bool catchUp);
};

}  // namespace coworkerd::catalog
