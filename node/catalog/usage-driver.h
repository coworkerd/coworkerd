#pragma once

#include "usage-sampler.h"

#include <kj/timer.h>

namespace coworkerd::catalog {

// Serial writes and retention under the NodeUsage fence. Sampling continues
// on CONTROL while a row or a sweep is waiting on storage. The owner holds
// membership and the writer through flushNow(), including on cancellation.
class UsageDriver {
public:
  template <typename Writer>
  UsageDriver(Writer& writer, UsageSettings settings, TenantUsage::Sources sources, kj::Timer& timer,
      std::function<uint64_t()> wallMs)
      : UsageDriver(writer.ledger(), [&writer](uint64_t now) { return writer.sweep(now); },
            settings, std::move(sources), timer, std::move(wallMs)) {}
  KJ_DISALLOW_COPY_AND_MOVE(UsageDriver);

  void request(const std::string& tenant) { if (!closing) sampler.request(tenant); }
  void egress(const std::string& tenant, uint64_t bytes) { if (!closing) sampler.egress(tenant, bytes); }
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
  UsageDriver(TenantAccounting&, Sweep, UsageSettings, TenantUsage::Sources, kj::Timer&,
      std::function<uint64_t()>);
  TenantAccounting& ledger;
  Sweep sweep;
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
  kj::Promise<void> write(bool final);
};

}  // namespace coworkerd::catalog
