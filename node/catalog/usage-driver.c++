#include "usage-driver.h"

#include "../memory-observation.h"

#include <kj/debug.h>

#include <algorithm>

namespace coworkerd::catalog {

UsageDriver::UsageDriver(const MembershipConfig& membership, UsageSettings settings,
    UsageSources sources, kj::Timer& timer, std::function<uint64_t()> wallMs)
    : UsageDriver(nullptr, {}, settings, std::move(sources), timer, std::move(wallMs)) {
  KJ_REQUIRE(membership.backend == "file", "store membership requires a usage writer");
}

UsageDriver::UsageDriver(TenantAccounting* ledger, Sweep sweep, UsageSettings settings,
    UsageSources sources, kj::Timer& timer, std::function<uint64_t()> wallMs)
    : ledger(ledger), sweep(std::move(sweep)), settings(settings), timer(timer), wallMs(std::move(wallMs)),
      sampler(ledger, std::move(sources), timer, [this] { return this->wallMs(); }) {
  KJ_REQUIRE(settings.sampleIntervalMs && settings.flushIntervalMs, "missing usage interval");
  auto signal = kj::newPromiseAndFulfiller<void>();
  wake = kj::mv(signal.fulfiller);
  closingSignal = signal.promise.fork();
}

void UsageDriver::close() {
  if (!std::exchange(closing, true)) wake->fulfill();
}

void UsageDriver::stop() {
  lost = true;
  close();
}

kj::Promise<void> UsageDriver::run() {
  KJ_REQUIRE(!started, "usage driver already started");
  started = true;
  if (!closing) {
    if (ledger) joined.emplace(kj::joinPromises(kj::arr(samplesLoop(), writerLoop())).fork());
    else joined.emplace(samplesLoop().fork());
    KJ_DEFER(close());
    co_await joined->addBranch();
  }
  // This task participates in the daemon's exclusiveJoin. Only the drain
  // controller may end that join after membership and listeners close.
  co_await kj::Promise<void>(kj::NEVER_DONE);
}

kj::Promise<void> UsageDriver::sample() {
  try {
    co_await sampler.sample();
    ++samples;
  } catch (const kj::Exception&) {
    // Still flush CPU already taken from the pool on a drainer error.
    ++sampleFailures;
  }
}

kj::Promise<void> UsageDriver::samplesLoop() {
  while (!closing) {
    co_await timer.afterDelay(settings.sampleIntervalMs * kj::MILLISECONDS).exclusiveJoin(closingSignal.addBranch());
    if (!closing) co_await sample();
  }
}

kj::Promise<void> UsageDriver::writerLoop() {
  bool first = true;
  while (!closing) {
    const bool resuming = recovering();
    if (resuming) {
      auto delay = kj::SECONDS;
      auto reason = kj::str("waiting for the first recovery attempt");
      // Keep one warning timer per intent, even while a store read is waiting.
      auto warning = timer.afterDelay(10 * kj::MINUTES).then([&] {
        if (!closing && recovering()) KJ_LOG(WARNING, "usage mutation still pending after ten minutes", reason);
      }).eagerlyEvaluate(nullptr);
      while (!closing && recovering()) {
        try {
          co_await recovery.settle().exclusiveJoin(closingSignal.addBranch());
        } catch (const kj::Exception& error) {
          ++flushFailures;
          reason = kj::str(error.getDescription());
        }
        if (closing || !recovering()) break;
        co_await timer.afterDelay(delay).exclusiveJoin(closingSignal.addBranch());
        delay = std::min(2 * delay, kj::MINUTES);
      }
      if (closing) break;
    } else if (!first) {
      co_await timer.afterDelay(settings.flushIntervalMs * kj::MILLISECONDS).exclusiveJoin(closingSignal.addBranch());
      if (closing) break;
    }
    const auto now = wallMs();
    auto hour = usageHour(now);
    if (hour > sweptHour) {
      try {
        co_await sweep(now);
        sweptHour = std::move(hour);
        ++sweeps;
      } catch (const kj::Exception&) {
        ++sweepFailures;
      }
    }
    if ((!first || resuming) && !closing && !recovering()) co_await write(resuming);
    first = false;
  }
}

kj::Promise<void> UsageDriver::write(bool catchUp) {
  // Only this loop consumes batches. Finish exactly one pass. At 1,001
  // tenant-hours the second batch follows immediately in the same pass.
  const auto openHour = catchUp ? std::string() : usageHour(wallMs());
  auto remaining = ledger->dueCount(openHour);
  bool failed = false;
  while (remaining && !lost) {
    auto ids = ledger->flushBatch(std::min<size_t>(remaining, 1000), openHour);
    KJ_REQUIRE(!ids.empty(), "usage pass lost pending rows");
    remaining -= ids.size();
    for (const auto& id: ids) {
      if (lost || recovering()) co_return;
      try {
        bool ok = co_await ledger->flush(id);
        // An uncertain replacement has frozen bytes. Its confirmation can
        // leave newer charges queued for the next revision of this row.
        if (ok && catchUp && !lost && ledger->isDirty(id)) ok = co_await ledger->flush(id);
        if (!ok) failed = true;
      } catch (const kj::Exception&) {
        failed = true;
      }
    }
  }
  if (failed) ++flushFailures;
  else if (!lost) ++flushes;
}

kj::Promise<std::string> UsageDriver::flushNow() {
  // Cancelling a waiter must not abandon a write or take a second final
  // sample when the drain controller resumes.
  if (!draining) {
    close();
    draining.emplace(finish().fork());
  }
  return draining->addBranch();
}

kj::Promise<std::string> UsageDriver::finish() {
  if (joined) co_await joined->addBranch();
  const auto before = sampleFailures;
  if (!lost) co_await sample();
  if (!lost && ledger && !recovering()) co_await write(true);
  co_return "{\"backend\":\"" + backend() + "\",\"stopped\":" + (lost ? "true" : "false") +
      ",\"sampled\":" + (!lost && before == sampleFailures ? "true" : "false") +
      ",\"unwrittenRows\":" + std::to_string(dirtyCount()) +
      ",\"flushFailures\":" + std::to_string(flushFailures) + "}";
}

std::string UsageDriver::json() const {
  const auto retention = ledger ? ledger->retentionHours() : settings.retentionHours;
  return "{\"backend\":\"" + backend() + "\",\"retentionHours\":" + std::to_string(retention) +
      ",\"sampleIntervalMs\":" + std::to_string(settings.sampleIntervalMs) +
      ",\"flushIntervalMs\":" + std::to_string(settings.flushIntervalMs) +
      ",\"samples\":" + std::to_string(samples) + ",\"sampleFailures\":" + std::to_string(sampleFailures) +
      ",\"flushes\":" + std::to_string(flushes) + ",\"flushFailures\":" + std::to_string(flushFailures) +
      ",\"prunes\":" + std::to_string(sweeps) + ",\"pruneFailures\":" + std::to_string(sweepFailures) +
      ",\"unwrittenRows\":" + std::to_string(dirtyCount()) + ",\"stopped\":" + (lost ? "true" : "false") +
      (ledger && ledger->revisionExhausted() ? ",\"lastCounterError\":\"usage row revision exhausted\"" : "") +
      ",\"hours\":" + sampler.hoursJson() + "}";
}

std::string UsageDriver::memoryJson() const {
  MemoryContainers out;
  out.count("dirtyRows", dirtyCount());
  out.count("lastKept", sampler.logs.size());
  out.count("hours", sampler.hours.size());
  uint64_t rows = 0;
  for (auto& [hour, tenants]: sampler.hours) rows += tenants.size();
  out.count("tenants", rows);
  return out.json();
}

}  // namespace coworkerd::catalog
