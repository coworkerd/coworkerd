#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>

namespace coworkerd {

// The daemon keeps one fifth. Generations of a slot share its remaining allowance.
constexpr uint64_t executionSlotMemory(uint64_t nodeBytes, uint64_t slots) {
  return slots == 0 ? 0 : (nodeBytes - nodeBytes / 5) / slots;
}

// Mirrors the native ordinary and quarantine RSS guard.
uint64_t ordinaryProcessRssAdmissionLine(uint64_t processBudget);
inline constexpr uint64_t ORDINARY_STARTUP_MINIMUM = 72ull << 20;

// A missing sample cannot establish spare capacity for an overlap. Subtract
// only after checking the old RSS to keep the comparison overflow-safe.
inline bool ordinaryGenerationsFit(uint64_t budget, uint64_t oldRss, uint64_t nextRss) {
  const auto line = ordinaryProcessRssAdmissionLine(budget);
  return oldRss && nextRss && oldRss <= line && nextRss <= line - oldRss;
}

class ProcessRssWarning {
public:
  void memoryRefused() { refused = true; }
  void admitted() { *this = {}; }
  // One warning per continuous episode. A sample of zero is unavailable.
  std::optional<double> observe(double now, uint64_t rss, uint64_t limit, bool requiresRefusal);

private:
  std::optional<double> aboveSince;
  double previousSample = 0;
  bool refused = false, reported = false;
};

// Samples the daemon against its own budget; each runtime process owns its admission guard.
class MemoryWatermark final {
public:
  // Called at main entry, before configuration, large allocations, or drainer forks.
  static void initializeDaemonThp();
  MemoryWatermark(uint64_t configuredBudget, std::string testSamplePath = {});
  ~MemoryWatermark();
  const char* ordinaryDaemonRefusal();
  const char* webSocketDaemonRefusal();
  static const char* ordinaryDaemonRefusal(uint64_t liveBytes, uint64_t budgetBytes, bool alreadyRefusing = false);
  static const char* webSocketDaemonRefusal(uint64_t liveBytes, uint64_t budgetBytes, bool alreadyRefusing = false);
  std::string json() const;
  struct DaemonAllocatorSample {
    uint64_t arena = 0, inUse = 0, free = 0, mapped = 0, top = 0;
  };
  DaemonAllocatorSample daemonAllocatorSample() const;
  // This process's smaps/task_info and cached allocator snapshot; unavailable measurements are null.
  // pid: Current daemon namespace PID; startTicks distinguishes PID reuse on Linux.
  // startTicks: Linux /proc/self/stat field 22; null on native macOS.
  // rssBytes: Current resident pages, read afresh from smaps_rollup or task_info.
  // pssBytes: Current proportional resident bytes from Linux smaps_rollup; otherwise null.
  // anonBytes: Current Linux Anonymous bytes; otherwise null.
  // anonHugeBytes: Current Linux smaps_rollup AnonHugePages in bytes; null when unavailable.
  // swapBytes: Current Linux Swap bytes; otherwise null.
  // malloc.arena: Current glibc non-mmap heap space; allocator metrics are null elsewhere.
  // malloc.uordblks: Current arena in-use bytes, separate from mmap allocations.
  // malloc.fordblks: Current arena free bytes; release depends on allocator geometry and trim.
  // malloc.hblkhd: Current live mmap allocation bytes; freed large allocations can return directly.
  // malloc.keepcost: Current releasable top chunk, not all free pages.
  // malloc.trims: Explicit idle and RSS pressure trims since boot.
  // malloc.policy.thpDisabled: Startup PR_SET_THP_DISABLE succeeded/failed; null on non-Linux.
  // malloc.policy.configured: Whether all three startup mallopt settings succeeded.
  // malloc.policy.trimThresholdBytes: Startup-fixed 128 KiB trim threshold.
  // malloc.policy.mmapThresholdBytes: Startup-fixed 128 KiB mmap threshold (disables dynamic growth).
  // malloc.policy.topPadBytes: Startup-fixed zero extra brk padding.
  // malloc.policy.idleTrimAfterMs: Fixed 60000 ms of no own or peer append before an idle trim.
  static std::string daemonJson(const std::string& containers, DaemonAllocatorSample allocated);
  // Own or peer Durable Object append activity, for the daemon's idle allocator trim.
  static void noteDaemonAppend();
  static uint64_t residentBytes(int pid);
  // The memory this node may use, and where that came from: its cgroup's memory.max (a container's limit), else the
  // configured budget, else the machine's physical memory.
  static std::pair<uint64_t, std::string> nodeMemory(uint64_t configuredBudget);
private:
  class Impl;
  std::unique_ptr<Impl> impl;
};

}  // namespace coworkerd
