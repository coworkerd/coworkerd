#pragma once

#include "config.h"
#include <algorithm>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>

namespace coworkerd {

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

// One service pressure decision. Allocator diagnostics do not gate admission.
class MemoryWatermark final {
public:
  // Called at main entry, before configuration, large allocations, or drainer forks.
  static void initializeDaemonThp();
  enum Level : uint64_t { NORMAL, NO_EXPANSION, NO_ORDINARY, NO_OBJECTS };
  struct Policy {
    uint64_t expansion, ordinary, objects;
    explicit Policy(uint64_t budget, MemoryPressureConfig config);
    Level classify(uint64_t current) const;
    // Move up immediately. Require two consecutive lower readings before resuming.
    Level update(uint64_t current);
    Level level = NORMAL, last = NORMAL;
  };
  // A missing PID reading can reuse this generation's RSS, but that old
  // reading cannot cover new allocations in the absence of a service sample.
  struct ProcessSample {
    uint64_t resident = 0;
    uint64_t observe(uint64_t rss, bool service, uint64_t committed, uint64_t previouslyCovered) {
      if (rss) resident = rss;
      return std::min(committed, rss || service ? resident : previouslyCovered);
    }
  };
  struct Source {
    std::string currentFile, fixture;
    // Empty selects the RSS fallback. A zero reading means no fresh sample.
    std::optional<uint64_t> read() const;
  };
  MemoryWatermark(uint64_t configuredBudget, MemoryPressureConfig config, std::string testSamplePath = {});
  ~MemoryWatermark();
  Source source() const;
  uint64_t limit() const;
  void observe(uint64_t bytes, uint64_t sampledAtNs);
  uint64_t stamp() const;
  uint64_t remaining() const;
  Level level() const;
  bool stale() const;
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
  static std::pair<uint64_t, std::string> nodeMemory(uint64_t configuredBudget, std::string* currentFile = nullptr);
private:
  class Impl;
  std::unique_ptr<Impl> impl;
};

}  // namespace coworkerd
