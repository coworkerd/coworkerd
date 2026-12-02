#pragma once

#include <kj/async.h>
#include <kj/timer.h>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>

namespace coworkerd {

// The Server owns the signal. Children only load the published atomic word.
class MemoryWatermark final {
public:
  // Called at main entry, before configuration, large allocations, or drainer forks.
  static void initializeDaemonThp();
  MemoryWatermark(bool enabled, uint64_t configuredBudget, std::string testSamplePath = {});
  ~MemoryWatermark();
  kj::Promise<void> run(kj::Timer& timer);
  void setTestBand(const std::string& value);
  std::string effectiveBand() const;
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
  // The shared memory holding the published band (one 32-bit word), passed to each workerd at
  // startup and mapped read-only there; -1 while the watermark is off.
  int channelDescriptor() const;
  static uint64_t residentBytes(int pid);
  // The memory this node may use, and where that came from: its cgroup's memory.max (a container's limit), else the
  // configured budget, else the machine's physical memory. Rotation's default memory threshold is a share of it.
  static std::pair<uint64_t, std::string> nodeMemory(uint64_t configuredBudget);
  // Memory-triggered process rotation (rotation.residentBytes, 70% of the node's memory by default since 0.4.1): true when the process's resident
  // memory reached the threshold. 0 disables it.
  static bool rotationDue(int pid, uint64_t thresholdBytes);
private:
  class Impl;
  std::unique_ptr<Impl> impl;
};

}  // namespace coworkerd
