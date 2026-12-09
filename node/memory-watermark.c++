#include "memory-watermark.h"
#include <kj/debug.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <sstream>
#include <thread>
#include <fcntl.h>
#include <unistd.h>
#include <optional>
#include <cerrno>
#ifdef __linux__
#include <sys/prctl.h>
#endif
#ifdef __GLIBC__
#include <malloc.h>
#endif
#ifdef __APPLE__
#include <libproc.h>
#include <mach/mach.h>
#endif

namespace coworkerd {
namespace {
double nowMs() {
  return std::chrono::duration<double, std::milli>(
      std::chrono::steady_clock::now().time_since_epoch()).count();
}
#ifdef __GLIBC__
constexpr int DAEMON_TRIM_BYTES = 128 * 1024;
constexpr double DAEMON_IDLE_TRIM_MS = 60000;
constexpr double DAEMON_PRESSURE_TRIM_MS = 1000;
constexpr double DAEMON_MAX_PRESSURE_TRIM_MS = 60000;
std::atomic<uint64_t> daemonTrims{0};  // Explicit malloc_trim calls since this daemon started; no history retained.
std::atomic<double> daemonLastAppendMs{nowMs()};
bool daemonAllocatorConfigured = false;
#endif
std::optional<int> daemonThpDisableResult;  // Startup prctl return value; unavailable on non-Linux.
#ifdef __linux__
int daemonThpDisableErrno = 0;
#endif
constexpr int DAEMON_SAMPLE_INTERVAL_MS = 500;
constexpr int DAEMON_SAMPLE_MAX_AGE_MS = 3 * DAEMON_SAMPLE_INTERVAL_MS;
constexpr uint64_t DAEMON_RESUME_MARGIN_CAP = 256ull << 20;
struct DaemonAdmissionLine {
  uint64_t divisor, cap;
  uint64_t headroom(uint64_t budget) const { return std::min(budget / divisor, cap); }
  uint64_t claim(uint64_t budget) const { return budget - headroom(budget); }
  uint64_t resume(uint64_t budget) const {
    return claim(budget) - std::min(budget / 20, DAEMON_RESUME_MARGIN_CAP);
  }
};
constexpr DaemonAdmissionLine ORDINARY_LINE{10, 512ull << 20};
constexpr DaemonAdmissionLine WEBSOCKET_LINE{5, 1024ull << 20};
constexpr auto SAMPLE_UNAVAILABLE = "node memory sample unavailable";
const char* daemonRefusal(uint64_t liveBytes, uint64_t budgetBytes, bool alreadyRefusing, DaemonAdmissionLine rule) {
  if (liveBytes == 0 || budgetBytes == 0) return SAMPLE_UNAVAILABLE;
  const auto line = alreadyRefusing ? rule.resume(budgetBytes) : rule.claim(budgetBytes);
  return liveBytes > line ? "node memory" : nullptr;
}
bool readNumber(const std::string& path, uint64_t& value) {
  std::ifstream input(path);
  return bool(input >> value);
}
#ifdef __linux__
// This process's unified cgroup directory. Docker's private cgroup namespace exposes the container cgroup at the mount
// root; with a host namespace, our own cgroup is found relative to that mount.
std::string cgroupDirectory() {
  std::string cgroup = "/sys/fs/cgroup";
  std::ifstream membership("/proc/self/cgroup");
  std::string line;
  while (std::getline(membership, line)) if (line.starts_with("0::") && line.substr(3) != "/") {
    auto candidate = cgroup + line.substr(3);
    if (std::filesystem::exists(candidate + "/memory.current")) cgroup = candidate;
  }
  return cgroup;
}
#endif
}

class MemoryWatermark::Impl {
public:
  uint64_t budget = 0;
  std::string source;
  uint64_t daemonBudget = 0;
  struct DaemonReading {
    uint64_t rss = 0, live = 0;
    double sampledAt = 0;
    const char* ordinaryRefusal = nullptr;
    const char* webSocketRefusal = nullptr;
    DaemonAllocatorSample allocator;

    std::optional<double> ageMs() const {
      if (sampledAt == 0) return std::nullopt;
      return nowMs() - sampledAt;
    }
    bool stale() const {
      const auto age = ageMs();
      return !age || *age > DAEMON_SAMPLE_MAX_AGE_MS;
    }
  };
  mutable std::mutex daemonMutex;
  DaemonReading daemonReading;
  std::thread daemonSampler;
  std::mutex daemonSamplerMutex;
  std::condition_variable daemonSamplerWake;
  bool stopping = false;
  const std::string testSamplePath;
  Impl(uint64_t configuredBudget, std::string testSamplePath)
      : testSamplePath(std::move(testSamplePath)) {
    auto node = MemoryWatermark::nodeMemory(configuredBudget);
    budget = node.first;
    source = std::move(node.second);
    daemonBudget = budget / 5;
    sampleDaemon();
  }
  ~Impl() {
    {
      std::lock_guard lock(daemonSamplerMutex);
      stopping = true;
    }
    daemonSamplerWake.notify_one();
    if (daemonSampler.joinable()) daemonSampler.join();
  }
  DaemonReading sampleDaemon() {
    DaemonReading reading;
    reading.rss = MemoryWatermark::residentBytes(getpid());
#ifdef __GLIBC__
    const auto allocated = mallinfo2();
    reading.allocator = {allocated.arena, allocated.uordblks, allocated.fordblks,
        allocated.hblkhd, allocated.keepcost};
    reading.live = reading.allocator.inUse + reading.allocator.mapped;
#else
    reading.live = reading.rss;
#endif
    if (!testSamplePath.empty()) {
      uint64_t injected;
      if (readNumber(testSamplePath, injected)) reading.live = injected;
    }
    std::lock_guard lock(daemonMutex);
    if (reading.live == 0) return daemonReading;
    reading.sampledAt = nowMs();
    reading.ordinaryRefusal = MemoryWatermark::ordinaryDaemonRefusal(
        reading.live, daemonBudget, daemonReading.ordinaryRefusal != nullptr);
    reading.webSocketRefusal = MemoryWatermark::webSocketDaemonRefusal(
        reading.live, daemonBudget, daemonReading.webSocketRefusal != nullptr);
    daemonReading = reading;
    return reading;
  }
  DaemonReading currentDaemonReading() const {
    std::lock_guard lock(daemonMutex);
    return daemonReading;
  }
  void startDaemonSampler() {
    daemonSampler = std::thread([this] {
      std::unique_lock lock(daemonSamplerMutex);
#ifdef __GLIBC__
      double lastTrim = nowMs(), pressureBackoff = DAEMON_PRESSURE_TRIM_MS;
#endif
      while (!daemonSamplerWake.wait_for(lock, std::chrono::milliseconds(DAEMON_SAMPLE_INTERVAL_MS),
          [this] { return stopping; })) {
        lock.unlock();
        const auto reading = sampleDaemon();
#ifdef __GLIBC__
        const auto now = nowMs();
        const bool underPressure = daemonBudget > 0 &&
            reading.rss > WEBSOCKET_LINE.claim(daemonBudget);
        if (!underPressure) pressureBackoff = DAEMON_PRESSURE_TRIM_MS;
        const bool idle = now - daemonLastAppendMs.load(std::memory_order_relaxed) >= DAEMON_IDLE_TRIM_MS &&
            now - lastTrim >= DAEMON_IDLE_TRIM_MS;
        if (idle || (underPressure && now - lastTrim >= pressureBackoff)) {
          lastTrim = now;
          pressureBackoff = malloc_trim(0) != 0
              ? DAEMON_PRESSURE_TRIM_MS : std::min(2 * pressureBackoff, DAEMON_MAX_PRESSURE_TRIM_MS);
          daemonTrims.fetch_add(1, std::memory_order_relaxed);
        }
#else
        (void)reading;
#endif
        lock.lock();
      }
    });
  }

};

void MemoryWatermark::initializeDaemonThp() {
#ifdef __linux__
  // Disable THP before daemon allocations and forks; workerd's launcher restores the host default.
  daemonThpDisableResult = prctl(PR_SET_THP_DISABLE, 1, 0, 0, 0);
  daemonThpDisableErrno = *daemonThpDisableResult == 0 ? 0 : errno;
#endif
}

MemoryWatermark::MemoryWatermark(uint64_t budget, std::string testSamplePath)
    : impl(std::make_unique<Impl>(budget, std::move(testSamplePath))) {
#ifdef __linux__
  if (daemonThpDisableResult) {
    std::cout << "[memory-policy] {\"thpDisableResult\":" << *daemonThpDisableResult
        << ",\"errno\":" << daemonThpDisableErrno << "}" << std::endl;
  }
#endif
#ifdef __GLIBC__
  // Prevent large temporary segment/state buffers from raising glibc's adaptive mmap/trim thresholds indefinitely.
  // This configures only this node; exec'ed workerd processes initialize their own allocator.
  const bool trim = mallopt(M_TRIM_THRESHOLD, DAEMON_TRIM_BYTES) != 0;
  const bool pad = mallopt(M_TOP_PAD, 0) != 0;
  const bool mmap = mallopt(M_MMAP_THRESHOLD, DAEMON_TRIM_BYTES) != 0;
  daemonAllocatorConfigured = trim && pad && mmap;
  daemonLastAppendMs.store(nowMs(), std::memory_order_relaxed);
#endif
  impl->startDaemonSampler();
}
MemoryWatermark::~MemoryWatermark() = default;
void MemoryWatermark::noteDaemonAppend() {
#ifdef __GLIBC__
  daemonLastAppendMs.store(nowMs(), std::memory_order_relaxed);
#endif
}
const char* MemoryWatermark::ordinaryDaemonRefusal() {
  const auto reading = impl->currentDaemonReading();
  return reading.stale() ? SAMPLE_UNAVAILABLE : reading.ordinaryRefusal;
}
const char* MemoryWatermark::webSocketDaemonRefusal() {
  const auto reading = impl->currentDaemonReading();
  return reading.stale() ? SAMPLE_UNAVAILABLE : reading.webSocketRefusal;
}
const char* MemoryWatermark::ordinaryDaemonRefusal(uint64_t liveBytes, uint64_t budgetBytes, bool alreadyRefusing) {
  return daemonRefusal(liveBytes, budgetBytes, alreadyRefusing, ORDINARY_LINE);
}
const char* MemoryWatermark::webSocketDaemonRefusal(uint64_t liveBytes, uint64_t budgetBytes, bool alreadyRefusing) {
  return daemonRefusal(liveBytes, budgetBytes, alreadyRefusing, WEBSOCKET_LINE);
}
std::string MemoryWatermark::json() const {
  const auto& s = *impl;
  const auto daemon = s.currentDaemonReading();
  const auto daemonAge = daemon.ageMs();
  const bool stale = !daemonAge || *daemonAge > DAEMON_SAMPLE_MAX_AGE_MS;
  auto refusalJson = [stale](const char* reason) {
    if (stale) reason = SAMPLE_UNAVAILABLE;
    return reason == nullptr ? std::string("null") : "\"" + std::string(reason) + "\"";
  };
  std::ostringstream out;
  out << "{\"daemonRssBytes\":" << daemon.rss << ",\"daemonAdmissionBytes\":" << daemon.live
    << ",\"daemonBudgetBytes\":" << s.daemonBudget
    << ",\"daemonClaimHeadroomBytes\":" << ORDINARY_LINE.headroom(s.daemonBudget)
    << ",\"daemonResumeBytes\":" << ORDINARY_LINE.resume(s.daemonBudget)
    << ",\"daemonOrdinaryRefusal\":" << refusalJson(daemon.ordinaryRefusal)
    << ",\"daemonWebSocketClaimHeadroomBytes\":" << WEBSOCKET_LINE.headroom(s.daemonBudget)
    << ",\"daemonWebSocketResumeBytes\":" << WEBSOCKET_LINE.resume(s.daemonBudget)
    << ",\"daemonWebSocketRefusal\":" << refusalJson(daemon.webSocketRefusal)
    << ",\"daemonSampleIntervalMs\":" << DAEMON_SAMPLE_INTERVAL_MS
    << ",\"daemonSampleMaxAgeMs\":" << DAEMON_SAMPLE_MAX_AGE_MS
    << ",\"daemonSampleAgeMs\":" << (daemonAge ? std::to_string(*daemonAge) : "null")
    << ",\"budgetBytes\":" << s.budget << ",\"budgetSource\":\"" << s.source << "\"}";
  return out.str();
}
uint64_t MemoryWatermark::residentBytes(int pid) {
#ifdef __linux__
  if (pid <= 0) return 0;
  uint64_t pages, resident;
  std::ifstream input("/proc/" + std::to_string(pid) + "/statm");
  if (input >> pages >> resident) return resident * uint64_t(sysconf(_SC_PAGESIZE));
#elif defined(__APPLE__)
  if (pid <= 0) return 0;
  proc_taskinfo info{};
  if (proc_pidinfo(pid, PROC_PIDTASKINFO, 0, &info, sizeof(info)) == sizeof(info))
    return info.pti_resident_size;
#endif
  return 0;
}
uint64_t ordinaryProcessRssAdmissionLine(uint64_t processBudget) {
  return processBudget - std::min<uint64_t>(processBudget / 10, 512ull << 20);
}

std::optional<double> ProcessRssWarning::observe(double now, uint64_t rss, uint64_t limit, bool requiresRefusal) {
  if (rss <= limit) {
    *this = {};
    return std::nullopt;
  }
  if (requiresRefusal && !refused) return std::nullopt;
  if (!aboveSince || now - previousSample > 2000) {
    aboveSince = now;
    reported = false;
  }
  previousSample = now;
  const auto elapsed = now - *aboveSince;
  if (elapsed < 5000 || reported) return std::nullopt;
  reported = true;
  return elapsed;
}
std::pair<uint64_t, std::string> MemoryWatermark::nodeMemory(uint64_t configuredBudget) {
  uint64_t bytes = 0;
#ifdef __linux__
  // memory.max reads "max" without a limit, which is not a number.
  if (readNumber(cgroupDirectory() + "/memory.max", bytes) && bytes > 0) return {bytes, "memory.max"};
#endif
  if (configuredBudget) return {configuredBudget, "memoryBudgetBytes"};
  const auto pages = sysconf(_SC_PHYS_PAGES), page = sysconf(_SC_PAGESIZE);
  bytes = pages > 0 && page > 0 ? uint64_t(pages) * uint64_t(page) : 0;
  return {bytes, "physical memory"};
}

MemoryWatermark::DaemonAllocatorSample MemoryWatermark::daemonAllocatorSample() const {
  return impl->currentDaemonReading().allocator;
}

std::string MemoryWatermark::daemonJson(const std::string& containers, DaemonAllocatorSample allocated) {
  std::optional<uint64_t> rss, pss, anon, anonHuge, swap, startTicks;
#ifdef __linux__
  // Kernel-resident/private accounting, read afresh; no history retained. A failed/missing reading stays null.
  std::ifstream smaps("/proc/self/smaps_rollup");
  std::string line;
  while (std::getline(smaps, line)) {
    std::istringstream in(line);
    std::string key, unit; uint64_t kib;
    if (!(in >> key >> kib >> unit) || unit != "kB") continue;
    if (key == "Rss:") rss = kib * 1024;
    else if (key == "Pss:") pss = kib * 1024;
    else if (key == "Anonymous:") anon = kib * 1024;
    else if (key == "AnonHugePages:") anonHuge = kib * 1024;  // Kernel huge-page bytes, sampled afresh.
    else if (key == "Swap:") swap = kib * 1024;
  }
  std::ifstream stat("/proc/self/stat");
  if (std::getline(stat, line)) {
    // comm can contain spaces and ')'; field 22 follows the final ')'.
    const auto end = line.rfind(')');
    if (end != std::string::npos) {
      std::istringstream fields(line.substr(end + 1)); std::string field;
      for (unsigned number = 3; number <= 22 && fields >> field; ++number)
        if (number == 22) startTicks = std::stoull(field);
    }
  }
#elif defined(__APPLE__)
  // task_info is this process's RSS; PSS/Anonymous/Swap and Linux start ticks have no equivalent here.
  mach_task_basic_info_data_t info{}; mach_msg_type_number_t count = MACH_TASK_BASIC_INFO_COUNT;
  if (task_info(mach_task_self(), MACH_TASK_BASIC_INFO, reinterpret_cast<task_info_t>(&info), &count) == KERN_SUCCESS)
    rss = info.resident_size;
#endif
  const auto value = [](const auto& n) { return n ? std::to_string(*n) : std::string("null"); };
  const char* thpDisabled = !daemonThpDisableResult ? "null" : *daemonThpDisableResult == 0 ? "true" : "false";
  std::ostringstream out;
  out << "{\"pid\":" << getpid() << ",\"startTicks\":" << value(startTicks)
      << ",\"rssBytes\":" << value(rss) << ",\"pssBytes\":" << value(pss)
      << ",\"anonBytes\":" << value(anon) << ",\"anonHugeBytes\":" << value(anonHuge) << ",\"swapBytes\":" << value(swap) << ",\"malloc\":";
#ifdef __GLIBC__
  out << "{\"arena\":" << allocated.arena << ",\"uordblks\":" << allocated.inUse
      << ",\"fordblks\":" << allocated.free << ",\"hblkhd\":" << allocated.mapped
      << ",\"keepcost\":" << allocated.top << ",\"trims\":" << daemonTrims.load(std::memory_order_relaxed)
      << ",\"policy\":{\"thpDisabled\":" << thpDisabled
      << ",\"configured\":" << (daemonAllocatorConfigured ? "true" : "false")
      << ",\"trimThresholdBytes\":" << DAEMON_TRIM_BYTES  // Startup-fixed trim threshold.
      << ",\"mmapThresholdBytes\":" << DAEMON_TRIM_BYTES  // Large temporary buffers are returned via munmap.
      << ",\"topPadBytes\":0,\"idleTrimAfterMs\":60000}}";  // No top padding; at most one idle trim per minute.
#else
  (void)allocated;
  out << "{\"arena\":null,\"uordblks\":null,\"fordblks\":null,\"hblkhd\":null,\"keepcost\":null,\"trims\":null,\"policy\":{\"thpDisabled\":"
      << thpDisabled << "}}";
#endif
  out << ",\"containers\":" << containers << '}';
  return out.str();
}

}  // namespace coworkerd
