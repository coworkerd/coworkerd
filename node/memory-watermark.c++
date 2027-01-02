#include "memory-watermark.h"
#include <kj/debug.h>
#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cmath>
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
uint64_t monotonicNs() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
      std::chrono::steady_clock::now().time_since_epoch()).count();
}
uint64_t threshold(uint64_t budget, double percent) {
  return uint64_t(std::ceil(static_cast<long double>(budget) * percent / 100));
}
bool readNumber(const std::string& path, uint64_t& value) {
  std::ifstream input(path);
  return bool(input >> value);
}
// Bound the clean disk cache by both the file type and the file reclaim
// lists. The former includes shared memory, the latter omit locked pages.
// Leave pending writes charged until they can be reclaimed without I/O.
uint64_t cgroupUsage(const std::filesystem::path& currentFile, uint64_t current) {
  std::ifstream stats(currentFile.parent_path() / "memory.stat");
  std::optional<uint64_t> file, shmem, active, inactive, dirty, writeback, anon;
  uint64_t kernel = 0;  // Older kernels do not expose the aggregate.
  std::string line;
  while (std::getline(stats, line)) {
    const auto space = line.find(' ');
    if (space == std::string::npos) continue;
    const auto key = std::string_view(line).substr(0, space);
    uint64_t bytes;
    const auto end = line.data() + line.size();
    auto parsed = std::from_chars(line.data() + space + 1, end, bytes);
    if (parsed.ec != std::errc{} || parsed.ptr != end) continue;
    if (key == "file") file = bytes;
    else if (key == "shmem") shmem = bytes;
    else if (key == "active_file") active = bytes;
    else if (key == "inactive_file") inactive = bytes;
    else if (key == "file_dirty") dirty = bytes;
    else if (key == "file_writeback") writeback = bytes;
    else if (key == "anon") anon = bytes;
    else if (key == "kernel") kernel = bytes;
  }
  if (!stats.eof() || !file || !shmem || !active || !inactive || !dirty || !writeback || !anon) return 0;

  // The two files are not an atomic snapshot. A newer cache measurement
  // must never discount anonymous, shared or kernel memory from the total.
  auto available = current;
  for (auto used: {*anon, *shmem, kernel}) available -= std::min(available, used);
  const auto disk = *file - std::min(*file, *shmem);
  const auto listed = *active + std::min(UINT64_MAX - *active, *inactive);
  auto clean = std::min({disk, listed, available});
  clean -= std::min(clean, *dirty);
  clean -= std::min(clean, *writeback);
  return current - clean;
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
// The usage and maximum must refer to the same visible cgroup. An
// ancestor can impose a tighter ceiling than this service's own group.
std::pair<uint64_t, std::string> cgroupLimit() {
  std::pair<uint64_t, std::string> best;
  for (auto dir = std::filesystem::path(cgroupDirectory()).lexically_normal();
       dir.string().starts_with("/sys/fs/cgroup"); dir = dir.parent_path()) {
    uint64_t limit;
    if (readNumber(dir / "memory.max", limit) && limit && (!best.first || limit < best.first))
      best = {limit, (dir / "memory.current").string()};
  }
  return best;
}
#endif
}

class MemoryWatermark::Impl {
public:
  uint64_t budget = 0;
  std::string source;
  Policy policy;
  Source measurement;
  std::atomic<uint64_t> published{0}, serviceBytes{0};
  struct DaemonReading {
    uint64_t rss = 0, live = 0;
    DaemonAllocatorSample allocator;
  };
  mutable std::mutex daemonMutex;
  DaemonReading daemonReading;
  std::thread daemonSampler;
  std::mutex daemonSamplerMutex;
  std::condition_variable daemonSamplerWake;
  bool stopping = false;
  Impl(uint64_t configuredBudget, MemoryPressureConfig config, std::string testSamplePath)
      : policy(0, config) {
    auto node = MemoryWatermark::nodeMemory(configuredBudget, &measurement.currentFile);
    budget = node.first;
    source = std::move(node.second);
    policy = Policy(budget, config);
    KJ_REQUIRE(policy.expansion && policy.expansion < policy.ordinary && policy.ordinary < policy.objects &&
        policy.objects < budget, "memoryPressure thresholds must be distinct within the node budget");
    measurement.fixture = std::move(testSamplePath);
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
  void sampleDaemon() {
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
    std::lock_guard lock(daemonMutex);
    daemonReading = reading;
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
        sampleDaemon();
#ifdef __GLIBC__
        const auto now = nowMs();
        const bool underPressure = (published.load() & 3) != NORMAL;
        if (!underPressure) pressureBackoff = DAEMON_PRESSURE_TRIM_MS;
        const bool idle = now - daemonLastAppendMs.load(std::memory_order_relaxed) >= DAEMON_IDLE_TRIM_MS &&
            now - lastTrim >= DAEMON_IDLE_TRIM_MS;
        if (idle || (underPressure && now - lastTrim >= pressureBackoff)) {
          lastTrim = now;
          pressureBackoff = malloc_trim(0) != 0
              ? DAEMON_PRESSURE_TRIM_MS : std::min(2 * pressureBackoff, DAEMON_MAX_PRESSURE_TRIM_MS);
          daemonTrims.fetch_add(1, std::memory_order_relaxed);
        }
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

MemoryWatermark::Policy::Policy(uint64_t budget, MemoryPressureConfig config)
    : expansion(threshold(budget, config.stopExpansionPercent)),
      ordinary(threshold(budget, config.stopOrdinaryPercent)),
      objects(threshold(budget, config.stopObjectsPercent)) {}
MemoryWatermark::Level MemoryWatermark::Policy::classify(uint64_t bytes) const {
  if (bytes >= objects) return NO_OBJECTS;
  if (bytes >= ordinary) return NO_ORDINARY;
  if (bytes >= expansion) return NO_EXPANSION;
  return NORMAL;
}
MemoryWatermark::Level MemoryWatermark::Policy::update(uint64_t bytes) {
  auto next = classify(bytes);
  level = std::max(next, std::min(level, last));
  last = next;
  return level;
}
std::optional<uint64_t> MemoryWatermark::Source::read() const {
  uint64_t value;
  if (!fixture.empty() && readNumber(fixture, value)) return value;
  if (currentFile.empty()) return std::nullopt;
  return readNumber(currentFile, value) ? cgroupUsage(currentFile, value) : 0;
}
MemoryWatermark::Source MemoryWatermark::source() const { return impl->measurement; }
uint64_t MemoryWatermark::limit() const { return impl->budget; }
void MemoryWatermark::observe(uint64_t bytes, uint64_t sampledAtNs) {
  if (!bytes) return;
  impl->serviceBytes.store(bytes);
  impl->published.store((sampledAtNs & ~uint64_t(3)) | impl->policy.update(bytes));
}
uint64_t MemoryWatermark::stamp() const { return impl->published.load(); }
uint64_t MemoryWatermark::remaining() const { return limit() - std::min(limit(), impl->serviceBytes.load()); }
bool MemoryWatermark::stale() const {
  auto at = stamp() & ~uint64_t(3);
  return !at || monotonicNs() - at > DAEMON_SAMPLE_MAX_AGE_MS * 1000000ull;
}
MemoryWatermark::Level MemoryWatermark::level() const {
  const auto current = Level(stamp() & 3);
  return stale() ? std::max(current, NO_ORDINARY) : current;
}
MemoryWatermark::MemoryWatermark(uint64_t budget, MemoryPressureConfig config, std::string testSamplePath)
    : impl(std::make_unique<Impl>(budget, config, std::move(testSamplePath))) {
  const auto now = monotonicNs();
  observe(impl->measurement.read().value_or(impl->daemonReading.rss), now);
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
std::string MemoryWatermark::json() const {
  const auto& s = *impl;
  const auto daemon = s.currentDaemonReading();
  const auto at = stamp() & ~uint64_t(3);
  const auto reason = stale() ? "\"node memory sample unavailable\"" :
      level() >= NO_ORDINARY ? "\"node memory\"" : "null";
  std::ostringstream out;
  out << "{\"daemonRssBytes\":" << daemon.rss << ",\"daemonLiveBytes\":" << daemon.live
    << ",\"serviceBytes\":" << s.serviceBytes.load()
    << ",\"usageSource\":\"" << (s.measurement.currentFile.empty() ? "process RSS" : "memory.current minus clean file cache") << "\""
    << ",\"pressureLevel\":" << level() << ",\"stopExpansionBytes\":" << s.policy.expansion
    << ",\"stopOrdinaryBytes\":" << s.policy.ordinary << ",\"stopObjectsBytes\":" << s.policy.objects
    << ",\"daemonOrdinaryRefusal\":" << reason << ",\"daemonWebSocketRefusal\":" << reason
    << ",\"sampleIntervalMs\":" << DAEMON_SAMPLE_INTERVAL_MS
    << ",\"sampleMaxAgeMs\":" << DAEMON_SAMPLE_MAX_AGE_MS
    << ",\"sampleAgeMs\":" << (at ? std::to_string((monotonicNs() - at) / 1000000) : "null")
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
std::pair<uint64_t, std::string> MemoryWatermark::nodeMemory(uint64_t configuredBudget, std::string* currentFile) {
  if (currentFile) currentFile->clear();
  uint64_t bytes = 0;
#ifdef __linux__
  // memory.max reads "max" without a limit, which is not a number.
  if (auto limit = cgroupLimit(); limit.first) {
    if (currentFile) *currentFile = std::move(limit.second);
    return {limit.first, "memory.max"};
  }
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
