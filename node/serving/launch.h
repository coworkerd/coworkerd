#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.

#include "serving/shared-types.h"

#include "config.h"
#include "native-resource-plan.h"
#include "object-store.h"
#include "process-pool.h"
#include "memory-watermark.h"
#include "v8-sandbox.h"

#include <kj/async-io.h>
#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <system_error>
#include <tuple>
#include <unistd.h>
#include <utility>
#include <vector>
#ifdef __APPLE__
#include <sys/sysctl.h>
#endif

namespace {

// A Unix socket at `path`: ENOENT when there is none, ECONNREFUSED when nothing listens on it (a
// process that is gone left it behind), 0 when a listener accepts or queues the connection (EAGAIN or
// EINPROGRESS: its backlog is full or the connection is under way), any other errno when it cannot be told.
int probeUnixSocket(const std::string& path) {
  sockaddr_un address{};
  address.sun_family = AF_UNIX;
  if (path.size() >= sizeof(address.sun_path)) return ENAMETOOLONG;
  memcpy(address.sun_path, path.c_str(), path.size() + 1);
  const int fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
  if (fd < 0) return errno;
  fcntl(fd, F_SETFD, FD_CLOEXEC);
  fcntl(fd, F_SETFL, fcntl(fd, F_GETFL) | O_NONBLOCK);
  const int error = ::connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0 ? 0 : errno;
  ::close(fd);
  return error == EAGAIN || error == EWOULDBLOCK || error == EINPROGRESS ? 0 : error;
}

// The sockets a Server starting in `stack` removes as left behind (binding.sock, source.sock and the
// processes' <slot>-<generation>.sock in <stack>/run), and the first one a process still listens on, or
// that cannot be probed, with what connect() said. Then another Server runs in this stack.
std::optional<std::pair<std::string, int>> liveStackSocket(const fs::path& stack) {
  const auto runDirectory = stack / "run";
  std::vector<std::string> paths = {(runDirectory / "binding.sock").string(), (runDirectory / "source.sock").string(),
      (runDirectory / "egress.sock").string()};
  std::error_code unreadable;
  for (const auto& entry : fs::directory_iterator(runDirectory, unreadable)) {
    const auto name = entry.path().filename().string();
    if (name.ends_with(".sock") && (name.starts_with("p") || name.starts_with("q")) && name.find('-') != std::string::npos)
      paths.push_back(entry.path().string());
  }
  for (const auto& path : paths) {
    const int error = probeUnixSocket(path);
    if (error != ENOENT && error != ECONNREFUSED) return std::pair{path, error};
  }
  return std::nullopt;
}

// ---- How the Server starts ----
// `coworkerd --config FILE` reads everything from one file with defaults; the
// positional form (`<manifest> <coworkerd-threaded> <http> <binding-rpc> <source>
// [server-config]`) works as well. Both resolve to a Launch.
struct Launch {
  std::string form;              // "serve" or "positional"
  fs::path configFile;           // empty: the positional form without a configuration file
  fs::path stackDirectory, manifestPath;
  std::string listenAddress;
  std::string ignoredBindingAddress, ignoredSourceAddress;  // positional, unused
  bool experimentalNaiveLease = false;
  ServerConfig config;
};

constexpr const char* USAGE =
    "usage: coworkerd --config FILE\n"
    "       coworkerd check --config FILE  (the node's self-check: the configuration, the object store, the sandbox)\n"
    "       coworkerd check storage ENDPOINT BUCKET  (the object store's self-check)\n"
    "       coworkerd check host [MiB]  (fresh-memory first touches and virtio balloon features)\n"
    "       coworkerd --version\n"
    "       coworkerd <manifest> <coworkerd-threaded> <http-address> <binding-rpc-address> <source-address> [server-config]"
    "  (the regressions' form)\n";

Launch serveLaunch(const std::vector<std::string>& args, bool naive) {
  Launch launch;
  launch.form = "serve";
  launch.experimentalNaiveLease = naive;
  for (size_t i = 0; i < args.size(); ++i) {
    if (args[i] == "--config" && i + 1 < args.size()) launch.configFile = args[++i];
    else if (args[i].starts_with("--config=")) launch.configFile = args[i].substr(9);
    else KJ_FAIL_REQUIRE("unknown argument; usage: coworkerd --config FILE", args[i].c_str());
  }
  KJ_REQUIRE(!launch.configFile.empty(), "serve requires --config FILE");
  launch.configFile = fs::absolute(launch.configFile);
  auto& c = launch.config = ServerConfig::load(launch.configFile);
  coworkerd::checkNodeLeaseMargin(c.membership);
  KJ_REQUIRE(c.serverIdGiven, "the configuration needs a nodeId");
  launch.stackDirectory = fs::absolute(c.stackDirectory.empty() ? "/var/lib/coworkerd" : c.stackDirectory).lexically_normal();
  launch.manifestPath = launch.stackDirectory / "workers" / "manifest.json";
  launch.listenAddress = c.listenAddress.empty() ? "0.0.0.0:8930" : c.listenAddress;
  if (c.peerListenAddress.empty()) c.peerListenAddress = "0.0.0.0:8934";
  KJ_REQUIRE(c.desiredState.backend == "objectStore" && !c.desiredState.objectStore.endpoint.empty(),
      "serve reads the desired state from the object store: set storage.endpoint (the storage block)");
  KJ_REQUIRE(c.membership.backend == "objectStore",
      "serve keeps the members, the suspects and the usage on the object store: membership.backend objectStore (the default "
      "with the storage block)");
  if (c.membership.advertisedAddress.empty()) {
    // What the other Servers dial: this host's name and the peer listener's port.
    char name[256] = {};
    KJ_REQUIRE(gethostname(name, sizeof(name) - 1) == 0 && name[0], "cannot read the host name; set advertisedAddress");
    c.membership.advertisedAddress = std::string(name) + c.peerListenAddress.substr(c.peerListenAddress.rfind(':'));
  }
  if (c.cacheFollowsStack || (c.desiredState.cache.directory.empty() && !c.desiredState.objectStore.endpoint.empty()))
    c.desiredState.cache.directory = launch.stackDirectory / "cache";
  return launch;
}

Launch positionalLaunch(const std::vector<std::string>& args, bool naive) {
  KJ_REQUIRE(args.size() == 5 || args.size() == 6, USAGE);
  Launch launch;
  launch.form = "positional";
  launch.experimentalNaiveLease = naive;
  launch.manifestPath = args[0];
  launch.listenAddress = args[2];
  launch.ignoredBindingAddress = args[3];
  launch.ignoredSourceAddress = args[4];
  if (args.size() == 6) launch.configFile = args[5];
  launch.config = ServerConfig::load(launch.configFile);
  if (launch.config.processPool.threadedExecutable.empty()) {
    launch.config.processPool.threadedExecutable = args[1];
  }
  coworkerd::checkNodeLeaseMargin(launch.config.membership);
  KJ_REQUIRE(!launch.config.servePathsGiven(),
      "stackDirectory and listenAddress are for `serve`; the positional form takes them as arguments");
  // <stack>/workers/manifest.json -> <stack>.
  launch.stackDirectory = fs::absolute(launch.manifestPath).parent_path().parent_path();
  if (launch.config.cacheFollowsStack) launch.config.desiredState.cache.directory = launch.stackDirectory / "cache";
  return launch;
}

fs::path makeDurableTestStack(const fs::path& fixtureStack) {
#ifdef __linux__
  std::error_code error;
  const auto state = fs::symlink_status(fixtureStack / "do", error);
  KJ_REQUIRE(state.type() == fs::file_type::not_found &&
      (!error || error == std::errc::no_such_file_or_directory),
      "durableObjects.threadedTestStorage refuses an existing Durable Object storage directory");
  auto pattern = (fs::temp_directory_path() / "coworkerd-durable-test-XXXXXX").string();
  KJ_REQUIRE(::mkdtemp(pattern.data()) != nullptr, "cannot create disposable durable test stack", strerror(errno));
  return pattern;
#else
  KJ_FAIL_REQUIRE("durableObjects.threadedTestStorage requires Linux");
#endif
}

// The process pool's own environment overrides (process-pool.c++), applied here as well so that the
// configuration a Server reports is the one it runs; the pool applies the same values again.
// The V8 sandbox of the ordinary processes (node/v8-sandbox.h), planned before the memory shares:
// the threaded binary's sandbox, this machine's memory protection keys, address space and
// vm.max_map_count lower each process's resident limit (never the process count).
// A plan that refuses ends the start.
void planOrdinarySandbox(coworkerd::ProcessPoolConfig& pool) {
  if (const char* keys = std::getenv("COWORKERD_SANDBOX_PROTECTION_KEYS")) pool.protectionKeys = keys;
  KJ_REQUIRE(pool.protectionKeys == "auto" || pool.protectionKeys == "off" || pool.protectionKeys == "required",
      "sandbox.protectionKeys must be auto, off or required", pool.protectionKeys.c_str());
  if (pool.count + pool.quarantineProcesses + pool.durableProcesses == 0) return;
  auto plan = coworkerd::planV8Sandbox(pool.protectionKeys, coworkerd::probeSandboxBuild(pool.threadedExecutable),
      coworkerd::probeProtectionKeys(), coworkerd::probeMachine(), pool.threadedResidentLimit,
      pool.count + pool.durableProcesses);
  // Only for the fill-until-failure cell: a per-process limit above what the address space holds,
  // so that a process fills until V8's own group creation refuses (the second line).
  if (const char* test = std::getenv("COWORKERD_SANDBOX_RESIDENT_LIMIT_FOR_TEST"); test != nullptr && plan.refusal.empty()) {
    coworkerd::limitPerProcess(plan, static_cast<uint32_t>(environmentUnsigned("COWORKERD_SANDBOX_RESIDENT_LIMIT_FOR_TEST", 0, 1840)));
  }
  pool.sandboxPlanJson = plan.json();
  pool.sandboxWarning = plan.warning;
  KJ_REQUIRE(plan.refusal.empty(), plan.refusal.c_str());
  // The configured process count holds; only each process's resident limit is lowered.
  pool.threadedResidentLimit = plan.residentLimit;
  if (plan.perProcessLimit != 0) pool.sandboxResidentLimit = plan.perProcessLimit;
  // A Wasm memory reserves its maximum in the 4 GiB buffer half of the isolate's sandbox.
  if (plan.mode == "guard-regions") pool.sandboxWasmCapMiB = 1024;
}

uint64_t nodeHardDescriptorLimit(rlim_t inherited) {
  auto hard = inherited == RLIM_INFINITY ? UINT64_MAX : uint64_t(inherited);
#ifdef __APPLE__
  int maxFilesPerProcess;
  size_t size = sizeof(maxFilesPerProcess);
  KJ_SYSCALL(sysctlbyname("kern.maxfilesperproc", &maxFilesPerProcess, &size, nullptr, 0));
  KJ_REQUIRE(maxFilesPerProcess > 0, "invalid kern.maxfilesperproc", maxFilesPerProcess);
  hard = std::min(hard, static_cast<uint64_t>(maxFilesPerProcess));
#endif
  return hard;
}

void applyProcessPoolEnvironment(ServerConfig& config) {
  auto& pool = config.processPool;
  pool.threadedExecutable = fs::absolute(pool.threadedExecutable.empty()
      ? executableDirectory() / "coworkerd-threaded" : fs::path(pool.threadedExecutable)).lexically_normal().string();
  pool.cpuLimitMs = static_cast<uint32_t>(environmentUnsigned("COWORKERD_CPU_LIMIT_MS", pool.cpuLimitMs, UINT32_MAX));
  pool.memoryLimitMiB = static_cast<uint32_t>(environmentUnsigned("COWORKERD_MEMORY_LIMIT_MIB", pool.memoryLimitMiB, UINT32_MAX));
  pool.quarantineProcesses = static_cast<uint32_t>(environmentUnsigned("COWORKERD_QUARANTINE_PROCESSES", pool.quarantineProcesses, 256));
  pool.durableProcesses = static_cast<uint32_t>(environmentUnsigned("COWORKERD_DURABLE_PROCESSES", pool.durableProcesses, 64));
  // Positional fixtures using file membership cannot own persistent shards.
  if (config.membership.backend == "file" && !pool.threadedDurableTestStorage) pool.durableProcesses = 0;
  KJ_REQUIRE(!pool.threadedDurableTestStorage || pool.durableProcesses > 0,
      "disposable durable storage requires a durable process");
#ifndef __linux__
  KJ_REQUIRE(pool.durableProcesses == 0, "durable processes require Linux");
#endif
  KJ_REQUIRE(pool.count + pool.quarantineProcesses == 0 || pool.cpuLimitMs <= 300000,
      "ordinary cpuLimitMs is at most 300000 milliseconds");
  pool.threadedResidentLimit = static_cast<uint32_t>(environmentUnsigned("COWORKERD_THREADED_RESIDENT_LIMIT", pool.threadedResidentLimit, 1840));
  pool.ordinaryCopyLingerMs = static_cast<uint32_t>(environmentUnsigned(
      "COWORKERD_ORDINARY_COPY_LINGER_MS", pool.ordinaryCopyLingerMs, UINT32_MAX));
  pool.threadedMemoryBytes = environmentUnsigned("COWORKERD_THREADED_MEMORY_BYTES", pool.threadedMemoryBytes, UINT64_MAX);
  planOrdinarySandbox(pool);
  const auto [nodeBytes, memorySource] = coworkerd::MemoryWatermark::nodeMemory(config.memoryBudgetBytes);
  const auto ordinaryProcesses = uint64_t(pool.count) + pool.quarantineProcesses;
  const auto slots = ordinaryProcesses + pool.durableProcesses;
  const auto memoryShare = coworkerd::executionSlotMemory(nodeBytes, slots);
  if (pool.threadedMemoryBytes == 0) {
    pool.threadedMemoryBytes = memoryShare;
    if (slots > 1 && pool.count > 0)
      pool.executionPoolBytes = nodeBytes - nodeBytes / 5;
  }
  KJ_REQUIRE(slots == 0 ||
      (pool.threadedMemoryBytes > 0 && pool.threadedMemoryBytes <= memoryShare),
      "native process memory budget exceeds its node share", memorySource.c_str());
  // Overlapping generations still need real host tasks and descriptors.
  const auto nativeGenerations = ordinaryProcesses == 0 ? 0 : ordinaryProcesses + 1;
  if (nativeGenerations != 0 || pool.durableProcesses != 0) {
    const auto durableGenerations = pool.durableProcesses == 0 ? 0 : uint64_t(pool.durableProcesses) + 1;
    auto fixedThreads = 32 + nativeGenerations * 27 + durableGenerations * 32;
    uint64_t uidThreads = 0;
#ifdef __linux__
    // RLIMIT_NPROC counts every existing thread of the real UID, including
    // this node and unrelated processes, rather than just our child pool.
    for (const auto& entry: fs::directory_iterator("/proc")) {
      auto name = entry.path().filename().string();
      if (name.empty() || !std::all_of(name.begin(), name.end(), [](unsigned char c) { return std::isdigit(c); })) continue;
      std::ifstream status(entry.path() / "status");
      uint64_t uid = UINT64_MAX, threads = 0; std::string line;
      while (std::getline(status, line)) {
        if (line.starts_with("Uid:")) std::istringstream(line.substr(4)) >> uid;
        else if (line.starts_with("Threads:")) std::istringstream(line.substr(8)) >> threads;
      }
      if (uid == getuid()) uidThreads += threads;
    }
#endif
    rlimit processLimit;
    KJ_SYSCALL(getrlimit(RLIMIT_NPROC, &processLimit));
    const auto uidHeadroom = processLimit.rlim_max == RLIM_INFINITY ? UINT64_MAX :
        coworkerd::remainingBudget(uint64_t(processLimit.rlim_max), uidThreads);
    uint64_t cgroupHeadroom = UINT64_MAX;
#ifdef __linux__
    auto cgroup = fs::path("/sys/fs/cgroup");
    std::ifstream membership("/proc/self/cgroup"); std::string member;
    while (std::getline(membership, member)) if (member.starts_with("0::") && member.substr(3) != "/") {
      auto candidate = cgroup / member.substr(4);
      if (fs::exists(candidate / "pids.max")) cgroup = candidate;
    }
    for (auto directory = cgroup; !directory.empty() && directory.string().starts_with("/sys/fs/cgroup"); directory = directory.parent_path()) {
      std::ifstream maximumFile(directory / "pids.max"), currentFile(directory / "pids.current");
      std::string maximum; uint64_t current = 0;
      if (maximumFile >> maximum && maximum != "max" && currentFile >> current) {
        uint64_t bound = 0; auto parsed = std::from_chars(maximum.data(), maximum.data()+maximum.size(), bound);
        KJ_REQUIRE(parsed.ec == std::errc() && parsed.ptr == maximum.data()+maximum.size(),
            "invalid cgroup task limit", maximum.c_str());
        cgroupHeadroom = std::min(cgroupHeadroom, coworkerd::remainingBudget(bound, current));
      }
    }
#endif
    const auto taskHeadroom = std::min(uidHeadroom, cgroupHeadroom);
    if (durableGenerations != 0) {
      const auto homeTasks = coworkerd::remainingBudget(taskHeadroom, fixedThreads) /
          (nativeGenerations + durableGenerations);
      const auto plan = coworkerd::planDurableHomes(
          pool.threadedMemoryBytes, pool.durableMaxHomes, homeTasks);
      KJ_REQUIRE(plan.ceiling > 0, "insufficient host task capacity for one home per durable generation");
      pool.durableMaxHomes = plan.ceiling;
      fixedThreads += durableGenerations * plan.threadsPerGeneration;
    }
    const auto threadsRequired = fixedThreads;
    KJ_REQUIRE(threadsRequired <= uidHeadroom, "insufficient host thread hard limit",
        threadsRequired, uidThreads, processLimit.rlim_max);
    KJ_REQUIRE(threadsRequired <= cgroupHeadroom, "insufficient cgroup thread headroom",
        threadsRequired, cgroupHeadroom);
    const auto uidRequired = uidThreads + threadsRequired;
    if (processLimit.rlim_cur < uidRequired) {
      processLimit.rlim_cur = uidRequired;
      KJ_SYSCALL(setrlimit(RLIMIT_NPROC, &processLimit), "cannot set thread soft limit", uidRequired);
    }
  }
  if (nativeGenerations != 0) {
    constexpr auto minimumMemory = coworkerd::ORDINARY_STARTUP_MINIMUM;
    KJ_REQUIRE(coworkerd::ordinaryProcessRssAdmissionLine(pool.threadedMemoryBytes) > minimumMemory,
        "native process memory budget leaves no room for a Worker", minimumMemory, pool.threadedMemoryBytes);
  }
  for (auto [name, field] : {std::pair{"COWORKERD_IDLE_EVICT_MS", &pool.idleEvictMs},
                             std::pair{"COWORKERD_ROTATION_DRAIN_TIMEOUT_MS", &pool.rotationDrainTimeoutMs},
                             std::pair{"COWORKERD_ROTATION_TERM_GRACE_MS", &pool.rotationTermGraceMs},
                             std::pair{"COWORKERD_ROTATION_BINARY_CHECK_MS", &pool.rotationBinaryCheckMs},
                             std::pair{"COWORKERD_ROTATION_RETRY_MS", &pool.rotationRetryMs}})
    *field = static_cast<uint32_t>(environmentUnsigned(name, *field, UINT32_MAX));
  if (const char* mode = std::getenv("COWORKERD_SANDBOX_MODE")) pool.sandboxMode = mode;
  if (const char* mode = std::getenv("COWORKERD_SANDBOX_SYSCALLS")) pool.syscallsMode = mode;
  if (const char* path = std::getenv("COWORKERD_SANDBOX_ALLOWLIST")) pool.allowlistPath = path;
  if (const char* mode = std::getenv("COWORKERD_SANDBOX_SYSCALLS_STEADY")) pool.steadySyscallsMode = mode;
  if (const char* path = std::getenv("COWORKERD_SANDBOX_STEADY_ALLOWLIST")) pool.steadyAllowlistPath = path;
  // The launcher beside this executable, as workerd is in a release.
  // A limit the configuration cannot name (common/config.c++ refuses 0 there): the environment may still turn one
  // off, and then the node has no culprit to name and no suspect to quarantine. Said once, at startup.
  if (pool.cpuLimitMs == 0 || pool.memoryLimitMiB == 0) {
    std::cout << "[server] {\"event\":\"limits\",\"cpuLimitMs\":" << pool.cpuLimitMs << ",\"memoryLimitMiB\":" << pool.memoryLimitMiB
              << ",\"warning\":\"a limit of 0 comes from the environment (COWORKERD_CPU_LIMIT_MS, COWORKERD_MEMORY_LIMIT_MIB): "
                 "no culprit is named for it and no tenant goes to the quarantine processes\"}" << std::endl;
  }
  if (pool.launcherPath.empty()) pool.launcherPath = (executableDirectory() / "coworkerd-launcher").string();
  // The system call allowlist of this build, beside the Server as the release package has it.
  if (pool.allowlistPath.empty()) pool.allowlistPath = (executableDirectory() / "coworkerd-syscalls-startup.txt").string();
  // The steady-state table of the same build, beside it as well.
  if (pool.steadyAllowlistPath.empty()) pool.steadyAllowlistPath = (executableDirectory() / "coworkerd-syscalls-steady.txt").string();
  pool.validate();
}

}  // namespace
