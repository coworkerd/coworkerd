#include "process-culprit.h"
#include "process-pool.h"
#include "native-resource-plan.h"
#include "request-lease.h"
#include "native-rpc-session.h"
#include "event-loop.h"
#include "memory-events.h"
#include "process-heat.h"
#include "rpc-error.h"
#include "memory-observation.h"
#include "tenancy.h"
#include "support.h"
#include "async-log.h"
#include "log-cleaning.h"
#include "memory-watermark.h"
#include "background-value.h"
#include "event-loop-trace.h"
#include "cpu-capacity.h"
#include <capnp/rpc-twoparty.h>
#include <capnp/compat/json.h>
#include <capnp/message.h>
#include <capnp/serialize.h>
#include <kj/encoding.h>
#include <openssl/evp.h>
#include <openssl/rand.h>
#include <openssl/sha.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstring>
#include <deque>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <cmath>
#include <iostream>
#include <list>
#include <map>
#include <mutex>
#include <set>
#include <spawn.h>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <unistd.h>
#include <fcntl.h>
#ifdef __linux__
#include <elf.h>
#include <linux/seccomp.h>
#include <poll.h>
#include <sys/ioctl.h>
// Kernel 5.5's "notify a user-space supervisor, then let the call proceed", which the observe mode of the
// system call allowlist is built on; a build whose headers predate it still compiles.
#ifndef SECCOMP_USER_NOTIF_FLAG_CONTINUE
#define SECCOMP_USER_NOTIF_FLAG_CONTINUE (1UL << 0)
#endif
#ifndef SECCOMP_IOCTL_NOTIF_RECV
#define SECCOMP_IOCTL_NOTIF_RECV _IOWR('!', 0, struct seccomp_notif)
#endif
#ifndef SECCOMP_IOCTL_NOTIF_SEND
#define SECCOMP_IOCTL_NOTIF_SEND _IOWR('!', 1, struct seccomp_notif_resp)
#endif
#endif

extern char** environ;
namespace coworkerd {
namespace {
constexpr char NATIVE_NODE_CAPACITY[] = "NATIVE_NODE_CAPACITY";

uint64_t nativeEndpointBytes(int fd) {
  auto socketBuffer = [fd](int option) {
    int bytes = 0;
    socklen_t size = sizeof(bytes);
    KJ_SYSCALL(getsockopt(fd, SOL_SOCKET, option, &bytes, &size));
    KJ_REQUIRE(size == sizeof(bytes) && bytes > 0, "invalid Unix socket buffer size");
    return uint64_t(bytes);
  };
  // One cap for read-ahead, registration metadata, and the initial RPC tables.
  return (128ull << 10) + socketBuffer(SO_SNDBUF) + socketBuffer(SO_RCVBUF);
}
// Supervisor cadence for reading limit events (status, exits and failures read on demand).
constexpr double LIMIT_EVENT_SYNC_MS = 1000;
// A finished invocation without a `completed` row is forgotten after this long, or sooner
// beyond the cap; only a rotation's drain waits for open contexts, at most its drain period.
constexpr double CONTEXT_RETENTION_MS = 600000;
constexpr size_t CONTEXT_CAP = 65536;
constexpr size_t ROTATION_HISTORY = 256, ROTATION_REQUESTS = 4096;
constexpr uint64_t ROTATION_BACKOFF_MAX_MS = 300000;
double mono() { return std::chrono::duration<double, std::milli>(
    std::chrono::steady_clock::now().time_since_epoch()).count(); }
uint64_t wall() { return std::chrono::duration_cast<std::chrono::milliseconds>(
    std::chrono::system_clock::now().time_since_epoch()).count(); }
// The memory.events of this process's own cgroup (cgroup v2: the "0::<path>" line of /proc/self/cgroup -- a systemd
// service's, or "/" in a container with a cgroup namespace of its own), where the kernel counts the OOM kills of every
// process in it.
std::string memoryEventsPath() {
  std::ifstream input("/proc/self/cgroup");
  for (std::string line; std::getline(input, line);) {
    if (!line.starts_with("0::")) continue;
    const auto path = line.substr(3);
    if (path.empty() || path == "/") break;
    const auto candidate = "/sys/fs/cgroup" + path + "/memory.events";
    if (std::filesystem::exists(candidate)) return candidate;
  }
  return "/sys/fs/cgroup/memory.events";
}
// An OOM kill the cgroup counted is this pool's when one of its processes exits by SIGKILL within this long after it was
// seen (the kernel counts the kill before the process is gone and is reaped); one that no such exit takes was another
// process's of the cgroup, and never makes a later SIGKILL a kernel OOM.
constexpr double OOM_ATTRIBUTION_MS = 2000;
std::string escape(const std::string& value) {
  std::string result;
  for (auto ch : value) {
    if (ch == '"' || ch == '\\') result += '\\';
    if (ch == '\n') result += "\\n";
    else if (ch == '\r') result += "\\r";
    else if (static_cast<unsigned char>(ch) < 0x20) { char code[8]; snprintf(code, sizeof code, "\\u%04x", ch); result += code; }
    else result += ch;
  }
  return result;
}
// The variables of the node's environment a workerd process inherits as they are: the locale, the time zone, the
// search path and temporary directory, output colouring, the switches workerd itself reads for tests, and the
// build's system call profile (scripts/syscall-trace-wrapper.sh stands in for workerd and reads its three). Every
// other one stays with the node; the COWORKERD_* settings workerd reads are set for it by spawn().
bool workerdInherits(std::string_view name) {
  static constexpr std::string_view NAMES[] = {"PATH", "TZ", "LANG", "LANGUAGE", "TMPDIR", "NO_COLOR", "FORCE_COLOR",
      "KJ_CLEAN_SHUTDOWN", "WORKERD_ALL_AUTOGATES", "COWORKERD_SECCOMP_STEADY_PROBE_FOR_TEST",
      "COWORKERD_TRACE_DIR", "COWORKERD_TRACE_PROGRAM", "COWORKERD_TRACE_STACK", "COWORKERD_THREADED_TRACE_FOR_TEST",
      "COWORKERD_THREADED_SOURCE_DELAY_FOR_TEST", "COWORKERD_TEST_ORDINARY_START_LIMIT",
      "COWORKERD_TEST_ORDINARY_JOIN_GATE", "COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST",
      "COWORKERD_NATIVE_SHARED_WRITE_TRACE_FOR_TEST"};
  return name.starts_with("LC_") || std::find(std::begin(NAMES), std::end(NAMES), name) != std::end(NAMES);
}
// Descriptor numbers each workerd inherits (see process-pool.h); the launcher's own two, which it
// closes before workerd runs.
constexpr int EVENT_FD = 3, LISTEN_FD = 4, LIFECYCLE_FD = 5;
constexpr int LAUNCHER_STATUS_FD = 7, LAUNCHER_PROGRAM_FD = 8;
// A durable process's end of the Durable Object log channel (the launcher leaves it alone: it touches only 7 and 8).
constexpr int DURABLE_LOG_FD = 9;
// The node alone holds the write end; EOF on this read end ends workerd after node death.
constexpr int PARENT_FD = 10;
constexpr int ORDINARY_RSS_FD = 11;
constexpr int LAST_WORKERD_SPAWN_TARGET = std::max({STDOUT_FILENO, STDERR_FILENO, EVENT_FD,
    LISTEN_FD, LIFECYCLE_FD, LAUNCHER_STATUS_FD, LAUNCHER_PROGRAM_FD,
    DURABLE_LOG_FD, PARENT_FD, ORDINARY_RSS_FD});
template <int target>
constexpr int spawnTarget() {
  static_assert(target >= 0 && target <= LAST_WORKERD_SPAWN_TARGET,
      "a child descriptor target must be covered by the spawn-source reservation");
  return target;
}
// The launcher's interface version (launcher/PROTOCOL.md) and its exit status for a failed launch.
constexpr int LAUNCHER_PROTOCOL = 2, LAUNCH_FAILED_STATUS = 125;
// A process the system call filter ended leaves this signal (the enforce mode).
constexpr int SYSCALL_DENIED_SIGNAL = SIGSYS;
// One line per call number at most this often, so a process that calls something outside the allowlist in
// a loop cannot fill the log; every occurrence is still counted and answered.
constexpr double SYSCALL_REPORT_INTERVAL_MS = 10000;
// The distinct call numbers one generation reports; beyond it the counters go on but no new entry is kept.
constexpr size_t SYSCALL_OBSERVED_CAP = 64;
// Keep spawn sources, including the pinned launcher executable, above every child descriptor target.
// File actions run before posix_spawn resolves /proc/self/fd/<launcherFd>.
int raised(int fd) {
  if (fd < 0 || fd > LAST_WORKERD_SPAWN_TARGET) return fd;
  int moved = fcntl(fd, F_DUPFD_CLOEXEC, LAST_WORKERD_SPAWN_TARGET + 1);
  ::close(fd);
  KJ_REQUIRE(moved >= 0, "cannot move a descriptor");
  return moved;
}
template <int target>
void inherit(posix_spawn_file_actions_t& actions, int source) {
  KJ_REQUIRE(source > LAST_WORKERD_SPAWN_TARGET,
      "a spawn source must be above the inherited descriptor numbers", source, target);
  KJ_REQUIRE(posix_spawn_file_actions_adddup2(&actions, source, spawnTarget<target>()) == 0);
}
void closeOnExec(int fd) { fcntl(fd, F_SETFD, fcntl(fd, F_GETFD) | FD_CLOEXEC); }
// A close-on-exec pipe for limit events.
std::pair<int, int> eventPipe() {
  int fds[2];
#ifdef __linux__
  KJ_REQUIRE(pipe2(fds, O_CLOEXEC) == 0, "cannot create an inherited channel pipe");
  // Room for bursts while the Server's event loop is busy (best effort; the default is 64 KiB).
  fcntl(fds[1], F_SETPIPE_SZ, 1 << 20);
#else
  KJ_REQUIRE(pipe(fds) == 0, "cannot create an inherited channel pipe");
  closeOnExec(fds[0]); closeOnExec(fds[1]);
#endif
  fcntl(fds[0], F_SETFL, fcntl(fds[0], F_GETFL) | O_NONBLOCK);
  return {raised(fds[0]), raised(fds[1])};
}
// Threaded durable generations return budget releases over their existing parent liveness socket.
std::pair<int, int> parentPipe(bool returnsBudgets) {
  int fds[2];
  KJ_REQUIRE(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0, "cannot create the parent pipe");
  closeOnExec(fds[0]); closeOnExec(fds[1]);
  if (!returnsBudgets) {
    KJ_REQUIRE(shutdown(fds[1], SHUT_RD) == 0 && shutdown(fds[0], SHUT_WR) == 0,
        "cannot make the parent pipe one-way");
  }
  return {raised(fds[0]), raised(fds[1])};
}
// Anonymous shared memory: a memfd on Linux, an unlinked POSIX shared memory object elsewhere.
int anonymousMemory(const char* name, size_t size) {
#ifdef __linux__
  int fd = memfd_create(name, MFD_CLOEXEC);
#else
  static uint64_t counter = 0;
  auto path = "/cwkd-" + std::to_string(getpid()) + "-" + std::to_string(counter++);
  int fd = shm_open(path.c_str(), O_RDWR | O_CREAT | O_EXCL, 0600);
  if (fd >= 0) { shm_unlink(path.c_str()); closeOnExec(fd); }
#endif
  KJ_REQUIRE(fd >= 0, "cannot create shared memory", name);
  KJ_REQUIRE(ftruncate(fd, off_t(size)) == 0, "cannot size shared memory", name);
  return raised(fd);
}
// A listening Unix socket at `path` (an older file there is replaced).
int listenUnix(const std::string& path, uint32_t backlog) {
  sockaddr_un address{};
  address.sun_family = AF_UNIX;
  KJ_REQUIRE(path.size() < sizeof(address.sun_path), "Unix socket path too long", path.c_str());
  memcpy(address.sun_path, path.c_str(), path.size() + 1);
  int fd = socket(AF_UNIX, SOCK_STREAM, 0);
  KJ_REQUIRE(fd >= 0, "cannot create a Unix socket");
  closeOnExec(fd);
  fd = raised(fd);
  ::unlink(path.c_str());
  if (bind(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) != 0 || listen(fd, std::max(128u, backlog)) != 0) {
    auto error = errno;
    ::close(fd);
    KJ_FAIL_REQUIRE("cannot listen on a Unix socket", path.c_str(), strerror(error));
  }
  return fd;
}
// The lifecycle snapshot channel; workerd (coworkerd-idle-eviction.c++) is the one writer. A
// 64-byte header (publications completed, magic, capacity per buffer), then two buffers, each a
// sequence (odd while being written), a length and the data; the latest snapshot is in buffer
// (publications % 2), which the writer never touches while it is the latest. Pages are allocated
// as written, so the capacity costs nothing until used.
class LifecycleView final {
public:
  static constexpr uint32_t MAGIC = 0x434c5743, CAPACITY = 8 << 20;
  static constexpr size_t SIZE = 64 + 2 * (16 + size_t(CAPACITY));
  LifecycleView() = default;
  LifecycleView(const LifecycleView&) = delete;
  ~LifecycleView() { if (base) munmap(base, SIZE); }
  // Creates and maps the shared memory; the returned descriptor is for the child.
  int create() {
    int fd = anonymousMemory("coworkerd-lifecycle", SIZE);
    auto mapping = mmap(nullptr, SIZE, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (mapping == MAP_FAILED) { ::close(fd); KJ_FAIL_REQUIRE("cannot map the lifecycle channel"); }
    base = static_cast<char*>(mapping);
    __atomic_store_n(reinterpret_cast<uint32_t*>(base + 8), MAGIC, __ATOMIC_RELAXED);
    __atomic_store_n(reinterpret_cast<uint32_t*>(base + 12), CAPACITY, __ATOMIC_RELEASE);
    return fd;
  }
  // The latest snapshot; empty before the first one, or while publications overtake every copy.
  // A caller watching for new publications can pass its last successful publication number.
  std::string read(uint64_t* lastPublication = nullptr) const {
    if (!base) return {};
    for (int attempt = 0; attempt < 8; ++attempt) {
      auto published = __atomic_load_n(reinterpret_cast<const uint64_t*>(base), __ATOMIC_ACQUIRE);
      if (published == 0 || (lastPublication && published == *lastPublication)) return {};
      const char* buffer = base + 64 + (published % 2) * (16 + size_t(CAPACITY));
      auto before = __atomic_load_n(reinterpret_cast<const uint64_t*>(buffer), __ATOMIC_ACQUIRE);
      if (before & 1) continue;
      auto length = __atomic_load_n(reinterpret_cast<const uint32_t*>(buffer + 8), __ATOMIC_RELAXED);
      if (length > CAPACITY) continue;
      std::string copy(buffer + 16, length);
      __atomic_thread_fence(__ATOMIC_ACQUIRE);
      if (__atomic_load_n(reinterpret_cast<const uint64_t*>(buffer), __ATOMIC_RELAXED) == before) {
        if (lastPublication) *lastPublication = published;
        return copy;
      }
    }
    return {};
  }
  struct Drain { double observedMs; uint64_t active, background, unknown; };
  // Optionally request a new observation, then read the latest four-word aggregate.
  std::optional<Drain> readDrain(bool requestObservation = true) const {
    if (!base) return std::nullopt;
    if (requestObservation) {
      __atomic_add_fetch(reinterpret_cast<uint64_t*>(base + 16), uint64_t(1), __ATOMIC_RELEASE);
    }
    for (int attempt = 0; attempt < 8; ++attempt) {
      const auto before = __atomic_load_n(reinterpret_cast<const uint64_t*>(base + 24), __ATOMIC_ACQUIRE);
      if (!before) return std::nullopt;
      if (before & 1) continue;
      const auto observed = __atomic_load_n(reinterpret_cast<const uint64_t*>(base + 32), __ATOMIC_RELAXED);
      const auto active = __atomic_load_n(reinterpret_cast<const uint64_t*>(base + 40), __ATOMIC_RELAXED);
      const auto background = __atomic_load_n(reinterpret_cast<const uint64_t*>(base + 48), __ATOMIC_RELAXED);
      const auto unknown = __atomic_load_n(reinterpret_cast<const uint64_t*>(base + 56), __ATOMIC_RELAXED);
      __atomic_thread_fence(__ATOMIC_ACQUIRE);
      if (__atomic_load_n(reinterpret_cast<const uint64_t*>(base + 24), __ATOMIC_RELAXED) == before)
        return Drain{double(observed) / 1000000, active, background, unknown};
    }
    return std::nullopt;
  }
private:
  char* base = nullptr;
};
std::string hex(const unsigned char* bytes, unsigned int length) {
  std::ostringstream out;
  for (unsigned int i = 0; i < length; ++i) out << std::hex << std::setw(2) << std::setfill('0') << int(bytes[i]);
  return out.str();
}
struct DurableBudgetRegistry {
  struct SqlFrame {
    SqlFrame(uint64_t ticket, kj::Array<capnp::word> words, kj::Own<NativeExecutionByteCredit> memory)
        : ticket(ticket), words(kj::mv(words)), memory(kj::mv(memory)) {}
    uint64_t ticket;
    kj::Array<capnp::word> words;
    kj::Own<NativeExecutionByteCredit> memory;
  };

  struct SqlAttempt {
    SqlAttempt(uint64_t session, std::shared_ptr<SqlFrame> frame)
        : session(session), frame(std::move(frame)) {
      unsent.push_back(this->frame);
    }
    uint64_t session;
    std::shared_ptr<SqlFrame> frame;
    std::list<std::shared_ptr<SqlFrame>> unsent;
    bool acknowledged = false;
    bool canceled = false;
  };

  bool reserveSql(uint64_t ticket, const NativeExecutionAttempt& attempt,
      const std::shared_ptr<NativeExecutionByteBudget>& pool) {
    capnp::MallocMessageBuilder message;
    auto cancel = message.initRoot<v1::rpc::NativeSqlCancel>();
    cancel.setBudgetTicket(ticket);
    attempt.write(cancel.initAttempt());
    auto payload = capnp::messageToFlatArray(message);
    const uint64_t size = payload.asBytes().size();
    if (size > 512) return false;
    constexpr size_t FRAME_METADATA = 192;
    const size_t charge = size + sizeof(size) + FRAME_METADATA + sizeof(NativeExecutionByteCredit);
    // Reserve before issuing the Open. Cancellation then needs no fresh
    // memory, even if the node has reached its limit by the time it cancels.
    auto credit = kj::heap<NativeExecutionByteCredit>(pool, NativeExecutionBytes::SQL_CANCEL, charge);
    if (!credit->isAcquired()) return false;
    auto buffer = kj::heapArray<capnp::word>(payload.size() + 1);
    memcpy(buffer.asBytes().begin(), &size, sizeof(size));
    memcpy(buffer.slice(1).asBytes().begin(), payload.asBytes().begin(), size);
    auto frame = std::make_shared<SqlFrame>(ticket, kj::mv(buffer), kj::mv(credit));
    KJ_ASSERT(sqlAttempts.emplace(ticket, SqlAttempt{attempt.endpoint.sessionIncarnation, std::move(frame)}).second);
    return true;
  }

  void finish(uint64_t ticket) {
    sqlAttempts.erase(ticket);
    tokens.erase(ticket);
  }

  // A pre-ack cancel is also sent in order on the RPC session. Once the
  // acknowledgement arrives the parent channel can reach the registered bit.
  bool cancelSql(uint64_t ticket) {
    auto at = sqlAttempts.find(ticket);
    if (!connected || at == sqlAttempts.end() || at->second.canceled) return false;
    auto& attempt = at->second;
    attempt.canceled = true;
    if (attempt.acknowledged) queueSql(attempt);
    return !attempt.acknowledged;
  }

  void acknowledgeSql(uint64_t ticket) {
    auto at = sqlAttempts.find(ticket);
    KJ_REQUIRE(connected && at != sqlAttempts.end(), "shared SQL cancellation registration was lost");
    auto& attempt = at->second;
    KJ_ASSERT(!attempt.acknowledged);
    attempt.acknowledged = true;
    if (attempt.canceled) queueSql(attempt);
  }

  void cancelSessionSql(uint64_t session) {
    for (auto& [ticket, attempt]: sqlAttempts) {
      if (attempt.session == session) cancelSql(ticket);
    }
  }

  void queueSql(SqlAttempt& attempt) {
    sqlOutgoing.splice(sqlOutgoing.end(), attempt.unsent);
    wakeControlWriter();
  }

  bool requestExecutionDrain() {
    if (!connected) return false;
    drainPending = true;
    wakeControlWriter();
    return true;
  }

  void wakeControlWriter() {
    KJ_IF_SOME(wake, controlWake) {
      if (wake->isWaiting()) wake->fulfill();
    }
  }

  void disconnect() {
    connected = false;
    sqlAttempts.clear();
    sqlOutgoing.clear();
    tokens.clear();
  }

  uint64_t nextTicket = 1;
  bool connected = true;
  bool drainPending = false;
  std::map<uint64_t, capnp::Capability::Client> tokens;
  std::map<uint64_t, SqlAttempt> sqlAttempts;
  std::list<std::shared_ptr<SqlFrame>> sqlOutgoing;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> controlWake;
};

class RuntimeConnection final: private kj::TaskSet::ErrorHandler,
    public std::enable_shared_from_this<RuntimeConnection> {
public:
  RuntimeConnection(): tasks(*this) {}
  bool threadedDurable = false;
  kj::TaskSet* deferredDeletes = nullptr;
  // The admissions of the durable opens without a receipt (ProcessPool::dropPendingAdmissions).
  kj::TaskSet* pendingAdmissions = nullptr;
  std::shared_ptr<DurableBudgetRegistry> durableBudgets;
  kj::Timer* timer = nullptr;
  std::shared_ptr<InvocationSocketBudget> nativeSockets;
  std::shared_ptr<NativeExecutionByteBudget> sharedMemory;
  std::string processIdentity;
  std::function<std::string()> executionIncarnation;
  kj::Promise<kj::Own<kj::AsyncIoStream>> connectNative(kj::Own<InvocationSocketCredit> credit) {
    traceSharedTransport("connect");
    auto socket = co_await address->connect();
    if (credit.get() != nullptr) socket = kj::mv(socket).attach(kj::mv(credit));
    co_return kj::mv(socket);
  }
  void beginSharedDrain() {
    // The successor is already the placement target. Retain these references
    // until the child fences each session and receives its observer response.
    sharedRetiring = true;
  }
  bool awaitingSharedDrain() const { return !sharedExecutions.empty(); }
  void retireSharedSessions() {
    sharedRetiring = true;
    sharedSessionRoutes.clear();
    sharedExecutions.clear();
  }
  void addSharedWriteBytes(uint64_t& queued, uint64_t& active) {
    for (const auto& [id, execution]: sharedExecutions) {
      queued += execution.socket->queuedWriteBytes();
      active += execution.socket->activeWriteBytes();
    }
  }
  kj::Promise<v1::rpc::EventDispatcher::Client> openThreaded(kj::String descriptor,
      std::shared_ptr<capnp::MallocMessageBuilder> nativeProps, kj::Maybe<capnp::Capability::Client> budgetLifetime,
      std::function<void()> onDispatched, std::function<void(PreExecutionRefusal, kj::StringPtr)> onRefused,
      kj::Own<kj::PromiseFulfiller<void>> ready, kj::Own<kj::PromiseFulfiller<PreExecutionRefusal>> refused,
      std::shared_ptr<ProcessCall> sqlCall, std::shared_ptr<RequestLease> lease,
      std::shared_ptr<const ProcessCall> call);
  kj::Own<kj::NetworkAddress> address;
  OpenEvent open(kj::StringPtr descriptor, std::shared_ptr<capnp::MallocMessageBuilder> nativeProps,
      kj::Maybe<capnp::Capability::Client> budgetLifetime, std::function<void()> onDispatched,
      std::function<void(PreExecutionRefusal, kj::StringPtr)> onRefused, std::shared_ptr<ProcessCall> sqlCall,
      std::shared_ptr<RequestLease> lease, std::shared_ptr<const ProcessCall> call,
      std::shared_ptr<void> pendingDurableAdmission) {
    auto ready = kj::newPromiseAndFulfiller<void>();
    auto refusal = threadedDurable ? kj::newPromiseAndFulfiller<PreExecutionRefusal>()
        : kj::PromiseFulfillerPair<PreExecutionRefusal>{PreExecutionRefusal::NONE, {}};
    v1::rpc::EventDispatcher::Client dispatcher(openThreaded(kj::str(descriptor), std::move(nativeProps),
        kj::mv(budgetLifetime), std::move(onDispatched), std::move(onRefused), kj::mv(ready.fulfiller),
        kj::mv(refusal.fulfiller), std::move(sqlCall), std::move(lease), std::move(call)));
    if (pendingDurableAdmission) {
      // The application can drop its dispatcher before the child's cancel or
      // refusal arrives. Keep the charged preparation and its decision alive
      // through the receipt, then leave the prepared event to its own owner.
      auto observed = kj::mv(refusal.promise).fork();
      pendingAdmissions->add(observed.addBranch().ignoreResult()
          .attach(kj::cp(dispatcher), std::move(pendingDurableAdmission)).catch_([](kj::Exception&&) {}));
      refusal.promise = observed.addBranch();
    }
    return {kj::mv(dispatcher), kj::mv(ready.promise), kj::mv(refusal.promise)};
  }
private:
  void traceSharedTransport(const char* phase) const {
    if (traceNativeSessions()) {
      fprintf(stderr, "[native-shared-transport-test] %s %s\n", threadedDurable ? "durable" : "ordinary", phase);
    }
  }
  bool sharedRetiring = false;
  using ExecutionSession = std::shared_ptr<NativeRpcSession>;
  kj::Promise<ExecutionSession> findSharedSession(std::string key, kj::String route,
      uint64_t generation, uint64_t fencedSession = 0);
  kj::Promise<ExecutionSession> registerSharedSession(std::string key, kj::String route,
      std::string incarnation, uint64_t generation, uint64_t fencedSession);
  void rememberSharedRoute(std::string key, uint64_t session);
  void forgetSharedRoute(std::string_view route, uint64_t session);
  void forgetSharedExecution(uint64_t session, const std::weak_ptr<NativeRpcSession>& expected);
  using SharedRoutes = std::list<std::string>;
  struct SharedExecution {
    NativeExecutionEndpoint endpoint;
    std::shared_ptr<NativeRpcSession> socket;
    SharedRoutes routes;
    size_t routeBytes = 0;
  };
  struct SharedRoute {
    uint64_t session;
    SharedRoutes::iterator recent;
  };
  static constexpr size_t SHARED_ROUTE_BYTES_PER_SESSION = 16 * 1024;
  // Include both index and LRU list nodes in the estimate, including allocator
  // overhead. The string backing each index key is owned by the live session.
  static constexpr size_t SHARED_ROUTE_OVERHEAD = 128;
  static size_t sharedRouteBytes(const std::string& key) {
    return key.capacity() + 1 + SHARED_ROUTE_OVERHEAD;
  }
  std::map<uint64_t, SharedExecution> sharedExecutions;
  std::map<std::string_view, SharedRoute, std::less<>> sharedSessionRoutes;
  struct PendingRegistration {
    kj::PromiseFulfillerPair<ExecutionSession> signal = kj::newPromiseAndFulfiller<ExecutionSession>();
    kj::ForkedPromise<ExecutionSession> result = signal.promise.fork();
    kj::Own<NativeExecutionByteCredit> bytes;
    kj::Canceler registration;
    size_t waiters = 0;
  };
  // A fence must never join a registration that can still name that session.
  std::map<std::pair<std::string, uint64_t>, std::shared_ptr<PendingRegistration>> pendingSharedSessions;
  void taskFailed(kj::Exception&&) override {}
  static bool traceNativeSessions() {
    static const bool enabled = std::getenv("COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST") != nullptr;
    return enabled;
  }
  kj::TaskSet tasks;
};

// An ordinary invocation's RPC export keeps its connection alive through its existing drain.
// Durable objects report drain independently over the generation's parent socket.
class ThreadedBudgetLifetime final: public v1::rpc::InvocationBudgetLifetime::Server {
public:
  ThreadedBudgetLifetime(std::shared_ptr<NativeRpcSession> connection, capnp::Capability::Client token)
      : connection(std::move(connection)), token(kj::mv(token)) {}
private:
  std::shared_ptr<NativeRpcSession> connection;
  capnp::Capability::Client token;
};

class NativeLeaseControl final: public v1::rpc::NativeLeaseControl::Server {
public:
  NativeLeaseControl(std::shared_ptr<RequestLease> lease, std::shared_ptr<const ProcessCall> call,
      kj::Own<kj::PromiseFulfiller<void>> released)
      : lease(std::move(lease)), call(std::move(call)), released(kj::mv(released)) {}
  ~NativeLeaseControl() noexcept(false) {
    if (released->isWaiting()) released->fulfill();
  }
  kj::Promise<void> whenEnded(WhenEndedContext) override {
    return lease->whenClosed().then([call = call]() -> kj::Promise<void> {
      if (call->upgradedToWebSocket) return kj::NEVER_DONE;
      return kj::READY_NOW;
    });
  }
private:
  std::shared_ptr<RequestLease> lease;
  std::shared_ptr<const ProcessCall> call;
  kj::Own<kj::PromiseFulfiller<void>> released;
};

// Match the child's registry identity before the child chooses a loop. The
// prefix carries only this fingerprint, never any descriptor fields.
static kj::String ordinaryRoutingKey(capnp::JsonCodec& codec, capnp::JsonValue::Reader descriptor) {
  auto plan = json::field(descriptor, "rootPlan");
  auto selection = json::field(descriptor, "rootSelection");
  auto fingerprint = json::field(plan, "versionFingerprint");
  KJ_REQUIRE(fingerprint.isString(), "missing ordinary Worker revision");
  auto identity = kj::str(
      codec.encodeRaw(json::field(descriptor, "workerId")), "\n",
      codec.encodeRaw(json::field(descriptor, "versionId")), "\n",
      codec.encodeRaw(json::field(descriptor, "definitionHash")), "\n",
      codec.encodeRaw(fingerprint), "\n",
      codec.encodeRaw(json::field(selection, "durableObjectBindings")), "\n",
      codec.encodeRaw(json::field(descriptor, "nativeNamespaces")));
  return kj::str(sha256Hex(std::string_view(identity.begin(), identity.size())).c_str());
}

void RuntimeConnection::forgetSharedRoute(std::string_view route, uint64_t session) {
  auto at = sharedSessionRoutes.find(route);
  if (at == sharedSessionRoutes.end() || at->second.session != session) return;
  auto& execution = sharedExecutions.at(session);
  const auto recent = at->second.recent;
  sharedSessionRoutes.erase(at);
  execution.routeBytes -= sharedRouteBytes(*recent);
  execution.routes.erase(recent);
}

void RuntimeConnection::rememberSharedRoute(std::string key, uint64_t session) {
  if (auto old = sharedSessionRoutes.find(key); old != sharedSessionRoutes.end())
    forgetSharedRoute(key, old->second.session);
  auto& execution = sharedExecutions.at(session);
  auto &routes = execution.routes;
  routes.push_front(std::move(key));
  auto rollback = kj::defer([&] { routes.pop_front(); });
  const auto bytes = sharedRouteBytes(routes.front());
  if (bytes > SHARED_ROUTE_BYTES_PER_SESSION) return;
  while (execution.routeBytes + bytes > SHARED_ROUTE_BYTES_PER_SESSION) {
    forgetSharedRoute(routes.back(), session);
  }
  KJ_ASSERT(sharedSessionRoutes.emplace(routes.front(), SharedRoute{session, routes.begin()}).second);
  execution.routeBytes += bytes;
  rollback.cancel();
}

kj::Promise<std::shared_ptr<NativeRpcSession>> RuntimeConnection::findSharedSession(
    std::string key, kj::String route, uint64_t generation, uint64_t fencedSession) {
  auto incarnation = executionIncarnation();
  if (incarnation.empty() || sharedRetiring) co_return std::shared_ptr<NativeRpcSession>{};
  key = incarnation + "\n" + key;
  if (auto found = sharedSessionRoutes.find(key); found != sharedSessionRoutes.end() && found->second.session != fencedSession) {
    auto& execution = sharedExecutions.at(found->second.session);
    if (!execution.socket->isDraining()) {
      auto& routes = execution.routes;
      routes.splice(routes.begin(), routes, found->second.recent);
      co_return execution.socket;
    }
    if (threadedDurable) co_return ExecutionSession{};
  }
  auto registration = std::pair(key, fencedSession);
  std::shared_ptr<PendingRegistration> pending;
  if (auto opening = pendingSharedSessions.find(registration); opening != pendingSharedSessions.end()) {
    traceSharedTransport("registration-join");
    pending = opening->second;
  } else {
    pending = std::make_shared<PendingRegistration>();
    pending->bytes = kj::heap<NativeExecutionByteCredit>(sharedMemory, NativeExecutionBytes::REGISTRATION,
        1024 + 4 * key.size() + route.size());
    if (!pending->bytes->isAcquired())
      kj::throwRecoverableException(tagRpcError(KJ_EXCEPTION(OVERLOADED, "node registration memory"), NATIVE_NODE_CAPACITY));
    KJ_ASSERT(pendingSharedSessions.emplace(registration, pending).second);
    auto clear = [this, registration, pending] {
      auto current = pendingSharedSessions.find(registration);
      if (current != pendingSharedSessions.end() && current->second == pending)
        pendingSharedSessions.erase(current);
      pending->bytes = nullptr;
    };
    tasks.add(pending->registration.wrap(
        registerSharedSession(std::move(key), kj::mv(route), incarnation, generation, fencedSession))
        .then([clear, pending](ExecutionSession socket) {
      clear();
      pending->signal.fulfiller->fulfill(std::move(socket));
    }, [clear, pending](kj::Exception&& error) {
      clear();
      pending->signal.fulfiller->reject(kj::mv(error));
    }));
  }
  ++pending->waiters;
  auto withdraw = kj::defer([&] {
    if (--pending->waiters != 0) return;
    auto current = pendingSharedSessions.find(registration);
    if (current != pendingSharedSessions.end() && current->second == pending) {
      pendingSharedSessions.erase(current);
      pending->registration.cancel("the last native registration waiter withdrew");
    }
  });
  auto socket = co_await pending->result.addBranch();
  if (sharedRetiring || executionIncarnation() != incarnation) co_return ExecutionSession{};
  co_return socket;
}

kj::Promise<std::shared_ptr<NativeRpcSession>> RuntimeConnection::registerSharedSession(
    std::string key, kj::String route, std::string incarnation, uint64_t generation, uint64_t fencedSession) {
  auto credit = kj::heap<InvocationSocketCredit>(nativeSockets, InvocationSocket::NATIVE);
  if (!credit->isAcquired())
    kj::throwRecoverableException(tagRpcError(KJ_EXCEPTION(OVERLOADED, "node descriptors"), NATIVE_NODE_CAPACITY));
  auto socket = NativeRpcSession::create(*deferredDeletes);
  NativeExecutionEndpoint endpoint{};
  try {
    if (threadedDurable) {
      if (const auto* gate = std::getenv("COWORKERD_NATIVE_SHARED_HOLD_REGISTRATION_FOR_TEST");
          gate && access(gate, F_OK) == 0) {
        traceSharedTransport("registration-held");
        const auto deadline = timer->now() + 5 * kj::SECONDS;
        do {
          KJ_REQUIRE(timer->now() < deadline, "native shared registration test gate timed out");
          co_await timer->afterDelay(5 * kj::MILLISECONDS);
        } while (access(gate, F_OK) == 0);
      }
    }
    // Registration can be shared by callers with different deadlines. Each
    // caller withdraws independently, and the last withdrawal closes it.
    const auto limit = timer->now() + (threadedDurable ? 6 * kj::SECONDS : REQUEST_DRAIN_LIMIT);
    auto stream = co_await timer->timeoutAt(limit, connectNative(kj::mv(credit)));
    auto memory = kj::heap<NativeExecutionByteCredit>(sharedMemory, NativeExecutionBytes::SESSION,
        nativeEndpointBytes(KJ_REQUIRE_NONNULL(stream->getFd())));
    if (!memory->isAcquired())
      kj::throwRecoverableException(tagRpcError(KJ_EXCEPTION(OVERLOADED, "node native session memory"), NATIVE_NODE_CAPACITY));
    socket->setStream(kj::mv(stream).attach(kj::mv(memory)));
    capnp::ReaderOptions options;
    options.traversalLimitInWords = (64ull << 20) / sizeof(capnp::word);
    const NativeExecutionEndpoint requested{0, std::move(incarnation), generation, 0, 0, 0};
    traceSharedTransport("register");
    const auto fenced = sharedExecutions.find(fencedSession);
    const auto excluded = !threadedDurable && fenced != sharedExecutions.end()
        ? fenced->second.endpoint.executionOwner : 0;
    const auto excludedIncarnation = excluded == 0 ? 0 : fenced->second.endpoint.executionIncarnation;
    auto confirmed = co_await timer->timeoutAt(limit, socket->registerExecution(
        options, processIdentity.c_str(), requested, route, threadedDurable, excluded, excludedIncarnation));
    if (confirmed == kj::none || sharedRetiring || executionIncarnation() != requested.nodeIncarnation)
      co_return std::shared_ptr<NativeRpcSession>{};
    auto& registration = KJ_ASSERT_NONNULL(confirmed);
    endpoint = std::move(registration.endpoint);
    // Durable registration binds the exact route again, even if the owner
    // keeps its session. Ordinary registration must replace the fenced copy.
    if (!threadedDurable && endpoint.sessionIncarnation == fencedSession)
      co_return std::shared_ptr<NativeRpcSession>{};
    if (registration.reuseRegisteredSession) {
      auto existing = sharedExecutions.find(endpoint.sessionIncarnation);
      if (existing == sharedExecutions.end() || existing->second.endpoint != endpoint ||
          existing->second.socket->isDraining())
        co_return std::shared_ptr<NativeRpcSession>{};
      rememberSharedRoute(std::move(key), endpoint.sessionIncarnation);
      co_return existing->second.socket;
    }
  } catch (const kj::Exception& error) {
    const auto code = rpcFailureCode(error);
    if (code == NATIVE_NODE_CAPACITY || code == NATIVE_REGISTRATION_CAPACITY ||
        code == NATIVE_REGISTRATION_UNAVAILABLE || code == NATIVE_REGISTRATION_UNCERTAIN) throw;
    if (descriptorLimitError(error))
      kj::throwRecoverableException(tagRpcError(KJ_EXCEPTION(OVERLOADED, "node descriptors"), NATIVE_NODE_CAPACITY));
    co_return std::shared_ptr<NativeRpcSession>{};
  }
  const auto id = endpoint.sessionIncarnation;
  socket->enableBulkTransfer(sharedMemory);
  KJ_REQUIRE(sharedExecutions.emplace(id, SharedExecution{std::move(endpoint), socket, {}}).second,
      "duplicate live native execution session");
  std::weak_ptr<NativeRpcSession> expected = socket;
  tasks.add(socket->onDisconnect().then([this, id, expected] {
    if (durableBudgets) durableBudgets->cancelSessionSql(id);
    forgetSharedExecution(id, expected);
  }));
  tasks.add(socket->observeDrain([durable = threadedDurable, id, generation] {
    if (traceNativeSessions()) {
      fprintf(stderr, "[native-shared-drain-test] notified %s generation=%llu session=%llu\n",
          durable ? "durable" : "ordinary", (unsigned long long)generation, (unsigned long long)id);
    }
  }).then([this, id, expected] {
    forgetSharedExecution(id, expected);
  }, [this, id, expected](kj::Exception&&) {
    forgetSharedExecution(id, expected);
  }));
  if (!threadedDurable) {
    // Only the source loop knows whether it actually issued an Open.
    // Release an abandoned registration without risking an unread Open.
    auto expires = timer->afterDelay(REQUEST_DRAIN_LIMIT).then([this, id, expected] {
      if (auto active = expected.lock(); active && active->abandonUnopened())
        forgetSharedExecution(id, expected);
    });
    tasks.add(kj::mv(expires).exclusiveJoin(socket->whenFirstOpenSubmitted())
        .exclusiveJoin(socket->onDisconnect()).catch_([](kj::Exception&&) {}));
  }
  rememberSharedRoute(std::move(key), id);
  co_return socket;
}

void RuntimeConnection::forgetSharedExecution(uint64_t id, const std::weak_ptr<NativeRpcSession>& expected) {
  auto at = sharedExecutions.find(id);
  if (at == sharedExecutions.end() || at->second.socket != expected.lock()) return;
  while (!at->second.routes.empty()) forgetSharedRoute(at->second.routes.back(), id);
  sharedExecutions.erase(at);
}

static v1::rpc::NativeExecutionRefusal localOpenRefusal(PreExecutionRefusal refusal) {
  using Reason = v1::rpc::NativeExecutionRefusal;
  switch (refusal) {
    case PreExecutionRefusal::NONE: return Reason::UNSPECIFIED;
    case PreExecutionRefusal::CAPACITY: return Reason::CAPACITY;
    case PreExecutionRefusal::STORAGE_CLOSE_UNCONFIRMED: return Reason::STORAGE_CLOSE_UNCONFIRMED;
    case PreExecutionRefusal::UNAVAILABLE: return Reason::UNAVAILABLE;
    case PreExecutionRefusal::RETIRING: return Reason::RETIRING;
    case PreExecutionRefusal::LEASE_EXPIRED: return Reason::LEASE_EXPIRED;
    case PreExecutionRefusal::LOAD_PACKAGE_UNAVAILABLE: return Reason::LOAD_PACKAGE_UNAVAILABLE;
    case PreExecutionRefusal::LOAD_EVALUATION_FAILED: return Reason::LOAD_EVALUATION_FAILED;
    case PreExecutionRefusal::LOAD_LIMIT_EXCEEDED: return Reason::LOAD_LIMIT_EXCEEDED;
    case PreExecutionRefusal::WAL_UNAVAILABLE: return Reason::WAL_UNAVAILABLE;
    case PreExecutionRefusal::INVALID_DURABLE_ROUTE: return Reason::INVALID_DURABLE_ROUTE;
  }
  KJ_UNREACHABLE;
}

kj::Promise<v1::rpc::EventDispatcher::Client> RuntimeConnection::openThreaded(kj::String descriptor,
    std::shared_ptr<capnp::MallocMessageBuilder> nativeProps, kj::Maybe<capnp::Capability::Client> budgetLifetime,
    std::function<void()> onDispatched, std::function<void(PreExecutionRefusal, kj::StringPtr)> onRefused,
    kj::Own<kj::PromiseFulfiller<void>> ready, kj::Own<kj::PromiseFulfiller<PreExecutionRefusal>> refused,
    std::shared_ptr<ProcessCall> sqlCall, std::shared_ptr<RequestLease> lease, std::shared_ptr<const ProcessCall> call) {
  auto lifetime = shared_from_this();
  KJ_REQUIRE(deferredDeletes != nullptr);
  ExecutionSession connection;
  using Outcome = NativeOpenAttempt::Outcome;
  const auto outcomes = call->nativeOutcomes;
  auto nextAttempt = [&]() -> NativeOpenAttempt* {
    if (!outcomes) return nullptr;
    KJ_ASSERT(outcomes->openCount < outcomes->opens.size());
    return &outcomes->opens[outcomes->openCount++];
  };
  auto* attemptRecord = nextAttempt();
  bool everSubmitted = false;
  KJ_DEFER(if (attemptRecord && attemptRecord->outcome == Outcome::QUEUED)
      attemptRecord->outcome = Outcome::NOT_SENT);
  try {
    capnp::MallocMessageBuilder builder;
    capnp::JsonCodec codec;
    auto root = builder.initRoot<capnp::JsonValue>();
    codec.decodeRaw(descriptor.asArray(), root);
    kj::Maybe<kj::TimePoint> ordinaryReceiptDeadline;
    if (!threadedDurable) {
      const auto expiry = json::field(json::field(root.asReader(), "lease"), "expiresAtMonotonicMs");
      KJ_REQUIRE(expiry.isNumber() && std::isfinite(expiry.getNumber()) && expiry.getNumber() > 0,
          "missing ordinary invocation deadline");
      const auto remaining = std::clamp(expiry.getNumber() - mono(), 0.0,
          double(REQUEST_DRAIN_LIMIT / kj::MILLISECONDS));
      ordinaryReceiptDeadline = timer->now() + int64_t(remaining * 1000000) * kj::NANOSECONDS;
    }
    const bool beganDuringDrain = lease && lease->wasAbandoned();
    auto maySubmit = [&] {
      return !lease || (!lease->isClosed() &&
          (!threadedDurable || beganDuringDrain || !lease->wasAbandoned()));
    };
    kj::String invocation;
    uint64_t envelopeBytes = descriptor.size();
    if (nativeProps) {
      for (auto segment: nativeProps->getSegmentsForOutput()) envelopeBytes += segment.asBytes().size();
    }
    if (threadedDurable) {
      const auto id = json::field(root.asReader(), "invocationId");
      if (id.isString()) invocation = kj::str(id.getString());
    }
    std::shared_ptr<NativeRpcSession> shared;
    std::string sharedKey;
    kj::String sharedRoute;
    kj::Own<NativeExecutionByteCredit> waitingBytes;
    auto confirmRefusal = [&](PreExecutionRefusal reason, kj::StringPtr message = "") {
      if (attemptRecord && attemptRecord->outcome == Outcome::QUEUED) {
        attemptRecord->outcome = Outcome::NOT_SENT;
        attemptRecord->refusal = localOpenRefusal(reason);
      }
      onRefused(reason, message);
      if (refused.get() != nullptr) refused->fulfill(kj::mv(reason));
    };
    auto refuseCapacity = [&](kj::StringPtr message) {
      confirmRefusal(PreExecutionRefusal::CAPACITY, message);
      kj::throwRecoverableException(KJ_EXCEPTION(OVERLOADED, message));
    };
    auto refuseEndedLease = [&]() {
      const kj::StringPtr reason = "request ended before native execution submission";
      confirmRefusal(PreExecutionRefusal::LEASE_EXPIRED, reason);
      return tagRpcError(KJ_EXCEPTION(DISCONNECTED, reason), "LEASE_EXPIRED");
    };
    auto refuseRegistrationDeadline = [&]() {
      confirmRefusal(PreExecutionRefusal::UNAVAILABLE, "copy-lease-timeout");
      return tagRpcError(KJ_EXCEPTION(DISCONNECTED, "copy-lease-timeout"), "PROCESS_UNAVAILABLE");
    };
    auto recordAdmissionRefusal = [&](kj::StringPtr resource) {
      fprintf(stderr, "[durable-admission] {\"invocationId\":\"%s\",\"resource\":\"%s\"}\n",
          escape(invocation.cStr()).c_str(), resource.cStr());
    };
    auto findShared = [&](uint64_t fencedSession = 0) -> kj::Promise<ExecutionSession> {
      if (!maySubmit()) throw refuseEndedLease();
      KJ_IF_SOME(deadline, ordinaryReceiptDeadline) {
        if (timer->now() >= deadline) throw refuseRegistrationDeadline();
      }
      auto registration = findSharedSession(sharedKey, kj::str(sharedRoute), call->generation, fencedSession);
      KJ_IF_SOME(deadline, ordinaryReceiptDeadline) {
        registration = kj::mv(registration).exclusiveJoin(timer->atTime(deadline).then([]() -> ExecutionSession {
          throw tagRpcError(KJ_EXCEPTION(DISCONNECTED, "native registration deadline expired"),
              "NATIVE_REGISTRATION_DEADLINE");
        }));
      }
      if (lease) {
        registration = kj::mv(registration).exclusiveJoin(lease->whenPendingCallInterrupted().then(
            [this]() -> kj::Promise<ExecutionSession> {
          traceSharedTransport("registration-wait-canceled");
          return tagRpcError(
              KJ_EXCEPTION(DISCONNECTED, "request ended before native execution submission"), "LEASE_EXPIRED");
        }));
      }
      try {
        co_return co_await registration;
      } catch (const kj::Exception& error) {
        auto code = rpcFailureCode(error);
        if (code == "LEASE_EXPIRED") throw refuseEndedLease();
        if (code == "NATIVE_REGISTRATION_DEADLINE") throw refuseRegistrationDeadline();
        if (code == NATIVE_REGISTRATION_UNAVAILABLE) {
          confirmRefusal(PreExecutionRefusal::UNAVAILABLE, error.getDescription());
          throw tagRpcError(error.clone(), "PROCESS_UNAVAILABLE");
        }
        if (code == NATIVE_REGISTRATION_UNCERTAIN) {
          if (attemptRecord) attemptRecord->outcome = Outcome::UNCERTAIN;
          throw;
        }
        if (code != NATIVE_NODE_CAPACITY && code != NATIVE_REGISTRATION_CAPACITY) throw;
        if (threadedDurable) recordAdmissionRefusal(error.getDescription());
        refuseCapacity(error.getDescription());
      }
      co_return ExecutionSession{};
    };
    const auto loadCheck = json::field(root.asReader(), "loadCheck");
    const auto trial = json::field(root.asReader(), "trial");
    const bool preparation = trial.isBoolean() && trial.getBoolean();
    const bool sharedSql = sqlCall != nullptr;
    const bool alarm = json::field(root.asReader(), "durableAlarm").isObject();
    const bool socketEvent = json::field(root.asReader(), "durableSocket").isObject();
    {
      auto raw = root.asReader();
      kj::String route;
      kj::String key;
      if (threadedDurable) {
        auto durable = json::field(raw, "durableTestRoute");
        route = codec.encodeRaw(durable);
        key = kj::str(codec.encodeRaw(json::field(durable, "namespaceId")), "\n",
            codec.encodeRaw(json::field(durable, "objectId")), "\n",
            codec.encodeRaw(json::field(durable, "dataEpoch")), "\n",
            codec.encodeRaw(json::field(durable, "shardEpoch")), "\n",
            codec.encodeRaw(json::field(durable, "openId")), "\n",
            codec.encodeRaw(json::field(durable, "definition")));
      } else {
        route = ordinaryRoutingKey(codec, raw);
        key = kj::str(route);
      }
      sharedKey.assign(key.begin(), key.size());
      sharedRoute = kj::mv(route);
      waitingBytes = kj::heap<NativeExecutionByteCredit>(sharedMemory, NativeExecutionBytes::WAITER,
          1024 + 2 * envelopeBytes + sharedKey.size() + sharedRoute.size());
      if (!waitingBytes->isAcquired()) {
        if (threadedDurable) recordAdmissionRefusal("node-waiter-memory");
        refuseCapacity("node waiter memory");
      }
      shared = co_await findShared();
      if (!maySubmit()) throw refuseEndedLease();
      if (shared) connection = shared;
      else waitingBytes = nullptr;
    }
    if (shared && !preparation) {
      if (const auto* fixture = std::getenv("COWORKERD_NATIVE_SHARED_HOLD_OPEN_FOR_TEST")) {
        auto gate = kj::str(fixture, threadedDurable ? ".durable" : ".ordinary");
        if (access(gate.cStr(), F_OK) == 0) {
          fprintf(stderr, "[native-shared-rotation-test] queued %s generation=%llu\n",
              call->invocationId.c_str(), (unsigned long long)call->generation);
          const auto deadline = timer->now() + 5 * kj::SECONDS;
          do {
            KJ_REQUIRE(timer->now() < deadline, "native shared rotation test gate timed out");
            co_await timer->afterDelay(5 * kj::MILLISECONDS);
          } while (access(gate.cStr(), F_OK) == 0);
        }
      }
    }
    auto refuseOwner = [&](kj::StringPtr reason, PreExecutionRefusal refusal = PreExecutionRefusal::UNAVAILABLE) {
      confirmRefusal(refusal, reason);
      kj::throwRecoverableException(tagRpcError(
          KJ_EXCEPTION(DISCONNECTED, reason), "PROCESS_UNAVAILABLE"));
    };
    if (!threadedDurable && !sharedRetiring && shared && shared->isDraining()) {
      // Release the old owner before parking a request behind its join.
      connection.reset();
      shared.reset();
      shared = co_await findShared();
      connection = shared;
    }
    if (shared && shared->isDraining()) {
      if (traceNativeSessions()) {
        fprintf(stderr, "[native-shared-drain-test] blocked %s generation=%llu invocation=%s\n",
            threadedDurable ? "durable" : "ordinary", (unsigned long long)call->generation,
            call->invocationId.c_str());
      }
      refuseOwner("shared execution session is draining", PreExecutionRefusal::RETIRING);
    }
    if (sharedRetiring)
      refuseOwner("shared execution generation is retiring", PreExecutionRefusal::RETIRING);
    if (!shared)
      refuseOwner("native execution owner unavailable before submission");
    uint64_t budgetTicket = 0;
    bool ticketSubmitted = false;
    auto cancelBudget = kj::defer([&] {
      if (budgetTicket != 0 && !ticketSubmitted) durableBudgets->finish(budgetTicket);
    });
    bool reselected = false;
    const char* openKind = sharedSql ? "sql" : alarm ? "alarm" : socketEvent ? "socket"
        : loadCheck.isBoolean() && loadCheck.getBoolean() ? "load-check" : preparation ? "trial" : "application";
    for (;;) {
      if (!maySubmit()) throw refuseEndedLease();
      KJ_IF_SOME(deadline, ordinaryReceiptDeadline) {
        if (timer->now() >= deadline) throw refuseRegistrationDeadline();
      }
      KJ_REQUIRE(!sqlCall || !sqlCall->sqlClientGone, "SQL client disconnected before native execution submission");
      // Charge the copied invocation envelope, framing, and RPC question before
      // Cap'n Proto builds the request, including for a fenced resubmission.
      const auto openBytes = envelopeBytes + (4ull << 10);
      std::shared_ptr<NativeRpcSession::OpenWriteCredit> openCredit;
      try {
        openCredit = connection->reserveOpenWrite(sharedMemory, openBytes);
      } catch (const kj::Exception& error) {
        if (error.getType() == kj::Exception::Type::OVERLOADED) {
          if (threadedDurable) recordAdmissionRefusal("node-open-memory");
          confirmRefusal(PreExecutionRefusal::CAPACITY, error.getDescription());
        }
        throw;
      }
      capnp::Capability::Client budgetToken = nullptr;
      KJ_IF_SOME(token, budgetLifetime) {
        if (threadedDurable) {
          KJ_REQUIRE(durableBudgets != nullptr && durableBudgets->connected, "durable budget channel disconnected");
          KJ_REQUIRE(durableBudgets->nextTicket != 0, "durable budget ticket overflow");
          budgetTicket = durableBudgets->nextTicket++;
          KJ_ASSERT(durableBudgets->tokens.emplace(budgetTicket, capnp::Capability::Client(token)).second);
        } else {
          budgetToken = kj::heap<ThreadedBudgetLifetime>(connection, capnp::Capability::Client(token));
        }
      }
      auto invocationId = json::field(root.asReader(), "invocationId");
      KJ_REQUIRE(invocationId.isString(), "native execution preview needs an invocation identity");
      kj::Maybe<capnp::AnyPointer::Reader> props;
      if (nativeProps) props = nativeProps->getRoot<capnp::AnyPointer>().asReader();
      kj::Maybe<v1::rpc::NativeLeaseControl::Client> nativeLease;
      kj::Promise<void> ordinaryLeaseReleased = kj::NEVER_DONE;
      if (lease && !threadedDurable) {
        auto release = kj::newPromiseAndFulfiller<void>();
        nativeLease = v1::rpc::NativeLeaseControl::Client(
            kj::heap<NativeLeaseControl>(lease, call, kj::mv(release.fulfiller)));
        ordinaryLeaseReleased = kj::mv(release.promise);
      }
      NativeExecutionEndpoint endpoint{};
      uint64_t sequence = 0;
      auto traceOpen = [&](const char* phase) {
        if (!traceNativeSessions()) return;
        fprintf(stderr, "[native-shared-test] {\"phase\":\"%s\",\"kind\":\"%s\",\"role\":\"%s\","
            "\"invocationId\":\"%s\",\"generation\":%llu,\"owner\":%llu,\"session\":%llu,\"sequence\":%llu,"
            "\"budgetTicket\":%llu}\n",
            phase, openKind, threadedDurable ? "durable" : "ordinary", escape(invocationId.getString().cStr()).c_str(),
            (unsigned long long)endpoint.processGeneration, (unsigned long long)endpoint.executionOwner,
            (unsigned long long)endpoint.sessionIncarnation, (unsigned long long)sequence,
            (unsigned long long)budgetTicket);
      };
      // After the send boundary, only a validated reply can establish a refusal or preparation.
      // Keep observing it independently of the caller's wait.
      auto settleAttempt = kj::defer([outcomes, attemptRecord] {
        if (attemptRecord && attemptRecord->outcome == Outcome::PENDING_RECEIPT)
          attemptRecord->outcome = Outcome::UNCERTAIN;
      });
      auto submitted = connection->prepareOpen(invocationId.getString(), descriptor, props,
          kj::mv(budgetToken), budgetTicket, kj::mv(nativeLease), !threadedDurable && call->ordinaryCpuHeadroom,
          !threadedDurable && reselected)
          .send([&](const NativeExecutionAttempt& attempt) {
        endpoint = attempt.endpoint;
        sequence = attempt.sequence;
        if (sqlCall) {
          KJ_REQUIRE(budgetTicket != 0, "shared SQL must have a durable budget ticket");
          if (!durableBudgets->reserveSql(budgetTicket, attempt, sharedMemory))
            refuseCapacity("native SQL cancellation memory");
          auto identified = std::make_shared<NativeExecutionAttempt>(
              NativeExecutionAttempt{endpoint, kj::str(attempt.invocationId), sequence});
          sqlCall->closeSqlInput = [runtime = weak_from_this(), ticket = budgetTicket, identified,
              session = std::weak_ptr<NativeRpcSession>(connection)] {
            auto owner = runtime.lock();
            if (!owner || !owner->durableBudgets->cancelSql(ticket)) return;
            if (auto pending = session.lock()) {
              auto cancel = NativeExecutionAttempt{
                identified->endpoint, kj::str(identified->invocationId), identified->sequence};
              owner->tasks.add(pending->cancelAttempt(kj::mv(cancel)).ignoreResult().catch_([](kj::Exception&&) {}));
            }
          };
        }
        everSubmitted = true;
        onDispatched();
        // A submitted ticket can be returned by the child or by generation
        // failure. An uncertain session outcome cannot refund it at the node.
        ticketSubmitted = true;
        traceOpen("submitted");
        if (attemptRecord) {
          *attemptRecord = {Outcome::PENDING_RECEIPT, v1::rpc::NativeExecutionRefusal::UNSPECIFIED,
              endpoint.executionOwner, endpoint.executionIncarnation, endpoint.sessionIncarnation, sequence,
              openBytes};
        }
      });
      auto cancelPendingSql = kj::defer([&] {
        if (sqlCall) sqlCall->sqlClientDisconnected();
      });
      if (sqlCall) {
        // Observe an exact reply even if the local caller drops its wait.
        submitted = kj::mv(submitted).then([registry = durableBudgets, ticket = budgetTicket](
            NativeExecutionOpenResult opened) {
          if (opened.is<NativeExecutionPrepared>()) {
            KJ_REQUIRE(opened.get<NativeExecutionPrepared>().budgetAccepted,
                "durable execution did not accept its SQL budget ticket");
            registry->acknowledgeSql(ticket);
          } else {
            registry->finish(ticket);
          }
          return opened;
        });
      }
      auto cancelWatch = std::make_shared<kj::Canceler>();
      // A canceled caller used to close its dedicated socket while a durable
      // dispatcher was pending. Carry that cancellation only until the
      // receipt. A prepared durable event keeps its own lifetime.
      if (lease && (!threadedDurable || (!sqlCall && !alarm))) {
        auto ends = threadedDurable ? lease->whenPendingCallInterrupted() : lease->whenClosed();
        auto shouldCancel = kj::mv(ends).then([] { return true; })
            .exclusiveJoin(connection->onDisconnect().then([] { return false; }));
        // A live owner holds the lease capability through attempt settlement.
        // Its release only stops cancellation and carries no execution proof.
        if (!threadedDurable) {
          shouldCancel = kj::mv(shouldCancel).exclusiveJoin(
              kj::mv(ordinaryLeaseReleased).then([] { return false; }));
        }
        auto cancel = kj::mv(shouldCancel).then(
            [session = std::weak_ptr<NativeRpcSession>(connection),
            attempt = NativeExecutionAttempt{endpoint, kj::str(invocationId.getString()), sequence},
            weak = std::weak_ptr<const ProcessCall>(call)](bool ended) mutable -> kj::Promise<void> {
          if (!ended) return kj::READY_NOW;
          auto active = session.lock();
          if (auto call = weak.lock(); call && call->upgradedToWebSocket) return kj::READY_NOW;
          if (active) return active->cancelAttempt(kj::mv(attempt)).ignoreResult();
          return kj::READY_NOW;
        });
        tasks.add(cancelWatch->wrap(kj::mv(cancel)).catch_([](kj::Exception&&) {})
            .attach(std::shared_ptr<RequestLease>(lease), std::shared_ptr<kj::Canceler>(cancelWatch)));
      }
      // A caller dropping its wait cannot abandon the Cap'n Proto question. The
      // independent cancel request or session teardown settles the attempt.
      auto reply = kj::newPromiseAndFulfiller<NativeExecutionOpenResult>();
      auto& waiter = *reply.fulfiller;
      auto receiptWatch = threadedDurable ? cancelWatch : nullptr;
      tasks.add(submitted.then([&waiter, attemptRecord, budgetTicket, receiptWatch](NativeExecutionOpenResult result) {
        if (receiptWatch) receiptWatch->cancel("the durable open receipt arrived");
        if (attemptRecord) {
          if (result.is<NativeExecutionRefused>()) {
            attemptRecord->outcome = Outcome::REFUSED;
            attemptRecord->refusal = result.get<NativeExecutionRefused>().reason;
          } else {
            attemptRecord->outcome = budgetTicket == 0 || result.get<NativeExecutionPrepared>().budgetAccepted
                ? Outcome::PREPARED : Outcome::UNCERTAIN;
          }
        }
        if (waiter.isWaiting()) waiter.fulfill(kj::mv(result));
      }, [&waiter, connection, openCredit, attemptRecord, receiptWatch](kj::Exception&& error) {
        if (receiptWatch) receiptWatch->cancel("the durable open ended");
        if (attemptRecord) attemptRecord->outcome = Outcome::UNCERTAIN;
        if (error.getType() == kj::Exception::Type::DISCONNECTED && connection->queuedWriteBytes() != 0)
          connection->retainFailedOpen(kj::mv(openCredit->node), kj::mv(openCredit->session));
        if (waiter.isWaiting()) waiter.reject(kj::mv(error));
      }).then([connection] {
        // A Return can arrive while the enclosing write batch still owns the
        // request builder. Keep the charge until that active write settles.
        return connection->whenActiveWriteFinishes();
      }).attach(kj::mv(reply.fulfiller), std::move(openCredit), kj::mv(settleAttempt)));
      auto receipt = kj::mv(reply.promise);
      KJ_IF_SOME(deadline, ordinaryReceiptDeadline) {
        // Submission has happened. Timing out this caller's wait does not
        // prove refusal or discard the independent receipt observer.
        receipt = timer->timeoutAt(deadline, kj::mv(receipt));
      }
      auto opened = co_await receipt;
      if (opened.is<NativeExecutionRefused>()) {
        cancelPendingSql.cancel();
        cancelWatch->cancel("native execution was refused");
        const auto& denial = opened.get<NativeExecutionRefused>();
        using Reason = v1::rpc::NativeExecutionRefusal;
        traceOpen(denial.reason == Reason::FENCED ? "fenced"
            : denial.reason == Reason::RETIRING ? "retiring" : "refused");
        if (budgetTicket != 0) {
          durableBudgets->finish(budgetTicket);
          budgetTicket = 0;
        }
        ticketSubmitted = false;
        if (denial.reason == Reason::CAPACITY) {
          using Owner = v1::rpc::NativeResourceOwner;
          using Resource = v1::rpc::NativeResource;
          const char* name = denial.resource == Resource::DESCRIPTORS ? "descriptors"
              : denial.resource == Resource::THREADS ? "threads"
              : denial.owner == Owner::COPY && denial.resource == Resource::ADDRESS_SPACE ? "copy-address-space"
              : denial.owner == Owner::COPY && denial.resource == Resource::MEMORY ? "copy-memory"
              : denial.resource == Resource::ADDRESS_SPACE ? "address-space"
              : denial.resource == Resource::ENVELOPE ? "native-open-envelope"
              : denial.resource == Resource::WAL_ENTRIES ? "wal-home"
              : denial.resource == Resource::RESIDENT_OBJECTS ? "resident-target"
              : denial.owner == Owner::MAILBOX ? "mailbox-bytes" : "memory";
          if (threadedDurable) recordAdmissionRefusal(name);
          if (!threadedDurable && denial.owner == Owner::PROCESS &&
              (denial.resource == Resource::MEMORY || denial.resource == Resource::DESCRIPTORS))
            refuseCapacity(denial.resource == Resource::MEMORY ? ORDINARY_PROCESS_MEMORY_REFUSAL
                : "ordinary admission resource unavailable: descriptors");
          refuseCapacity(name);
        }
        if (denial.reason == Reason::LEASE_EXPIRED) {
          confirmRefusal(PreExecutionRefusal::LEASE_EXPIRED, "durable routing lease expired before dispatch");
          kj::throwRecoverableException(tagRpcError(
              KJ_EXCEPTION(OVERLOADED, "durable routing lease expired before dispatch"), "LEASE_EXPIRED"));
        }
        if (denial.reason == Reason::STORAGE_CLOSE_UNCONFIRMED) {
          confirmRefusal(PreExecutionRefusal::STORAGE_CLOSE_UNCONFIRMED);
          kj::throwRecoverableException(tagRpcError(
              KJ_EXCEPTION(DISCONNECTED, "durable storage close is unconfirmed"), "DO_UNAVAILABLE"));
        }
        const auto durableRefusal = [&] {
          switch (denial.reason) {
            case Reason::LOAD_PACKAGE_UNAVAILABLE: return PreExecutionRefusal::LOAD_PACKAGE_UNAVAILABLE;
            case Reason::LOAD_EVALUATION_FAILED: return PreExecutionRefusal::LOAD_EVALUATION_FAILED;
            case Reason::LOAD_LIMIT_EXCEEDED: return PreExecutionRefusal::LOAD_LIMIT_EXCEEDED;
            case Reason::WAL_UNAVAILABLE: return PreExecutionRefusal::WAL_UNAVAILABLE;
            case Reason::INVALID_DURABLE_ROUTE: return PreExecutionRefusal::INVALID_DURABLE_ROUTE;
            default: return PreExecutionRefusal::NONE;
          }
        }();
        if (durableRefusal != PreExecutionRefusal::NONE) {
          // An empty home can start draining when its refused Open settles.
          // Require registration to resolve the route again for WAL retry.
          if (durableRefusal == PreExecutionRefusal::WAL_UNAVAILABLE) {
            forgetSharedRoute(endpoint.nodeIncarnation + "\n" + sharedKey, endpoint.sessionIncarnation);
          }
          confirmRefusal(durableRefusal);
          const auto contract = durableStartRefusalContract(durableRefusal);
          kj::throwRecoverableException(tagRpcError(KJ_EXCEPTION(FAILED, contract.reason), contract.code));
        }
        if (denial.reason == Reason::FENCED || denial.reason == Reason::RETIRING) {
          forgetSharedRoute(endpoint.nodeIncarnation + "\n" + sharedKey, endpoint.sessionIncarnation);
        }
        // Only a matching FENCED receipt proves this attempt never entered
        // the owner. Reuse the live lease in the same process and membership
        // generation with a fresh connection and wire attempt.
        if (denial.reason == Reason::FENCED && !reselected &&
            maySubmit() && executionIncarnation() == endpoint.nodeIncarnation) {
          if (!threadedDurable) {
            connection.reset();
            shared.reset();
          }
          attemptRecord = nextAttempt();
          auto next = co_await findShared(endpoint.sessionIncarnation);
          if (sharedRetiring) refuseOwner("shared execution generation is retiring", PreExecutionRefusal::RETIRING);
          if (next && maySubmit() &&
              executionIncarnation() == endpoint.nodeIncarnation) {
            shared = std::move(next);
            connection = shared;
            reselected = true;
            continue;
          }
        }
        if (denial.reason == Reason::RETIRING)
          refuseOwner("shared execution generation is retiring", PreExecutionRefusal::RETIRING);
        refuseOwner(denial.reason == Reason::FENCED ? "shared execution route fenced before dispatch"
            : "shared execution owner refused before dispatch");
      }
      auto& prepared = opened.get<NativeExecutionPrepared>();
      KJ_REQUIRE(budgetTicket == 0 || prepared.budgetAccepted, "durable execution did not accept its budget ticket");
      KJ_REQUIRE(!sqlCall || !sqlCall->sqlClientGone, "SQL client disconnected before native application entry");
      cancelPendingSql.cancel();
      traceOpen("prepared");
      call->noteNativeAdmitted();
      if (refused.get() != nullptr) refused->fulfill(PreExecutionRefusal::NONE);
      ready->fulfill();
      co_return kj::mv(prepared.dispatcher);
    }
  } catch (const kj::Exception& error) {
    if (!everSubmitted && call->onNeverSent) call->onNeverSent();
    if (refused.get() != nullptr && refused->isWaiting()) refused->fulfill(PreExecutionRefusal::NONE);
    if (ready->isWaiting()) ready->reject(error.clone());
    throw;
  }
}

// The identity of an executable file as stat() sees it; content hashes are keyed by it.
struct BinarySignature {
  uint64_t device = 0, inode = 0, size = 0;
  int64_t modifiedNs = 0, changedNs = 0;
  bool valid = false;
  bool operator==(const BinarySignature&) const = default;
  std::string key() const {
    if (!valid) return {};
    std::ostringstream out;
    out << device << ':' << inode << ':' << size << ':' << modifiedNs << ':' << changedNs;
    return out.str();
  }
};
BinarySignature signatureOf(const struct stat& info) {
  BinarySignature value;
  value.device = info.st_dev; value.inode = info.st_ino; value.size = uint64_t(info.st_size);
#ifdef __APPLE__
  value.modifiedNs = int64_t(info.st_mtimespec.tv_sec) * 1000000000 + info.st_mtimespec.tv_nsec;
  value.changedNs = int64_t(info.st_ctimespec.tv_sec) * 1000000000 + info.st_ctimespec.tv_nsec;
#else
  value.modifiedNs = int64_t(info.st_mtim.tv_sec) * 1000000000 + info.st_mtim.tv_nsec;
  value.changedNs = int64_t(info.st_ctim.tv_sec) * 1000000000 + info.st_ctim.tv_nsec;
#endif
  value.valid = true;
  return value;
}
BinarySignature statSignature(const std::string& path) {
  struct stat info;
  if (::stat(path.c_str(), &info) != 0) return {};
  return signatureOf(info);
}
// SHA-256 of executables on one background thread: a workerd binary is ~140 MB, too much
// for the event loop. Each file is hashed through the descriptor it was opened with, and the
// digest is stored under that descriptor's signature, so a replaced file is never mislabelled.
class BinaryHasher {
public:
  ~BinaryHasher() {
    { std::lock_guard lock(mutex); stopping = true; }
    wake.notify_all();
    if (worker.joinable()) worker.join();
    for (const auto& job : jobs) if (job.fd >= 0) ::close(job.fd);
  }
  void request(const std::string& path, const BinarySignature& expected) {
    if (!expected.valid) return;
    const auto key = expected.key();
    std::lock_guard lock(mutex);
    if (results.count(key) || queued.count(key) || stopping) return;
    queued.insert(key);
    jobs.push_back({path, key});
    if (!worker.joinable()) worker = std::thread([this] { loop(); });
    wake.notify_one();
  }
  // The same through a descriptor the Server opened (the workerd file a generation runs), so the
  // digest is of exactly that file even if the path is replaced meanwhile. The descriptor is duplicated.
  void request(int fd, const BinarySignature& expected) {
    if (!expected.valid || fd < 0) return;
    const auto key = expected.key();
    std::lock_guard lock(mutex);
    if (results.count(key) || queued.count(key) || stopping) return;
    const int copy = fcntl(fd, F_DUPFD_CLOEXEC, 10);
    if (copy < 0) return;
    queued.insert(key);
    jobs.push_back({{}, key, copy});
    if (!worker.joinable()) worker = std::thread([this] { loop(); });
    wake.notify_one();
  }
  std::string lookup(const BinarySignature& value) const {
    if (!value.valid) return {};
    std::lock_guard lock(mutex);
    auto found = results.find(value.key());
    return found == results.end() ? std::string() : found->second;
  }
  std::pair<uint64_t, uint64_t> counts() const { std::lock_guard lock(mutex); return {hashed, failed}; }
  // The digest of a file, computed now on the calling thread (a small file: the launcher at startup).
  static std::string digestOf(int fd) {
    std::string key, digest;
    BinaryHasher none;
    return none.hashDescriptor(fd, key, digest) ? digest : std::string();
  }
private:
  struct Job { std::string path, key; int fd = -1; };
  mutable std::mutex mutex;
  std::condition_variable wake;
  std::deque<Job> jobs;
  std::set<std::string> queued;
  std::map<std::string, std::string> results;
  uint64_t hashed = 0, failed = 0;
  bool stopping = false;
  std::atomic<bool> stop{false};
  std::thread worker;
  void loop() {
    for (;;) {
      Job job;
      {
        std::unique_lock lock(mutex);
        wake.wait(lock, [&] { return stopping || !jobs.empty(); });
        if (stopping) { stop = true; return; }
        job = std::move(jobs.front());
        jobs.pop_front();
      }
      std::string key, digest;
      bool ok;
      if (job.fd >= 0) {
        ok = hashDescriptor(job.fd, key, digest);
        ::close(job.fd);
      } else {
        ok = hash(job.path, key, digest);
      }
      std::lock_guard lock(mutex);
      queued.erase(job.key);
      if (ok) { results[key] = digest; ++hashed; } else ++failed;
    }
  }
  bool hash(const std::string& path, std::string& key, std::string& digest) {
    int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) return false;
    auto closeFd = kj::defer([&] { ::close(fd); });
    return hashDescriptor(fd, key, digest);
  }
  // Keyed by the descriptor's own signature; read with pread, so a shared file offset is left alone.
  bool hashDescriptor(int fd, std::string& key, std::string& digest) {
    struct stat info;
    if (fstat(fd, &info) != 0) return false;
    key = signatureOf(info).key();
    auto* context = EVP_MD_CTX_new();
    if (!context) return false;
    auto freeContext = kj::defer([&] { EVP_MD_CTX_free(context); });
    if (EVP_DigestInit_ex(context, EVP_sha256(), nullptr) != 1) return false;
    std::vector<unsigned char> buffer(1 << 20);
    for (off_t offset = 0;;) {
      { std::lock_guard lock(mutex); if (stopping) return false; }
      auto n = ::pread(fd, buffer.data(), buffer.size(), offset);
      if (n < 0 && errno == EINTR) continue;
      if (n < 0) return false;
      if (n == 0) break;
      offset += n;
      if (EVP_DigestUpdate(context, buffer.data(), size_t(n)) != 1) return false;
    }
    unsigned char out[EVP_MAX_MD_SIZE];
    unsigned int length = 0;
    if (EVP_DigestFinal_ex(context, out, &length) != 1) return false;
    std::ostringstream hex;
    for (unsigned int i = 0; i < length; ++i) hex << std::hex << std::setw(2) << std::setfill('0') << int(out[i]);
    digest = hex.str();
    return true;
  }
};

// ---- The sandbox ----
// A field of a one-line JSON record (the launcher's): its text, or the JSON of a non-string value.
std::string recordField(const std::string& record, const char* name) {
  try {
    capnp::MallocMessageBuilder message;
    auto value = message.initRoot<capnp::JsonValue>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(record.data(), record.size()), value);
    if (!value.isObject()) return {};
    for (auto field : value.getObject()) {
      if (field.getName() != name) continue;
      auto v = field.getValue();
      if (v.isString()) return v.getString().cStr();
      return capnp::JsonCodec().encodeRaw(v.asReader()).cStr();
    }
  } catch (const kj::Exception&) {}
  return {};
}
// A launcher record as JSON for the state endpoint: the line itself when it is one JSON object, else null.
std::string jsonOrNull(const std::string& record) {
  return !record.empty() && !recordField(record, "event").empty() ? record : "null";
}
std::string readText(const std::string& path) {
  std::ifstream input(path, std::ios::binary);
  if (!input) return {};
  std::ostringstream text;
  text << input.rdbuf();
  return text.str();
}
#ifdef __linux__
// ---- The system call allowlist ----
// The file the build generated (scripts/syscall-allowlist.py), in the form the launcher reads: this
// architecture's call numbers, one per line, and comments -- among them the digest of the workerd the list
// belongs to and this architecture's number-to-name table, which the Server reports an observed call by.
// The Server reads the same file the launcher does and hashes it, so what the state endpoint reports and
// what is installed are the same bytes.
struct Allowlist {
  // Every workerd this list belongs to: more than one is how an upgrade is prepared (a list covering the
  // binary in place and the one about to replace it is installed first, then the binary is replaced).
  std::vector<std::string> workerdSha256;
  std::vector<int> calls;
  std::map<int, std::string> names;
};
Allowlist parseAllowlist(const std::string& text) {
  Allowlist result;
  std::istringstream lines(text);
  for (std::string line; std::getline(lines, line);) {
    const auto at = line.find_first_not_of(" \t");
    if (at == std::string::npos) continue;
    if (line[at] == '#') {
      std::istringstream fields(line.substr(at + 1));
      std::string word;
      fields >> word;
      if (word == "workerd-sha256") {
        std::string digest;
        if (fields >> digest) result.workerdSha256.push_back(digest);
      } else if (word == "name") {
        int number = -1;
        std::string name;
        if ((fields >> number >> name) && number >= 0) result.names[number] = name;
      }
      continue;
    }
    if (!std::isdigit(static_cast<unsigned char>(line[at]))) continue;
    result.calls.push_back(std::atoi(line.c_str() + at));
  }
  return result;
}
// The name of a thread of this Server's own child, for an observation's record.
std::string threadName(unsigned tid) {
  auto name = readText("/proc/" + std::to_string(tid) + "/comm");
  while (!name.empty() && (name.back() == '\n' || name.back() == '\r')) name.pop_back();
  return name;
}
// The observe mode's supervisor of one generation. It holds the filter's notification listener, which
// the launcher sent over the status socket, and answers every notification with "let the call proceed", so
// the process behaves as it does without the filter. This runs on a thread of its own because the kernel's
// receive is a blocking wait whatever the descriptor's flags say (`down_interruptible`; the documented way
// to use it is to poll first) -- on the Server's event loop it would stop everything else.
// The thread only receives, answers and records; the event loop takes the records, counts them
// and writes the report, so nothing but the kernel's answer is on the hot path. The listener outlives the
// generation's exit by as long as the thread needs to notice it (the poll below), so it is kept here rather
// than in the generation, and a notification whose thread died meanwhile is simply not answerable (ENOENT).
class SyscallSupervisor final {
public:
  struct Observation { int number = 0; unsigned tid = 0; std::string thread; };
  explicit SyscallSupervisor(int listener): listener(listener) {}
  SyscallSupervisor(const SyscallSupervisor&) = delete;
  ~SyscallSupervisor() { finish(); }
  void start() { worker = std::thread([this] { loop(); }); }
  void finish() {
    stopping = true;
    if (worker.joinable()) worker.join();
    if (listener >= 0) ::close(listener);
    listener = -1;
  }
  // What the thread saw since the last call, and the counters.
  // `counts` are exact (per call number); `observations` (thread and process of each) at most 4096 per drain, the rest
  // counted in `dropped`.
  struct Drained {
    std::vector<Observation> observations;
    std::map<int, uint64_t> counts;
    uint64_t notifications = 0, interrupted = 0, errors = 0, dropped = 0;
  };
  Drained drain() {
    std::lock_guard lock(mutex);
    Drained result{std::move(pending), std::move(counts), notifications, interrupted, errors, dropped};
    pending.clear();
    counts.clear();
    notifications = interrupted = errors = dropped = 0;
    return result;
  }
private:
  int listener;
  std::atomic<bool> stopping{false};
  std::thread worker;
  std::mutex mutex;
  std::vector<Observation> pending;
  std::map<int, uint64_t> counts;
  uint64_t notifications = 0, interrupted = 0, errors = 0, dropped = 0;
  void record(const Observation& observation, bool answered) {
    std::lock_guard lock(mutex);
    ++notifications;
    ++counts[observation.number];
    if (!answered) ++errors;
    if (pending.size() < 4096) pending.push_back(observation);
    else ++dropped;
  }
  void note(uint64_t SyscallSupervisor::*field) {
    std::lock_guard lock(mutex);
    ++(this->*field);
  }
  void loop() {
    while (!stopping) {
      struct pollfd waiting = {listener, POLLIN, 0};
      const int ready = ::poll(&waiting, 1, 50);
      if (ready < 0) {
        if (errno == EINTR) continue;
        note(&SyscallSupervisor::errors);
        return;
      }
      if (ready == 0) continue;                       // the generation is still running; nothing to answer
      if (!(waiting.revents & POLLIN)) return;        // POLLHUP: the filter is gone with its process
      struct seccomp_notif request;
      memset(&request, 0, sizeof request);
      if (ioctl(listener, SECCOMP_IOCTL_NOTIF_RECV, &request) != 0) {
        if (errno == EINTR) continue;
        // ENOENT: that thread was signalled while the notification was being made -- nothing to answer.
        if (errno == ENOENT) { note(&SyscallSupervisor::interrupted); continue; }
        note(&SyscallSupervisor::errors);
        return;
      }
      struct seccomp_notif_resp response;
      memset(&response, 0, sizeof response);
      response.id = request.id;
      response.flags = SECCOMP_USER_NOTIF_FLAG_CONTINUE;
      const bool answered = ioctl(listener, SECCOMP_IOCTL_NOTIF_SEND, &response) == 0 || errno == ENOENT;
      record({int(request.data.nr), unsigned(request.pid), threadName(unsigned(request.pid))}, answered);
    }
  }
};
// The ELF interpreter (PT_INTERP) of an executable; empty for a static or non-ELF file.
std::string elfInterpreter(int fd) {
  Elf64_Ehdr header;
  if (pread(fd, &header, sizeof header, 0) != ssize_t(sizeof header) || memcmp(header.e_ident, ELFMAG, SELFMAG) != 0 ||
      header.e_ident[EI_CLASS] != ELFCLASS64 || header.e_phentsize != sizeof(Elf64_Phdr)) return {};
  for (unsigned i = 0; i < header.e_phnum; ++i) {
    Elf64_Phdr program;
    if (pread(fd, &program, sizeof program, off_t(header.e_phoff + i * sizeof program)) != ssize_t(sizeof program)) return {};
    if (program.p_type != PT_INTERP || program.p_filesz == 0 || program.p_filesz > 4096) continue;
    std::string path(program.p_filesz, '\0');
    if (pread(fd, path.data(), path.size(), off_t(program.p_offset)) != ssize_t(path.size())) return {};
    path.resize(strnlen(path.c_str(), path.size()));
    return path;
  }
  return {};
}
// Runs a command to its end and returns its exit status and standard output (at most 1 MiB).
std::pair<int, std::string> capture(const std::vector<std::string>& args) {
  int fds[2];
  KJ_REQUIRE(pipe2(fds, O_CLOEXEC) == 0, "cannot create a pipe");
  posix_spawn_file_actions_t actions;
  posix_spawn_file_actions_init(&actions);
  posix_spawn_file_actions_adddup2(&actions, fds[1], spawnTarget<STDOUT_FILENO>());
  posix_spawn_file_actions_addopen(&actions, spawnTarget<STDERR_FILENO>(), "/dev/null", O_WRONLY, 0);
  std::vector<char*> argv;
  for (const auto& arg : args) argv.push_back(const_cast<char*>(arg.c_str()));
  argv.push_back(nullptr);
  pid_t pid = 0;
  const int error = posix_spawn(&pid, argv[0], &actions, nullptr, argv.data(), environ);
  posix_spawn_file_actions_destroy(&actions);
  ::close(fds[1]);
  std::string output;
  if (error == 0) {
    char buffer[65536];
    for (;;) {
      auto n = ::read(fds[0], buffer, sizeof buffer);
      if (n < 0 && errno == EINTR) continue;
      if (n <= 0) break;
      if (output.size() < (1 << 20)) output.append(buffer, size_t(n));
    }
  }
  ::close(fds[0]);
  KJ_REQUIRE(error == 0, "cannot run", args[0].c_str(), strerror(error));
  int status = 0;
  while (waitpid(pid, &status, 0) < 0 && errno == EINTR) {}
  return {WIFEXITED(status) ? WEXITSTATUS(status) : 128 + WTERMSIG(status), output};
}
// The files the dynamic loader maps for `file`, as `<interpreter> --list <file>` resolves them: each
// library (`name => path (address)`) and the interpreter itself; empty for a static executable.
std::vector<std::string> sharedObjects(int fd, const std::string& file) {
  const auto interpreter = elfInterpreter(fd);
  if (interpreter.empty()) return {};
  auto [status, output] = capture({interpreter, "--list", file});
  KJ_REQUIRE(status == 0, "the dynamic loader cannot resolve the workerd executable's libraries", interpreter.c_str(), output.c_str());
  std::vector<std::string> paths;
  std::istringstream lines(output);
  for (std::string line; std::getline(lines, line);) {
    const auto arrow = line.find("=> ");
    std::string path;
    if (arrow != std::string::npos) path = line.substr(arrow + 3);
    else {
      const auto first = line.find_first_not_of(" \t");
      if (first == std::string::npos || line[first] != '/') continue;  // linux-vdso.so.1 and the like
      path = line.substr(first);
    }
    path = path.substr(0, path.find(" ("));
    KJ_REQUIRE(!path.empty() && path.front() == '/', "a library of the workerd executable is not found", line.c_str());
    if (std::find(paths.begin(), paths.end(), path) == paths.end()) paths.push_back(path);
  }
  if (std::find(paths.begin(), paths.end(), interpreter) == paths.end()) paths.push_back(interpreter);
  return paths;
}
// What /proc shows of a process against this Server's own: its namespaces, ids, capability sets, the
// no_new_privs bit, whether it is dumpable, its mounts and network interfaces.
// Read once a generation is ready; as JSON for the state endpoint.
std::string observeSandbox(pid_t pid) {
  const auto base = "/proc/" + std::to_string(pid);
  auto namespaceDiffers = [&](const char* name) -> std::string {
    char mine[128] = {}, theirs[128] = {};
    const auto a = readlink((std::string("/proc/self/ns/") + name).c_str(), mine, sizeof mine - 1);
    const auto b = readlink((base + "/ns/" + name).c_str(), theirs, sizeof theirs - 1);
    if (a <= 0 || b <= 0) return "null";
    return strcmp(mine, theirs) != 0 ? "true" : "false";
  };
  const auto status = readText(base + "/status");
  auto statusField = [&](const char* name) -> std::string {
    const auto at = status.find(std::string("\n") + name + ":");
    if (at == std::string::npos) return {};
    auto value = status.substr(at + strlen(name) + 2, status.find('\n', at + 1) - at - strlen(name) - 2);
    value.erase(0, value.find_first_not_of(" \t"));
    return value;
  };
  bool capabilities = !status.empty();
  for (const char* set : {"CapInh", "CapPrm", "CapEff", "CapBnd", "CapAmb"})
    capabilities = capabilities && statusField(set).find_first_not_of('0') == std::string::npos && !statusField(set).empty();
  // Its effective uid as this Server sees it; /proc/<pid>/environ belongs to that uid while the process is
  // dumpable and to root otherwise -- which says nothing when the process runs as root outside.
  std::string euid;
  { std::istringstream ids(statusField("Uid")); std::string real; ids >> real >> euid; }
  std::string nonDumpable = "null";
  struct stat owner;
  if (!euid.empty() && euid != "0" && ::stat((base + "/environ").c_str(), &owner) == 0)
    nonDumpable = owner.st_uid == 0 ? "true" : "false";
  // The root mount (mount point "/") and its options; every mount.
  const auto mountinfo = readText(base + "/mountinfo");
  size_t mounts = 0;
  std::string rootReadOnly = "null";
  { std::istringstream lines(mountinfo);
    for (std::string line; std::getline(lines, line);) {
      ++mounts;
      std::istringstream fields(line);
      std::string id, parent, device, root, point, options;
      fields >> id >> parent >> device >> root >> point >> options;
      if (point == "/") rootReadOnly = (options == "ro" || options.starts_with("ro,")) ? "true" : "false";
    } }
  std::vector<std::string> interfaces;
  { std::istringstream lines(readText(base + "/net/dev"));
    for (std::string line; std::getline(lines, line);) {
      const auto colon = line.find(':');
      if (colon == std::string::npos) continue;
      auto name = line.substr(0, colon);
      name.erase(0, name.find_first_not_of(' '));
      interfaces.push_back(name);
    } }
  // Routes: none means nothing is reachable, loopback included (it is down). A kernel with the tunnel
  // drivers loaded adds their inert fallback devices to every new network namespace (down, no address), and
  // every IPv6 table holds the null entries (RTF_REJECT), which are not routes.
  auto rows = [&](const char* file, size_t header, int flagsField) {
    size_t count = 0, line = 0;
    std::istringstream lines(readText(base + "/net/" + file));
    for (std::string text; std::getline(lines, text);) {
      if (text.empty() || line++ < header) continue;
      std::istringstream fields(text);
      std::string field;
      for (int i = 0; i <= flagsField && fields >> field; ++i) {}
      if (!(std::strtoul(field.c_str(), nullptr, 16) & 0x0200)) ++count;
    }
    return count;
  };
  const auto ipv4Routes = rows("route", 1, 3), ipv6Routes = rows("ipv6_route", 0, 8);
  auto oneLine = [](std::string text) {
    std::string out;
    std::istringstream words(text);
    for (std::string word; words >> word;) out += (out.empty() ? "" : " ") + word;
    return out;
  };
  const auto uidMap = oneLine(readText(base + "/uid_map")), gidMap = oneLine(readText(base + "/gid_map")), uids = oneLine(statusField("Uid"));
  const auto seccomp = statusField("Seccomp");
  // How many filters the process carries: the launcher's startup table is one, the steady-state table
  // the process installs itself is the second. The kernel has reported this since 5.9; an older one leaves
  // the field out, and then the count is null and `steady` says nothing either way.
  auto filterCount = statusField("Seccomp_filters");
  if (filterCount.empty() || filterCount.find_first_not_of("0123456789") != std::string::npos) filterCount.clear();
  // A layer is in effect when its namespace is not this Server's and it does what it is for: one mapping, to
  // 65534 inside (user); a read-only root (mount); no route (network). "null": /proc did not say.
  auto both = [](const std::string& differs, bool holds) -> std::string {
    return differs == "null" ? differs : differs == "true" && holds ? "true" : "false";
  };
  const auto user = both(namespaceDiffers("user"), uidMap.starts_with("65534 ") && uidMap.find(' ', 6) != std::string::npos &&
      std::count(uidMap.begin(), uidMap.end(), ' ') == 2 && gidMap.starts_with("65534 ") && std::count(gidMap.begin(), gidMap.end(), ' ') == 2);
  const auto mount = both(namespaceDiffers("mnt"), rootReadOnly == "true");
  const auto network = both(namespaceDiffers("net"), ipv4Routes == 0 && ipv6Routes == 0);
  std::ostringstream out;
  out << "{\"observedAtUnixMs\":" << wall() << ",\"layers\":{\"user\":" << user << ",\"mount\":" << mount
      << ",\"network\":" << network << ",\"ipc\":" << namespaceDiffers("ipc") << ",\"uts\":" << namespaceDiffers("uts")
      << ",\"capabilities\":" << (capabilities ? "true" : "false") << ",\"noNewPrivs\":" << (statusField("NoNewPrivs") == "1" ? "true" : "false")
      << ",\"nonDumpable\":" << nonDumpable << ",\"seccomp\":" << (seccomp == "2" ? "true" : "false")
      << ",\"steadySyscalls\":" << (filterCount.empty() ? "null" : std::stoul(filterCount) >= 2 ? "true" : "false")
      << "},\"seccompFilters\":" << (filterCount.empty() ? "null" : filterCount)
      << ",\"uidMap\":\"" << escape(uidMap) << "\",\"gidMap\":\"" << escape(gidMap) << "\",\"uids\":\"" << escape(uids)
      << "\",\"mounts\":" << mounts << ",\"rootReadOnly\":" << rootReadOnly << ",\"interfaces\":[";
  for (size_t i = 0; i < interfaces.size(); ++i) out << (i ? "," : "") << '"' << escape(interfaces[i]) << '"';
  out << "],\"ipv4Routes\":" << ipv4Routes << ",\"ipv6Routes\":" << ipv6Routes << ",\"seccompMode\":\"" << escape(seccomp) << "\"}";
  return out.str();
}
#endif
}

// What every generation's `completed` rows say a tenant's executions used (for TenantUsage), CPU nanoseconds by
// tenant; shared by the pool and its generations, read and reset by ProcessPool::takeCpuUsage.
using TenantCpu = std::map<std::string, uint64_t>;

namespace {
std::string quotedFatalDiagnostic(kj::StringPtr encoded) {
  auto bytes = kj::decodeHex(encoded);
  if (bytes.hadErrors || bytes.size() == 0) return json::quote("");
  auto text = bytes.asPtr().asChars();
  auto unicode = kj::encodeUtf32(text);
  // The kernel's byte limit can cut off the last UTF-8 character.
  if (unicode.hadErrors) return json::quote(redactSecrets(kj::decodeUtf32(unicode).cStr()));
  return json::quote(redactSecrets(std::string(text.begin(), text.size())));
}

struct PreparedCpuUsage {
  enum Decision { PENDING, EXECUTED, NOT_EXECUTED } decision = PENDING;
  std::shared_ptr<TenantCpu> source;
  TenantCpu pending;
  void add(std::shared_ptr<TenantCpu> counters, const std::string& tenant, uint64_t ns) {
    source = std::move(counters);
    if (decision == PENDING) pending[tenant] += ns;
    else if (decision == EXECUTED) (*source)[tenant] += ns;
  }
  void resolve(bool executed) {
    if (decision != PENDING) return;
    decision = executed ? EXECUTED : NOT_EXECUTED;
    if (executed && source) for (const auto& [tenant, ns] : pending) (*source)[tenant] += ns;
    pending.clear();
  }
};
// The node event loop owns both the call and its CPU rows. Entries last only
// until ProcessCall::finish(), including callers that disconnect while pending.
std::map<const ProcessCall*, std::shared_ptr<PreparedCpuUsage>> preparedCpuUsage;
}
std::function<void(bool)> deferPreparedCpuUsage(const std::shared_ptr<ProcessCall>& call) {
  auto state = std::make_shared<PreparedCpuUsage>();
  preparedCpuUsage[call.get()] = state;
  return [state](bool executed) { state->resolve(executed); };
}


struct ProcessGeneration {
  std::string id;
  bool durableTestStorage = false;
  uint32_t threadedProtocol = 0;
  bool threadedCulpritHandled = false;
  bool quarantine = false, durable = false;
  std::shared_ptr<TenantCpu> cpuUsage;
  kj::Timer* timer = nullptr;
  uint64_t generation;
  // Its egress token: in its configuration only; the egress service attributes a request to it by this.
  std::string egressToken;
  // Its listening socket in the run directory: <slot>-<generation>.sock.
  std::string socketName, socketPath;
  pid_t pid = 0;
  // Only this node holds this generation's parent-liveness socket.
  int parentWrite = -1;
  std::shared_ptr<DurableBudgetRegistry> durableBudgets;
  std::string state = "starting", lastReason;
  // Rotation: spawned as a slot's next generation; switched away from (takes no new calls);
  // closing (connections closed, SIGTERM sent); and whether the exit was the rotation's own doing.
  bool rotation = false, retiring = false, closing = false, plannedExit = false;
  std::string exitStatus;
  double spawnedAt = mono(), readyAt = 0, nextProbeAt = 0, exitedAt = 0;
  uint64_t spawnedAtUnixMs = wall(), readyAtUnixMs = 0, exitedAtUnixMs = 0;
  uint32_t inFlight = 0;
  // Keep completed responses in inFlight until transport teardown for drain
  // and crash accounting. They no longer occupy an admission slot.
  uint32_t completedDurableResponses = 0;
  uint32_t admissionInFlight() const { return inFlight - completedDurableResponses; }
  uint64_t dispatched = 0;
  ProcessRssWarning rssWarning;
  std::map<std::string, ProcessCall*> calls;
  // RPC failure may finish the calls before waitpid observes the crash. This is
  // diagnostic data only: it never holds a ProcessCall or delays its release.
  std::optional<std::string> crashInFlight;
  std::string inFlightJson() const {
    std::ostringstream out;
    out << std::setprecision(17) << '[';
    size_t i = 0;
    for (const auto& [id, call] : calls) {
      if (i++) out << ',';
      out << "{\"workerId\":\"" << call->workerId << "\",\"versionId\":\"" << call->versionId
          << "\",\"invocationId\":\"" << id << "\",\"treeId\":\"" << call->treeId
          << "\",\"startedAtMonotonicMs\":" << call->startedAtMonotonicMs << ",\"startedAtUnixMs\":" << call->startedAtUnixMs
          << ",\"dispatched\":" << (call->dispatched ? "true" : "false") << "}";
    }
    out << ']';
    return out.str();
  }
  struct CompletedIdentity { std::string workerId, versionId, invocationId; };
  std::deque<CompletedIdentity> recentDispatched;
  ProcessHeat heat;
  std::deque<double> probeDelays;
  bool probePending = false;
  double probeAttemptAt = 0;
  uint64_t probeAttempts = 0, probeFailures = 0;
  // Limit event channel: the read end of the pipe whose write end the child
  // inherited. An observer on the event loop moves whatever arrives into `eventTail` (so the pipe
  // never fills and workerd's writes never wait); rows are parsed and applied only when needed --
  // supervisor cadence, exit, failure classification, status -- never per dispatch. At the exit the
  // rest is read up to the end of the pipe.
  struct LimitEvent {
    std::string event, isolate, workerId; uint32_t memoryLimitMiB; uint64_t peakUsedBytes;
  };
  bool eventChannel = false, eventsFinal = false, eventsEnded = false;
  int eventFd = -1;
  kj::Own<kj::UnixEventPort::FdObserver> eventObserver;
  EVP_MD_CTX* eventDigest = nullptr;  // SHA-256 of every byte read, in order
  std::string eventSha256;            // its value once the pipe ended
  pid_t spawnPid = 0;
  std::string eventTail;
  // The problem a process that refused to start for its V8 sandbox wrote to its event channel
  // (kernel patch 0043: a sandbox-refused row before it exits with 78).
  std::string sandboxRefusal;
  bool crashEventPending = false;
  std::vector<LimitEvent> unappliedEvents;
  std::array<std::deque<std::pair<std::string, std::string>>, 3> terminatedCallOrder;
  std::array<std::set<std::string>, 3> terminatedCalls;  // CPU, isolate memory, process pressure: pid, invocation, Worker, version
  // A durable process's limit rows name the request that started the object's context (workerd keeps one per object),
  // not the request that hit the limit: by pid, Worker and version, when each was last read.
  uint64_t eventReadCalls = 0, eventBytes = 0, eventRows = 0, rejectedRows = 0, incompleteTailBytes = 0;
  double nextEventSync = 0;
  // The evidence rows: the latest CPU culprit (withdrawn by a later terminated row of the same
  // invocation: the termination took effect after all), the OOM row, the OOM identity row.
  std::string culpritRow, culpritInvocation, oomCulpritRow;
  FatalExitEvidence fatalEvidence;
  bool oomSignalled = false;
  // Lifecycle snapshot shared memory.
  LifecycleView lifecycle;
  uint64_t lastCloseCheckPublication = 0;
  uint64_t lastThreadStartPublication = 0;
  bool rotateForThreadStarts = false;
  bool storageCloseUnconfirmed = false;
  // Tenant request contexts. workerd writes a `completed` row when a request's context
  // ends -- after its waitUntil work, whether or not it ran JavaScript, limits or not -- so
  // a dispatched invocation stays open until that row is read.
  struct OpenContext { std::string workerId, versionId; double finishedAt = 0; uint64_t probationTicket = 0; };
  bool contextsVisible = false;
  std::unordered_map<std::string, OpenContext> openContexts;
  struct ProbationCompletion { std::string workerId, invocationId; uint64_t ticket; };
  std::vector<ProbationCompletion> probationCompletions;
  // The CPU a request that lasts -- a WebSocket connection, whose context ends with it -- has already been metered with,
  // from its cpu-progress rows, until its completed row comes.
  std::unordered_map<std::string, uint64_t> meteredCpu;
  std::unordered_map<std::string, double> notExecutedInvocations;
  uint64_t contextsCompleted = 0, contextsDropped = 0;
  double lastCallFinishedAt = 0;
  double drainLifecycleCheck = 0;  // the Server drain's lifecycle reads
  // The workerd file the Server opened for this generation: its identity, which becomes the
  // generation's `binary` once the generation is ready (an identity is attached after the probe).
  BinarySignature spawnBinary, binary;
  // The sandbox: started through the launcher; this Server's end of its status socket until the
  // launcher's end closed; what it wrote (its `exec` record, or the `failed` one); what /proc showed once
  // ready. The notification listener of the observe mode, which the launcher sent over that socket,
  // and what this generation's filter has reported through it (per call number, and the thread names).
  bool launched = false, launchFailed = false;
  // The process-wide WebAssembly memory cap this generation was started with.
  uint32_t wasmMemoryCapMiB = 0;
  int statusFd = -1;
  // The launcher's end of the status socket closed (its execve, or its exit): everything it wrote has been read.
  bool statusEnded = false;
  std::string launchRecords, launchRecord, launchFailure, observedSandbox = "null";
  std::string syscallMode = "off";
#ifdef __linux__
  std::shared_ptr<SyscallSupervisor> syscalls;
#endif
  std::map<int, uint64_t> observedCalls;
  std::map<int, std::set<std::string>> observedThreads;
  uint64_t syscallNotifications = 0, syscallInterrupted = 0;
  std::shared_ptr<RuntimeConnection> runtime;
  kj::Own<kj::NetworkAddress> probeAddress;
  kj::Own<kj::HttpClient> probeClient;
  kj::Own<kj::PromiseFulfiller<void>> exited;
  kj::Maybe<kj::ForkedPromise<void>> exitSignal;
  ~ProcessGeneration() {
    if (parentWrite >= 0) ::close(parentWrite);
    closeEvents();
    if (eventDigest) EVP_MD_CTX_free(eventDigest);
    closeStatus();
    closeNotify();
  }
  // The status socket's observer goes before its descriptor: its destructor removes the descriptor from the event port.
  void closeStatus() {
    statusObserver = nullptr;
    if (statusFd >= 0) ::close(statusFd);
    statusFd = -1;
  }
  // The supervisor's thread ends; its listener closes with it.
  void closeNotify() {
#ifdef __linux__
    if (syscalls) syscalls->finish();
#endif
  }
  // Moves what the launcher wrote into `launchRecords` without blocking; the last `exec` or `failed`
  // record is the outcome (PROTOCOL.md). At most a few KB: the socket never fills. The record that
  // reports an observe-mode filter carries the notification listener with it, so this reads the
  // status socket with recvmsg and keeps the descriptor that arrives.
  void readLaunch() {
    while (statusFd >= 0 && !statusEnded) {
      char buffer[4096];
      alignas(struct cmsghdr) char control[CMSG_SPACE(sizeof(int))];
      struct iovec part = {buffer, sizeof buffer};
      struct msghdr message = {};
      message.msg_iov = &part;
      message.msg_iovlen = 1;
      message.msg_control = control;
      message.msg_controllen = sizeof control;
      auto n = ::recvmsg(statusFd, &message, 0);
      if (n < 0 && errno == EINTR) continue;
      if (n > 0) {
        for (auto* header = CMSG_FIRSTHDR(&message); header != nullptr; header = CMSG_NXTHDR(&message, header)) {
          if (header->cmsg_level != SOL_SOCKET || header->cmsg_type != SCM_RIGHTS ||
              header->cmsg_len != CMSG_LEN(sizeof(int))) continue;
          int received = -1;
          memcpy(&received, CMSG_DATA(header), sizeof received);
          if (received < 0) continue;
#ifdef __linux__
          if (syscalls) { ::close(received); continue; }  // only the first listener is kept
          syscalls = std::make_shared<SyscallSupervisor>(raised(received));
          syscalls->start();
#else
          ::close(received);
#endif
        }
        if (launchRecords.size() < 65536) launchRecords.append(buffer, size_t(n));
        continue;
      }
      // The end: the descriptor stays open until its observer is gone (closeStatus).
      if (n == 0) statusEnded = true;
      break;  // EAGAIN: nothing more yet
    }
    std::istringstream lines(launchRecords);
    for (std::string line; std::getline(lines, line);) {
      const auto event = recordField(line, "event");
      if (event == "exec") { launchRecord = line; launchFailed = false; }
      else if (event == "failed") { launchFailure = line; launchFailed = true; }
    }
  }
  kj::Own<kj::UnixEventPort::FdObserver> statusObserver;
  void closeEvents() {
    eventObserver = nullptr;  // before its descriptor closes
    if (eventFd >= 0) ::close(eventFd);
    eventFd = -1;
  }
  // Moves everything in the pipe into `eventTail`; notes the end once the child's write end closed.
  void drainEvents() {
    if (eventFd < 0 || eventsEnded) return;
    char buffer[65536];
    for (;;) {
      ++eventReadCalls;
      auto n = ::read(eventFd, buffer, sizeof buffer);
      if (n < 0 && errno == EINTR) continue;
      if (n == 0) { eventsEnded = true; break; }
      if (n < 0) break;  // EAGAIN: every byte written so far has been read
      eventBytes += n;
      if (eventDigest) EVP_DigestUpdate(eventDigest, buffer, size_t(n));
      const auto previousSize = eventTail.size();
      eventTail.append(buffer, n);
      if (!crashEventPending) {
        // Scan each new byte once (plus a bounded overlap for a split marker),
        // never the accumulated tail on the per-call completion path.
        constexpr std::string_view undetermined = "{\"event\":\"memory-oom-undetermined\"";
        constexpr std::string_view culprit = "{\"event\":\"memory-culprit\"";
        constexpr std::string_view fatal = "{\"event\":\"v8-fatal\"";
        constexpr std::string_view fatalUnknown = "{\"event\":\"v8-fatal-undetermined\"";
        constexpr auto overlap = std::max({undetermined.size(), culprit.size(), fatal.size(), fatalUnknown.size()}) - 1;
        const auto start = previousSize > overlap ? previousSize - overlap : 0;
        crashEventPending = eventTail.find(undetermined, start) != std::string::npos ||
            eventTail.find(culprit, start) != std::string::npos || eventTail.find(fatal, start) != std::string::npos ||
            eventTail.find(fatalUnknown, start) != std::string::npos;
      }
    }
  }
  std::string currentEventSha256() const {
    if (!eventSha256.empty() || !eventDigest) return eventSha256;
    unsigned char out[EVP_MAX_MD_SIZE];
    unsigned int length = 0;
    auto* copy = EVP_MD_CTX_new();
    if (!copy) return {};
    std::string value;
    if (EVP_MD_CTX_copy_ex(copy, eventDigest) == 1 && EVP_DigestFinal_ex(copy, out, &length) == 1) value = hex(out, length);
    EVP_MD_CTX_free(copy);
    return value;
  }
  void snapshotCrashCalls() {
    if (crashInFlight) return;
    // Ordinary completions only inspect these fixed-size flags. The observer
    // maintains them as bytes arrive; exceptional completions may drain first.
    if (!eventsEnded && !crashEventPending) return;
    pullEvents();
    if (eventsEnded || fatalEvidence.observed || oomSignalled || !oomCulpritRow.empty()) crashInFlight = inFlightJson();
  }
  static std::string callKey(uint64_t pid, std::string_view invocation, std::string_view worker, std::string_view version) {
    return std::to_string(pid).append(1, '\n').append(invocation).append(1, '\n').append(worker).append(1, '\n').append(version);
  }
  bool terminated(size_t cause, const std::string& invocation, const std::string& worker, const std::string& version) {
    pullEvents();
    return pid > 0 && terminatedCalls[cause].count(callKey(pid, invocation, worker, version)) > 0;
  }
  std::string channelJson() const {
    std::ostringstream out;
    out << "{\"open\":" << (eventFd >= 0 ? "true" : "false") << ",\"final\":" << (eventsFinal ? "true" : "false")
        << ",\"readCalls\":" << eventReadCalls << ",\"bytes\":" << eventBytes << ",\"rows\":" << eventRows
        << ",\"rejectedRows\":" << rejectedRows << ",\"pendingBytes\":" << eventTail.size() << ",\"incompleteTailBytes\":" << incompleteTailBytes
        << ",\"sha256\":\"" << currentEventSha256() << "\"}";
    return out.str();
  }
  size_t backgroundContexts() const {
    return std::count_if(openContexts.begin(), openContexts.end(), [](const auto& entry) { return entry.second.finishedAt > 0; });
  }
  // Parses the rows read since the last call; an incomplete final row waits for the next call.
  void pullEvents() {
    if (!eventChannel || eventsFinal) return;
    drainEvents();
    size_t start = 0;
    for (size_t newline; (newline = eventTail.find('\n', start)) != std::string::npos; start = newline + 1) {
      const auto row = eventTail.substr(start, newline - start);
      ++eventRows;
      if (row.find("\"event\":\"sandbox-refused\"") != std::string::npos) {
        // The row's problem, a JSON string, as text (it has no field in the CPU report).
        auto at = row.find("\"problem\":\"");
        std::string problem;
        if (at != std::string::npos) {
          for (auto i = at + 11; i < row.size() && row[i] != '"'; ++i) {
            if (row[i] == '\\' && i + 1 < row.size()) ++i;
            problem += row[i];
          }
        }
        sandboxRefusal = problem.empty() ? "the V8 sandbox is not usable" : problem;
        continue;
      }
      try {
        capnp::MallocMessageBuilder message;
        auto report = message.initRoot<v1::rpc::CpuReport>();
        capnp::JsonCodec().decode(kj::StringPtr(row.c_str()), report);
        if (report.getPid() != static_cast<uint32_t>(spawnPid)) continue;
        const std::string event = report.getEvent().cStr();
        if (event == "v8-fatal-diagnostic") {
          std::cout << "[v8-fatal-diagnostic] {\"pid\":" << spawnPid
              << ",\"location\":" << quotedFatalDiagnostic(report.getFatalLocationHex())
              << ",\"line\":" << report.getFatalLine()
              << ",\"message\":" << quotedFatalDiagnostic(report.getFatalMessageHex())
              << "}" << std::endl;
          continue;
        }
        if (event == "terminated" || event == "memory-terminated" || event == "process-memory-pressure") {
          const auto cause = event == "terminated" ? 0 : event == "memory-terminated" ? 1 : 2;
          auto key = callKey(report.getPid(), report.getInvocationId().cStr(),
              report.getWorkerId().cStr(), report.getVersionId().cStr());
          if (terminatedCalls[cause].insert(key).second) {
            auto& order = terminatedCallOrder[cause];
            order.emplace_back(std::move(key), report.getInvocationId().cStr());
            // Retain all active calls and at most 4096 completed identities.
            auto remaining = order.size();
            while (order.size() > 4096 && remaining-- > 0) {
              auto oldest = std::move(order.front()); order.pop_front();
              if (calls.contains(oldest.second)) order.push_back(std::move(oldest));
              else terminatedCalls[cause].erase(oldest.first);
            }
          }
        }
        if (event == "completed" && !openContexts.empty()) {
          auto context = openContexts.find(report.getInvocationId().cStr());
          if (context != openContexts.end()) {
            if (context->second.probationTicket && context->second.workerId == report.getWorkerId().cStr() &&
                context->second.versionId == report.getVersionId().cStr())
              probationCompletions.push_back({context->second.workerId, report.getInvocationId().cStr(), context->second.probationTicket});
            openContexts.erase(context);
            ++contextsCompleted;
          }
        }
        // A tenant's CPU: the rows of its executions; a trial load's or a load check's are the platform's. The collection
        // A request that lasts reports its CPU
        // so far in cpu-progress rows (at most once a second, at its events), each counted for what it adds, and its
        // completed row the rest.
        if ((event == "completed" || event == "cpu-progress") && cpuUsage &&
            !notExecutedInvocations.contains(report.getInvocationId().cStr()) &&
            std::string_view(report.getInvocationId().cStr()).find("-invocation-") != std::string_view::npos) {
          const auto tenant = tenantOf(report.getWorkerId().cStr());
          const uint64_t total = report.getCpuUsedNs() + report.getGcExcludedNs();
          auto metered = meteredCpu.find(report.getInvocationId().cStr());
          const uint64_t before = metered == meteredCpu.end() ? 0 : metered->second;
          if (!tenant.empty() && total > before) {
            auto call = calls.find(report.getInvocationId().cStr());
            auto pending = call == calls.end() ? preparedCpuUsage.end() : preparedCpuUsage.find(call->second);
            if (pending == preparedCpuUsage.end()) (*cpuUsage)[tenant] += total - before;
            else pending->second->add(cpuUsage, tenant, total - before);
            static const auto* billingWorkerForTest = std::getenv("COWORKERD_CPU_BILLING_WORKER_FOR_TEST");
            if (billingWorkerForTest != nullptr &&
                std::string_view(report.getWorkerId().cStr()) == billingWorkerForTest) {
              std::cout << "[cpu-billing-test] {\"event\":" << json::quote(event)
                  << ",\"invocationId\":" << json::quote(report.getInvocationId().cStr())
                  << ",\"isolate\":" << json::quote(report.getIsolate().cStr())
                  << ",\"pid\":" << spawnPid << ",\"chargedNs\":" << total - before
                  << ",\"cpuUsedNs\":" << report.getCpuUsedNs() << ",\"gcExcludedNs\":" << report.getGcExcludedNs()
                  << "}" << std::endl;
            }
          }
          if (event == "completed") { if (metered != meteredCpu.end()) meteredCpu.erase(metered); }
          else if (total > before) meteredCpu[report.getInvocationId().cStr()] = total;
        }
        if (event == "cpu-progress") continue;
        if (event == "culprit") {
          culpritRow = row; culpritInvocation = report.getInvocationId().cStr();
        } else if ((event == "terminated" || event == "memory-terminated" || event == "deadline-terminated") && !culpritRow.empty() &&
            culpritInvocation == report.getInvocationId().cStr()) {
          culpritRow.clear(); culpritInvocation.clear();
        }
        if (event == "memory-oom-undetermined") oomSignalled = true;
        if (event == "memory-culprit") oomCulpritRow = row;
        fatalEvidence.record(event, row);
        unappliedEvents.push_back({event, report.getIsolate().cStr(), report.getWorkerId().cStr(),
            report.getMemoryLimitMiB(), report.getPeakUsedBytes()});
      } catch (const kj::Exception& error) {
        ++rejectedRows;
        std::cerr << "[process-pool] CPU report rejected: " << error.getDescription().cStr() << std::endl;
      }
    }
    eventTail.erase(0, start);
  }
  // Bounds the open contexts of a long-lived generation; see CONTEXT_RETENTION_MS.
  void pruneContexts(double now) {
    const auto before = openContexts.size();
    std::erase_if(openContexts, [&](const auto& entry) {
      return entry.second.finishedAt > 0 && now - entry.second.finishedAt > CONTEXT_RETENTION_MS;
    });
    if (openContexts.size() > CONTEXT_CAP) std::erase_if(openContexts, [&](const auto& entry) {
      return entry.second.finishedAt > 0 && now - entry.second.finishedAt > 60000;
    });
    contextsDropped += before - openContexts.size();
  }
};
ProcessCall::ProcessCall(std::shared_ptr<ProcessGeneration> process,
    kj::Own<NativeExecutionByteCredit> memory)
    : processId(process->id), generation(process->generation), process(std::move(process)),
      memory(kj::mv(memory)) {
  ++this->process->inFlight;
}
ProcessCall::~ProcessCall() { finish(); }
void ProcessCall::noteNativeAdmitted() const {
  if (!process->durable) process->rssWarning.admitted();
}
void ProcessCall::sqlClientDisconnected() noexcept {
  sqlClientGone = true;
  if (closeSqlInput) closeSqlInput();
}
void ProcessCall::snapshotAfterFailure() noexcept {
  if (process->crashInFlight) return;
  try {
    // RPC rejection can beat the pipe observer. This read is confined to the
    // exceptional path and precedes the existing call release.
    process->drainEvents();
    process->snapshotCrashCalls();
  } catch (...) {
    // Diagnostics must not replace the request's original failure.
  }
}
kj::Promise<void> ProcessCall::rejectAfterCrash(kj::Exception&& error) {
  snapshotAfterFailure();
  if (process->pid == 0 || !process->fatalEvidence.observed || process->durable) return kj::mv(error);
  // A socket can close before the node reaps its child. Apply the suspect mark
  // before returning the failed call, so its next call uses the quarantine route.
  return process->timer->timeoutAfter(1000 * kj::MILLISECONDS, KJ_ASSERT_NONNULL(process->exitSignal).addBranch())
      .catch_([](kj::Exception&&) {})
      .then([error = kj::mv(error)]() mutable -> kj::Promise<void> { return kj::mv(error); });
}
void ProcessCall::markDurableResponseComplete() {
  if (!process->durable || finished || durableResponseComplete) return;
  durableResponseComplete = true;
  ++process->completedDurableResponses;
}

void ProcessCall::finish() {
  if (finished) return;
  process->snapshotCrashCalls();
  finished = true;
  KJ_ASSERT(process->inFlight > 0);
  --process->inFlight;
  if (durableResponseComplete) --process->completedDurableResponses;
  if (startedAtMonotonicMs > 0) process->lastCallFinishedAt = mono();
  if (dispatched) {
    if (process->recentDispatched.size() == 4096) process->recentDispatched.pop_front();
    process->recentDispatched.push_back({workerId, versionId, invocationId});
    if (!process->durable) {
      auto open = process->openContexts.find(invocationId);
      if (open != process->openContexts.end()) open->second.finishedAt = process->lastCallFinishedAt;
    }
  }
  if (!dispatched && startedAtMonotonicMs > 0) {
    process->openContexts.erase(invocationId);
    if (process->dispatched > 0) --process->dispatched;
    std::erase_if(process->notExecutedInvocations, [](const auto& entry) { return mono() - entry.second > 60000; });
    if (process->notExecutedInvocations.size() >= 4096) {
      auto oldest = std::min_element(process->notExecutedInvocations.begin(), process->notExecutedInvocations.end(),
          [](const auto& a, const auto& b) { return a.second < b.second; });
      process->notExecutedInvocations.erase(oldest);
    }
    process->notExecutedInvocations[invocationId] = mono();
  }
  if (auto pending = preparedCpuUsage.find(this); pending != preparedCpuUsage.end()) {
    pending->second->resolve(dispatched);
    preparedCpuUsage.erase(pending);
  }
  process->calls.erase(invocationId);
}
kj::Promise<void> ProcessCall::onExit() {
  return KJ_ASSERT_NONNULL(process->exitSignal).addBranch().then([]() -> kj::Promise<void> {
    return KJ_EXCEPTION(DISCONNECTED, "dispatched workerd generation exited; result uncertain");
  });
}
// A failed call is classified against this generation's events: a matching
// row whose pid is the generation's current pid (none once the exit was observed).
bool ProcessCall::threadedDurableTestRole() const { return process->durableTestStorage; }
bool ProcessCall::threadedDurableRole() const { return process->durable; }
bool ProcessCall::cpuLimitExceeded() const {
  return process->terminated(0, invocationId, workerId, versionId);
}
bool ProcessCall::memoryLimitExceeded() const {
  return process->terminated(1, invocationId, workerId, versionId);
}
bool ProcessCall::processMemoryPressure() const {
  return process->terminated(2, invocationId, workerId, versionId);
}


// A slot's or a generation's class, as the state endpoint and the [process] lines name it, and its code for the output
// drainer (WorkerdOutput::className).
template <typename T> const char* processClass(const T& p) { return p.durable ? "durable" : p.quarantine ? "quarantine" : "ordinary"; }
template <typename T> uint32_t processClassCode(const T& p) { return p.durable ? 2 : p.quarantine ? 1 : 0; }


class ProcessPool::Impl final: public kj::TaskSet::ErrorHandler {
public:
  struct Slot {
    std::string id;
    bool quarantine = false, durable = false, configurationFailed = false;
    uint64_t generation = 0, restarts = 0, exits = 0, rotations = 0;
    uint32_t failures = 0;
    double restartAt = 0;
    uint64_t lastExitAtUnixMs = 0, lastExitedGeneration = 0;
    std::string lastReason;
    uint64_t cpuTerminatedRequests = 0, cpuInvalidatedIsolates = 0, cpuReloadedIsolates = 0;
    uint64_t memoryTerminatedRequests = 0, memoryInvalidatedIsolates = 0, memoryReloadedIsolates = 0;
    // Launches that failed before workerd ran (the launcher's `failed` record, or no `exec` one).
    uint64_t launchFailures = 0;
    std::string lastLaunchFailure = "null";
    // With the allowlist on, a spawn waits briefly for the digest of the workerd file it would run, so a
    // file this Server has not hashed yet is not launched against a list it cannot be compared with.
    double digestWaitSince = 0;
    std::string lastExitCategory = "none";
    std::set<std::string> invalidatedIsolates;
    std::set<std::string> memoryInvalidated;
    // Dispatch target; the next generation while a rotation starts it; previous generations
    // draining or closing. Only `current` is ever selected.
    std::shared_ptr<ProcessGeneration> current, incoming;
    std::vector<std::shared_ptr<ProcessGeneration>> retiring;
  };
  struct RotationRequest {
    size_t slot;
    std::string reason;
    double requestedAt;
    uint64_t requestedAtUnixMs;
    std::vector<uint64_t> ids;
    uint64_t generation;  // Zero for requests that follow the slot across restarts.
  };
  // At most one per machine: start the next generation, switch dispatch to it, drain the
  // previous one, close it (connections, SIGTERM, SIGKILL after a grace).
  struct Rotation {
    uint64_t id = 0;
    size_t slot = 0;
    std::string reason, phase = "starting", outcome, failure, drainOutcome = "none";
    std::vector<uint64_t> requestIds;
    std::shared_ptr<ProcessGeneration> old, next;
    double requestedAt = 0, startedAt = 0, switchedAt = 0, drainedAt = 0, terminatedAt = 0, finishedAt = 0, lastLifecycleCheck = 0;
    uint64_t requestedAtUnixMs = 0, startedAtUnixMs = 0, switchedAtUnixMs = 0, drainedAtUnixMs = 0, terminatedAtUnixMs = 0,
        finishedAtUnixMs = 0;
    uint32_t inFlightAtSwitch = 0, killedCalls = 0;
    size_t contextsAtSwitch = 0, backgroundAtSwitch = 0, killedContexts = 0;
    uint64_t clearedContexts = 0;
    bool backgroundVisible = false, sigkill = false;
    std::string oldBinarySha256, oldLifecycle = "null";
    // The WebSocket connections of the previous generation told at the switch to go away (1001).
    uint32_t webSocketsClosed = 0;
  };
  // A generation stops taking calls (a rotation's switch): its WebSocket connections are told to go away, as many as the
  // callback returns (set by the node, setRetiring).
  std::function<uint32_t(const std::string&, uint64_t)> retiring;
  ProcessPoolConfig config;
  std::shared_ptr<InvocationSocketBudget> ordinaryBudget;
  std::shared_ptr<NativeExecutionByteBudget> sharedMemory;
  std::string directory, runDirectory, bindingAddress, sourceAddress;
  std::string egressAddress;  // empty while tenant Workers have no network
  kj::AsyncIoProvider& provider;
  kj::UnixEventPort& eventPort;
  const kj::HttpHeaderTable& headers;
  Suspects& suspects;
  uint64_t quarantineDispatches = 0, trialDispatches = 0, durableDispatches = 0;
  // The Durable Object log channel of each durable generation (node/durable-log.h).
  std::function<int(const std::string&, uint64_t)> durableChannelOpen;
  std::function<void(const std::string&)> durableChannelClose;
  std::function<bool(const std::string&)> durableChannelDrain;
  DurableLogConfig durableLog;
  std::shared_ptr<TenantCpu> cpuUsage = std::make_shared<TenantCpu>();
  std::vector<Slot> slots;
  std::deque<std::string> kills;
  std::deque<std::string> memoryCrashes;
  std::deque<std::string> fatalExits;
  // The limit event channel of the last exited generations: what the Server read, to the end.
  std::deque<std::string> channelExits;
  // The cgroup's OOM kills (memoryEventsPath): the counter as last read, and the increments no exit has taken yet, each
  // with when it was seen (observeOomKills, at the supervisor cadence and at every exit).
  const coworkerd::MemoryEventsReader memoryEvents{memoryEventsPath()};
  uint64_t lastOomKills = memoryEvents.oomKills(), foreignOomKills = 0, poolOomKills = 0;
  uint64_t hostCheckOomUnattributed = 0;
  std::function<bool()> hostCheckOomGuard;
  std::deque<double> unattributedOomKills;
  void observeOomKills() {
    const auto now = mono();
    const bool exposed = hostCheckOomGuard && hostCheckOomGuard();
    for (const auto count = memoryEvents.oomKills(); lastOomKills < count; ++lastOomKills) {
      if (exposed) { ++foreignOomKills; ++hostCheckOomUnattributed; }
      else unattributedOomKills.push_back(now);
    }
    while (!unattributedOomKills.empty() && now - unattributedOomKills.front() > OOM_ATTRIBUTION_MS) {
      unattributedOomKills.pop_front();
      ++foreignOomKills;
    }
  }
  struct WorkerCpuStats { uint64_t terminated = 0, culprit = 0; };
  struct WorkerMemoryStats { uint64_t terminated = 0, culprit = 0, peakUsedBytes = 0; };
  std::map<std::string, WorkerCpuStats> workerCpuStats;
  std::map<std::string, WorkerMemoryStats> workerMemoryStats;
  // Rotation state.
  std::deque<RotationRequest> rotationQueue;
  std::unique_ptr<Rotation> rotation;
  std::deque<std::pair<uint64_t, std::string>> rotationHistory;
  struct RequestState { std::string status; uint64_t rotationId = 0; };
  std::map<uint64_t, RequestState> rotationRequests;
  std::map<std::string, uint64_t> rotationCounts, rotationReasons;
  uint64_t nextRotationId = 1, nextRequestId = 1;
  double automaticRetryAt = 0, nextBinaryCheck = 0, nextLauncherCheck = 0;
  double nextThreadStartCheck = 0;
  uint64_t automaticBackoffMs = 0;
  BinaryHasher hasher;
  // The limits each Worker names, as the node resolves them (the Worker's own, else its tenant's
  // default); empty before the node sets the view, and 0 for a Worker that names none, where this node's own
  // values apply. The processes apply them per isolate, so the pool uses them to read the limit rows a
  // process writes -- each row carries the limit it was measured against -- and the largest memory limit to
  // size a new generation's process-wide WebAssembly memory cap.
  ProcessPool::WorkerLimitsView workerLimits;
  std::function<void()> rootMaintenance;
  std::function<std::string()> executionIncarnation;
  std::function<void()> summaryChangeCallback;
  double nextRootMaintenance = 0;
  BinarySignature configuredBinary;
  uint64_t binaryChecks = 0, binaryChanges = 0, binaryChangedAtUnixMs = 0;
  // The sandbox. The launcher is pinned at startup: this Server starts every process with the file it
  // checked then (through its descriptor), so a launcher replaced on disk -- one of another release -- is
  // never mixed in; that change only raises a restart hint, and no rotation.
  struct Sandbox {
    std::string mode, reason = "not set up";
    bool active = false;
    bool thpResetViaLauncher = false;  // Actual path of the latest successful spawn; false before the first one.
    bool thpInheritanceWarned = false;
    std::string launcherPath, launcherSha256, launcherVersion, root, checkRecord = "null";
    int launcherFd = -1;
    BinarySignature launcherSignature, diskSignature;
    bool changedOnDisk = false;
    uint64_t changedAtUnixMs = 0, launches = 0, failures = 0;
    double checkMs = 0;
    // The workerd file's interpreter and libraries (its dynamic loader's answer), by the file's signature.
    std::vector<std::string> sharedObjects;
    BinarySignature sharedObjectsFor;
    // Test only: a required bind that does not exist, added to every process's launch but
    // not to the startup check. COWORKERD_SANDBOX_BIND_FOR_TEST.
    std::string bindForTest;
    // The system call allowlist. The list is loaded once, here: the launcher reads the same file,
    // and a list that does not name the workerd this Server runs never reaches a launch.
    struct Syscalls {
      std::string mode = "off";
      bool active = false;
      std::string reason = "not set up";
      std::string path, sha256;
      // The digests the list names, and the one this Server's workerd matches.
      std::vector<std::string> workerdSha256;
      std::string workerdMatched;
      size_t calls = 0;
      std::map<int, std::string> names;
      // The workerd file this Server checked the list against, and its digest (computed once, at startup).
      BinarySignature programSignature;
      std::string programSha256;
      // What the observe mode has reported, over this Server's life: per call number, with the thread
      // names it came from, and when. Bounded by SYSCALL_OBSERVED_CAP distinct numbers.
      struct Observed {
        uint64_t count = 0, firstAtUnixMs = 0, lastAtUnixMs = 0;
        double lastReportedAt = 0;
        std::set<std::string> threads;
        std::set<std::string> processes;
      };
      std::map<int, Observed> observed;
      uint64_t notifications = 0, interrupted = 0, errors = 0, reported = 0, beyondCap = 0, detailsDropped = 0;
      // Processes the enforce mode ended, and the latest records of those exits.
      uint64_t denied = 0;
      std::deque<std::string> recentDenials;
      // The steady-state table: the same build's narrower list, which workerd installs itself at its
      // first request (coworkerd-steady.h) together with the dumpable bit the execve reset. This Server
      // reads and hashes the same file it hands over, so what it reports and what is installed are the same
      // bytes, and what /proc shows of each process (`Seccomp_filters` 2, non-dumpable) is reported beside
      // it. A call outside this table is handled by the process itself: in `observe` it reports the call and
      // proceeds, in `enforce` the kernel ends it, which is the exit category syscall-denied, as for the
      // startup table.
      struct Steady {
        std::string mode = "off";
        bool active = false;
        std::string reason = "not set up";
        std::string path, sha256;
        std::vector<std::string> workerdSha256;
        std::string workerdMatched;
        size_t calls = 0;
      } steady;
      std::string name(int number) const {
        auto found = names.find(number);
        return found == names.end() ? std::string() : found->second;
      }
    } syscalls;
  } sandbox;
  std::deque<std::string> recentLaunchFailures;
  kj::TaskSet tasks{*this};
  kj::TaskSet pendingAdmissions{*this};
  bool stopping = false;
  // Server exit: no rotation starts once shutting down; nothing is started,
  // restarted or rotated once closing.
  bool shuttingDown = false, closingAll = false;
  // The durable processes were closed for the node's exit (closeDurable()): none starts again.
  bool durableClosed = false;
  uint64_t shutdownClearedContexts = 0;

  Impl(ProcessPoolConfig config,
      std::string directory, std::string bindingAddress, std::string sourceAddress,
      kj::AsyncIoProvider& provider, kj::UnixEventPort& eventPort, const kj::HttpHeaderTable& headers,
      Suspects& suspects, uint64_t configuredNodeMemory)
      : config(std::move(config)),
        ordinaryBudget(std::make_shared<InvocationSocketBudget>(this->config.ordinaryNodeDescriptors,
            OTHER_ACCEPTED_STREAM_DESCRIPTORS)),
        // The daemon's memory plan is one fifth of node memory. Leave half
        // of that share for its other allocations during the session transition.
        sharedMemory(std::make_shared<NativeExecutionByteBudget>(
            MemoryWatermark::nodeMemory(configuredNodeMemory).first / 10)),
        directory(std::move(directory)), runDirectory(this->directory + "/run"), bindingAddress(std::move(bindingAddress)),
        sourceAddress(std::move(sourceAddress)), provider(provider), eventPort(eventPort), headers(headers), suspects(suspects) {
    if (auto* text = std::getenv("COWORKERD_MEMORY_LIMIT_MIB")) {
      char* end = nullptr; auto value = std::strtoull(text, &end, 10);
      KJ_REQUIRE(*text && *text != '-' && end && !*end && value <= UINT32_MAX, "invalid memory limit override");
      this->config.memoryLimitMiB = static_cast<uint32_t>(value);
    }
    if (auto* count = std::getenv("COWORKERD_QUARANTINE_PROCESSES")) {
      char* end = nullptr; auto parsed = std::strtoull(count, &end, 10);
      KJ_REQUIRE(*count && end && !*end && parsed <= 256, "invalid quarantine process override");
      this->config.quarantineProcesses = static_cast<uint32_t>(parsed);
    }
    for (const auto& setting : {std::pair{"COWORKERD_IDLE_EVICT_MS", &this->config.idleEvictMs},
                               std::pair{"COWORKERD_THREADED_RESIDENT_LIMIT", &this->config.threadedResidentLimit},
                               std::pair{"COWORKERD_ROTATION_DRAIN_TIMEOUT_MS", &this->config.rotationDrainTimeoutMs},
                               std::pair{"COWORKERD_ROTATION_TERM_GRACE_MS", &this->config.rotationTermGraceMs},
                               std::pair{"COWORKERD_ROTATION_BINARY_CHECK_MS", &this->config.rotationBinaryCheckMs},
                               std::pair{"COWORKERD_ROTATION_RETRY_MS", &this->config.rotationRetryMs}}) {
      if (auto* text = std::getenv(setting.first)) {
        char* end = nullptr; auto value = std::strtoull(text, &end, 10);
        KJ_REQUIRE(*text && *text != '-' && end && !*end && value <= UINT32_MAX, "invalid process pool override", setting.first);
        *setting.second = static_cast<uint32_t>(value);
      }
    }
    // The node's V8 sandbox plan bounds residents per process whatever the environment asks.
    this->config.threadedResidentLimit = std::min(this->config.threadedResidentLimit, this->config.sandboxResidentLimit);
    if (auto* mode = std::getenv("COWORKERD_SANDBOX_MODE")) this->config.sandboxMode = mode;
    if (auto* mode = std::getenv("COWORKERD_SANDBOX_SYSCALLS")) this->config.syscallsMode = mode;
    if (auto* path = std::getenv("COWORKERD_SANDBOX_ALLOWLIST")) this->config.allowlistPath = path;
    if (auto* bind = std::getenv("COWORKERD_SANDBOX_BIND_FOR_TEST")) sandbox.bindForTest = bind;
    this->config.validate();
    KJ_REQUIRE(access(this->config.threadedExecutable.c_str(), X_OK) == 0,
        "coworkerd-threaded executable is required", this->config.threadedExecutable.c_str());
    std::filesystem::create_directories(this->directory + "/logs");
    std::filesystem::create_directories(runDirectory);
    std::filesystem::permissions(runDirectory, std::filesystem::perms::owner_all, std::filesystem::perm_options::replace);
    // The durable processes' objects: one SQLite database per object (and its facets), below each root namespace's
    // unique key -- in the stack, so that a stack's objects go with it.
    if (this->config.durableProcesses) {
      std::filesystem::create_directories(durableDirectory());
      std::filesystem::permissions(durableDirectory(), std::filesystem::perms::owner_all, std::filesystem::perm_options::replace);
    }
    for (uint32_t i = 0; i < this->config.count; ++i) slots.push_back({"p" + std::to_string(i)});
    for (uint32_t i = 0; i < this->config.quarantineProcesses; ++i) slots.push_back({"q" + std::to_string(i), true});
    for (uint32_t i = 0; i < this->config.durableProcesses; ++i) {
      Slot slot;
      slot.id = "d" + std::to_string(i);
      slot.durable = true;
      slots.push_back(std::move(slot));
    }
    // Sockets a previous Server in this stack left behind (generation numbers start again at 1): removed only
    // when nothing listens on them. A socket a process still accepts connections on belongs to a Server that
    // runs in this stack, and this one does not start.
    for (const auto& entry : std::filesystem::directory_iterator(runDirectory)) {
      const auto name = entry.path().filename().string();
      if (!name.ends_with(".sock") || !(name.starts_with("p") || name.starts_with("q") || name.starts_with("d")) ||
          name.find('-') == std::string::npos) continue;
      const auto path = entry.path().string();
      sockaddr_un address{};
      address.sun_family = AF_UNIX;
      KJ_REQUIRE(path.size() < sizeof(address.sun_path), "Unix socket path too long", path.c_str());
      memcpy(address.sun_path, path.c_str(), path.size() + 1);
      const int probe = socket(AF_UNIX, SOCK_STREAM, 0);
      KJ_REQUIRE(probe >= 0, "cannot create a Unix socket");
      fcntl(probe, F_SETFL, fcntl(probe, F_GETFL) | O_NONBLOCK);
      const int error = connect(probe, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0 ? 0 : errno;
      ::close(probe);
      if (error == ENOENT) continue;
      KJ_REQUIRE(error == ECONNREFUSED, "a process listens on a socket of this stack's run directory: another Server runs here",
                 path.c_str(), error ? strerror(error) : "the socket accepts connections");
      std::filesystem::remove(entry.path());
    }
    setUpSandbox();
    configuredBinary = statSignature(this->config.threadedExecutable);
    std::cout << "[process-pool] {\"event\":\"channels\",\"runDirectory\":\"" << escape(runDirectory)
        << "\",\"binding\":\"" << escape(this->bindingAddress) << "\",\"source\":\"" << escape(this->sourceAddress)
        << "\""
        << ",\"ignored\":{\"processPool.basePort\":" << this->config.basePort << "}}" << std::endl;
  }
  ~Impl() noexcept(false) {
    stopping = true;
    // SIGKILL is deterministic even when a child is stuck in native or tenant code.
    for (auto& s : slots) eachGeneration(s, [](const auto& p) { if (p->pid > 0) kill(p->pid, SIGKILL); });
    for (auto& s : slots) eachGeneration(s, [](const auto& p) {
      if (p->pid == 0) return;
      int status;
      while (waitpid(p->pid, &status, 0) < 0 && errno == EINTR) {}
      p->pid = 0;
      ::unlink(p->socketPath.c_str());
    });
    if (sandbox.launcherFd >= 0) ::close(sandbox.launcherFd);
  }
  void taskFailed(kj::Exception&& error) override {
    std::cerr << "[process-pool] task failed: " << error.getDescription().cStr() << std::endl;
  }
  // What a Worker's executions run under: the limits it names, else this node's own.
  WorkerLimits limitsOf(const std::string& workerId, bool durable = false) const {
    WorkerLimits effective{config.cpuLimitMs, config.memoryLimitMiB};
    if (workerLimits.of && !workerId.empty()) {
      const auto named = workerLimits.of(workerId);
      if (named.cpuMs) effective.cpuMs = named.cpuMs;
      if (named.memoryMiB) effective.memoryMiB = named.memoryMiB;
    }
    effective.cpuMs = std::min(effective.cpuMs, durable ? ProcessPoolConfig::DURABLE_CPU_CEILING_MS : 300000u);
    return effective;
  }
  // A new generation's WebAssembly memory cap: a process-wide V8 flag, so it is the largest limit any Worker
  // here may run under rather than one Worker's. An isolate's own heap constraint and its counting allocator
  // are exact (patch 0005), and this only keeps a single WebAssembly memory from growing past the largest
  // limit of the moment; a generation started before a Worker with a higher limit arrives keeps the cap it
  // was started with until it rotates, which the state endpoint reports per generation.
  uint32_t wasmMemoryCapMiB() const {
    uint32_t cap = config.memoryLimitMiB;
    if (workerLimits.maxMemoryMiB) cap = std::max(cap, workerLimits.maxMemoryMiB());
    // With a V8 sandbox per isolate a Wasm memory reserves its maximum in the sandbox's 4 GiB
    // buffer half, which also holds the isolate's 2 GiB ArrayBuffer pool: never uncapped there.
    if (config.sandboxWasmCapMiB && (cap == 0 || cap > config.sandboxWasmCapMiB)) cap = config.sandboxWasmCapMiB;
    return cap;
  }
  // Where the durable processes keep their objects (workerd's localDisk storage): <stack>/do.
  std::string durableDirectory() const { return directory + "/do"; }
  // The durable slot of an object: the first of d0, d1, ... in its key's rendezvous order -- the same while the slots
  // are, whether or not that process is ready now.
  std::string durableSlotFor(const std::string& objectKey) const {
    std::vector<std::string> ids;
    for (const auto& s : slots) if (s.durable) ids.push_back(s.id);
    auto order = rendezvousOrder(objectKey, ids);
    return order.empty() ? std::string() : order.front();
  }
  // Every generation of a slot not yet released: current, incoming, retiring.
  template <typename Function> static void eachGeneration(const Slot& s, Function&& function) {
    if (s.current) function(s.current);
    if (s.incoming) function(s.incoming);
    for (const auto& p : s.retiring) function(p);
  }
  void event(const ProcessGeneration& p, const char* event, const std::string& reason = "") {
    std::cout << "[process] {\"event\":\"" << event << "\",\"processId\":\"" << p.id
        << "\",\"processClass\":\"" << processClass(p)
        << "\",\"generation\":" << p.generation << ",\"pid\":" << p.pid
        << ",\"observedAtUnixMs\":" << wall() << ",\"observedAtMonotonicMs\":" << std::setprecision(17)
        << mono() << ",\"reason\":\"" << escape(reason) << "\"}" << std::endl;
    if (summaryChangeCallback) summaryChangeCallback();
  }
  // ---- The sandbox ----
  // The launcher file's digest as last seen on disk (the pinned one while the file is unchanged).
  std::string diskLauncherSha256() const {
    if (sandbox.diskSignature.valid && sandbox.diskSignature == sandbox.launcherSignature) return sandbox.launcherSha256;
    return hasher.lookup(sandbox.diskSignature);
  }
  std::string sandboxStateJson() const {
    const auto& b = sandbox;
    std::ostringstream out;
    out << std::setprecision(17) << "{\"mode\":\"" << b.mode << "\",\"active\":" << (b.active ? "true" : "false")
        << ",\"thpResetViaLauncher\":" << (b.thpResetViaLauncher ? "true" : "false")
        << ",\"reason\":\"" << escape(b.reason) << "\",\"launcher\":{\"path\":\"" << escape(b.launcherPath) << "\",\"sha256\":\"" << b.launcherSha256
        << "\",\"version\":\"" << escape(b.launcherVersion) << "\",\"protocol\":" << LAUNCHER_PROTOCOL << ",\"diskSha256\":\""
        << diskLauncherSha256() << "\",\"changedOnDisk\":" << (b.changedOnDisk ? "true" : "false") << "},\"pendingRestart\":";
    if (b.changedOnDisk) {
      out << "{\"reason\":\"the launcher file changed on disk; this Server keeps starting workerd with the launcher it checked at "
             "startup (no rotation); restart the Server to use the new one\",\"startedWithSha256\":\"" << b.launcherSha256
          << "\",\"diskSha256\":\"" << diskLauncherSha256() << "\",\"changedAtUnixMs\":" << b.changedAtUnixMs << "}";
    } else {
      out << "null";
    }
    out << ",\"root\":\"" << escape(b.root) << "\",\"sharedObjects\":[";
    for (size_t i = 0; i < b.sharedObjects.size(); ++i) out << (i ? "," : "") << '"' << escape(b.sharedObjects[i]) << '"';
    out << "],\"check\":" << jsonOrNull(b.checkRecord) << ",\"checkMs\":" << b.checkMs << ",\"launches\":" << b.launches
        << ",\"launchFailures\":" << b.failures << ",\"syscalls\":" << syscallsStateJson() << "}";
    return out.str();
  }
  // The allowlist's state: the mode, whether a filter is installed in every launch and why not, the file
  // and its digest, the workerd it belongs to, and what the observe mode has reported.
  std::string syscallsStateJson() const {
    const auto& s = sandbox.syscalls;
    std::ostringstream out;
    out << "{\"mode\":\"" << escape(s.mode) << "\",\"active\":" << (s.active ? "true" : "false")
        << ",\"reason\":\"" << escape(s.reason) << "\",\"allowlist\":{\"path\":\"" << escape(s.path)
        << "\",\"sha256\":\"" << s.sha256 << "\",\"workerdSha256\":\"" << (s.workerdSha256.empty() ? std::string() : s.workerdSha256.front())
        << "\",\"calls\":" << s.calls << ",\"names\":" << s.names.size()
        << ",\"workerdSha256Running\":\"" << s.programSha256 << "\",\"workerdSha256s\":[";
    for (size_t i = 0; i < s.workerdSha256.size(); ++i) out << (i ? "," : "") << '"' << s.workerdSha256[i] << '"';
    out << "],\"workerdSha256Matched\":\"" << s.workerdMatched << "\"},\"steady\":{\"mode\":\"" << escape(s.steady.mode)
        << "\",\"active\":" << (s.steady.active ? "true" : "false") << ",\"reason\":\"" << escape(s.steady.reason)
        << "\",\"allowlist\":{\"path\":\"" << escape(s.steady.path) << "\",\"sha256\":\"" << s.steady.sha256
        << "\",\"calls\":" << s.steady.calls << ",\"workerdSha256s\":[";
    for (size_t j = 0; j < s.steady.workerdSha256.size(); ++j) out << (j ? "," : "") << '"' << s.steady.workerdSha256[j] << '"';
    out << "],\"workerdSha256Matched\":\"" << s.steady.workerdMatched << "\"},\"installedBy\":\"the process itself at its"
           " first request; each process reports it under processes[].sandbox.observed (seccompFilters, layers.steadySyscalls)\"}"
        << ",\"notifications\":" << s.notifications
        << ",\"interrupted\":" << s.interrupted << ",\"errors\":" << s.errors << ",\"reported\":" << s.reported
        << ",\"detailsDropped\":" << s.detailsDropped
        << ",\"beyondCap\":" << s.beyondCap << ",\"observedCalls\":" << s.observed.size() << ",\"observed\":[";
    size_t i = 0;
    for (const auto& [number, entry] : s.observed) {
      if (i++) out << ',';
      out << "{\"call\":" << number << ",\"name\":\"" << escape(s.name(number)) << "\",\"count\":" << entry.count
          << ",\"firstAtUnixMs\":" << entry.firstAtUnixMs << ",\"lastAtUnixMs\":" << entry.lastAtUnixMs << ",\"threads\":[";
      size_t j = 0;
      for (const auto& thread : entry.threads) out << (j++ ? "," : "") << '"' << escape(thread) << '"';
      out << "],\"processes\":[";
      j = 0;
      for (const auto& process : entry.processes) out << (j++ ? "," : "") << '"' << escape(process) << '"';
      out << "]}";
    }
    out << "],\"denied\":" << s.denied << ",\"recentDenials\":[";
    for (size_t j = 0; j < s.recentDenials.size(); ++j) out << (j ? "," : "") << s.recentDenials[j];
    out << "]}";
    return out.str();
  }
  // A generation's own: whether it went through the launcher, what the launcher reported, and what /proc
  // showed once it was ready.
  std::string generationSandboxJson(const ProcessGeneration& p) const {
    std::ostringstream out;
    out << "{\"mode\":\"" << sandbox.mode << "\",\"launched\":" << (p.launched ? "true" : "false")
        << ",\"ordinaryServer\":\"threaded"
        << "\",\"threadedProtocol\":" << p.threadedProtocol
        << ",\"defaultCpuLimitMs\":" << config.processCpuLimitMs(p.durable)
        << ",\"limitsEnforced\":" << (p.threadedProtocol == (p.durable ? 3u : 5u) ? "true" : "false");
    if (p.durable) out << ",\"durableServer\":\"" <<
        (p.durableTestStorage ? "threaded-test" : "threaded") << '"';
    if (p.launched) out << ",\"launcherSha256\":\"" << sandbox.launcherSha256 << "\",\"launcherVersion\":\"" << escape(recordField(p.launchRecord, "version"))
        << "\",\"launch\":" << jsonOrNull(p.launchRecord);
    out << ",\"syscalls\":{\"mode\":\"" << escape(p.syscallMode) << "\",\"supervised\":"
#ifdef __linux__
        << (p.syscalls ? "true" : "false")
#else
        << "false"
#endif
        << ",\"steadyMode\":\"" << escape(p.launched && sandbox.syscalls.steady.active ? sandbox.syscalls.steady.mode : std::string("off"))
        << "\",\"notifications\":" << p.syscallNotifications << ",\"interrupted\":" << p.syscallInterrupted << ",\"observed\":[";
    size_t i = 0;
    for (const auto& [number, count] : p.observedCalls) {
      if (i++) out << ',';
      out << "{\"call\":" << number << ",\"name\":\"" << escape(sandbox.syscalls.name(number)) << "\",\"count\":" << count << ",\"threads\":[";
      size_t j = 0;
      const auto threads = p.observedThreads.find(number);
      if (threads != p.observedThreads.end()) for (const auto& thread : threads->second) out << (j++ ? "," : "") << '"' << escape(thread) << '"';
      out << "]}";
    }
    out << "]},\"wasmMemoryCapMiB\":" << p.wasmMemoryCapMiB << ",\"observed\":" << p.observedSandbox << "}";
    return out.str();
  }
  // The digest of a workerd file this Server may launch: the one it hashed when it loaded the allowlist,
  // or, for a file replaced since, the background hasher's. Empty while a replaced file is not hashed yet.
  std::string programDigest(const BinarySignature& signature) const {
    if (!signature.valid) return {};
    const auto& s = sandbox.syscalls;
    if (s.programSignature.valid && signature == s.programSignature) return s.programSha256;
    return hasher.lookup(signature);
  }
  // A workerd file this Server cannot name yet is not launched against the allowlist: the pair would
  // be refused and the slot would record a launch failure for a file that may well be the right one. The
  // digest lands from the background hasher within a moment, and the slot tries again; after five seconds
  // the spawn goes ahead and the launcher reports the pair it was given.
  bool launchReady(Slot& s) {
    if (!sandbox.active || !sandbox.syscalls.active) return true;
    const auto& program = config.threadedExecutable;
    const auto signature = statSignature(program);
    if (!signature.valid || !programDigest(signature).empty()) { s.digestWaitSince = 0; return true; }
    hasher.request(program, signature);
    const auto now = mono();
    if (s.digestWaitSince == 0) s.digestWaitSince = now;
    return now - s.digestWaitSince > 5000;
  }
#ifdef __linux__
  // The interpreter and libraries of the workerd file open as `fd`, once per file.
  void resolveSharedObjects(int fd, const BinarySignature& signature) {
    if (sandbox.sharedObjectsFor.valid && signature == sandbox.sharedObjectsFor) return;
    sandbox.sharedObjects = sharedObjects(fd, config.threadedExecutable);
    sandbox.sharedObjectsFor = signature;
  }
  // The launcher's command line for a process (PROTOCOL.md): the sandbox's layers and binds, the system call
  // allowlist and the digest of the workerd this launch runs, then workerd's own command line.
  std::vector<std::string> launcherCommand(bool check, const std::vector<std::string>& program,
      const std::string& programSha256 = {}, bool durable = false) const {
    std::vector<std::string> args = {sandbox.launcherPath, "--status-fd", std::to_string(LAUNCHER_STATUS_FD), "--program-fd",
        std::to_string(LAUNCHER_PROGRAM_FD), "--parent-pid", std::to_string(getpid()), "--root", sandbox.root,
        "--user", "--net", "--ipc", "--uts", "--drop-caps", "--no-new-privs", "--non-dumpable"};
    if (sandbox.syscalls.active) {
      args.push_back("--seccomp");
      args.push_back(sandbox.syscalls.mode);
      args.push_back("--allow-file");
      args.push_back(sandbox.syscalls.path);
      args.push_back("--program-sha256");
      // A file this Server cannot name is never launched against a list that names another one: the
      // launcher refuses the pair and reports it as a launch failure (PROTOCOL.md, step `allowlist`).
      args.push_back(programSha256.empty() ? "unknown" : programSha256);
    }
    if (!check) args.push_back("--threaded");
    auto bind = [&](const char* option, const std::string& path) { args.push_back(option); args.push_back(path); };
    for (const auto& path : sandbox.sharedObjects) bind("--bind", path);
    bind("--bind-rw", "/dev/null");
    bind("--bind", "/dev/urandom");
    bind("--bind-optional", "/sys/devices/system/cpu");
    bind("--bind-optional", "/etc/localtime");
    // The steady-state table is read by workerd itself, after the mount namespace exists, so unlike the
    // startup table -- which the launcher reads before it builds that namespace -- its file has to be in it.
    if (sandbox.syscalls.steady.active) bind("--bind", sandbox.syscalls.steady.path);
    bind("--bind-rw", runDirectory);
    // A durable process writes its objects' databases.
    if (durable) bind("--bind-rw", durableDirectory());
    if (!check && !sandbox.bindForTest.empty()) bind("--bind", sandbox.bindForTest);
    if (check) args.push_back("--check");
    args.push_back("--");
    args.insert(args.end(), program.begin(), program.end());
    return args;
  }
  // The pinned launcher, executed through its descriptor.
  std::string launcherExecutable() const { return "/proc/self/fd/" + std::to_string(sandbox.launcherFd); }
  // The startup check: the launcher sets up a process's whole environment with this Server's paths, then
  // exits instead of executing workerd. Returns its `check` record; throws its `failed` one.
  std::string runCheck(int program) {
    int fds[2];
    // A socket, not a pipe: the launcher writes its records with sendmsg, which in the observe mode also
    // carries the filter's notification listener (PROTOCOL.md).
    if (socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, fds) != 0)
      throw std::runtime_error(std::string("cannot create the launcher's status socket: ") + strerror(errno));
    const int statusRead = raised(fds[0]), statusWrite = raised(fds[1]);
    auto closeRead = kj::defer([statusRead] { ::close(statusRead); });
    posix_spawn_file_actions_t actions;
    posix_spawn_file_actions_init(&actions);
    auto cleanupActions = kj::defer([&] { posix_spawn_file_actions_destroy(&actions); });
    inherit<LAUNCHER_STATUS_FD>(actions, statusWrite);
    inherit<LAUNCHER_PROGRAM_FD>(actions, program);
    posix_spawnattr_t attr;
    posix_spawnattr_init(&attr);
    auto cleanupAttr = kj::defer([&] { posix_spawnattr_destroy(&attr); });
    sigset_t mask, defaults; sigemptyset(&mask); sigemptyset(&defaults);
    sigaddset(&defaults, SIGTERM); sigaddset(&defaults, SIGINT);
    posix_spawnattr_setsigmask(&attr, &mask); posix_spawnattr_setsigdefault(&attr, &defaults);
    posix_spawnattr_setflags(&attr, POSIX_SPAWN_SETSIGMASK | POSIX_SPAWN_SETSIGDEF);
    auto args = launcherCommand(true, {config.threadedExecutable}, sandbox.syscalls.programSha256);
    std::vector<char*> argv;
    for (auto& arg : args) argv.push_back(arg.data());
    argv.push_back(nullptr);
    pid_t pid = 0;
    const auto path = launcherExecutable();
    const int error = posix_spawn(&pid, path.c_str(), &actions, &attr, argv.data(), environ);
    ::close(statusWrite);
    if (error != 0) throw std::runtime_error(std::string("cannot start the launcher: ") + strerror(error));
    int status = 0;
    const auto deadline = mono() + 10000;
    while (waitpid(pid, &status, WNOHANG) == 0) {
      if (mono() > deadline) { kill(pid, SIGKILL); while (waitpid(pid, &status, 0) < 0 && errno == EINTR) {} break; }
      std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    std::string records;
    char buffer[4096];
    for (;;) {
      alignas(struct cmsghdr) char control[CMSG_SPACE(sizeof(int))];
      struct iovec part = {buffer, sizeof buffer};
      struct msghdr message = {};
      message.msg_iov = &part;
      message.msg_iovlen = 1;
      message.msg_control = control;
      message.msg_controllen = sizeof control;
      const auto n = ::recvmsg(statusRead, &message, 0);
      if (n < 0 && errno == EINTR) continue;
      if (n <= 0) break;
      // The check installs the same filter as a launch; its listener has nothing to supervise.
      for (auto* header = CMSG_FIRSTHDR(&message); header != nullptr; header = CMSG_NXTHDR(&message, header)) {
        if (header->cmsg_level != SOL_SOCKET || header->cmsg_type != SCM_RIGHTS || header->cmsg_len != CMSG_LEN(sizeof(int))) continue;
        int received = -1;
        memcpy(&received, CMSG_DATA(header), sizeof received);
        if (received >= 0) ::close(received);
      }
      records.append(buffer, size_t(n));
    }
    std::string check, failed;
    std::istringstream lines(records);
    for (std::string line; std::getline(lines, line);) {
      const auto event = recordField(line, "event");
      if (event == "check") check = line; else if (event == "failed") failed = line;
    }
    if (!failed.empty()) {
      sandbox.checkRecord = failed;
      throw std::runtime_error(recordField(failed, "step") + ": " + recordField(failed, "error") + ": " + recordField(failed, "errnoText"));
    }
    const bool exited = WIFEXITED(status) && WEXITSTATUS(status) == 0;
    if (!exited || check.empty() || recordField(check, "protocol") != std::to_string(LAUNCHER_PROTOCOL))
      throw std::runtime_error("the launcher's check did not pass (" + std::string(WIFEXITED(status) ? "exit " + std::to_string(WEXITSTATUS(status))
          : "signal " + std::to_string(WTERMSIG(status))) + ", record " + (check.empty() ? "none" : check) + ")");
    return check;
  }
#endif
#ifdef __linux__
  // Loads the allowlist the launcher is to install and checks that it belongs to the workerd this
  // Server runs: the file says which workerd it was generated for, and `programFd` is the file itself.
  // Throws for every reason the filter cannot go on; the caller decides what that means for the mode.
  void loadAllowlist(int programFd, const BinarySignature& programSignature) {
    auto& s = sandbox.syscalls;
    s.mode = config.syscallsMode;
    if (s.mode == "off") {
      s.reason = "sandbox.syscalls.mode is off";
      return;
    }
    if (s.path.empty()) throw std::runtime_error("no allowlist path");
    const int fd = ::open(s.path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) throw std::runtime_error("cannot open the system call allowlist " + s.path + ": " + strerror(errno));
    const int allowFd = raised(fd);
    auto closeAllowFd = kj::defer([allowFd] { ::close(allowFd); });
    s.sha256 = BinaryHasher::digestOf(allowFd);
    const auto text = readText(s.path);
    if (text.empty()) throw std::runtime_error("the system call allowlist " + s.path + " is empty");
    const auto parsed = parseAllowlist(text);
    if (parsed.calls.empty()) throw std::runtime_error("the system call allowlist " + s.path + " holds no call");
    if (parsed.workerdSha256.empty() || std::any_of(parsed.workerdSha256.begin(), parsed.workerdSha256.end(),
        [](const std::string& digest) { return digest.size() != 64; }))
      throw std::runtime_error("the system call allowlist " + s.path + " does not say which workerd it was generated for");
    s.calls = parsed.calls.size();
    s.names = parsed.names;
    s.workerdSha256 = parsed.workerdSha256;
    // The digest of the workerd this Server launches, computed once here (the background hasher's answer
    // comes too late for the first spawn, and every launch is compared against this one).
    s.programSignature = programSignature;
    s.programSha256 = BinaryHasher::digestOf(programFd);
    if (s.programSha256.empty()) {
      throw std::runtime_error("cannot hash the threaded executable " + config.threadedExecutable);
    }
    // The list has to cover the bytes this Server runs; which of its digests that is, is recorded.
    if (std::find(s.workerdSha256.begin(), s.workerdSha256.end(), s.programSha256) == s.workerdSha256.end()) {
      std::string named;
      for (const auto& digest : s.workerdSha256) named += (named.empty() ? "" : ",") + digest.substr(0, 12);
      throw std::runtime_error("the system call allowlist " + s.path + " was generated for workerd " + named +
          ", and this Server runs " + s.programSha256.substr(0, 12) + ": an allowlist belongs to the bytes it was measured on");
    }
    s.workerdMatched = s.programSha256;
    s.active = true;
    s.reason = {};
  }
  // The steady-state table, read here for the same reasons as the startup one: the file workerd is
  // handed must name the bytes this Server runs, and the digest this Server reports must be of the bytes it
  // hands over. Its own failure takes nothing else with it -- the narrowing stays off with its reason -- and
  // in `launcher` mode, which guarantees the sandbox, a steady mode that cannot be honoured refuses the
  // start, like the startup table (setUpSandbox below).
  void loadSteadyAllowlist() {
    auto& s = sandbox.syscalls.steady;
    s.mode = config.steadySyscallsMode;
    if (s.mode == "off") {
      s.reason = "sandbox.syscalls.steady.mode is off";
      return;
    }
    if (!sandbox.syscalls.active) throw std::runtime_error(
        "the steady-state table needs the startup table: " + sandbox.syscalls.reason);
    if (s.path.empty()) throw std::runtime_error("no steady-state allowlist path");
    const int fd = ::open(s.path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) throw std::runtime_error("cannot open the steady-state system call allowlist " + s.path + ": " + strerror(errno));
    const int allowFd = raised(fd);
    auto closeAllowFd = kj::defer([allowFd] { ::close(allowFd); });
    s.sha256 = BinaryHasher::digestOf(allowFd);
    const auto parsed = parseAllowlist(readText(s.path));
    if (parsed.calls.empty()) throw std::runtime_error("the steady-state system call allowlist " + s.path + " holds no call");
    if (parsed.workerdSha256.empty() || std::any_of(parsed.workerdSha256.begin(), parsed.workerdSha256.end(),
        [](const std::string& digest) { return digest.size() != 64; }))
      throw std::runtime_error("the steady-state system call allowlist " + s.path + " does not say which workerd it was generated for");
    if (std::find(parsed.workerdSha256.begin(), parsed.workerdSha256.end(), sandbox.syscalls.programSha256) == parsed.workerdSha256.end()) {
      std::string named;
      for (const auto& digest : parsed.workerdSha256) named += (named.empty() ? "" : ",") + digest.substr(0, 12);
      throw std::runtime_error("the steady-state system call allowlist " + s.path + " was generated for workerd " + named +
          ", and this Server runs " + sandbox.syscalls.programSha256.substr(0, 12) +
          ": an allowlist belongs to the bytes it was measured on");
    }
    s.calls = parsed.calls.size();
    s.workerdSha256 = parsed.workerdSha256;
    s.workerdMatched = sandbox.syscalls.programSha256;
    s.active = true;
    s.reason = {};
  }
#endif
  // Whether the processes start through the launcher (ServerConfig.sandbox). "launcher" refuses to
  // start when the check fails; "auto" then starts workerd directly and says so (the [sandbox] line and the
  // state endpoint). Not Linux: the launcher does not exist there.
  void setUpSandbox() {
    auto& b = sandbox;
    b.mode = config.sandboxMode;
    b.launcherPath = config.launcherPath;
    b.root = directory + "/sandbox";
    b.syscalls.path = config.allowlistPath;
    b.syscalls.mode = config.syscallsMode;
    b.syscalls.reason = "the sandbox is not in effect";
    b.syscalls.steady.path = config.steadyAllowlistPath;
    b.syscalls.steady.mode = config.steadySyscallsMode;
    b.syscalls.steady.reason = "the sandbox is not in effect";
    if (b.mode == "off") {
      b.reason = "sandbox.mode is off";
      b.syscalls.reason = "sandbox.mode is off";
      b.syscalls.steady.reason = "sandbox.mode is off";
      std::cout << "[sandbox] " << sandboxStateJson() << std::endl;
      return;
    }
#ifndef __linux__
    b.reason = "the launcher exists on Linux only";
    b.syscalls.reason = "the launcher exists on Linux only";
    b.syscalls.steady.reason = "the launcher exists on Linux only";
    std::cout << "[sandbox] " << sandboxStateJson() << std::endl;
    KJ_REQUIRE(b.mode != "launcher", "sandbox.mode is launcher, but the launcher exists on Linux only");
#else
    const auto started = mono();
    try {
      if (b.launcherPath.empty()) throw std::runtime_error("no launcher path");
      const int fd = ::open(b.launcherPath.c_str(), O_RDONLY | O_CLOEXEC);
      if (fd < 0) throw std::runtime_error("cannot open the launcher " + b.launcherPath + ": " + strerror(errno));
      b.launcherFd = raised(fd);
      struct stat info;
      if (fstat(b.launcherFd, &info) != 0 || !S_ISREG(info.st_mode) || !(info.st_mode & 0111))
        throw std::runtime_error("the launcher " + b.launcherPath + " is not an executable file");
      b.launcherSignature = b.diskSignature = signatureOf(info);
      b.launcherSha256 = BinaryHasher::digestOf(b.launcherFd);
      std::filesystem::create_directories(b.root);
      std::filesystem::permissions(b.root, std::filesystem::perms::owner_all, std::filesystem::perm_options::replace);
      const auto& executable = config.threadedExecutable;
      const int program = ::open(executable.c_str(), O_RDONLY | O_CLOEXEC);
      if (program < 0) throw std::runtime_error("cannot open the threaded executable " + executable + ": " + strerror(errno));
      const int raisedProgram = raised(program);
      auto closeProgram = kj::defer([raisedProgram] { ::close(raisedProgram); });
      struct stat programInfo;
      if (fstat(raisedProgram, &programInfo) != 0) throw std::runtime_error("cannot stat the workerd executable");
      try {
        resolveSharedObjects(raisedProgram, signatureOf(programInfo));
      } catch (const kj::Exception& error) {
        throw std::runtime_error(error.getDescription().cStr());
      }
      // The allowlist before the check, so the check installs the filter a launch would. Its own
      // failure does not take the layers that do work with it: the filter stays off with its reason, and
      // `launcher` -- the mode that guarantees the sandbox -- refuses to start below.
      try {
        loadAllowlist(raisedProgram, signatureOf(programInfo));
      } catch (const std::exception& error) {
        b.syscalls.active = false;
        b.syscalls.reason = error.what();
      }
      // The steady-state table is handed to workerd itself, so it is loaded here for the same reasons:
      // the digest this Server reports is of the bytes it hands over, and a table that names other workerd
      // bytes never reaches a process.
      try {
        loadSteadyAllowlist();
      } catch (const std::exception& error) {
        b.syscalls.steady.active = false;
        b.syscalls.steady.reason = error.what();
      }
      if (b.syscalls.mode == "observe" && b.syscalls.steady.mode == "observe") {
        b.syscalls.steady.active = false;
        b.syscalls.steady.reason = "the startup table's observe mode holds the process's only seccomp notification listener; "
            "the steady-state observe filter cannot be installed (EBUSY); set the startup table to enforce for steady observe";
      }
      b.checkRecord = runCheck(raisedProgram);
      b.launcherVersion = recordField(b.checkRecord, "version");
      b.active = true;
      b.reason = {};
    } catch (const std::exception& error) {
      b.reason = error.what();
      if (b.launcherFd >= 0) { ::close(b.launcherFd); b.launcherFd = -1; }
    }
    b.checkMs = mono() - started;
    std::cout << "[sandbox] " << sandboxStateJson() << std::endl;
    if (!b.active && b.mode == "auto")
      std::cout << "[sandbox] {\"event\":\"warning\",\"warning\":\"sandbox.mode is auto and the launcher cannot set up the workerd "
                   "processes' environment here: workerd starts without it\",\"reason\":\"" << escape(b.reason) << "\"}" << std::endl;
    KJ_REQUIRE(b.active || b.mode != "launcher", "sandbox.mode is launcher, and the launcher cannot set up the workerd processes' environment here",
        b.reason.c_str());
    // The allowlist: `launcher` guarantees the whole sandbox, so a filter that cannot go on refuses
    // the start; `auto` says so and runs the layers that do work.
    if (b.active && config.syscallsMode != "off" && !b.syscalls.active) {
      std::cout << "[sandbox] {\"event\":\"warning\",\"warning\":\"sandbox.syscalls.mode is " << escape(config.syscallsMode)
                << " and the system call allowlist cannot be installed: workerd runs without the filter, with every other layer in"
                   " effect\",\"reason\":\"" << escape(b.syscalls.reason) << "\"}" << std::endl;
      KJ_REQUIRE(b.mode != "launcher", "sandbox.mode is launcher, and the system call allowlist cannot be installed",
          b.syscalls.reason.c_str());
    }
    // The same for the steady-state table: `launcher` guarantees what is configured, so a narrowing that
    // cannot be set up refuses the start; `auto` says so and runs without it.
    if (b.active && config.steadySyscallsMode != "off" && !b.syscalls.steady.active) {
      std::cout << "[sandbox] {\"event\":\"warning\",\"warning\":\"sandbox.syscalls.steady.mode is " << escape(config.steadySyscallsMode)
                << " and the steady-state system call table cannot be handed to the workerd processes: they run under the startup"
                   " table alone, with every other layer in effect\",\"reason\":\"" << escape(b.syscalls.steady.reason) << "\"}" << std::endl;
      KJ_REQUIRE(b.mode != "launcher", "sandbox.mode is launcher, and the steady-state system call table cannot be installed",
          b.syscalls.steady.reason.c_str());
    }
#endif
  }
  // A launch that failed before workerd ran: the launcher's `failed` record, or no `exec` record at all.
  void recordLaunchFailure(Slot& s, ProcessGeneration& p) {
    ++s.launchFailures; ++sandbox.failures;
    const auto& record = p.launchFailure;
    p.lastReason = record.empty() ? "launch failed: the launcher wrote no record (" + p.exitStatus + ")"
        : "launch failed: " + recordField(record, "step") + ": " + recordField(record, "error") + ": " + recordField(record, "errnoText");
    s.lastExitCategory = "launch-failed";
    std::ostringstream out;
    out << "{\"processId\":\"" << p.id << "\",\"processClass\":\"" << processClass(p) << "\",\"generation\":"
        << p.generation << ",\"pid\":" << p.spawnPid << ",\"observedAtUnixMs\":" << wall() << ",\"exit\":\"" << escape(p.exitStatus)
        << "\",\"reason\":\"" << escape(p.lastReason) << "\",\"failures\":" << s.launchFailures << ",\"record\":" << jsonOrNull(record) << "}";
    s.lastLaunchFailure = out.str();
    if (recentLaunchFailures.size() == 32) recentLaunchFailures.pop_front();
    recentLaunchFailures.push_back(out.str());
    std::cout << "[process-launch] " << out.str() << std::endl;
  }
  // A process the system call filter ended (the enforce mode): the exit category of this slot, a
  // record of the evidence -- the exit signal, the allowlist the filter was built from, and the last call
  // this generation reported while it was in the observe mode -- and the slot's own restart backoff. The
  // kernel also writes an audit record (`audit: type=1326 ... sig=31 syscall=<number>`) naming the call,
  // which a host with a readable kernel log keeps; the Server reports what it can see itself.
  void recordSyscallDenial(Slot& s, ProcessGeneration& p) {
    ++sandbox.syscalls.denied;
    p.lastReason = "ended by the system call filter (signal " + std::to_string(SYSCALL_DENIED_SIGNAL) + ")";
    s.lastExitCategory = "syscall-denied";
    s.lastReason = p.lastReason;
    std::ostringstream out;
    out << "{\"processId\":\"" << p.id << "\",\"processClass\":\"" << processClass(p) << "\",\"generation\":"
        << p.generation << ",\"pid\":" << p.spawnPid << ",\"observedAtUnixMs\":" << wall() << ",\"exit\":\"" << escape(p.exitStatus)
        << "\",\"reason\":\"" << escape(p.lastReason) << "\",\"mode\":\"" << escape(p.syscallMode)
        << "\",\"steadyMode\":\"" << escape(sandbox.syscalls.steady.active ? sandbox.syscalls.steady.mode : std::string("off"))
        << "\",\"steadyAllowlistSha256\":\"" << sandbox.syscalls.steady.sha256
        << "\",\"steadyAllowlistCalls\":" << sandbox.syscalls.steady.calls << ",\"allowlistSha256\":\""
        << sandbox.syscalls.sha256 << "\",\"allowlistCalls\":" << sandbox.syscalls.calls << ",\"workerdSha256\":\""
        << sandbox.syscalls.workerdMatched << "\",\"reportedWhileObserving\":[";
    size_t i = 0;
    for (const auto& [number, count] : p.observedCalls) {
      if (i++) out << ',';
      out << "{\"call\":" << number << ",\"name\":\"" << escape(sandbox.syscalls.name(number)) << "\",\"count\":" << count << "}";
    }
    out << "],\"inFlight\":" << p.inFlight << ",\"dispatchedCount\":" << p.dispatched
        << ",\"auditRecordHint\":\"the kernel's seccomp audit record names the call number (sig=31)\"}";
    if (sandbox.syscalls.recentDenials.size() == 32) sandbox.syscalls.recentDenials.pop_front();
    sandbox.syscalls.recentDenials.push_back(out.str());
    std::cout << "[process-syscall-denied] " << out.str() << std::endl;
  }
  // The launcher file on disk against the one this Server pinned: a change raises the restart hint only.
  void checkLauncher() {
    if (!sandbox.active) return;
    const auto disk = statSignature(sandbox.launcherPath);
    if (disk.valid && !(disk == sandbox.diskSignature)) {
      sandbox.diskSignature = disk;
      hasher.request(sandbox.launcherPath, disk);
    }
    const auto digest = disk.valid && disk == sandbox.launcherSignature ? sandbox.launcherSha256 : hasher.lookup(sandbox.diskSignature);
    const bool changed = !disk.valid || (!digest.empty() && digest != sandbox.launcherSha256);
    if (changed && !sandbox.changedOnDisk) {
      sandbox.changedOnDisk = true; sandbox.changedAtUnixMs = wall();
      std::cout << "[sandbox] {\"event\":\"launcher-changed\",\"path\":\"" << escape(sandbox.launcherPath) << "\",\"startedWithSha256\":\""
          << sandbox.launcherSha256 << "\",\"diskSha256\":\"" << digest << "\",\"observedAtUnixMs\":" << sandbox.changedAtUnixMs
          << ",\"note\":\"no rotation; restart the Server to use it\"}" << std::endl;
    } else if (!changed && sandbox.changedOnDisk && !digest.empty()) {
      sandbox.changedOnDisk = false;
    }
  }
  // A rotation spawns the slot's next generation beside the current one; each generation has its
  // own socket name, so the two never collide.
  void spawn(Slot& s, size_t index, bool rotation = false) {
    auto p = std::make_shared<ProcessGeneration>();
    p->durableTestStorage = s.durable && config.threadedDurableTestStorage;
    const auto& executable = config.threadedExecutable;
    p->id = s.id; p->quarantine = s.quarantine; p->durable = s.durable; p->generation = ++s.generation; p->rotation = rotation;
    p->cpuUsage = cpuUsage;
    p->timer = &provider.getTimer();
    p->socketName = p->id + "-" + std::to_string(p->generation) + ".sock";
    p->socketPath = runDirectory + "/" + p->socketName;
    // The channels (see process-pool.h): created here, inherited by the child under fixed numbers,
    // and the Server's copies of the child's ends closed once it is spawned.
    auto [eventRead, eventWrite] = eventPipe();
    p->eventFd = eventRead;
    auto closeEventWrite = kj::defer([fd = eventWrite] { ::close(fd); });
    p->eventChannel = true;
    p->eventDigest = EVP_MD_CTX_new();
    KJ_REQUIRE(p->eventDigest && EVP_DigestInit_ex(p->eventDigest, EVP_sha256(), nullptr) == 1, "cannot hash the event channel");
    const int listener = listenUnix(p->socketPath, SOMAXCONN);
    auto closeListener = kj::defer([listener] { ::close(listener); });
    const int lifecycle = p->lifecycle.create();
    auto closeLifecycle = kj::defer([lifecycle] { ::close(lifecycle); });
    if (!rotation && p->generation > 1) ++s.restarts;
    auto signal = kj::newPromiseAndFulfiller<void>();
    p->exited = kj::mv(signal.fulfiller); p->exitSignal = kj::mv(signal.promise).fork();
    if (!egressAddress.empty()) {
      unsigned char random[16];
      KJ_REQUIRE(RAND_bytes(random, sizeof(random)) == 1, "cannot draw an egress token");
      static const char* digits = "0123456789abcdef";
      for (auto byte : random) { p->egressToken.push_back(digits[byte >> 4]); p->egressToken.push_back(digits[byte & 15]); }
    }
    p->wasmMemoryCapMiB = wasmMemoryCapMiB();
    posix_spawn_file_actions_t actions;
    KJ_REQUIRE(posix_spawn_file_actions_init(&actions) == 0);
    auto cleanupActions = kj::defer([&] { posix_spawn_file_actions_destroy(&actions); });
    auto logPath = directory + "/logs/workerd.log";
    // In serve mode a drainer process outside the event loop owns the read ends
    // and appends whole lines to logs/workerd.log, so a slow sink never blocks workerd.
    WorkerdOutput::Pipes output;
    const bool piped = WorkerdOutput::open(output);
    if (piped) {
      output.stdoutWrite = raised(output.stdoutWrite);
      output.stderrWrite = raised(output.stderrWrite);
      inherit<STDOUT_FILENO>(actions, output.stdoutWrite);
      inherit<STDERR_FILENO>(actions, output.stderrWrite);
    } else {
      KJ_REQUIRE(posix_spawn_file_actions_addopen(&actions, spawnTarget<STDOUT_FILENO>(),
          logPath.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0600) == 0);
      KJ_REQUIRE(posix_spawn_file_actions_adddup2(&actions, STDOUT_FILENO, spawnTarget<STDERR_FILENO>()) == 0);
    }
    const bool returnsBudgets = p->durable;
    auto parent = parentPipe(returnsBudgets);
    if (returnsBudgets) p->durableBudgets = std::make_shared<DurableBudgetRegistry>();
    const int parentRead = parent.first;
    p->parentWrite = parent.second;
    auto closeParentRead = kj::defer([parentRead] { ::close(parentRead); });
    // No action overwrites a later action's source or the pinned launcher executable.
    inherit<EVENT_FD>(actions, eventWrite);
    inherit<LISTEN_FD>(actions, listener);
    inherit<LIFECYCLE_FD>(actions, lifecycle);
    inherit<PARENT_FD>(actions, parentRead);
    // The Durable Object log channel: the node keeps its own end and reads the frames the process ships.
    int durableLogFd = -1;
    auto closeDurableLog = kj::defer([&durableLogFd] { if (durableLogFd >= 0) ::close(durableLogFd); });
    if (p->durable && !p->durableTestStorage && durableChannelOpen) {
      durableLogFd = raised(durableChannelOpen(p->id + "-" + std::to_string(p->generation),
          p->generation));
      if (durableLogFd >= 0) {
        inherit<DURABLE_LOG_FD>(actions, durableLogFd);
      }
    }
    // The workerd file this generation runs, opened by the Server itself: the generation's identity is
    // this descriptor's (no /proc/<pid>/exe, whose path differs in the launcher's mount namespace), and the
    // launcher binds exactly this file. Hashed through the descriptor, off the event loop, once per file.
    const int program = raised(::open(executable.c_str(), O_RDONLY | O_CLOEXEC));
    KJ_REQUIRE(program >= 0, "cannot open the workerd executable", executable.c_str(), strerror(errno));
    auto closeProgram = kj::defer([program] { ::close(program); });
    struct stat programInfo;
    KJ_REQUIRE(fstat(program, &programInfo) == 0, "cannot stat the workerd executable", executable.c_str());
    p->spawnBinary = signatureOf(programInfo);
    hasher.request(program, p->spawnBinary);
    int statusWrite = -1;
    auto closeStatusWrite = kj::defer([&statusWrite] { if (statusWrite >= 0) ::close(statusWrite); });
#ifdef __linux__
    if (sandbox.active) {
      try {
        resolveSharedObjects(program, p->spawnBinary);
      } catch (const kj::Exception& error) {
        // A workerd file whose libraries cannot be resolved: the previous list is used, and the launch shows it.
        std::cout << "[sandbox] {\"event\":\"warning\",\"warning\":\"cannot resolve the workerd executable's libraries\",\"reason\":\""
            << escape(error.getDescription().cStr()) << "\"}" << std::endl;
      }
      int fds[2];
      // A socket, not a pipe: the launcher writes its records with sendmsg, and in the observe mode of the
      // allowlist that record carries the filter's notification listener (PROTOCOL.md).
      KJ_REQUIRE(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, fds) == 0, "cannot create the launcher's status socket");
      p->statusFd = raised(fds[0]);
      statusWrite = raised(fds[1]);
      fcntl(p->statusFd, F_SETFL, fcntl(p->statusFd, F_GETFL) | O_NONBLOCK);
      p->launched = true;
      if (sandbox.syscalls.active) p->syscallMode = sandbox.syscalls.mode;
      inherit<LAUNCHER_STATUS_FD>(actions, statusWrite);
      inherit<LAUNCHER_PROGRAM_FD>(actions, program);
    }
    if (!p->durable) {
      // The new process opens its own statm before the launcher changes the
      // mount namespace. Keep only that read-only descriptor in the child.
      KJ_REQUIRE(posix_spawn_file_actions_addopen(
          &actions, spawnTarget<ORDINARY_RSS_FD>(), "/proc/self/statm", O_RDONLY, 0) == 0,
          "cannot arrange the ordinary RSS descriptor");
    }
#endif
    posix_spawnattr_t attr; KJ_REQUIRE(posix_spawnattr_init(&attr) == 0);
    auto cleanupAttr = kj::defer([&] { posix_spawnattr_destroy(&attr); });
    sigset_t mask, defaults; sigemptyset(&mask); sigemptyset(&defaults);
    sigaddset(&defaults, SIGTERM); sigaddset(&defaults, SIGINT);
    posix_spawnattr_setsigmask(&attr, &mask); posix_spawnattr_setsigdefault(&attr, &defaults);
    posix_spawnattr_setflags(&attr, POSIX_SPAWN_SETSIGMASK | POSIX_SPAWN_SETSIGDEF);
    // Per-child configuration must not mutate the Server's environment. workerd gets the variables below and the
    // ones this node sets for it, nothing else of the node's environment: no management token, storage key or other
    // credential the node was given reaches a workerd process (directly or through the launcher, which passes its
    // environment on with PWD=/ added).
    std::vector<std::string> childEnvironment;
    for (char** entry = environ; *entry; ++entry) {
      std::string value(*entry);
      if (workerdInherits(value.substr(0, value.find('=')))) childEnvironment.push_back(std::move(value));
    }
    childEnvironment.push_back("COWORKERD_CPU_LIMIT_MS=" + std::to_string(config.processCpuLimitMs(p->durable)));
    childEnvironment.push_back("COWORKERD_MEMORY_LIMIT_MIB=" + std::to_string(config.memoryLimitMiB));
    childEnvironment.push_back("COWORKERD_EVENT_FD=" + std::to_string(EVENT_FD));
    childEnvironment.push_back("COWORKERD_LIFECYCLE_FD=" + std::to_string(LIFECYCLE_FD));
    childEnvironment.push_back("COWORKERD_PARENT_FD=" + std::to_string(PARENT_FD));
    if (p->durable && config.alarmWallMsForTest) {
      childEnvironment.push_back("COWORKERD_INTERNAL_TEST_ALARM_WALL_MS=" +
          std::to_string(*config.alarmWallMsForTest));
    }
    // The Durable Object log (workerd's patch coworkerd-wal-shipper.h): where to ship the frames, how long a commit
    // waits for the node's answer, and when to checkpoint.
    if (durableLogFd >= 0) {
      childEnvironment.push_back("COWORKERD_DO_WAL_FD=" + std::to_string(DURABLE_LOG_FD));
      childEnvironment.push_back("COWORKERD_DO_CONFIRM_TIMEOUT_MS=" + std::to_string(durableLog.confirmTimeoutMs));
      childEnvironment.push_back("COWORKERD_DO_CHECKPOINT_BYTES=" + std::to_string(durableLog.checkpointBytes));
      childEnvironment.push_back("COWORKERD_DO_RESIDENT_OBJECTS=" + std::to_string(durableLog.residentObjects));
    }
    if (p->durableTestStorage) {
      childEnvironment.push_back("COWORKERD_DO_RESIDENT_OBJECTS=" + std::to_string(durableLog.residentObjects));
    }
    if (p->durable) {
      childEnvironment.push_back("COWORKERD_DO_MAX_HOMES=" + std::to_string(config.durableMaxHomes));
      for (const auto* name : {"COWORKERD_DO_TEST_TREES_PER_COPY",
               "COWORKERD_DO_TEST_PLACEMENT_BYTES", "COWORKERD_DO_TEST_BUSY_MS",
               "COWORKERD_DO_TEST_MAILBOX_EVENTS", "COWORKERD_DO_TEST_MAILBOX_BYTES",
               "COWORKERD_DO_TEST_FD_HEADROOM", "COWORKERD_DO_TEST_COMMIT_DELAY_MS",
               "COWORKERD_DO_TEST_REFUSE_GROUP", "COWORKERD_DO_TEST_LIFECYCLE_DIR",
               "COWORKERD_DO_TEST_SQL_MEMORY_BYTES", "COWORKERD_DO_TEST_OBJECT_SQL_MEMORY_BYTES"}) {
        if (const char* value = std::getenv(name)) childEnvironment.push_back(std::string(name) + "=" + value);
      }
    }
    if (p->durable && !p->durableTestStorage) {
      KJ_REQUIRE(durableLogFd >= 0, "cannot start a persistent durable home without a WAL channel");
      childEnvironment.push_back("COWORKERD_DO_STORAGE_DIR=" + durableDirectory());
      childEnvironment.push_back("COWORKERD_DO_SQL_DATABASE_SPILL_BYTES=" +
          std::to_string(durableLog.sqlDatabaseSpillBytes));
      childEnvironment.push_back("COWORKERD_DO_SQL_PROCESS_SPILL_BYTES=" +
          std::to_string(durableLog.sqlProcessSpillBytes));
    }
#ifdef __linux__
    // What only the process itself can do, once it serves (coworkerd-steady.h): narrow its system calls
    // to the steady table, and make itself non-dumpable again -- the launcher sets that bit before the
    // execve and the kernel undoes it. Both are asked for here and only where the sandbox is
    // in effect: without the launcher's environment there is nothing to narrow from.
    if (p->launched && sandbox.syscalls.steady.active) {
      childEnvironment.push_back("COWORKERD_SECCOMP_STEADY_MODE=" + sandbox.syscalls.steady.mode);
      childEnvironment.push_back("COWORKERD_SECCOMP_STEADY_FILE=" + sandbox.syscalls.steady.path);
    }
    if (p->launched) childEnvironment.push_back("COWORKERD_NON_DUMPABLE=1");
#endif
    childEnvironment.push_back("COWORKERD_THREADED_MEMORY_BYTES=" + std::to_string(config.threadedMemoryBytes));
    childEnvironment.push_back("COWORKERD_THREADED_RESIDENT_LIMIT=" + std::to_string(config.threadedResidentLimit));
    if (!p->durable) {
#ifdef __linux__
      childEnvironment.push_back("COWORKERD_ORDINARY_RSS_FD=" + std::to_string(ORDINARY_RSS_FD));
#endif
      childEnvironment.push_back(
          "COWORKERD_ORDINARY_COPY_LINGER_MS=" + std::to_string(config.ordinaryCopyLingerMs));
      childEnvironment.push_back("COWORKERD_ORDINARY_CPU_PERMILLE=" +
          std::to_string(std::max<uint64_t>(1, availableProcessCpuCapacity() * 1000)));
    }
    childEnvironment.push_back("COWORKERD_THREADED_WASM_MAX_MIB=" + std::to_string(p->wasmMemoryCapMiB));
    childEnvironment.push_back("COWORKERD_THREADED_IDLE_EVICT_MS=" + std::to_string(config.idleEvictMs));
    childEnvironment.push_back("COWORKERD_THREADED_BINDING_ADDRESS=" + bindingAddress);
    childEnvironment.push_back("COWORKERD_THREADED_EGRESS_ADDRESS=" + egressAddress);
    childEnvironment.push_back("COWORKERD_THREADED_EGRESS_TOKEN=" + p->egressToken);
    std::vector<char*> childEnv;
    for (auto& entry: childEnvironment) childEnv.push_back(entry.data());
    childEnv.push_back(nullptr);
    // workerd's command line; with the sandbox, the launcher's options before it (PROTOCOL.md), and the
    // launcher itself executed through the descriptor this Server pinned at startup.
    std::vector<std::string> args = {executable, std::to_string(LISTEN_FD), sourceAddress,
        p->id + ":" + std::to_string(p->generation), "1"};
    if (p->durableTestStorage) args.push_back("--durable-test-storage");
    else if (p->durable) args.push_back("--durable-storage");
    std::string file = executable;
    bool thpResetViaLauncher = false;
#ifdef __linux__
    if (p->launched) {
      args = launcherCommand(false, args, programDigest(p->spawnBinary), p->durable && !p->durableTestStorage);
      file = launcherExecutable();
      ++sandbox.launches;
      thpResetViaLauncher = true;
    } else {
      // The daemon disables THP, which survives exec. Use only the launcher's reset step when
      // sandbox layers are off or unavailable, so workerd still inherits the host's THP default.
      if (access(sandbox.launcherPath.c_str(), X_OK) == 0) {
        std::vector<std::string> unsandboxed = {sandbox.launcherPath, "--"};
        unsandboxed.insert(unsandboxed.end(), args.begin(), args.end());
        args = std::move(unsandboxed);
        file = sandbox.launcherPath;
        thpResetViaLauncher = true;
      } else if (!sandbox.thpInheritanceWarned) {
        const int error = errno;
        sandbox.thpInheritanceWarned = true;
        std::cout << "[sandbox] {\"event\":\"warning\",\"warning\":\"workerd inherits the daemon's THP disable flag because the launcher is unavailable\",\"launcherPath\":\""
            << escape(sandbox.launcherPath) << "\",\"reason\":\"" << escape(strerror(error)) << "\"}" << std::endl;
      }
    }
#endif
    std::vector<char*> argv;
    for (auto& arg : args) argv.push_back(arg.data());
    argv.push_back(nullptr);
    auto error = posix_spawn(&p->pid, file.c_str(), &actions, &attr, argv.data(), childEnv.data());
    if (error != 0) ::unlink(p->socketPath.c_str());
    KJ_REQUIRE(error == 0, "cannot spawn workerd", error);
    sandbox.thpResetViaLauncher = thpResetViaLauncher;
    p->spawnPid = p->pid;
    p->nextEventSync = mono() + LIMIT_EVENT_SYNC_MS;
    if (piped) WorkerdOutput::attach(output, index, p->id, processClassCode(*p), p->generation, p->pid);
    if (rotation) {
      s.incoming = p;
    } else {
      s.current = p;
      writePidFiles(*p, index);
    }
    event(*p, "spawn", rotation ? "rotation" : "");
    tasks.add(watchEvents(p));
    if (p->durableBudgets) tasks.add(watchDurableBudgets(p));
#ifdef __linux__
    // The launcher's records are read as they arrive, not only at readiness: in the observe mode its first
    // record carries the notification listener, and until this Server holds it a call outside the
    // allowlist would wait for a supervisor that is not there yet.
    if (p->launched) tasks.add(watchLaunch(p));
#endif
    tasks.add(initialize(p));
  }
#ifdef __linux__
  // Drains the launcher's status socket as it becomes readable, until the launcher's end closes (which the
  // execv does). Picks up the observe mode's notification listener and starts supervising it.
  kj::Promise<void> watchLaunch(std::shared_ptr<ProcessGeneration> p) {
    p->statusObserver = kj::heap<kj::UnixEventPort::FdObserver>(eventPort, p->statusFd, kj::UnixEventPort::FdObserver::OBSERVE_READ);
    while (p->statusFd >= 0 && !p->statusEnded) {
      co_await p->statusObserver->whenBecomesReadable();
      // Reading the record also takes the observe mode's notification listener and starts supervising it.
      p->readLaunch();
    }
    p->closeStatus();
  }
  // What the generation's supervisor thread saw since the last tick: counted, and reported by the event
  // loop, so the lines and the state endpoint are written where every other record of this Server is.
  void drainSyscallObservations(ProcessGeneration& p) {
    if (!p.syscalls) return;
    auto drained = p.syscalls->drain();
    sandbox.syscalls.interrupted += drained.interrupted;
    sandbox.syscalls.errors += drained.errors;
    p.syscallInterrupted += drained.interrupted;
    sandbox.syscalls.detailsDropped += drained.dropped;
    countSyscalls(p, drained.counts, drained.notifications);
    for (const auto& observation : drained.observations) observeSyscall(p, observation.number, observation.tid, observation.thread);
  }
  // The supervisor's exact counts: per call number for the generation and for this Server, whatever the details kept.
  void countSyscalls(ProcessGeneration& p, const std::map<int, uint64_t>& counts, uint64_t notifications) {
    auto& s = sandbox.syscalls;
    s.notifications += notifications;
    p.syscallNotifications += notifications;
    const auto now = wall();
    for (const auto& [number, count] : counts) {
      const auto existing = s.observed.find(number);
      if (existing == s.observed.end() && s.observed.size() >= SYSCALL_OBSERVED_CAP) { s.beyondCap += count; continue; }
      auto& entry = s.observed[number];
      entry.count += count;
      entry.lastAtUnixMs = now;
      if (entry.firstAtUnixMs == 0) entry.firstAtUnixMs = now;
      if (entry.processes.size() < 16) entry.processes.insert(p.id);
      if (p.observedCalls.size() < SYSCALL_OBSERVED_CAP || p.observedCalls.contains(number)) p.observedCalls[number] += count;
    }
  }
  // One observation's details: the name of the thread it came from, and a report at most once per number per
  // SYSCALL_REPORT_INTERVAL_MS (counted already: countSyscalls).
  void observeSyscall(ProcessGeneration& p, int number, unsigned tid, const std::string& thread) {
    auto& s = sandbox.syscalls;
    const auto existing = s.observed.find(number);
    if (existing == s.observed.end()) return;
    auto& entry = existing->second;
    if (entry.threads.size() < 16 && !thread.empty()) entry.threads.insert(thread);
    if (p.observedCalls.contains(number)) {
      auto& threads = p.observedThreads[number];
      if (threads.size() < 16 && !thread.empty()) threads.insert(thread);
    }
    const auto now = mono();
    if (entry.lastReportedAt != 0 && now - entry.lastReportedAt < SYSCALL_REPORT_INTERVAL_MS) return;
    entry.lastReportedAt = now;
    ++s.reported;
    std::cout << "[syscall-observed] {\"processId\":\"" << p.id << "\",\"processClass\":\"" << processClass(p)
        << "\",\"generation\":" << p.generation << ",\"pid\":" << p.spawnPid << ",\"tid\":" << tid << ",\"call\":" << number
        << ",\"name\":\"" << escape(s.name(number)) << "\",\"thread\":\"" << escape(thread) << "\",\"count\":" << entry.count
        << ",\"countThisProcess\":" << p.syscallNotifications << ",\"mode\":\"" << escape(s.mode) << "\",\"allowlistSha256\":\""
        << s.sha256 << "\",\"observedAtUnixMs\":" << entry.lastAtUnixMs << "}" << std::endl;
  }
#endif
  void writePidFiles(const ProcessGeneration& p, size_t index) {
    std::ofstream(directory + "/logs/" + p.id + ".pid") << p.pid << '\n';
    if (index == 0) std::ofstream(directory + "/logs/workerd.pid") << p.pid << '\n';
  }
  // Keeps the generation's event pipe drained as rows arrive, so workerd never waits on a full pipe.
  // The pipe ends when the child's last descriptor closes; the exit reads what is left (reap()).
  kj::Promise<void> watchEvents(std::shared_ptr<ProcessGeneration> p) {
    p->eventObserver = kj::heap<kj::UnixEventPort::FdObserver>(eventPort, p->eventFd, kj::UnixEventPort::FdObserver::OBSERVE_READ);
    while (!p->eventsFinal && !p->eventsEnded && p->eventFd >= 0) {
      co_await p->eventObserver->whenBecomesReadable();
      p->drainEvents();
    }
  }
  bool requestExecutionDrain(ProcessGeneration& process) {
    if (process.durableBudgets) return process.durableBudgets->requestExecutionDrain();
    // Ordinary generations have no other writer on this control socket.
    auto drain = v1::rpc::NATIVE_EXECUTION_DRAIN_CONTROL;
    const auto bytes = kj::arrayPtr(&drain, 1).asBytes();
    size_t offset = 0;
    while (offset < bytes.size()) {
      const auto sent = send(process.parentWrite, bytes.begin() + offset, bytes.size() - offset,
          MSG_DONTWAIT | MSG_NOSIGNAL);
      if (sent < 0 && errno == EINTR) continue;
      if (sent <= 0) return false;
      offset += sent;
    }
    return true;
  }

  kj::Promise<void> writeDurableParentControl(ProcessGeneration& p, kj::UnixEventPort::FdObserver& observer) {
    auto& registry = *p.durableBudgets;
    auto drain = v1::rpc::NATIVE_EXECUTION_DRAIN_CONTROL;
    size_t offset = 0;
    bool writingDrain = false;
    for (;;) {
      if (offset == 0) writingDrain = registry.drainPending;
      if (!writingDrain && registry.sqlOutgoing.empty()) {
        auto ready = kj::newPromiseAndFulfiller<void>();
        registry.controlWake = kj::mv(ready.fulfiller);
        KJ_DEFER(registry.controlWake = kj::none);
        co_await ready.promise;
        continue;
      }
      auto bytes = writingDrain ? kj::arrayPtr(&drain, 1).asBytes() : registry.sqlOutgoing.front()->words.asBytes();
      const auto written = send(p.parentWrite, bytes.begin() + offset, bytes.size() - offset,
          MSG_DONTWAIT | MSG_NOSIGNAL);
      if (written < 0 && errno == EINTR) continue;
      if (written < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
        co_await observer.whenBecomesWritable();
        continue;
      }
      if (written <= 0) co_return;
      offset += written;
      if (offset == bytes.size()) {
        if (writingDrain) {
          registry.drainPending = false;
        } else {
          fprintf(stderr, "[native-shared-sql-test] sent generation=%llu ticket=%llu\n",
              (unsigned long long)p.generation, (unsigned long long)registry.sqlOutgoing.front()->ticket);
          registry.sqlOutgoing.pop_front();
        }
        offset = 0;
      }
    }
  }
  kj::Promise<void> readDurableBudgets(ProcessGeneration& p, kj::UnixEventPort::FdObserver& observer) {
    auto& registry = *p.durableBudgets;
    const char* testEofTrigger = p.durableTestStorage ? std::getenv("COWORKERD_DURABLE_BUDGET_EOF_FOR_TEST") : nullptr;
    std::array<char, 128 * sizeof(uint64_t)> bytes;
    size_t partial = 0;
    for (;;) {
      const auto received = recv(p.parentWrite, bytes.data() + partial, bytes.size() - partial, MSG_DONTWAIT);
      if (received == 0) break;
      if (received < 0) {
        if (errno == EINTR) continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
          co_await observer.whenBecomesReadable();
          // One-shot receive EOF on a live child in the disposable-storage restart fixture.
          if (testEofTrigger && ::unlink(testEofTrigger) == 0) {
            KJ_SYSCALL(::shutdown(p.parentWrite, SHUT_RD));
          }
          continue;
        }
        KJ_LOG(WARNING, "cannot read a durable budget release", p.id.c_str(), p.generation, strerror(errno));
        break;
      }
      const size_t available = partial + received;
      size_t consumed = 0;
      while (available - consumed >= sizeof(uint64_t)) {
        uint64_t ticket;
        std::memcpy(&ticket, bytes.data() + consumed, sizeof(ticket));
        registry.finish(ticket);
        consumed += sizeof(ticket);
      }
      partial = available - consumed;
      std::memmove(bytes.data(), bytes.data() + consumed, partial);
      // A burst of releases may keep the socket continuously readable.
      co_await provider.getTimer().afterDelay(1 * kj::MICROSECONDS);
    }
  }
  kj::Promise<void> watchDurableBudgets(std::shared_ptr<ProcessGeneration> p) {
    auto& registry = *p->durableBudgets;
    KJ_DEFER(registry.disconnect());
    kj::UnixEventPort::FdObserver observer(eventPort, p->parentWrite, kj::UnixEventPort::FdObserver::OBSERVE_READ_WRITE);
    auto channel = readDurableBudgets(*p, observer).exclusiveJoin(writeDurableParentControl(*p, observer));
    co_await kj::mv(channel);
    registry.disconnect();
    if (p->pid > 0 && !p->closing && !p->plannedExit && !closingAll) {
      // Normal child exits also close this socket. Give waitpid a chance to record the actual exit.
      co_await provider.getTimer().afterDelay(20 * kj::MILLISECONDS);
      refresh();
      if (!p->closing && !p->plannedExit && !closingAll) {
        killProcess(*p, "durable budget channel disconnected", 0);
      }
    }
  }
  kj::Promise<void> initialize(std::shared_ptr<ProcessGeneration> p) {
    const auto until = mono() + 15000;
    auto text = "unix:" + p->socketPath;
    p->probeAddress = co_await provider.getNetwork().parseAddress(text.c_str());
    p->probeClient = kj::newHttpClient(provider.getTimer(), headers, *p->probeAddress);
    while (p->pid > 0 && mono() < until) {
      try {
        // The socket queues a connection from the moment it exists, before workerd accepts: the
        // readiness probe waits for its answer (within the startup budget) rather than giving the
        // connection up and leaving workerd to accept one whose peer is gone.
        kj::HttpHeaders probeHeaders(headers); probeHeaders.setPtr(kj::HttpHeaderId::HOST, "runtime");
        auto response = co_await provider.getTimer().timeoutAfter(int64_t(std::max(1.0, until - mono())) * kj::MILLISECONDS,
            p->probeClient->request(kj::HttpMethod::GET, "/__coworkerd/probe", probeHeaders).response);
        auto identity = co_await response.body->readAllText(1024);
        KJ_REQUIRE(response.statusCode == 200 && identity == kj::str(p->id.c_str(), ":", p->generation), "wrong process readiness identity");
        std::string observedProtocol;
        uint32_t roleHeaders = 0;
        uint32_t walHeaders = 0;
        uint32_t sessionHeaders = 0;
        bool matchesRole = false, matchesWal = false;
        bool matchesSession = false;
        const auto sessionVersion = kj::str(v1::rpc::NATIVE_EXECUTION_SESSION_PROTOCOL);
        response.headers->forEach([&](kj::StringPtr name, kj::StringPtr value) {
          if (strcasecmp(name.cStr(), "x-coworkerd-threaded-protocol") == 0)
            observedProtocol = value.cStr();
          if (strcasecmp(name.cStr(), "x-coworkerd-threaded-role") == 0) {
            ++roleHeaders;
            matchesRole = value == (p->durableTestStorage ? "durable-test" : "durable");
          }
          if (strcasecmp(name.cStr(), "x-coworkerd-wal-protocol") == 0) {
            ++walHeaders;
            matchesWal = value == "1";
          }
          if (strcasecmp(name.cStr(), "x-coworkerd-execution-session-protocol") == 0) {
            ++sessionHeaders;
            matchesSession = value == sessionVersion;
          }
        });
        const auto expectedProtocol = p->durable ? "3" : "5";
        if (observedProtocol != expectedProtocol) {
          std::cout << "[process] {\"event\":\"protocol-mismatch\",\"processId\":\"" << escape(p->id)
              << "\",\"expected\":" << expectedProtocol << ",\"observed\":\"" << escape(observedProtocol)
              << "\",\"reason\":\"verify the selected product and kernel pin are paired\"}" << std::endl;
          killProcess(*p, "native protocol mismatch", mono() - p->spawnedAt);
          co_return;
        }
        const bool roleNegotiated = p->durable ? roleHeaders == 1 && matchesRole : roleHeaders == 0;
        const bool walNegotiated = p->durable && !p->durableTestStorage
            ? walHeaders == 1 && matchesWal : walHeaders == 0;
        KJ_REQUIRE(roleNegotiated,
            "native process role does not match the slot");
        KJ_REQUIRE(walNegotiated,
            "native process WAL protocol does not match the slot");
        if (sessionHeaders != 1 || !matchesSession) {
          killProcess(*p, "native execution session readiness protocol mismatch", mono() - p->spawnedAt);
          co_return;
        }
        p->threadedProtocol = p->durable ? 3 : 5;
        p->contextsVisible = true;
        if (!p->binary.valid) {
          // The generation's identity attaches once it answered its probe: it is the workerd
          // file the Server opened for it at the spawn -- what the launcher bound, or what posix_spawn
          // executed -- not /proc/<pid>/exe, whose path differs in the launcher's mount namespace.
          p->binary = p->spawnBinary;
#ifdef __linux__
          if (p->launched) p->readLaunch();
          p->observedSandbox = observeSandbox(p->pid);
#endif
        }
        auto r = std::make_shared<RuntimeConnection>();
        r->timer = &provider.getTimer();
        r->address = co_await provider.getNetwork().parseAddress(text.c_str());
        r->threadedDurable = p->durable;
        KJ_REQUIRE(bool(executionIncarnation), "native execution requires the node incarnation provider");
        r->nativeSockets = ordinaryBudget;
        r->sharedMemory = sharedMemory;
        r->processIdentity = p->id + ":" + std::to_string(p->generation);
        r->executionIncarnation = executionIncarnation;
        r->durableBudgets = p->durableBudgets;
        r->deferredDeletes = &tasks;
        r->pendingAdmissions = &pendingAdmissions;
        if (p->pid == 0) co_return;
        p->runtime = r;
        p->state = "ready"; p->readyAt = mono(); p->readyAtUnixMs = wall(); p->nextProbeAt = mono();
        event(*p, "ready"); co_return;
      } catch (const kj::Exception&) {}
      co_await provider.getTimer().afterDelay(20 * kj::MILLISECONDS);
    }
    if (p->pid > 0) killProcess(*p, "startup timeout", mono() - p->spawnedAt);
  }
  kj::Promise<void> probe(std::shared_ptr<ProcessGeneration> p) {
    auto clearPending = kj::defer([p] { p->probePending = false; });
    try {
      ++p->probeAttempts;
      if (auto* every = std::getenv("COWORKERD_PROBE_ERROR_EVERY_FOR_TEST")) {
        auto interval = std::strtoul(every, nullptr, 10);
        if (interval && p->probeAttempts % interval == 0)
          kj::throwRecoverableException(KJ_EXCEPTION(DISCONNECTED, "injected immediate probe failure"));
      }
      kj::HttpHeaders probeHeaders(headers); probeHeaders.setPtr(kj::HttpHeaderId::HOST, "runtime");
      auto request = p->probeClient->request(kj::HttpMethod::GET,
          "/__coworkerd/probe", probeHeaders);
      auto response = co_await provider.getTimer().timeoutAfter(config.stuckTimeoutMs * kj::MILLISECONDS, kj::mv(request.response));
      auto text = co_await response.body->readAllText(1024);
      KJ_REQUIRE(response.statusCode == 200 && text == kj::str(p->id.c_str(), ":", p->generation), "wrong probe identity");
      if (p->pid == 0 || p->state == "killed" || p->closing) co_return;
      if (p->probeDelays.size() == 1024) p->probeDelays.pop_front();
      p->probeDelays.push_back(mono() - p->probeAttemptAt);
      // A draining generation answers probes but never becomes selectable again.
      p->state = p->retiring ? "draining" : "ready"; p->nextProbeAt = mono() + config.probeIntervalMs;
    } catch (const kj::Exception&) {
      ++p->probeFailures;
      p->nextProbeAt = mono() + config.probeIntervalMs;
    }
  }
  void maybeProbe(const std::shared_ptr<ProcessGeneration>& p) {
    if (!config.watchdog || !p || p->closing || p->probePending || mono() < p->nextProbeAt) return;
    if (p->state != "ready" && p->state != "draining") return;
    p->probePending = true; p->probeAttemptAt = mono();
      tasks.add(probe(p));
  }
  void maybeMaintainRoots() {
    const auto now = mono();
    if (!rootMaintenance || now < nextRootMaintenance) return;
    nextRootMaintenance = now + 100;
    rootMaintenance();
  }
  // Applies the generation's newly read limit events to the counters.
  void applyEvents(Slot& s, ProcessGeneration& p) {
    p.pullEvents();
    for (const auto& e : p.unappliedEvents) {
      // The row's limit is the one its isolate ran under: its Worker's own where it names one, else
      // this node's. A row that names another limit is not this Worker's accounting.
      const auto limit = limitsOf(e.workerId).memoryMiB;
      if (limit && e.memoryLimitMiB == limit && !e.workerId.empty())
        workerMemoryStats[e.workerId].peakUsedBytes = std::max(workerMemoryStats[e.workerId].peakUsedBytes, e.peakUsedBytes);
      if (e.event == "created") {
        if (s.invalidatedIsolates.erase(e.isolate)) ++s.cpuReloadedIsolates;
      } else if (e.event == "terminated") {
        ++s.cpuTerminatedRequests;
        if (s.invalidatedIsolates.insert(e.isolate).second) ++s.cpuInvalidatedIsolates;
        if (!e.workerId.empty()) ++workerCpuStats[e.workerId].terminated;
      } else if (e.event == "memory-created") {
        if (s.memoryInvalidated.erase(e.isolate)) ++s.memoryReloadedIsolates;
      } else if (e.event == "memory-terminated" && e.memoryLimitMiB == limit) {
        ++s.memoryTerminatedRequests;
        if (s.memoryInvalidated.insert(e.isolate).second) ++s.memoryInvalidatedIsolates;
        if (!e.workerId.empty()) ++workerMemoryStats[e.workerId].terminated;
      }
    }
    p.unappliedEvents.clear();
    if (!p.probationCompletions.empty()) {
      // A completed row can be buffered before a fatal row or an unobserved exit.
      // Examine the whole batch, then inspect without consuming the reaper's status.
      bool alive = p.pid > 0 && p.state != "killed" && !p.closing && !p.eventsEnded &&
          !p.crashEventPending && p.culpritRow.empty() &&
          p.runtime;
      if (alive) {
        siginfo_t info = {};
        int result;
        do { result = waitid(P_PID, p.pid, &info, WEXITED | WNOHANG | WNOWAIT); } while (result < 0 && errno == EINTR);
        alive = result == 0 && info.si_pid == 0;
      }
      if (alive) for (const auto& completion : p.probationCompletions)
        suspects.completed(completion.workerId, completion.ticket, p.id, p.generation, completion.invocationId);
      p.probationCompletions.clear();
    }
  }
  void syncEvents() { for (auto& s : slots) eachGeneration(s, [&](const auto& p) { applyEvents(s, *p); }); }
  // The supervisor cadence: each live generation's events at most once per LIMIT_EVENT_SYNC_MS.
  void syncDueEvents() {
    observeOomKills();
    const auto now = mono();
    for (auto& s : slots) eachGeneration(s, [&](const auto& p) {
      if (p->pid == 0 || now < p->nextEventSync) return;
      applyEvents(s, *p);
      if (!p->threadedCulpritHandled && !p->culpritRow.empty()) {
        const auto offender = culprit(*p);
        if (offender != "null") {
          capnp::MallocMessageBuilder message;
          auto report = message.initRoot<v1::rpc::CpuReport>();
          capnp::JsonCodec().decode(kj::StringPtr(offender.c_str()), report);
          suspects.confirm(report.getWorkerId().cStr(), p->id, p->generation, report.getInvocationId().cStr());
          p->threadedCulpritHandled = true;
          if (s.current == p && !shuttingDown && !closingAll) enqueueAutomatic(size_t(&s - slots.data()), "cpu-culprit");
          event(*p, "culprit-drain", "thread CPU termination grace exceeded");
        }
      }
      p->pruneContexts(now);
      p->nextEventSync = now + LIMIT_EVENT_SYNC_MS;
    });
  }
  bool labelledIsolate(ProcessGeneration& process, const std::string& isolate,
      const std::string& worker, const std::string& version) {
    const auto snapshot = process.lifecycle.read();
    if (snapshot.empty()) return false;
    try {
      capnp::MallocMessageBuilder arena;
      auto value = arena.initRoot<capnp::JsonValue>();
      capnp::JsonCodec().decodeRaw(kj::arrayPtr(snapshot.data(), snapshot.size()), value);
      auto residents = json::field(value, "residentWorkers");
      if (!residents.isArray()) return false;
      for (auto row : residents.getArray()) {
        const auto name = json::field(row, "isolate"), owner = json::field(row, "workerId"), revision = json::field(row, "versionId");
        if (name.isString() && owner.isString() && revision.isString() && std::string(name.getString().cStr()) == isolate &&
            std::string(owner.getString().cStr()) == worker && std::string(revision.getString().cStr()) == version) {
          return !process.durable;
        }
      }
    } catch (const kj::Exception&) {}
    return false;
  }
  // The OOM rows workerd's OOM handler wrote to the event pipe before the process died: the bare
  // OOM row, then the identity of the execution that hit it (when one was executing).
  bool memoryExit(Slot& slot, ProcessGeneration& p, int status) {
    const auto& row = p.oomCulpritRow;
    std::string offender = "null";
    const bool oomExit = p.durable || (WIFEXITED(status) && WEXITSTATUS(status) == 74);
    bool v8Oom = oomExit && p.oomSignalled;
    uint64_t oomIsolateHeap = 0;
    bool oomIsolateHeapReported = false;
    if (!row.empty() && row.size() <= 16384) try {
      capnp::MallocMessageBuilder message;
      auto report = message.initRoot<v1::rpc::CpuReport>();
      capnp::JsonCodec().decode(kj::StringPtr(row.c_str()), report);
      const auto stateOom = oomExit && report.getPid() == static_cast<uint32_t>(p.pid) &&
          (report.getEvent() == "memory-culprit" || report.getEvent() == "memory-oom-undetermined");
      v8Oom = v8Oom || stateOom;
      const std::string rowWorker = report.getWorkerId().cStr();
      oomIsolateHeap = report.getOomIsolateHeapBytes();
      oomIsolateHeapReported = report.getOomIsolateHeapReported();
      if (stateOom && report.getEvent() == "memory-culprit" && report.getMemoryLimitMiB() == limitsOf(rowWorker).memoryMiB &&
          memoryCulpritOwnsOom(report.asReader(), p.durable)) {
        const std::string worker = rowWorker, version = report.getVersionId().cStr();
        const std::string invocation = report.getInvocationId().cStr();
        const auto dispatched = crashCulpritDispatch(p.calls, p.recentDispatched, invocation, worker, version);
        if (dispatched && !worker.empty() && !version.empty() && !invocation.empty() &&
            labelledIsolate(p, report.getIsolate().cStr(), worker, version)) {
          offender = capnp::JsonCodec().encode(report.asReader()).cStr();
          ++workerMemoryStats[worker].culprit;
          suspects.confirm(worker, p.id, p.generation, invocation);
        }
      }
    } catch (const kj::Exception&) {}
    // A kernel OOM: a SIGKILL exit that takes an OOM kill the cgroup counted just before it (another process's kill,
    // seen earlier, never makes one).
    observeOomKills();
    const bool kernelOom = WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL && !unattributedOomKills.empty();
    if (kernelOom) {
      unattributedOomKills.pop_front();
      ++poolOomKills;
    }
    if (!v8Oom && !kernelOom) return false;
    slot.lastExitCategory = "memory-oom";
    p.lastReason = kernelOom ? "kernel memory OOM" : "V8 memory OOM";
    std::ostringstream out;
    out << "{\"processId\":\"" << p.id << "\",\"processClass\":\"" << processClass(p)
        << "\",\"generation\":" << p.generation << ",\"pid\":" << p.pid << ",\"observedAtUnixMs\":" << wall()
        << ",\"reason\":\"" << p.lastReason << "\",\"culpritStatus\":\"" << (offender == "null" ? "undetermined" : "confirmed")
        << "\",\"culprit\":" << offender << ",\"oomIsolateHeapReported\":" << (oomIsolateHeapReported ? "true" : "false")
        << ",\"oomIsolateHeapBytes\":" << oomIsolateHeap
        << ",\"inFlight\":" << p.crashInFlight.value_or(p.inFlightJson()) << "}";
    if (memoryCrashes.size() == 32) memoryCrashes.pop_front();
    memoryCrashes.push_back(out.str());
    std::cout << "[process-memory-crash] " << out.str() << std::endl;
    return true;
  }
  void fatalExit(Slot& slot, ProcessGeneration& p, int status) {
    const bool v8Fatal = fatalExitMatches(p, status);
    auto offender = confirmedFatalCulprit(p, status, [&](const std::string& worker, const std::string& invocation) {
      suspects.confirm(worker, p.id, p.generation, invocation);
    });
    if (v8Fatal) {
      slot.lastExitCategory = "v8-fatal";
      p.lastReason = "V8 fatal error";
    }
    std::ostringstream out;
    out << "{\"processId\":\"" << p.id << "\",\"processClass\":\"" << processClass(p)
        << "\",\"generation\":" << p.generation << ",\"pid\":" << p.pid << ",\"observedAtUnixMs\":" << wall()
        << ",\"reason\":" << json::quote(v8Fatal ? p.lastReason : p.exitStatus)
        << ",\"exitStatus\":" << json::quote(p.exitStatus)
        << ",\"culpritStatus\":\"" << (offender == "null" ? "undetermined" : "confirmed")
        << "\",\"culprit\":" << offender << ",\"inFlight\":" << p.crashInFlight.value_or(p.inFlightJson()) << "}";
    if (fatalExits.size() == 32) fatalExits.pop_front();
    fatalExits.push_back(out.str());
    std::cout << "[process-fatal-exit] " << out.str() << std::endl;
  }
  // The latest culprit row the watchdog thread wrote and no termination has withdrawn since.
  std::string culprit(ProcessGeneration& p) {
    return confirmedCpuCulprit(p,
        [this](const std::string& worker, bool durable) { return limitsOf(worker, durable); },
        [this](ProcessGeneration& process, const std::string& isolate, const std::string& worker, const std::string& version) {
          return labelledIsolate(process, isolate, worker, version);
        },
        [this](const std::string& worker) { ++workerCpuStats[worker].culprit; });
  }
  void killProcess(ProcessGeneration& p, const std::string& reason, double duration) {
    if (p.pid == 0 || p.state == "killed") return;
    std::ostringstream out; out << std::setprecision(17) << "{\"processId\":\"" << p.id
        << "\",\"processClass\":\"" << processClass(p)
        << "\",\"generation\":" << p.generation << ",\"pid\":" << p.pid << ",\"reason\":\"" << escape(reason)
        << "\",\"stuckDurationMs\":" << duration << ",\"observedAtUnixMs\":" << wall() << ",\"inFlight\":" << p.inFlightJson();
    auto offender = culprit(p);
    out << ",\"culprit\":" << offender << ",\"culpritStatus\":\""
        << (offender == "null" ? "undetermined" : "confirmed") << "\"}";
    if (kills.size() == 32) kills.pop_front();
    kills.push_back(out.str()); std::cout << "[process-kill] " << out.str() << std::endl;
    p.state = "killed"; p.lastReason = reason;
    kill(p.pid, SIGKILL); event(p, "kill", reason);
  }
  // After the exit: what the Server read from the event pipe is final. A record of it is kept: rows,
  // bytes, their SHA-256 in order, and bytes after the last complete row (none: each row is one
  // write() of at most PIPE_BUF bytes).
  void finishEvents(ProcessGeneration& p) {
    p.eventsFinal = true;
    p.incompleteTailBytes = p.eventTail.size();
    if (p.eventDigest) {
      unsigned char out[EVP_MAX_MD_SIZE];
      unsigned int length = 0;
      if (EVP_DigestFinal_ex(p.eventDigest, out, &length) == 1) p.eventSha256 = hex(out, length);
      EVP_MD_CTX_free(p.eventDigest);
      p.eventDigest = nullptr;
    }
    ::unlink(p.socketPath.c_str());
    std::ostringstream out;
    out << "{\"processId\":\"" << p.id << "\",\"generation\":" << p.generation << ",\"pid\":" << p.spawnPid
        << ",\"exitedAtUnixMs\":" << wall() << ",\"ended\":" << (p.eventsEnded ? "true" : "false")
        << ",\"limitEvents\":" << p.channelJson() << "}";
    if (channelExits.size() == 32) channelExits.pop_front();
    channelExits.push_back(out.str());
  }
  // Observes the exit of any generation of the slot. Only the current generation is restarted;
  // a generation the rotation closed itself leaves the slot's exit record untouched.
  void reap(Slot& s, const std::shared_ptr<ProcessGeneration>& p) {
    int status; auto exited = waitpid(p->pid, &status, WNOHANG);
    if (exited != p->pid) return;
    // The child can write nothing more: read its event pipe to the end before the pid is cleared.
    applyEvents(s, *p);
    finishEvents(*p);
    p->exitStatus = WIFSIGNALED(status) ? "signal " + std::to_string(WTERMSIG(status)) : "exit " + std::to_string(WEXITSTATUS(status));
    // Through the launcher: an exit before readiness without its `exec` record, or with its `failed`
    // one, is a failed launch -- workerd never ran -- unless this Server ended the process itself.
    bool launchFailed = false;
    if (p->launched) {
      p->readLaunch();
      launchFailed = p->readyAt == 0 && !p->plannedExit && p->state != "killed" && (p->launchFailed || p->launchRecord.empty());
    }
    // A system call filter in the enforce mode ends a process with SIGSYS: its own exit category, its own
    // record, and the slot's restart backoff as for any other exit. The evidence of the CPU culprit and of an
    // OOM is read from the event pipe above, as for every exit. Either filter may be the one that ended it:
    // the launcher's startup table, or the steady-state table the process installed itself -- the kernel
    // reports the call in its audit record either way, and the record below says which modes were in force.
    const bool enforcing = p->syscallMode == "enforce" ||
        (sandbox.syscalls.steady.active && sandbox.syscalls.steady.mode == "enforce");
    const bool syscallDenied = p->launched && enforcing && !p->plannedExit && p->state != "killed" &&
        WIFSIGNALED(status) && WTERMSIG(status) == SYSCALL_DENIED_SIGNAL;
    const bool sandboxRefused = !p->sandboxRefusal.empty();
    if (!p->plannedExit && WIFEXITED(status) && WEXITSTATUS(status) == 78) {
      // Not restarted: the same machine refuses the same way.
      s.configurationFailed = true;
      s.lastExitCategory = sandboxRefused ? "sandbox" : "configuration";
      p->lastReason = sandboxRefused
          ? "the V8 sandbox is not secure on this machine (exit 78): " + p->sandboxRefusal + "; restart the node after correcting it"
          : "native process configuration insufficient (exit 78); restart the node after correcting resource limits";
    } else if (launchFailed) {
      recordLaunchFailure(s, *p);
    } else if (syscallDenied) {
      recordSyscallDenial(s, *p);
    } else if (!p->plannedExit) {
      s.lastExitCategory = "other";
      if (p->lastReason.empty() && !(config.memoryLimitMiB && memoryExit(s, *p, status)) && !p->durable)
        fatalExit(s, *p, status);
    }
    auto reason = p->lastReason.empty() ? p->exitStatus : p->lastReason;
    event(*p, "exit", reason);
    p->pid = 0; p->state = "exited"; p->lastReason = reason;
    if (summaryChangeCallback) summaryChangeCallback();
    if (p->durable && durableChannelClose) durableChannelClose(p->id + "-" + std::to_string(p->generation));
    p->exitedAt = mono(); p->exitedAtUnixMs = wall();
    p->exited->fulfill();
    if (rotation && rotation->old == p) {
      // The last resident set workerd published before the exit (workerd exits without tearing
      // isolates down, so the generation's lifecycle record ends here).
      auto lifecycle = p->lifecycle.read();
      if (!lifecycle.empty() && lifecycle.front() == '{' && lifecycle.back() == '}') rotation->oldLifecycle = lifecycle;
    }
    if (p->plannedExit) return;
    s.lastReason = reason; ++s.exits;
    s.lastExitedGeneration = p->generation; s.lastExitAtUnixMs = wall();
    if (p != s.current) return;
    if (p->readyAt > 0 && mono() - p->readyAt > config.stuckTimeoutMs) s.failures = 0;
    auto delay = std::min<uint64_t>(uint64_t(config.restartBackoffMs) << std::min(s.failures++, 16u), config.restartMaxMs);
    s.restartAt = mono() + delay;
  }
  // Process state for dispatch decisions; no file is opened or read here except at an exit. One request asks
  // several times in one turn of the event loop (available, select, ...); nothing this reads
  // changes for the dispatch within that turn, so the first call of a turn refreshes and the others reuse it.
  coworkerd::OncePerTurn refreshTurn{tasks};
  void refresh() {
    if (!refreshTurn.first()) return;
    for (auto& s : slots) eachGeneration(s, [&](const auto& p) {
#ifdef __linux__
      drainSyscallObservations(*p);
#endif
      if (p->pid > 0) reap(s, p);
    });
  }
  bool readyForDispatch(const ProcessGeneration& p) const {
    return p.pid > 0 && p.state == "ready" && p.runtime &&
        (!p.durableBudgets || p.durableBudgets->connected);
  }
  // ---- Rotation ----
  void track(uint64_t id, const std::string& status, uint64_t rotationId = 0) {
    rotationRequests[id] = {status, rotationId};
    while (rotationRequests.size() > ROTATION_REQUESTS) rotationRequests.erase(rotationRequests.begin());
  }
  bool queuedOrActive(size_t slot) const {
    if (rotation && rotation->slot == slot) return true;
    return std::any_of(rotationQueue.begin(), rotationQueue.end(), [&](const auto& r) { return r.slot == slot; });
  }
  uint64_t enqueue(size_t slot, const std::string& reason, uint64_t generation = 0) {
    const auto id = nextRequestId++;
    ++rotationCounts["requested"]; ++rotationReasons[reason];
    track(id, "queued");
    std::cout << "[process-rotation] {\"event\":\"request\",\"requestId\":" << id << ",\"processId\":\"" << slots[slot].id
        << "\",\"reason\":\"" << reason << "\",\"observedAtUnixMs\":" << wall() << "}" << std::endl;
    // One queued rotation per slot; a manual request makes a queued automatic one unconditional.
    for (auto& queued : rotationQueue) if (queued.slot == slot) {
      if (reason == "manual") {
        queued.reason = reason;
        queued.generation = 0;
      }
      queued.ids.push_back(id);
      return id;
    }
    rotationQueue.push_back({slot, reason, mono(), wall(), {id}, generation});
    return id;
  }
  void enqueueAutomatic(size_t slot, const std::string& reason) {
    if (!queuedOrActive(slot)) enqueue(slot, reason);
  }
  static bool reportsUnconfirmedClose(std::string_view snapshot) {
    try {
      capnp::MallocMessageBuilder arena;
      auto value = arena.initRoot<capnp::JsonValue>();
      capnp::JsonCodec().decodeRaw(kj::arrayPtr(snapshot.data(), snapshot.size()), value);
      auto count = json::field(json::field(value, "durableAdmission"), "unconfirmedCloseIdentities");
      return count.isNumber() && count.getNumber() >= 1 && std::isfinite(count.getNumber());
    } catch (const kj::Exception&) {
      return false;
    }
  }
  kj::Promise<void> watchUnconfirmedCloses() {
    const auto* fixture = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR");
    while (!shuttingDown && !durableClosed) {
      std::vector<std::shared_ptr<ProcessGeneration>> generations;
      std::vector<std::pair<std::string, std::filesystem::path>> reports;
      auto collect = [&](const std::shared_ptr<ProcessGeneration>& process) {
        if (!process || !process->durable || process->durableTestStorage || process->pid == 0 ||
            process->storageCloseUnconfirmed) return;
        auto snapshot = process->lifecycle.read(&process->lastCloseCheckPublication);
        if (snapshot.empty()) return;
        std::filesystem::path marker;
        if (fixture) marker = std::filesystem::path(fixture) /
            ("unconfirmed-close-" + process->id + "-" + std::to_string(process->generation));
        reports.emplace_back(std::move(snapshot), std::move(marker));
        generations.push_back(process);
      };
      // An existing rotation already replaces its old generation. Observe close failures during its drain too.
      if (rotation) collect(rotation->old);
      for (const auto& slot : slots) if (slot.current && slot.current->state == "ready") collect(slot.current);
      if (!reports.empty()) {
        auto observed = co_await backgroundValue([reports = std::move(reports)] {
          std::vector<size_t> unconfirmed;
          for (size_t i = 0; i < reports.size(); ++i) {
            const auto& [snapshot, marker] = reports[i];
            std::error_code error;
            // Change only the report in the cluster fixture. WAL and process exit still run normally.
            const bool forTest = !marker.empty() && std::filesystem::exists(marker, error);
            if (reportsUnconfirmedClose(forTest ? R"({"durableAdmission":{"unconfirmedCloseIdentities":1}})"
                                                : std::string_view(snapshot))) unconfirmed.push_back(i);
          }
          return unconfirmed;
        });
        // Commit the result to the generation that supplied it even if its slot has since changed hands.
        for (auto index : observed) generations[index]->storageCloseUnconfirmed = true;
      }
      co_await provider.getTimer().afterDelay(100 * kj::MILLISECONDS);
    }
  }
  void triggerUnconfirmedCloseRotations() {
    if (durableClosed) return;
    for (size_t i = 0; i < slots.size(); ++i) {
      const auto& p = slots[i].current;
      if (p && p->state == "ready" && p->storageCloseUnconfirmed && !queuedOrActive(i)) {
        enqueue(i, "unconfirmed-close", p->generation);
      }
    }
  }
  // The slot's current generation runs other bytes than the configured executable.
  bool binaryMismatch(size_t index) const {
    const auto& p = slots[index].current;
    if (!p || p->pid == 0 || !p->binary.valid) return false;
    const auto expected = configuredBinary;
    const auto digest = hasher.lookup(expected);
    if (digest.empty() || p->binary == expected) return false;
    auto running = hasher.lookup(p->binary);
    return !running.empty() && running != digest;
  }
  void triggers(double now) {
    // The launcher is not a rotation trigger: its change on disk only raises the restart hint.
    if (sandbox.active && now >= nextLauncherCheck) {
      nextLauncherCheck = now + 1000;
      checkLauncher();
    }
    if (config.rotationBinaryCheckMs && now >= nextBinaryCheck) {
      nextBinaryCheck = now + config.rotationBinaryCheckMs;
      ++binaryChecks;
      const auto& executable = config.threadedExecutable;
      auto signature = statSignature(executable);
      if (signature.valid && !(signature == configuredBinary)) {
        ++binaryChanges; binaryChangedAtUnixMs = wall();
        automaticRetryAt = 0; automaticBackoffMs = 0;
        std::cout << "[process-binary] {\"event\":\"changed\",\"path\":\"" << escape(executable)
            << "\",\"observedAtUnixMs\":" << binaryChangedAtUnixMs << "}" << std::endl;
        configuredBinary = signature;
      }
      hasher.request(executable, configuredBinary);
    }
    if (now < automaticRetryAt) return;
    if (config.rotationBinaryCheckMs) {
      for (size_t i = 0; i < slots.size(); ++i) if (binaryMismatch(i)) enqueueAutomatic(i, "binary");
    }
    const bool checkThreadStarts = now >= nextThreadStartCheck;
    if (checkThreadStarts) nextThreadStartCheck = now + 500;
    for (size_t i = 0; i < slots.size(); ++i) {
      const auto& p = slots[i].current;
      if (!p || p->pid == 0 || p->readyAt == 0 || slots[i].durable) continue;
      if (checkThreadStarts && !p->rotateForThreadStarts) {
        const auto snapshot = p->lifecycle.read(&p->lastThreadStartPublication);
        p->rotateForThreadStarts = snapshot.find("\"rotateForThreadStarts\":true") != std::string::npos;
      }
      if (p->rotateForThreadStarts) enqueueAutomatic(i, "thread-starts");
    }
  }

  kj::Promise<void> watchProcessRss() {
    const auto processBudget = config.threadedMemoryBytes;
    const auto ordinaryLine = ordinaryProcessRssAdmissionLine(processBudget);
    auto& timer = provider.getTimer();
    while (!shuttingDown) {
      co_await timer.afterDelay(1 * kj::SECONDS);
      if (shuttingDown) break;
      std::vector<std::shared_ptr<ProcessGeneration>> processes;
      std::vector<int> pids;
      for (const auto& slot : slots) {
        const auto& p = slot.current;
        if (!p || p->pid <= 0 || p->state != "ready") continue;
        processes.push_back(p);
        pids.push_back(p->pid);
      }
      if (pids.empty()) continue;
      auto samples = co_await backgroundValue([pids] {
        std::vector<uint64_t> rss;
        rss.reserve(pids.size());
        for (int pid : pids) rss.push_back(MemoryWatermark::residentBytes(pid));
        return rss;
      });
      if (shuttingDown) break;
      const auto now = mono();
      for (size_t i = 0; i < processes.size(); ++i) {
        auto& p = *processes[i];
        if (p.pid != pids[i] || p.state != "ready") continue;
        const auto limit = p.durable ? processBudget : ordinaryLine;
        if (auto elapsed = p.rssWarning.observe(now, samples[i], limit, !p.durable)) {
          std::cout << "[process-rss] {\"event\":\"sustained\",\"processId\":\"" << p.id
              << "\",\"processClass\":\"" << processClass(p) << "\",\"generation\":" << p.generation << ",\"pid\":" << p.pid
              << ",\"rssBytes\":" << samples[i] << ",\"limitBytes\":" << limit
              << ",\"limitKind\":\"" << (p.durable ? "slot-budget" : "admission") << "\",\"aboveMs\":" << uint64_t(*elapsed)
              << ",\"observedAtUnixMs\":" << wall() << "}" << std::endl;
        }
      }
    }
  }
  void rotationTick() {
    // Closing the pool at the Server's exit takes over every generation.
    if (closingAll) return;
    // Exited generations no rotation still refers to are released.
    for (auto& s : slots) std::erase_if(s.retiring, [&](const auto& p) { return p->pid == 0 && !(rotation && rotation->old == p); });
    if (!shuttingDown) {
      triggerUnconfirmedCloseRotations();
      triggers(mono());
    }
    const auto now = mono();
    if (!rotation && !shuttingDown) startNext(now);
    if (rotation) advance(now);
  }
  // A rotation still in progress when the pool closes: its generations stay
  // tracked (the next one joins `retiring`) and are closed with all the others.
  // The close of every generation of the slots `which` picks: the Server's connections first, then SIGTERM, then SIGKILL
  // after the termination grace (closeAll(), closeDurable()); resolves with the record once all exited.
  kj::Promise<std::string> closeGenerations(std::function<bool(const Slot&)> which, double deadline = 0);

  bool durableStorageDrained(const ProcessGeneration& process) {
    return !process.durable || process.durableTestStorage || !durableChannelDrain ||
        durableChannelDrain(process.id + "-" + std::to_string(process.generation));
  }
  void abortRotation(double now, const std::string& why = "the Server is shutting down") {
    auto& r = *rotation;
    auto& s = slots[r.slot];
    r.outcome = "aborted"; r.failure = why;
    r.finishedAt = now; r.finishedAtUnixMs = wall();
    if (s.incoming) {
      s.incoming->retiring = true;
      if (s.incoming->runtime != nullptr) s.incoming->runtime->retireSharedSessions();
      s.retiring.push_back(s.incoming);
      s.incoming = nullptr;
    }
    r.phase = "done";
    auto record = recordJson(r);
    std::cout << "[process-rotation] {\"event\":\"aborted\",\"record\":" << record << "}" << std::endl;
    rotationHistory.emplace_back(r.id, record);
    while (rotationHistory.size() > ROTATION_HISTORY) rotationHistory.pop_front();
    ++rotationCounts["aborted"];
    for (auto id : r.requestIds) track(id, "aborted", r.id);
    rotation.reset();
  }
  // The first queued rotation whose slot has a ready current generation; one at a time.
  void startNext(double now) {
    if (rotationQueue.empty()) return;
    for (auto it = rotationQueue.begin(); it != rotationQueue.end(); ++it) {
      auto& s = slots[it->slot];
      const bool expired = it->generation && (durableClosed || !s.current || s.current->pid == 0 ||
          s.current->generation != it->generation || s.current->closing);
      if (!expired && (s.incoming || !s.current || s.current->pid == 0 || s.current->state != "ready")) continue;
      auto request = std::move(*it);
      rotationQueue.erase(it);
      if (expired || (request.reason == "binary" && !binaryMismatch(request.slot))) {
        for (auto id : request.ids) track(id, "skipped");
        ++rotationCounts["skipped"];
        std::cout << "[process-rotation] {\"event\":\"skipped\",\"processId\":\"" << s.id
            << "\",\"reason\":\"" << request.reason << "\",\"observedAtUnixMs\":" << wall() << "}" << std::endl;
        return;
      }
      begin(std::move(request), now);
      return;
    }
  }
  void begin(RotationRequest request, double now) {
    auto& s = slots[request.slot];
    rotation = std::make_unique<Rotation>();
    auto& r = *rotation;
    r.id = nextRotationId++; r.slot = request.slot; r.reason = request.reason; r.requestIds = std::move(request.ids);
    r.requestedAt = request.requestedAt; r.requestedAtUnixMs = request.requestedAtUnixMs;
    r.startedAt = now; r.startedAtUnixMs = wall(); r.old = s.current;
    r.backgroundVisible = s.current->contextsVisible;
    r.oldBinarySha256 = hasher.lookup(s.current->binary);
    for (auto id : r.requestIds) track(id, "active", r.id);
    ++rotationCounts["started"];
    std::cout << "[process-rotation] {\"event\":\"start\",\"rotationId\":" << r.id << ",\"processId\":\"" << s.id
        << "\",\"reason\":\"" << r.reason << "\",\"oldGeneration\":" << s.current->generation
        << ",\"observedAtUnixMs\":" << r.startedAtUnixMs << "}" << std::endl;
    // A durable process's next generation starts only once the previous one has exited: an object runs in one process at
    // a time, so its requests in flight finish and its facets close before any other process opens its database. Requests
    // to its objects wait meanwhile (the node's Durable Object dispatch).
    if (s.durable) {
      r.phase = "draining";
      switchOver(now);
      return;
    }
    try {
      spawn(s, request.slot, true);
      r.next = s.incoming;
    } catch (const kj::Exception& error) {
      finish(now, "failed", std::string("cannot start the next generation: ") + error.getDescription().cStr());
    }
  }
  // New calls go to the next generation from here on; the previous one takes none.
  void switchOver(double now) {
    auto& r = *rotation;
    auto& s = slots[r.slot];
    auto old = s.current, next = s.incoming;
    r.switchedAt = now; r.switchedAtUnixMs = wall();
    s.current = next; s.incoming = nullptr;
    if (next) {
      writePidFiles(*next, r.slot);
      event(*next, "switch", r.reason);
    }
    r.phase = "draining";
    if (old && old->pid > 0) {
      old->pullEvents();
      r.inFlightAtSwitch = old->inFlight;
      r.contextsAtSwitch = old->openContexts.size();
      r.backgroundAtSwitch = old->backgroundContexts();
      old->retiring = true;
      if (old->runtime != nullptr) {
        old->runtime->beginSharedDrain();
        if (!requestExecutionDrain(*old)) {
          KJ_LOG(WARNING, "could not start native execution drain", old->id.c_str(), old->generation);
          old->runtime->retireSharedSessions();
        }
      }
      if (old->state == "ready") old->state = "draining";
      s.retiring.push_back(old);
      event(*old, "drain", r.reason);
      if (retiring) r.webSocketsClosed = retiring(old->id, old->generation);
    } else {
      // The previous generation exited while the next one started: nothing to drain.
      r.drainOutcome = "gone";
    }
  }
  // Drained: no call in flight and, where workerd reports it, no open request context.
  bool drained(Rotation& r, double now) {
    if (r.old->runtime != nullptr && r.old->runtime->awaitingSharedDrain()) return false;
    return generationDrained(*r.old, r.switchedAt, now, drainAllowance(*r.old), r.lastLifecycleCheck, r.clearedContexts);
  }
  uint64_t drainAllowance(const ProcessGeneration& process) const {
    if (!process.durable || process.durableTestStorage) {
      return std::max<uint64_t>(config.rotationDrainTimeoutMs, uint64_t(300000) + config.rotationTermGraceMs);
    }
    return config.rotationDrainTimeoutMs;
  }
  // The same criterion for any generation; `since` stands for the moment it stopped taking
  // new calls. The Server's exit applies it to every live generation.
  bool generationDrained(ProcessGeneration& old, double since, double now, double periodMs,
      double& lastLifecycleCheck, uint64_t& cleared) {
    old.pullEvents();
    if (old.inFlight > 0) return false;
    if (!old.contextsVisible) return now - since >= periodMs;
    // Each generation can stop taking work on a different poll. Check every
    // observation against its own cutoff so quiet generations can agree on the
    // same pass even when their observation requests are staggered.
    const bool requestObservation = now - lastLifecycleCheck >= (old.durable ? 20 : 100);
    if (requestObservation) lastLifecycleCheck = now;
    const auto snapshot = old.lifecycle.readDrain(requestObservation);
    if (!snapshot || snapshot->observedMs < std::max(since, old.lastCallFinishedAt)) return false;
    if (snapshot->active || snapshot->background || snapshot->unknown) return false;
    cleared += old.openContexts.size();
    old.openContexts.clear();
    return true;
  }

  void closeConnections(ProcessGeneration& p) {
    p.runtime.reset();
    p.probeClient = nullptr;
    p.probeAddress = nullptr;
  }
  void advance(double now) {
    auto& r = *rotation;
    if (r.phase == "starting") {
      if (!r.next || r.next->pid == 0) {
        finish(now, "failed", "the next generation exited before it was ready: " + (r.next ? r.next->lastReason : std::string()));
        return;
      }
      if (r.next->state != "ready") return;
      switchOver(now);
    }
    if (r.phase == "draining") {
      if (!r.old || r.old->pid == 0) {
        if (r.drainOutcome == "none") r.drainOutcome = "exited";
        r.drainedAt = now; r.drainedAtUnixMs = wall();
        if (slots[r.slot].durable) { r.phase = "closing"; advance(now); return; }
        finish(now, "completed");
        return;
      }
      if (drained(r, now) && durableStorageDrained(*r.old)) {
        r.drainOutcome = r.old->contextsVisible ? "drained" : "waited";
        r.drainedAt = now; r.drainedAtUnixMs = wall();
        r.old->closing = true; r.old->plannedExit = true;
        if (r.old->state != "killed") r.old->state = "closing";
        r.phase = "closing";
      } else if (now - r.switchedAt >= drainAllowance(*r.old)) {
        // What is still in flight is lost with the process and gets RESULT_UNCERTAIN.
        r.drainOutcome = "timeout";
        r.drainedAt = now; r.drainedAtUnixMs = wall();
        r.killedCalls = r.old->inFlight; r.killedContexts = r.old->backgroundContexts();
        r.old->closing = true; r.old->plannedExit = true;
        killProcess(*r.old, "rotation drain timeout", now - r.switchedAt);
        r.sigkill = true; r.terminatedAt = now; r.terminatedAtUnixMs = wall();
        r.phase = "closing";
        return;
      } else {
        return;
      }
    }
    if (r.phase == "starting-next") {
      // A durable slot's next generation, started after the previous one exited.
      if (!r.next || r.next->pid == 0) {
        finish(now, "failed", "the next generation exited before it was ready: " + (r.next ? r.next->lastReason : std::string()));
        return;
      }
      if (r.next->state != "ready") return;
      auto& s = slots[r.slot];
      s.current = r.next; s.incoming = nullptr;
      writePidFiles(*r.next, r.slot);
      event(*r.next, "switch", r.reason);
      r.phase = "switched";
      finish(now, "completed");
      return;
    }
    if (r.phase == "closing") {
      if (r.old->pid == 0) {
        if (slots[r.slot].durable) {
          try {
            spawn(slots[r.slot], r.slot, true);
            r.next = slots[r.slot].incoming;
            r.phase = "starting-next";
          } catch (const kj::Exception& error) {
            finish(now, "failed", std::string("cannot start the next generation: ") + error.getDescription().cStr());
          }
          return;
        }
        finish(now, "completed");
        return;
      }
      if (r.terminatedAt == 0) {
        // The Server holds connections to it; workerd's drain waits for them, so close them first.
        if (r.old->probePending) return;
        closeConnections(*r.old);
        ::kill(r.old->pid, SIGTERM);
        r.terminatedAt = now; r.terminatedAtUnixMs = wall();
        event(*r.old, "terminate", "rotation");
        return;
      }
      if (!r.sigkill && now - r.terminatedAt >= config.rotationTermGraceMs) {
        r.sigkill = true;
        ::kill(r.old->pid, SIGKILL);
        event(*r.old, "kill", "rotation termination grace expired");
      }
    }
  }
  std::string recordJson(const Rotation& r) const {
    const auto& s = slots[r.slot];
    std::ostringstream out;
    out << std::setprecision(17);
    auto since = [](double later, double earlier) { return later > 0 && earlier > 0 ? later - earlier : 0.0; };
    out << "{\"rotationId\":" << r.id << ",\"processId\":\"" << s.id << "\",\"processClass\":\""
        << processClass(s) << "\",\"reason\":\"" << r.reason << "\",\"requestIds\":[";
    for (size_t i = 0; i < r.requestIds.size(); ++i) out << (i ? "," : "") << r.requestIds[i];
    out << "],\"phase\":\"" << r.phase << "\",\"outcome\":\"" << r.outcome << "\",\"failure\":\"" << escape(r.failure)
        << "\",\"oldGeneration\":" << (r.old ? r.old->generation : 0) << ",\"oldPid\":" << (r.old ? r.old->spawnPid : 0)
        << ",\"oldSocket\":\"" << (r.old ? r.old->socketName : "") << "\",\"oldBinarySha256\":\"" << r.oldBinarySha256
        << "\",\"newGeneration\":" << (r.next ? r.next->generation : 0) << ",\"newPid\":" << (r.next ? r.next->spawnPid : 0)
        << ",\"newSocket\":\"" << (r.next ? r.next->socketName : "") << "\",\"newBinarySha256\":\"" << (r.next ? hasher.lookup(r.next->binary) : "")
        << "\",\"requestedAtUnixMs\":" << r.requestedAtUnixMs << ",\"startedAtUnixMs\":" << r.startedAtUnixMs
        << ",\"readyAtUnixMs\":" << (r.next ? r.next->readyAtUnixMs : 0) << ",\"switchedAtUnixMs\":" << r.switchedAtUnixMs
        << ",\"drainedAtUnixMs\":" << r.drainedAtUnixMs << ",\"terminatedAtUnixMs\":" << r.terminatedAtUnixMs
        << ",\"oldExitedAtUnixMs\":" << (r.old ? r.old->exitedAtUnixMs : 0) << ",\"finishedAtUnixMs\":" << r.finishedAtUnixMs
        << ",\"queuedMs\":" << since(r.startedAt, r.requestedAt)
        << ",\"startupMs\":" << (r.next ? since(r.next->readyAt, r.startedAt) : 0.0)
        << ",\"drainMs\":" << since(r.drainedAt, r.switchedAt)
        << ",\"closeMs\":" << (r.old ? since(r.old->exitedAt, r.drainedAt) : 0.0)
        << ",\"terminateToExitMs\":" << (r.old ? since(r.old->exitedAt, r.terminatedAt) : 0.0)
        << ",\"durationMs\":" << (r.finishedAt > 0 ? r.finishedAt : mono()) - r.startedAt
        << ",\"inFlightAtSwitch\":" << r.inFlightAtSwitch << ",\"contextsAtSwitch\":" << r.contextsAtSwitch
        << ",\"backgroundAtSwitch\":" << r.backgroundAtSwitch << ",\"backgroundVisible\":" << (r.backgroundVisible ? "true" : "false")
        << ",\"contextAccounting\":\"" << (s.durable ? "not-applicable-to-durable" : "invocation") << '"'
        << ",\"drainOutcome\":\"" << r.drainOutcome << "\",\"killedCalls\":" << r.killedCalls
        << ",\"killedContexts\":" << r.killedContexts << ",\"clearedContexts\":" << r.clearedContexts
        << ",\"sigkill\":" << (r.sigkill ? "true" : "false") << ",\"webSocketsClosed\":" << r.webSocketsClosed
        << ",\"oldExit\":\"" << (r.old ? escape(r.old->exitStatus) : "") << "\",\"oldExitReason\":\"" << (r.old ? escape(r.old->lastReason) : "")
        << "\",\"oldDispatched\":" << (r.old ? r.old->dispatched : 0)
        << ",\"newDispatched\":" << (r.next ? r.next->dispatched : 0)
        << ",\"newColdLoadsAtCompletion\":" << coldLoads(r.next) << ",\"oldLifecycleAtExit\":" << r.oldLifecycle << "}";
    return out.str();
  }
  // Isolates the generation has created so far (its lifecycle snapshot), i.e. its cold loads.
  int64_t coldLoads(const std::shared_ptr<ProcessGeneration>& p) const {
    if (!p) return -1;
    auto text = p->lifecycle.read();
    auto at = text.find("\"createdIsolates\":");
    if (at == std::string::npos) return -1;
    return std::strtoll(text.c_str() + at + 18, nullptr, 10);
  }
  void finish(double now, const std::string& outcome, const std::string& failure = "") {
    auto& r = *rotation;
    auto& s = slots[r.slot];
    r.outcome = outcome; r.failure = failure;
    r.finishedAt = now; r.finishedAtUnixMs = wall();
    if (r.phase == "starting" || r.phase == "starting-next") {
      // The next generation never took over (it exited, or never started).
      if (r.next && r.next->pid > 0) {
        r.next->plannedExit = true;
        killProcess(*r.next, "rotation failed", now - r.startedAt);
        s.retiring.push_back(r.next);
      }
      s.incoming = nullptr;
    } else if (r.old) {
      // An exited generation is released with its last reference; its port is free again.
      std::erase(s.retiring, r.old);
    }
    r.phase = "done";
    auto record = recordJson(r);
    std::cout << "[process-rotation] {\"event\":\"" << outcome << "\",\"record\":" << record << "}" << std::endl;
    rotationHistory.emplace_back(r.id, record);
    while (rotationHistory.size() > ROTATION_HISTORY) rotationHistory.pop_front();
    ++rotationCounts[outcome];
    if (r.drainOutcome == "timeout") ++rotationCounts["drainTimeouts"];
    rotationCounts["killedCalls"] += r.killedCalls;
    rotationCounts["killedContexts"] += r.killedContexts;
    for (auto id : r.requestIds) track(id, outcome, r.id);
    if (outcome == "completed") {
      ++s.rotations;
      if (r.reason != "manual") { automaticBackoffMs = 0; automaticRetryAt = 0; }
    } else if (r.reason != "manual") {
      automaticBackoffMs = automaticBackoffMs ? std::min<uint64_t>(automaticBackoffMs * 2, ROTATION_BACKOFF_MAX_MS) : config.rotationRetryMs;
      automaticRetryAt = now + double(automaticBackoffMs);
    }
    rotation.reset();
  }
  std::string generationJson(const std::shared_ptr<ProcessGeneration>& p) const {
    if (!p) return "null";
    std::ostringstream out;
    out << std::setprecision(17) << "{\"generation\":" << p->generation << ",\"pid\":" << p->pid << ",\"socket\":\"" << p->socketName << "\""
        << ",\"state\":\"" << p->state << "\",\"inFlight\":" << p->inFlight << ",\"dispatchedCount\":" << p->dispatched
        << ",\"openContexts\":" << p->openContexts.size() << ",\"backgroundContexts\":" << p->backgroundContexts()
        << ",\"binarySha256\":\"" << hasher.lookup(p->binary) << "\",\"residentBytes\":" << MemoryWatermark::residentBytes(p->pid)
        << ",\"spawnedAtUnixMs\":" << p->spawnedAtUnixMs << ",\"readyAtUnixMs\":" << p->readyAtUnixMs
        << ",\"probeFailures\":" << p->probeFailures << ",\"lastReason\":\"" << escape(p->lastReason)
        << "\",\"sandbox\":" << generationSandboxJson(*p) << "}";
    return out.str();
  }
  // The state endpoint carries the latest records; /__coworkerd/rotation carries the whole history.
  std::string rotationStateJson(size_t recentLimit = ROTATION_HISTORY) const {
    std::ostringstream out;
    out << std::setprecision(17) << "{\"configuration\":{\"drainTimeoutMs\":" << config.rotationDrainTimeoutMs
        << ",\"termGraceMs\":" << config.rotationTermGraceMs << ",\"binaryCheckMs\":" << config.rotationBinaryCheckMs
        << ",\"maxAgeMs\":0,\"maxRequests\":0,\"residentBytes\":0,\"residentBytesSource\":\"removed\""
        << ",\"retryMs\":" << config.rotationRetryMs
        << ",\"concurrency\":1},\"binary\":{\"path\":\"" << escape(config.threadedExecutable)
        << "\",\"sha256\":\"" << hasher.lookup(configuredBinary)
        << "\",\"checks\":" << binaryChecks << ",\"changes\":" << binaryChanges << ",\"changedAtUnixMs\":" << binaryChangedAtUnixMs
        << ",\"hashes\":" << hasher.counts().first << ",\"hashFailures\":" << hasher.counts().second
        << "},\"automaticBackoffMs\":" << automaticBackoffMs << ",\"inProgress\":";
    if (rotation) out << recordJson(*rotation); else out << "null";
    out << ",\"queue\":[";
    for (size_t i = 0; i < rotationQueue.size(); ++i) {
      const auto& q = rotationQueue[i];
      out << (i ? "," : "") << "{\"processId\":\"" << slots[q.slot].id << "\",\"reason\":\"" << q.reason
          << "\",\"requestedAtUnixMs\":" << q.requestedAtUnixMs << ",\"requestIds\":[";
      for (size_t j = 0; j < q.ids.size(); ++j) out << (j ? "," : "") << q.ids[j];
      out << "]}";
    }
    out << "],\"counts\":{";
    size_t i = 0;
    for (const auto& [name, value] : rotationCounts) out << (i++ ? "," : "") << '"' << name << "\":" << value;
    out << "},\"requestedByReason\":{";
    i = 0;
    for (const auto& [name, value] : rotationReasons) out << (i++ ? "," : "") << '"' << name << "\":" << value;
    out << "},\"recent\":[";
    i = 0;
    const size_t skip = rotationHistory.size() > recentLimit ? rotationHistory.size() - recentLimit : 0;
    for (const auto& [id, record] : rotationHistory) if (i++ >= skip) out << (i > skip + 1 ? "," : "") << record;
    out << "]}";
    return out.str();
  }
};

ProcessPool::ProcessPool(ProcessPoolConfig config,
    std::string directory, std::string bindingAddress, std::string sourceAddress,
    kj::AsyncIoProvider& provider, kj::UnixEventPort& eventPort, const kj::HttpHeaderTable& headers,
    Suspects& suspects, uint64_t configuredNodeMemory)
    : impl(std::make_unique<Impl>(std::move(config), std::move(directory),
        std::move(bindingAddress), std::move(sourceAddress), provider, eventPort, headers, suspects, configuredNodeMemory)) {}
ProcessPool::~ProcessPool() noexcept(false) = default;
void ProcessPool::dropPendingAdmissions() { impl->pendingAdmissions.clear(); }
kj::Promise<void> ProcessPool::run() {
  impl->tasks.add(impl->watchProcessRss());
  if (impl->config.durableProcesses > 0 && !impl->config.threadedDurableTestStorage) impl->tasks.add(impl->watchUnconfirmedCloses());
  while (true) {
    impl->refresh();
    const auto heatNow = mono();
    for (auto& slot : impl->slots) Impl::eachGeneration(slot, [&](const auto& process) {
      process->heat.expire(heatNow, impl->config.heatIdleMs);
    });
    impl->syncDueEvents();
    impl->rotationTick();
    for (size_t i = 0; i < impl->slots.size(); ++i) {
      auto& s = impl->slots[i];
      // A rotation's next generation takes over the slot instead of a restart; a closing
      // pool (the Server's exit) starts nothing; with the allowlist on, a workerd file this Server has
      // not hashed yet waits for its digest rather than being launched against a list.
      // A durable slot being rotated starts its next generation itself, once the previous one has exited.
      const bool rotating = impl->rotation && impl->rotation->slot == i && s.durable;
      if ((!s.current || s.current->pid == 0) && !s.incoming && !rotating && !s.configurationFailed && mono() >= s.restartAt && !impl->closingAll
          && !(s.durable && impl->durableClosed) && impl->launchReady(s)) impl->spawn(s, i);
      impl->maybeProbe(s.current);
      for (const auto& p : s.retiring) impl->maybeProbe(p);
    }
    impl->maybeMaintainRoots();
    co_await impl->provider.getTimer().afterDelay(10 * kj::MILLISECONDS);
  }
}
// A Worker's tenant is the suspect: every Worker of a suspected tenant runs in the quarantine processes.
bool ProcessPool::quarantined(const std::string& worker) const {
  return impl->config.quarantineProcesses > 0 && impl->suspects.contains(tenantOf(worker));
}
std::shared_ptr<InvocationSocketBudget> ProcessPool::invocationSocketBudget() const {
  return impl->ordinaryBudget;
}
std::shared_ptr<NativeExecutionByteBudget> ProcessPool::invocationMemoryBudget() const {
  return impl->sharedMemory;
}

bool ProcessPool::available(const std::string& worker) {
  impl->refresh();
  const auto quarantine = quarantined(worker);
  for (const auto& s : impl->slots) if (!s.durable && s.quarantine == quarantine && s.current && impl->readyForDispatch(*s.current)) return true;
  return false;
}
uint32_t ProcessPool::durableProcesses() const { return impl->config.durableProcesses; }
std::string ProcessPool::durableProcessFor(const std::string& objectKey) const { return impl->durableSlotFor(objectKey); }
bool ProcessPool::durableCloseRecoveryPending(const std::string& objectKey) const {
  const auto& rotation = impl->rotation;
  return rotation && rotation->old && rotation->old->storageCloseUnconfirmed && rotation->old->pid > 0 &&
      rotation->old->id == impl->durableSlotFor(objectKey);
}
bool ProcessPool::durableAvailable(const std::string& objectKey) {
  impl->refresh();
  const auto id = impl->durableSlotFor(objectKey);
  for (const auto& s : impl->slots) if (s.durable && s.id == id && s.current && impl->readyForDispatch(*s.current)) return true;
  return false;
}
std::shared_ptr<ProcessCall> ProcessPool::admitDurableAttempt(std::shared_ptr<ProcessGeneration> process) {
  // Holds the call record, identity strings and associated map entries until the
  // last reference to the call is released. Pending registration and wire
  // envelopes have their own charges.
  constexpr uint64_t ATTEMPT_BYTES = 4096;
  auto memory = kj::heap<NativeExecutionByteCredit>(
      impl->sharedMemory, NativeExecutionBytes::ATTEMPT, ATTEMPT_BYTES);
  if (!memory->isAcquired()) throw DurableAttemptMemoryRefused{};
  auto call = std::shared_ptr<ProcessCall>(new ProcessCall(std::move(process), kj::mv(memory)));
  ++impl->durableDispatches;
  return call;
}
std::shared_ptr<ProcessCall> ProcessPool::selectDurable(const std::string& objectKey) {
  impl->refresh();
  const auto id = impl->durableSlotFor(objectKey);
  for (const auto& s : impl->slots) {
    if (s.durable && s.id == id && s.current && impl->readyForDispatch(*s.current)) {
      return admitDurableAttempt(s.current);
    }
  }
  return {};
}

std::shared_ptr<ProcessCall> ProcessPool::selectReplacement(const ProcessCall& retired) {
  KJ_REQUIRE(retired.preExecutionRefusal == PreExecutionRefusal::RETIRING,
      "process replacement requires a retiring refusal");
  impl->refresh();
  for (const auto& slot: impl->slots) {
    const auto& current = slot.current;
    if (slot.id != retired.processId || !current || current->generation <= retired.generation ||
        !impl->readyForDispatch(*current)) continue;
    if (!slot.durable && slot.quarantine != quarantined(retired.workerId)) return {};
    if (slot.quarantine) ++impl->quarantineDispatches;
    if (slot.durable) return admitDurableAttempt(current);
    return std::shared_ptr<ProcessCall>(new ProcessCall(current));
  }
  return {};
}
uint32_t ProcessPool::durableInFlight() {
  impl->refresh();
  uint32_t calls = 0;
  for (const auto& s : impl->slots) if (s.durable) Impl::eachGeneration(s, [&](const auto& p) { if (p->pid > 0) calls += p->inFlight; });
  return calls;
}
uint32_t ProcessPool::resetDurable(const std::string& reason) {
  impl->refresh();
  if (impl->closingAll || impl->durableClosed) return 0;
  if (impl->rotation && impl->slots[impl->rotation->slot].durable) impl->abortRotation(mono(), reason);
  uint32_t killed = 0;
  for (auto& s : impl->slots) {
    if (!s.durable) continue;
    Impl::eachGeneration(s, [&](const auto& p) {
      if (p->pid == 0 || p->state == "killed") return;
      // Planned: the slot is not charged a failure, and its next generation starts as soon as this one is reaped.
      p->closing = true; p->plannedExit = true;
      impl->killProcess(*p, reason, 0);
      ++killed;
    });
    s.restartAt = 0;
  }
  return killed;
}
kj::Promise<uint32_t> ProcessPool::resetDurableAndWait(const std::string& reason, kj::Duration timeout) {
  impl->refresh();
  kj::Vector<kj::Promise<void>> exits;
  for (auto& slot : impl->slots) {
    if (!slot.durable) continue;
    Impl::eachGeneration(slot, [&](const auto& generation) {
      if (generation->pid != 0) exits.add(KJ_ASSERT_NONNULL(generation->exitSignal).addBranch());
    });
  }
  const auto killed = resetDurable(reason);
  co_await impl->provider.getTimer().timeoutAfter(timeout, kj::joinPromises(exits.releaseAsArray()));
  co_return killed;
}

void ProcessPool::setDurableChannel(std::function<int(const std::string&, uint64_t)> open,
    std::function<void(const std::string&)> close, std::function<bool(const std::string&)> drain,
    const DurableLogConfig& settings) {
  impl->durableChannelOpen = std::move(open);
  impl->durableChannelClose = std::move(close);
  impl->durableChannelDrain = std::move(drain);
  impl->durableLog = settings;
}
void ProcessPool::setRetiring(std::function<uint32_t(const std::string&, uint64_t)> callback) {
  impl->retiring = std::move(callback);
}
void ProcessPool::enableEgress(std::string address) {
  impl->egressAddress = std::move(address);
}

std::optional<EgressSource> ProcessPool::egressSource(const std::string& token) const {
  if (token.size() != 32) return std::nullopt;
  for (const auto& slot : impl->slots) {
    for (const auto* generation : {&slot.current, &slot.incoming}) {
      if (*generation && (*generation)->egressToken == token)
        return EgressSource{(*generation)->id, (*generation)->generation, (*generation)->durable};
    }
    for (const auto& generation : slot.retiring)
      if (generation && generation->egressToken == token)
        return EgressSource{generation->id, generation->generation, generation->durable};
  }
  return std::nullopt;
}

bool ProcessPool::ready() const {
  return std::all_of(impl->slots.begin(), impl->slots.end(), [](const auto& s) {
    return s.quarantine || s.durable || (s.current && s.current->state == "ready" && s.current->runtime);
  });
}
std::string ProcessPool::quarantineReadinessJson() const {
  std::string out = "[";
  for (const auto& s : impl->slots) {
    if (!s.quarantine) continue;
    const bool ready = s.current && s.current->state == "ready" && s.current->runtime;
    if (ready) continue;
    out += std::string(out.size() > 1 ? "," : "") + "{\"processId\":\"" + escape(s.id) + "\",\"state\":\"" +
        escape(s.current ? s.current->state : std::string("none")) + "\"}";
  }
  return out + "]";
}
uint32_t ProcessPool::cpuLimitMs() const { return impl->config.cpuLimitMs; }
uint32_t ProcessPool::memoryLimitMiB() const { return impl->config.memoryLimitMiB; }
void ProcessPool::setWorkerLimits(WorkerLimitsView view) { impl->workerLimits = std::move(view); }
void ProcessPool::setRootMaintenance(std::function<void()> maintain) {
  impl->rootMaintenance = std::move(maintain);
}
void ProcessPool::setExecutionIncarnationProvider(std::function<std::string()> incarnation) {
  impl->executionIncarnation = std::move(incarnation);
}
void ProcessPool::setHostCheckOomGuard(std::function<bool()> guard) { impl->hostCheckOomGuard = std::move(guard); }
WorkerLimits ProcessPool::effectiveLimits(const std::string& workerId, bool durable) const { return impl->limitsOf(workerId, durable); }
bool ProcessPool::hot(const std::string& worker, const std::string& hash, uint32_t idleMs) const {
  const auto quarantine = quarantined(worker);
  for (const auto& s : impl->slots) if (!s.durable && s.quarantine == quarantine && s.current && s.current->pid > 0) {
    auto found = s.current->heat.find(hash);
    if (found != s.current->heat.end() && mono() - found->second <= idleMs) return true;
  }
  return false;
}
// The rendezvous order of a Worker's slots: ordinary ones by the Worker, quarantine ones by its tenant (the
// quarantine processes are sharded by tenant, so one suspect tenant's crash takes down only its shard).
static std::string placementKey(const std::string& worker, bool quarantine) {
  const auto tenant = tenantOf(worker);
  return quarantine && !tenant.empty() ? tenant : worker;
}
std::shared_ptr<ProcessGeneration> ProcessPool::ordinaryProcess(const std::string& worker, bool quarantine) const {
  std::vector<std::string> ids;
  for (const auto& s : impl->slots) if (!s.durable && s.quarantine == quarantine && s.current && s.current->pid > 0) ids.push_back(s.id);
  for (const auto& id : rendezvousOrder(placementKey(worker, quarantine), ids)) for (const auto& s : impl->slots) {
    if (s.id == id && s.current && impl->readyForDispatch(*s.current)) return s.current;
  }
  return {};
}
std::shared_ptr<ProcessCall> ProcessPool::select(const std::string& worker) {
  impl->refresh();
  const auto quarantine = quarantined(worker);
  auto process = ordinaryProcess(worker, quarantine);
  if (!process) return {};
  if (quarantine) ++impl->quarantineDispatches;
  return std::shared_ptr<ProcessCall>(new ProcessCall(process));
}
std::optional<std::pair<std::string, uint64_t>> ProcessPool::threadedGenerationHint(const std::string& worker) const {
  const auto quarantine = quarantined(worker);
  std::vector<std::string> ids;
  for (const auto& s : impl->slots)
    if (!s.durable && s.quarantine == quarantine && s.current && s.current->pid > 0) ids.push_back(s.id);
  if (ids.size() == 1) {
    for (const auto& s : impl->slots)
      if (s.id == ids.front() && s.current && impl->readyForDispatch(*s.current)) return std::pair{s.id, s.current->generation};
    return std::nullopt;
  }
  for (const auto& id : rendezvousOrder(placementKey(worker, quarantine), ids)) for (const auto& s : impl->slots) {
    if (s.id == id && s.current && impl->readyForDispatch(*s.current)) return std::pair{s.id, s.current->generation};
  }
  return std::nullopt;
}
// A trial load's process: the tenant's quarantine shard, never an ordinary process -- a version
// that crashes its process while loading takes no ordinary request with it. Without quarantine processes (configured
// to 0) the ordinary selection.
std::shared_ptr<ProcessCall> ProcessPool::selectTrial(const std::string& worker) {
  if (impl->config.quarantineProcesses == 0) return select(worker);
  impl->refresh();
  std::vector<std::string> ids;
  for (const auto& s : impl->slots) if (s.quarantine && s.current && s.current->pid > 0) ids.push_back(s.id);
  for (const auto& id : rendezvousOrder(placementKey(worker, true), ids)) for (const auto& s : impl->slots) {
    if (s.id == id && s.current && impl->readyForDispatch(*s.current)) {
      ++impl->trialDispatches;
      return std::shared_ptr<ProcessCall>(new ProcessCall(s.current));
    }
  }
  return {};
}
std::string ProcessPool::quarantineShard(const std::string& tenant) const {
  std::vector<std::string> ids;
  for (const auto& s : impl->slots) if (s.quarantine) ids.push_back(s.id);
  auto order = rendezvousOrder(tenant, ids);
  return order.empty() ? std::string() : order.front();
}
std::map<std::string, uint64_t> ProcessPool::takeCpuUsage() {
  impl->syncEvents();
  std::map<std::string, uint64_t> taken;
  taken.swap(*impl->cpuUsage);
  return taken;
}
namespace {
struct LifecycleCount {
  std::map<std::string, uint64_t> counts;
  uint64_t typed = 0, missing = 0, comparable = 0, matches = 0, mismatches = 0;
};

void addLifecycle(std::string_view row, LifecycleCount& result) {
  if (row.empty() || row.front() != '{') return;
  try {
    capnp::MallocMessageBuilder message;
    auto json = message.initRoot<capnp::JsonValue>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(row.data(), row.size()), json);
    auto list = json::field(json, "residentWorkers");
    if (!list.isArray()) return;
    for (auto entry : list.getArray()) {
      auto name = json::field(entry, "isolate");
      if (!name.isString()) continue;
      std::string isolate = name.getString().cStr();
      const auto worker = json::field(entry, "workerId"), version = json::field(entry, "versionId");
      const auto revision = json::field(entry, "planRevision");
      const auto owner = json::field(entry, "tenant");
      const bool typed = owner.isString() && owner.getString().size() && worker.isString() && worker.getString().size() && version.isString() && version.getString().size()
          && revision.isString() && revision.getString().size() && json::field(entry, "loadGeneration").isNumber()
          && json::field(entry, "instance").isNumber();
      if (typed) ++result.typed;
      else ++result.missing;
      const auto at = isolate.find('@');
      const auto tenant = owner.isString() && owner.getString().size() ? std::string(owner.getString().cStr()) :
          worker.isString() ? tenantOf(worker.getString().cStr()) : std::string();
      // A partial label still charges this known owner; it cannot silently disappear.
      if (!tenant.empty()) ++result.counts[tenant];
      if (at == std::string::npos) continue;
      const auto colon = isolate.rfind(':', at);
      const auto legacyWorker = isolate.substr(colon == std::string::npos ? 0 : colon + 1, at - (colon == std::string::npos ? 0 : colon + 1));
      if (typed) {
        const auto hash = isolate.find('#', at);
        ++result.comparable;
        if (legacyWorker == worker.getString().cStr() && isolate.substr(at + 1, hash - at - 1) == version.getString().cStr())
          ++result.matches;
        else ++result.mismatches;
      }

    }
  } catch (const kj::Exception&) {}
}

struct StateLifecycle {
  int pid;
  std::string row;
};
struct StateLifecycleResult {
  LifecycleCount resident;
  std::map<int, uint64_t> rss;
};
}  // namespace

std::map<std::string, uint64_t> ProcessPool::residentIsolatesByTenant() const {
  LifecycleCount result;
  for (const auto& s : impl->slots) Impl::eachGeneration(s, [&](const auto& p) {
    if (p->pid > 0) addLifecycle(p->lifecycle.read(), result);
  });
  return std::move(result.counts);
}
std::vector<SecretDictionary::Residents> ProcessPool::residentPlans() const {
  std::vector<SecretDictionary::Residents> result;
  for (const auto& s : impl->slots) Impl::eachGeneration(s, [&](const auto& p) {
    if (p->pid <= 0) return;
    auto& entry = result.emplace_back();
    entry.processId = p->id;
    entry.generation = p->generation;
    entry.current = p == s.current;
    const auto snapshot = p->lifecycle.read();
    if (snapshot.empty() || snapshot.front() != '{') return;
    try {
      capnp::MallocMessageBuilder message;
      auto value = message.initRoot<capnp::JsonValue>();
      capnp::JsonCodec().decodeRaw(kj::arrayPtr(snapshot.data(), snapshot.size()), value);
      const auto server = json::field(value, "ordinaryServer");
      const auto list = json::field(value, "residentWorkers");
      if (!server.isString() || std::string_view(server.getString().cStr()) != "threaded" || !list.isArray()) return;
      for (auto row : list.getArray()) {
        const auto revision = json::field(row, "planRevision");
        if (!revision.isString() || revision.getString().size() == 0) { entry.revisions.clear(); return; }
        entry.revisions.insert(revision.getString().cStr());
      }
      entry.known = true;
    } catch (const kj::Exception&) {
      entry.revisions.clear();
    }
  });
  return result;
}
OpenEvent ProcessPool::open(std::shared_ptr<ProcessCall> call, ExecutionGrant grant,
    std::shared_ptr<capnp::MallocMessageBuilder> nativeProps, kj::Maybe<capnp::Capability::Client> budgetLifetime,
    std::shared_ptr<RequestLease> requestLease, std::shared_ptr<void> pendingDurableAdmission) {
  KJ_REQUIRE(call != nullptr && grant.matches(call->invocationId, call->invocationSequence, call->processId, call->generation),
      "execution grant does not match its control-loop operation");
  // RuntimeConnection::open copies the descriptor into its owned async send
  // before this value dies. All mutable attachments still belong to this loop.
  return open(std::move(call), kj::StringPtr(grant.descriptor.c_str(), grant.descriptor.size()),
      grant.definitionHash, std::move(nativeProps), kj::mv(budgetLifetime), grant.threadedSql,
      std::move(requestLease), std::move(pendingDurableAdmission));
}
OpenEvent ProcessPool::open(std::shared_ptr<ProcessCall> call, kj::StringPtr descriptor, const std::string& hash,
    std::shared_ptr<capnp::MallocMessageBuilder> nativeProps, kj::Maybe<capnp::Capability::Client> budgetLifetime,
    bool threadedSql, std::shared_ptr<RequestLease> requestLease, std::shared_ptr<void> pendingDurableAdmission) {
  auto p = call->process;
  call->startedAtMonotonicMs = mono(); call->startedAtUnixMs = wall();
  p->calls.emplace(call->invocationId, call.get()); p->heat.touch(hash, mono());
  ++p->dispatched;
  // Object contexts outlive replies. Their instance labels and observed background
  // activity let rotation wait for remaining work without waiting for idle actors.
  if (p->contextsVisible && !p->durable) {
    const auto ticket = p->quarantine && call->invocationId.find("-invocation-") != std::string::npos
        ? impl->suspects.probationTicket(tenantOf(call->workerId)) : 0;
    p->openContexts[call->invocationId] = {call->workerId, call->versionId, 0, ticket};
  }
  // From this send onward, a lost connection or a dead child is never retried.
  auto result = p->runtime->open(descriptor, std::move(nativeProps), kj::mv(budgetLifetime), [call] { call->dispatched = true; }, [call](PreExecutionRefusal reason, kj::StringPtr message) {
    call->preExecutionRefusal = reason;
    if (reason == PreExecutionRefusal::CAPACITY && message == ORDINARY_PROCESS_MEMORY_REFUSAL)
      call->process->rssWarning.memoryRefused();
    if (call->threadedDurableRole()) call->dispatched = false;
    if (call->onNativeRefused) call->onNativeRefused(reason, message);
  }, threadedSql ? call : nullptr, std::move(requestLease), call, std::move(pendingDurableAdmission));
  result.ready = kj::mv(result.ready).exclusiveJoin(call->onExit()).catch_([call](kj::Exception&& error) -> kj::Promise<void> {
    return call->rejectAfterCrash(kj::mv(error));
  }).attach(std::shared_ptr<ProcessCall>(call));
  return result;
}
kj::Promise<std::string> ProcessPool::stateJson(uint32_t idleMs, kj::Timer& timer) const {
  {
    eventLoopTrace::Span span(eventLoopTrace::STATE_POOL);
    impl->refresh();
    impl->syncEvents();
  }
  const auto socketBudget = impl->ordinaryBudget->snapshot();
  std::vector<StateLifecycle> inputs;
  // The worker gets only value snapshots; process generations are owned by the node thread.
  for (const auto& slot : impl->slots) {
    {
      eventLoopTrace::Span span(eventLoopTrace::STATE_POOL);
      Impl::eachGeneration(slot, [&](const auto& p) {
        if (p->pid > 0) inputs.push_back({p->pid, p->lifecycle.read()});
      });
    }
    co_await timer.afterDelay(1 * kj::MICROSECONDS);
  }
  auto result = backgroundValue([inputs = std::move(inputs)]() {
    StateLifecycleResult result;
    for (const auto& input : inputs) {
      addLifecycle(input.row, result.resident);
      result.rss.emplace(input.pid, MemoryWatermark::residentBytes(input.pid));
    }
    return result;
  });
  auto sampled = co_await kj::mv(result);
  const auto stateHeatNow = mono();
  const auto& residentCounts = sampled.resident.counts;
  const auto nativeMemory = impl->sharedMemory->snapshot();
  const auto nativePeak = impl->sharedMemory->peak();
  uint64_t nativeQueued = 0, nativeWriting = 0;
  for (const auto& slot: impl->slots) {
    Impl::eachGeneration(slot, [&](const auto& process) {
      if (process->runtime) process->runtime->addSharedWriteBytes(nativeQueued, nativeWriting);
    });
  }
  auto residentBytes = [&](int pid) -> uint64_t {
    if (auto found = sampled.rss.find(pid); found != sampled.rss.end()) return found->second;
    // A fresh generation may have appeared between collection and serialization.
    return MemoryWatermark::residentBytes(pid);
  };
  std::ostringstream out; out << std::setprecision(17) << "{\"configuration\":{\"count\":" << impl->config.count
      << ",\"cpuLimitMs\":" << impl->config.cpuLimitMs
      << ",\"memoryLimitMiB\":" << impl->config.memoryLimitMiB
      << ",\"threadedMemoryBytes\":" << impl->config.threadedMemoryBytes
      << ",\"threadedResidentLimit\":" << impl->config.threadedResidentLimit
      << ",\"ordinaryCopyLingerMs\":" << impl->config.ordinaryCopyLingerMs
      << ",\"wasmMemoryCapMiB\":" << impl->wasmMemoryCapMiB()
      << ",\"idleEvictMs\":" << impl->config.idleEvictMs
      << ",\"quarantineProcesses\":" << impl->config.quarantineProcesses
      << ",\"durableProcesses\":" << impl->config.durableProcesses
      << ",\"durableMaxHomes\":" << impl->config.durableMaxHomes
      << ",\"probeIntervalMs\":" << impl->config.probeIntervalMs
      << ",\"stuckTimeoutMs\":" << impl->config.stuckTimeoutMs
      << ",\"watchdog\":" << (impl->config.watchdog ? "true" : "false") << ",\"restartBackoffMs\":" << impl->config.restartBackoffMs
      << ",\"restartMaxMs\":" << impl->config.restartMaxMs
      << ",\"v8Sandbox\":" << (impl->config.sandboxPlanJson.empty() ? std::string("null") : impl->config.sandboxPlanJson)
      << "},\"invocationDescriptors\":{\"limit\":" << impl->ordinaryBudget->limit
      << ",\"acceptedStreamReserve\":" << impl->ordinaryBudget->acceptedStreamReserve
      << ",\"acceptedFromReserve\":" << socketBudget.acceptedFromReserve
      << ",\"native\":" << socketBudget.owned(InvocationSocket::NATIVE)
      << ",\"ingress\":" << socketBudget.owned(InvocationSocket::INGRESS)
      << ",\"binding\":" << socketBudget.owned(InvocationSocket::BINDING)
      << ",\"egressClient\":" << socketBudget.owned(InvocationSocket::EGRESS_CLIENT)
      << ",\"egressUpstream\":" << socketBudget.owned(InvocationSocket::EGRESS_UPSTREAM)
      << ",\"remaining\":" << socketBudget.remaining << "},\"nativeExecutionMemory\":{\"limit\":"
      << impl->sharedMemory->limit
      << ",\"registrationBytes\":" << nativeMemory[static_cast<size_t>(NativeExecutionBytes::REGISTRATION)]
      << ",\"waiterBytes\":" << nativeMemory[static_cast<size_t>(NativeExecutionBytes::WAITER)]
      << ",\"sessionBytes\":" << nativeMemory[static_cast<size_t>(NativeExecutionBytes::SESSION)]
      << ",\"openBytes\":" << nativeMemory[static_cast<size_t>(NativeExecutionBytes::OPEN)]
      << ",\"attemptBytes\":" << nativeMemory[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)]
      << ",\"bulkSendBytes\":" << nativeMemory[static_cast<size_t>(NativeExecutionBytes::BULK_SEND)]
      << ",\"bulkReceiveBytes\":" << nativeMemory[static_cast<size_t>(NativeExecutionBytes::BULK_RECEIVE)]
      << ",\"ingressBytes\":" << nativeMemory[static_cast<size_t>(NativeExecutionBytes::INGRESS)]
      << ",\"bindingBytes\":" << nativeMemory[static_cast<size_t>(NativeExecutionBytes::BINDING)]
      << ",\"egressBytes\":" << nativeMemory[static_cast<size_t>(NativeExecutionBytes::EGRESS)]
      << ",\"sqlCancelBytes\":" << nativeMemory[static_cast<size_t>(NativeExecutionBytes::SQL_CANCEL)]
      << ",\"bulkSendPeakBytes\":" << nativePeak[static_cast<size_t>(NativeExecutionBytes::BULK_SEND)]
      << ",\"bulkReceivePeakBytes\":" << nativePeak[static_cast<size_t>(NativeExecutionBytes::BULK_RECEIVE)]
      << ",\"queuedWriteBytes\":" << nativeQueued << ",\"activeWriteBytes\":" << nativeWriting
      << "},\"entries\":[";
  size_t i = 0;
  for (const auto& s : impl->slots) {
    eventLoopTrace::Span span(eventLoopTrace::STATE_POOL);
    const auto slotIndex = i;
    if (i++) out << ',';
    auto p = s.current;
    out << "{\"processId\":\"" << s.id << "\",\"processClass\":\"" << processClass(s)
        << "\",\"generation\":" << (p ? p->generation : s.generation) << ",\"pid\":" << (p ? p->pid : 0)
        << ",\"residentBytes\":" << residentBytes(p ? p->pid : 0)
        << ",\"state\":\"" << (p ? p->state : "starting") << "\",\"restartCount\":" << s.restarts << ",\"exitCount\":" << s.exits
        << ",\"cpuTerminatedRequests\":" << s.cpuTerminatedRequests << ",\"cpuInvalidatedIsolates\":" << s.cpuInvalidatedIsolates
        << ",\"cpuReloadedIsolates\":" << s.cpuReloadedIsolates
        << ",\"probeAttempts\":" << (p ? p->probeAttempts : 0)
        << ",\"probeFailures\":" << (p ? p->probeFailures : 0)
        << ",\"lastExitedGeneration\":" << s.lastExitedGeneration << ",\"lastExitAtUnixMs\":" << s.lastExitAtUnixMs
        << ",\"lastReason\":\"" << escape(p && !p->lastReason.empty() ? p->lastReason : s.lastReason) << "\",\"inFlight\":" << (p ? p->inFlight : 0)
        << ",\"admissionInFlight\":" << (p ? p->admissionInFlight() : 0)
        << ",\"lastExitCategory\":\"" << s.lastExitCategory << "\",\"memoryTerminatedRequests\":" << s.memoryTerminatedRequests
        << ",\"memoryInvalidatedIsolates\":" << s.memoryInvalidatedIsolates << ",\"memoryReloadedIsolates\":" << s.memoryReloadedIsolates
        << ",\"spawnedAtUnixMs\":" << (p ? p->spawnedAtUnixMs : 0) << ",\"readyElapsedMs\":" << (p && p->readyAt ? p->readyAt - p->spawnedAt : 0)
        << ",\"heatTableSize\":" << (p ? p->heat.size() : 0)
        << ",\"socket\":\"" << (p ? p->socketName : "") << "\",\"binarySha256\":\"" << (p ? impl->hasher.lookup(p->binary) : "")
        << "\",\"dispatchedCount\":" << (p ? p->dispatched : 0) << ",\"openContexts\":" << (p ? p->openContexts.size() : 0)
        << ",\"contextsVisible\":" << (p && p->contextsVisible ? "true" : "false")
        << ",\"contextAccounting\":\"" << (s.durable ? "not-applicable-to-durable" : "invocation") << '"'
        << ",\"contextsCompleted\":" << (p ? p->contextsCompleted : 0) << ",\"contextsDropped\":" << (p ? p->contextsDropped : 0)
        << ",\"rotationCount\":" << s.rotations << ",\"sandbox\":" << (p ? impl->generationSandboxJson(*p) : "null")
        << ",\"launchFailures\":" << s.launchFailures << ",\"lastLaunchFailure\":" << s.lastLaunchFailure
        << ",\"incoming\":" << impl->generationJson(s.incoming) << ",\"retiring\":[";
    for (size_t j = 0; j < s.retiring.size(); ++j) out << (j ? "," : "") << impl->generationJson(s.retiring[j]);
    out << "],\"output\":" << WorkerdOutput::processJson(slotIndex)
        << ",\"limitEvents\":";
    if (p && p->eventChannel) out << p->channelJson();
    else out << "null";
    out
        << ",\"lifecycle\":";
    std::string lifecycle = "null";
    if (p) {
      auto row = p->lifecycle.read();
      if (!row.empty() && row.front() == '{' && row.back() == '}') lifecycle = row;
    }
    out << lifecycle << ",\"hotVersions\":[";
    size_t n = 0;
    if (p && p->pid > 0) for (const auto& [hash, when] : p->heat) if (stateHeatNow - when <= idleMs) {
      if (n++) out << ',';
      out << "{\"definitionHash\":\"" << hash << "\",\"lastExecutionMonotonicMs\":" << when << "}";
    }
    out << "],\"probeDelayMs\":[";
    if (p) for (size_t j = 0; j < p->probeDelays.size(); ++j) { if (j) out << ','; out << p->probeDelays[j]; }
    out << "]}";
    span.finish();
    co_await timer.afterDelay(1 * kj::MICROSECONDS);
  }
  eventLoopTrace::Span tail(eventLoopTrace::STATE_POOL);
  out << "],\"residentIsolatesByTenant\":{";
  bool firstResidentTenant = true;
  for (const auto& [tenant, count] : residentCounts) {
    out << (firstResidentTenant ? "" : ",") << "\"" << escape(tenant) << "\":" << count;
    firstResidentTenant = false;
  }
  out << "}"
      << ",\"lifecycleLabels\":{\"typed\":" << sampled.resident.typed
      << ",\"missing\":" << sampled.resident.missing << ",\"comparable\":" << sampled.resident.comparable
      << ",\"matches\":" << sampled.resident.matches << ",\"mismatches\":" << sampled.resident.mismatches
      << "},\"recentKills\":[";
  for (size_t j = 0; j < impl->kills.size(); ++j) { if (j) out << ','; out << impl->kills[j]; }
  out << "],\"workerCpuStats\":[";
  size_t workerIndex = 0;
  for (const auto& [worker, stats] : impl->workerCpuStats) {
    if (workerIndex++) out << ',';
    out << "{\"workerId\":\"" << escape(worker) << "\",\"terminatedRequests\":" << stats.terminated
        << ",\"culpritCount\":" << stats.culprit << "}";
  }
  out << "],\"workerMemoryStats\":[";
  workerIndex = 0;
  for (const auto& [worker, stats] : impl->workerMemoryStats) {
    if (workerIndex++) out << ',';
    out << "{\"workerId\":\"" << escape(worker) << "\",\"terminatedRequests\":" << stats.terminated
        << ",\"culpritCount\":" << stats.culprit << ",\"peakUsedBytes\":" << stats.peakUsedBytes << "}";
  }
  // The cgroup's OOM kills as this pool attributed them: its own processes', and the others' (not this pool's exits).
  out << "],\"kernelOomKills\":{\"memoryEvents\":\"" << escape(impl->memoryEvents.path) << "\",\"counted\":" << impl->lastOomKills
      << ",\"pool\":" << impl->poolOomKills << ",\"other\":" << impl->foreignOomKills
      << ",\"hostCheckUnattributed\":" << impl->hostCheckOomUnattributed
      << ",\"unattributed\":" << impl->unattributedOomKills.size() << "}";
  out << ",\"recentMemoryCrashes\":[";
  for (size_t j = 0; j < impl->memoryCrashes.size(); ++j) { if (j) out << ','; out << impl->memoryCrashes[j]; }
  out << "],\"recentFatalExits\":[";
  for (size_t j = 0; j < impl->fatalExits.size(); ++j) { if (j) out << ','; out << impl->fatalExits[j]; }
  out << "],\"recentChannelExits\":[";
  for (size_t j = 0; j < impl->channelExits.size(); ++j) { if (j) out << ','; out << impl->channelExits[j]; }
  out << "],\"sandbox\":" << impl->sandboxStateJson() << ",\"recentLaunchFailures\":[";
  for (size_t j = 0; j < impl->recentLaunchFailures.size(); ++j) { if (j) out << ','; out << impl->recentLaunchFailures[j]; }
  out << "],\"quarantineDispatches\":" << impl->quarantineDispatches << ",\"trialDispatches\":" << impl->trialDispatches
      << ",\"durableDispatches\":" << impl->durableDispatches
      << ",\"suspects\":" << impl->suspects.json()
      << ",\"output\":" << WorkerdOutput::stateJson() << ",\"rotation\":" << impl->rotationStateJson(16)
      << ",\"shuttingDown\":" << (impl->shuttingDown ? "true" : "false") << ",\"closing\":" << (impl->closingAll ? "true" : "false")
      << "}";
  co_return std::move(out).str();
}

void ProcessPool::onSummaryChange(std::function<void()> callback) {
  impl->summaryChangeCallback = std::move(callback);
}

std::string ProcessPool::summaryFingerprint() const {
  std::ostringstream out;
  out << impl->config.count << ':' << impl->config.quarantineProcesses << ':' << impl->config.cpuLimitMs << ':'
      << impl->config.memoryLimitMiB << '|' << impl->sandbox.mode << ':' << (impl->sandbox.active ? 1 : 0) << ':'
      << impl->sandbox.reason << '|';
  for (const auto& s : impl->slots) {
    auto p = s.current;
    out << s.id << ':' << processClass(s) << ':' << (p ? p->generation : s.generation) << ':'
        << (p ? p->pid : 0) << ':' << (p ? p->state : "starting") << ':' << s.restarts << ':' << s.rotations << ':'
        << (p ? p->spawnedAtUnixMs : 0) << ':' << (p ? impl->hasher.lookup(p->binary) : "") << ';';
  }
  return out.str();
}

kj::Promise<ProcessPool::SummarySnapshot> ProcessPool::summarySnapshot() const {
  std::vector<int> pids;
  pids.reserve(impl->slots.size());
  for (const auto& s : impl->slots) {
    if (s.current && s.current->pid > 0) pids.push_back(s.current->pid);
  }
  std::map<int, uint64_t> rss;
  if (!pids.empty()) {
    rss = co_await backgroundValue([pids = std::move(pids)]() {
      std::map<int, uint64_t> sampled;
      for (int pid : pids) sampled.emplace(pid, MemoryWatermark::residentBytes(pid));
      return sampled;
    });
  }
  auto residentBytes = [&](int pid) -> uint64_t {
    if (pid <= 0) return 0;
    if (auto found = rss.find(pid); found != rss.end()) return found->second;
    return MemoryWatermark::residentBytes(pid);
  };

  SummarySnapshot snapshot;
  std::ostringstream conf;
  conf << "{\"count\":" << impl->config.count
       << ",\"quarantineProcesses\":" << impl->config.quarantineProcesses
       << ",\"cpuLimitMs\":" << impl->config.cpuLimitMs
       << ",\"memoryLimitMiB\":" << impl->config.memoryLimitMiB << "}";
  snapshot.configurationJson = conf.str();

  std::ostringstream sb;
  sb << "{\"mode\":\"" << escape(impl->sandbox.mode)
     << "\",\"active\":" << (impl->sandbox.active ? "true" : "false")
     << ",\"reason\":\"" << escape(impl->sandbox.reason) << "\"}";
  snapshot.sandboxJson = sb.str();
  snapshot.rotationJson = "{}";

  std::ostringstream procs;
  procs << "[";
  for (size_t i = 0; i < impl->slots.size(); ++i) {
    if (i) procs << ',';
    const auto& s = impl->slots[i];
    auto p = s.current;
    procs << "{\"processId\":\"" << s.id << "\",\"processClass\":\"" << processClass(s)
          << "\",\"generation\":" << (p ? p->generation : s.generation)
          << ",\"pid\":" << (p ? p->pid : 0)
          << ",\"state\":\"" << (p ? p->state : "starting")
          << "\",\"residentBytes\":" << residentBytes(p ? p->pid : 0)
          << ",\"inFlight\":" << (p ? p->inFlight : 0)
          << ",\"restartCount\":" << s.restarts
          << ",\"rotationCount\":" << s.rotations
          << ",\"spawnedAtUnixMs\":" << (p ? p->spawnedAtUnixMs : 0)
          << ",\"binarySha256\":\"" << (p ? impl->hasher.lookup(p->binary) : "") << "\"}";
  }
  procs << "]";
  snapshot.processesJson = procs.str();
  co_return snapshot;
}

std::string ProcessPool::culpritRecordsJson() const {
  impl->refresh();
  impl->syncEvents();
  std::string out = "{\"recentMemoryCrashes\":[";
  for (size_t i = 0; i < impl->memoryCrashes.size(); ++i) {
    if (i) out += ',';
    out += impl->memoryCrashes[i];
  }
  out += "],\"recentFatalExits\":[";
  for (size_t i = 0; i < impl->fatalExits.size(); ++i) {
    if (i) out += ',';
    out += impl->fatalExits[i];
  }
  out += "],\"recentKills\":[";
  for (size_t i = 0; i < impl->kills.size(); ++i) {
    if (i) out += ',';
    out += impl->kills[i];
  }
  return out + "]}";
}

std::string ProcessPool::placementJson(const std::vector<std::string>& workers) {
  impl->refresh();
  std::ostringstream out; out << '[';
  for (size_t i = 0; i < workers.size(); ++i) {
    if (i) out << ',';
    std::vector<std::string> ids;
    for (const auto& s : impl->slots) if (!s.durable && s.quarantine == quarantined(workers[i]) && s.current && s.current->pid > 0) ids.push_back(s.id);
    auto order = rendezvousOrder(placementKey(workers[i], quarantined(workers[i])), ids);
    out << "{\"workerId\":\"" << escape(workers[i]) << "\",\"home\":\"" << (order.empty() ? "" : order.front()) << "\",\"candidates\":[";
    for (size_t j = 0; j < order.size(); ++j) { if (j) out << ','; out << '"' << order[j] << '"'; }
    out << "]}";
  }
  out << ']'; return out.str();
}
void ProcessPool::requestAutomaticRotation(const std::string& processId, const std::string& reason) {
  KJ_REQUIRE(!impl->shuttingDown, "the Server is draining for its exit; no rotation starts");
  auto found = std::find_if(impl->slots.begin(), impl->slots.end(), [&](const auto& slot) { return slot.id == processId; });
  KJ_REQUIRE(found != impl->slots.end(), "unknown process slot", processId.c_str());
  impl->enqueueAutomatic(size_t(found - impl->slots.begin()), reason);
}

std::string ProcessPool::requestRotation(const std::vector<std::string>& processIds, const std::string& reason) {
  KJ_REQUIRE(!impl->shuttingDown, "the Server is draining for its exit; no rotation starts");
  std::vector<size_t> targets;
  if (processIds.empty()) for (size_t i = 0; i < impl->slots.size(); ++i) targets.push_back(i);
  for (const auto& id : processIds) {
    auto found = std::find_if(impl->slots.begin(), impl->slots.end(), [&](const auto& s) { return s.id == id; });
    KJ_REQUIRE(found != impl->slots.end(), "unknown process slot", id.c_str());
    if (std::find(targets.begin(), targets.end(), size_t(found - impl->slots.begin())) == targets.end())
      targets.push_back(found - impl->slots.begin());
  }
  for (auto index: targets) {
    const auto& slot = impl->slots[index];
  }
  std::ostringstream out;
  out << "{\"requests\":[";
  for (size_t i = 0; i < targets.size(); ++i) {
    auto id = impl->enqueue(targets[i], reason);
    out << (i ? "," : "") << "{\"requestId\":" << id << ",\"processId\":\"" << impl->slots[targets[i]].id << "\"}";
  }
  out << "],\"rotation\":" << impl->rotationStateJson(16) << "}";
  return out.str();
}
std::string ProcessPool::rotationJson(const std::vector<uint64_t>& requestIds) const {
  if (requestIds.empty()) return impl->rotationStateJson();
  std::set<uint64_t> rotations;
  size_t pending = 0, failed = 0, unknown = 0;
  std::ostringstream out;
  out << "{\"requests\":[";
  for (size_t i = 0; i < requestIds.size(); ++i) {
    auto found = impl->rotationRequests.find(requestIds[i]);
    std::string status = found == impl->rotationRequests.end() ? "unknown" : found->second.status;
    if (status == "queued" || status == "active") ++pending;
    else if (status == "failed") ++failed;
    else if (status == "unknown") ++unknown;
    if (found != impl->rotationRequests.end() && found->second.rotationId) rotations.insert(found->second.rotationId);
    out << (i ? "," : "") << "{\"requestId\":" << requestIds[i] << ",\"status\":\"" << status << "\",\"rotationId\":"
        << (found == impl->rotationRequests.end() ? 0 : found->second.rotationId) << "}";
  }
  out << "],\"pending\":" << pending << ",\"failed\":" << failed << ",\"unknown\":" << unknown << ",\"records\":[";
  size_t n = 0;
  for (const auto& [id, record] : impl->rotationHistory) if (rotations.count(id)) out << (n++ ? "," : "") << record;
  if (impl->rotation && rotations.count(impl->rotation->id)) out << (n++ ? "," : "") << impl->recordJson(*impl->rotation);
  out << "]}";
  return out.str();
}

void ProcessPool::beginShutdown() { impl->shuttingDown = true; }

ProcessPool::DrainState ProcessPool::drainState(double since, uint32_t periodMs) {
  impl->refresh();
  DrainState result;
  const auto now = mono();
  bool idle = true;
  std::ostringstream generations;
  size_t n = 0;
  for (auto& s : impl->slots) Impl::eachGeneration(s, [&](const auto& p) {
    if (p->pid == 0) return;
    ++result.liveGenerations;
    const bool drained = impl->generationDrained(*p, since, now, periodMs, p->drainLifecycleCheck, impl->shutdownClearedContexts);
    idle = idle && drained;
    result.inFlight += p->inFlight;
    result.openContexts += p->openContexts.size();
    result.backgroundContexts += p->backgroundContexts();
    result.contextsVisible = result.contextsVisible && p->contextsVisible;
    generations << (n++ ? "," : "") << "{\"processId\":\"" << p->id << "\",\"generation\":" << p->generation
        << ",\"pid\":" << p->pid << ",\"state\":\"" << p->state << "\",\"inFlight\":" << p->inFlight
        << ",\"openContexts\":" << p->openContexts.size() << ",\"backgroundContexts\":" << p->backgroundContexts()
        << ",\"contextAccounting\":\"" << (p->durable ? "not-applicable-to-durable" : "invocation") << '"'
        << ",\"contextsVisible\":" << (p->contextsVisible ? "true" : "false") << ",\"drained\":" << (drained ? "true" : "false") << "}";
  });
  result.idle = idle;
  result.clearedContexts = impl->shutdownClearedContexts;
  std::ostringstream out;
  out << "{\"idle\":" << (idle ? "true" : "false") << ",\"inFlight\":" << result.inFlight
      << ",\"openContexts\":" << result.openContexts << ",\"backgroundContexts\":" << result.backgroundContexts
      << ",\"contextsVisible\":" << (result.contextsVisible ? "true" : "false") << ",\"liveGenerations\":" << result.liveGenerations
      << ",\"clearedContexts\":" << result.clearedContexts << ",\"generations\":[" << generations.str() << "]}";
  result.json = out.str();
  return result;
}

ProcessPool::Killed ProcessPool::killBusy(double since, uint32_t periodMs, const std::string& reason) {
  impl->refresh();
  // What is killed here is not restarted: the pool is closed next.
  impl->shuttingDown = impl->closingAll = true;
  if (impl->rotation) impl->abortRotation(mono());
  Killed killed;
  const auto now = mono();
  for (auto& s : impl->slots) Impl::eachGeneration(s, [&](const auto& p) {
    if (p->pid == 0 || p->state == "killed") return;
    if (impl->generationDrained(*p, since, now, periodMs, p->drainLifecycleCheck, impl->shutdownClearedContexts)) return;
    // The calls still in flight are lost with the process (RESULT_UNCERTAIN).
    killed.calls += p->inFlight; killed.contexts += p->backgroundContexts(); ++killed.processes;
    p->closing = true; p->plannedExit = true;
    impl->killProcess(*p, reason, now - since);
  });
  return killed;
}

kj::Promise<std::string> ProcessPool::closeAll() {
  impl->refresh();
  impl->shuttingDown = impl->closingAll = true;
  if (impl->rotation) impl->abortRotation(mono());
  return impl->closeGenerations([](const Impl::Slot&) { return true; });
}

kj::Promise<std::string> ProcessPool::closeDurable(double deadline) {
  impl->refresh();
  impl->durableClosed = true;
  if (impl->rotation && impl->slots[impl->rotation->slot].durable) impl->abortRotation(mono());
  // Shard release also waits for the bounded Native activity aggregate. The
  // same deadline bounds this wait and the node's drain. After it expires the
  // processes still close, so sealing and shard release can always proceed.
  const auto since = mono();
  std::map<ProcessGeneration*, double> checked;
  bool quiet = false;
  const auto period = static_cast<uint32_t>(std::clamp(std::ceil(deadline - since), 0.0, double(UINT32_MAX)));
  while (mono() < deadline) {
    impl->refresh();
    quiet = true;
    const auto now = mono();
    for (auto& s : impl->slots) if (s.durable) Impl::eachGeneration(s, [&](const auto& p) {
      if (p->pid == 0 || p->state == "killed") return;
      quiet = impl->generationDrained(*p, since, now, period, checked[p.get()], impl->shutdownClearedContexts) && quiet;
    });
    if (quiet) break;
    const auto waitMicros = static_cast<int64_t>(std::max(0.0, std::min(20.0, deadline - mono())) * 1000);
    co_await impl->provider.getTimer().afterDelay(waitMicros * kj::MICROSECONDS);
  }
  std::ostringstream remaining;
  remaining << std::setprecision(17) << "{\"startedAtMonotonicMs\":" << since << ",\"deadlineMonotonicMs\":" << deadline
            << ",\"finishedAtMonotonicMs\":" << mono() << ",\"deadlineReached\":" << (!quiet ? "true" : "false") << ",\"generations\":[";
  size_t count = 0;
  for (const auto& s : impl->slots) if (s.durable) Impl::eachGeneration(s, [&](const auto& p) {
    const auto snapshot = p->lifecycle.readDrain();
    const bool fresh = snapshot && snapshot->observedMs >= std::max(since, p->lastCallFinishedAt);
    if (p->inFlight == 0 && fresh && !snapshot->active && !snapshot->background && !snapshot->unknown) return;
    remaining << (count++ ? "," : "") << "{\"processId\":\"" << p->id << "\",\"generation\":" << p->generation
              << ",\"pid\":" << p->pid << ",\"state\":\"" << p->state << "\",\"inFlight\":" << p->inFlight
              << ",\"nativeSnapshotFresh\":" << (fresh ? "true" : "false");
    if (snapshot) remaining << ",\"nativeObservedAtMonotonicMs\":" << snapshot->observedMs << ",\"nativeActive\":" << snapshot->active
                            << ",\"nativeBackground\":" << snapshot->background << ",\"nativeUnknown\":" << snapshot->unknown;
    remaining << '}';
  });
  remaining << "]}";
  auto closed = co_await impl->closeGenerations([](const Impl::Slot& s) { return s.durable; }, deadline);
  KJ_ASSERT(!closed.empty() && closed.back() == '}');
  closed.pop_back();
  co_return closed + ",\"drain\":" + remaining.str() + '}';
}

kj::Promise<std::string> ProcessPool::Impl::closeGenerations(std::function<bool(const Slot&)> which, double deadline) {
  auto* impl = this;
  const auto started = mono();
  const auto startedAtUnixMs = wall();
  struct Closing {
    std::shared_ptr<ProcessGeneration> p;
    double terminatedAt = 0;
    uint64_t terminatedAtUnixMs = 0;
    bool sigkill = false, signalled = false;
  };
  std::vector<Closing> closing;
  for (auto& s : impl->slots) {
    if (!which(s)) continue;
    Impl::eachGeneration(s, [&](const auto& p) {
      if (p->pid == 0) return;
      p->closing = true; p->plannedExit = true;
      if (p->state != "killed") p->state = "closing";
      closing.push_back({p});
    });
  }
  // The rotation's close of each generation, all at once: the Server's connections first (workerd's
  // drain waits for them, and an in-flight probe finishes first), then SIGTERM, then SIGKILL
  // after the termination grace.
  while (true) {
    impl->refresh();
    const auto now = mono();
    bool exited = true;
    for (auto& c : closing) {
      if (c.p->pid == 0) continue;
      exited = false;
      if (c.terminatedAt == 0) {
        if (c.p->probePending) continue;
        if (now < deadline && !impl->durableStorageDrained(*c.p)) continue;
        // A generation that never became ready is still in its startup probe, which owns
        // the probe client: it only gets the signal (its startup then ends with the exit).
        if (c.p->readyAt > 0) impl->closeConnections(*c.p);
        if (c.p->state != "killed") {
          ::kill(c.p->pid, SIGTERM);
          c.signalled = true;
          impl->event(*c.p, "terminate", "server shutdown");
        }
        c.terminatedAt = now; c.terminatedAtUnixMs = wall();
      } else if (!c.sigkill && c.signalled && now - c.terminatedAt >= impl->config.rotationTermGraceMs) {
        c.sigkill = true;
        ::kill(c.p->pid, SIGKILL);
        impl->event(*c.p, "kill", "server shutdown termination grace expired");
      }
    }
    if (exited) break;
    co_await impl->provider.getTimer().afterDelay(5 * kj::MILLISECONDS);
  }
  std::ostringstream out;
  out << std::setprecision(17) << "{\"startedAtUnixMs\":" << startedAtUnixMs << ",\"finishedAtUnixMs\":" << wall()
      << ",\"durationMs\":" << mono() - started << ",\"generations\":[";
  for (size_t i = 0; i < closing.size(); ++i) {
    const auto& c = closing[i];
    out << (i ? "," : "") << "{\"processId\":\"" << c.p->id << "\",\"processClass\":\"" << processClass(*c.p)
        << "\",\"generation\":" << c.p->generation << ",\"pid\":" << c.p->spawnPid
        << ",\"terminatedAtUnixMs\":" << c.terminatedAtUnixMs << ",\"exitedAtUnixMs\":" << c.p->exitedAtUnixMs
        << ",\"terminateToExitMs\":" << (c.terminatedAt > 0 && c.p->exitedAt > 0 ? c.p->exitedAt - c.terminatedAt : 0.0)
        << ",\"signalled\":" << (c.signalled ? "true" : "false") << ",\"sigkill\":" << (c.sigkill ? "true" : "false")
        << ",\"exitStatus\":\"" << escape(c.p->exitStatus) << "\",\"exitReason\":\"" << escape(c.p->lastReason) << "\"}";
  }
  out << "]}";
  co_return out.str();
}

ProcessPool::Killed ProcessPool::killAll(const std::string& reason) {
  impl->refresh();
  impl->shuttingDown = impl->closingAll = true;
  if (impl->rotation) impl->abortRotation(mono());
  Killed killed;
  for (auto& s : impl->slots) Impl::eachGeneration(s, [&](const auto& p) {
    if (p->pid == 0 || p->state == "killed") return;
    killed.calls += p->inFlight; killed.contexts += p->backgroundContexts(); ++killed.processes;
    p->closing = true; p->plannedExit = true;
    impl->killProcess(*p, reason, 0);
  });
  return killed;
}


std::string ProcessPool::memoryJson() const {
  MemoryContainers out;
  const auto strings = [&](const char* name, const auto& values) {
    uint64_t bytes = 0; for (const auto& s : values) bytes += s.size();
    out.count(name, values.size(), bytes);
  };
  strings("kills", impl->kills);  // Latest 32 CPU kill records.
  strings("memoryCrashes", impl->memoryCrashes);  // Latest 32 memory crash records.
  strings("channelExits", impl->channelExits);  // Latest 32 exited limit channel records.
  strings("recentLaunchFailures", impl->recentLaunchFailures);  // Latest 32 failed launches.
  strings("recentDenials", impl->sandbox.syscalls.recentDenials);  // Latest 32 syscall denials.
  out.count("unattributedOomKills", impl->unattributedOomKills.size());  // Expire after OOM_ATTRIBUTION_MS at supervision.
  out.count("rotationQueue", impl->rotationQueue.size());  // Pending requests, removed when rotation starts/cancels.
  uint64_t historyBytes = 0;
  for (const auto& [id, r] : impl->rotationHistory) historyBytes += r.size();
  out.count("rotationHistory", impl->rotationHistory.size(), historyBytes);  // Latest 256 completed rotations.
  out.count("rotationRequests", impl->rotationRequests.size());  // Request status table capped at 4096.
  uint64_t dispatched = 0, dispatchBytes = 0, delays = 0, calls = 0, contexts = 0, generations = 0;
  for (const auto& s : impl->slots) Impl::eachGeneration(s, [&](const auto& p) {
    ++generations; calls += p->calls.size(); contexts += p->openContexts.size();
    dispatched += p->recentDispatched.size(); delays += p->probeDelays.size();
    for (const auto& r : p->recentDispatched) dispatchBytes += r.workerId.size() + r.versionId.size() + r.invocationId.size();
  });
  out.count("generations", generations);  // Current/starting/retiring generations; retired ones reaped after exit.
  out.count("recentDispatched", dispatched, dispatchBytes);  // At most 4096 identities per live generation.
  out.count("probeDelays", delays, delays * sizeof(double));  // At most 1024 probe samples per live generation.
  out.count("calls", calls);  // In-flight calls only; removed on completion/exit.
  out.count("openContexts", contexts);  // Completed/background contexts; removed by completion event/exit.
  return out.json();
}

}  // namespace coworkerd
