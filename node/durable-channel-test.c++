#include "durable-log.h"
#include "binding-rpc.h"
#include "execution-grant-handoff.h"
#include "native-start-reports.h"
#include "durable-log-port.h"
#include "data/node-sessions.h"
#include "data/partner-disk.h"
#include "event-loop-trace.h"
#include "alarm-schedule.h"
#include "durable-root-guard.h"
#include "forwarding-loop.h"
#include "peer-auth.h"
#include "peer-journal-worker.h"
#include "durable-tail-legacy-test.capnp.h"
#include "durable-transaction.h"
#include "durable-shards.h"
#include "parked-websocket.h"
#include "managed-websocket-delivery.h"
#include "websocket-handoff-progress.h"
#include "recovery-history.h"

#include "support.h"
#include "json.h"
#include "object-state.h"

#include <capnp/compat/http-over-capnp.h>
#include <capnp/message.h>
#include <kj/async-io.h>
#include <kj/timer.h>
#include <barrier>
#include <poll.h>
#include <sys/socket.h>
#ifdef __linux__
#include <csignal>
#include <sys/stat.h>
#include <sys/wait.h>
#endif
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <future>
#include <iostream>
#include <sstream>
#include <optional>
#include <random>
#include <thread>

// ThreadSanitizer brings its own allocation functions, so a build with it
// leaves out these and the one case that needs them.
#if defined(__SANITIZE_THREAD__)
#define COWORKERD_TEST_FAILS_ALLOCATIONS 0
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
#define COWORKERD_TEST_FAILS_ALLOCATIONS 0
#endif
#endif
#ifndef COWORKERD_TEST_FAILS_ALLOCATIONS
#define COWORKERD_TEST_FAILS_ALLOCATIONS 1
#endif

#if COWORKERD_TEST_FAILS_ALLOCATIONS
// The allocation that fails, counted from where it is set. 0: none.
static thread_local uint32_t failAllocation = 0;
void* operator new(std::size_t size) {
  if (failAllocation != 0 && --failAllocation == 0) throw std::bad_alloc();
  if (void* memory = std::malloc(size == 0 ? 1 : size)) return memory;
  throw std::bad_alloc();
}
void operator delete(void* memory) noexcept { std::free(memory); }
void operator delete(void* memory, std::size_t) noexcept { std::free(memory); }
#endif

#ifdef __linux__
namespace {
std::function<void(int)> observeFsync;
thread_local bool failNextControlDirectorySync = false;
}
extern "C" int __real_fsync(int fd);
extern "C" int __wrap_fsync(int fd) {
  if (failNextControlDirectorySync) {
    struct stat status;
    if (::fstat(fd, &status) == 0 && S_ISDIR(status.st_mode)) {
      failNextControlDirectorySync = false;
      errno = EIO;
      return -1;
    }
  }
  const int result = __real_fsync(fd);
  if (result == 0 && observeFsync) observeFsync(fd);
  return result;
}
static std::function<void()> observeRecv;
extern "C" ssize_t __real_recv(int fd, void* buffer, size_t size, int flags);
extern "C" ssize_t __wrap_recv(int fd, void* buffer, size_t size, int flags) {
  const auto result = __real_recv(fd, buffer, size, flags);
  if (result > 0 && observeRecv) observeRecv();
  return result;
}
#endif

namespace coworkerd {

struct DurableLogChannelTest {
  // Returns the process's end of its channel, which the caller owns.
  static int attachChannel(DurableLog& log, const std::string& processId, uint64_t generation) {
    int ends[2];
    KJ_SYSCALL(::socketpair(AF_UNIX, SOCK_STREAM, 0, ends));
    log.openChannel(processId, generation, kj::OwnFd(ends[0]));
    return ends[1];
  }

  // ---- A log on its own loop ----
  using LogSide = DurableLogPort::LogSide;
  // Calls `func` with the log on its thread, after everything that was sent to it so far.
  template <typename Func>
  static auto laterOnLog(DurableLogPort& port, Func func) {
    using Task = std::packaged_task<std::invoke_result_t<Func&, DurableLog&>(DurableLog&)>;
    auto task = new Task(std::move(func));
    auto result = task->get_future();
    port.shared.toLog->send([](LogSide& side, uintptr_t address) {
      const std::unique_ptr<Task> task(reinterpret_cast<Task*>(address));
      task->operator()(side.log);
    }, reinterpret_cast<uintptr_t>(task));
    return result;
  }
  // Waits for it. The control loop makes no turn meanwhile.
  template <typename Func>
  static decltype(auto) onLog(DurableLogPort& port, Func func) { return laterOnLog(port, std::move(func)).get(); }
  // For something that needs turns of the log's loop. This one goes on meanwhile.
  static kj::Promise<void> duringLog(DurableLogPort& port, std::function<kj::Promise<void>(DurableLog&)> func) {
    auto held = kj::heap(std::move(func));
    const auto address = reinterpret_cast<uintptr_t>(held.get());
    return port.end.ask<void>(port.shared.toLog, [](LogSide& side, uintptr_t address) {
      return (*reinterpret_cast<std::function<kj::Promise<void>(DurableLog&)>*>(address))(side.log);
    }, address).attach(kj::mv(held));
  }
  // What either side has sent has arrived, and so has the answer to it.
  static void settle(DurableLogPort& port, kj::WaitScope& scope) {
    for (int i = 0; i < 2; ++i) {
      onLog(port, [](DurableLog&) {});
      scope.poll();
    }
  }

  static void recoveryCompletion() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-completed-rebuild-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    kj::TimerImpl clock(kj::origin<kj::TimePoint>());
    ObjectStoreConfig store;
    store.backend = "directory"; store.directory = temp; store.endpoint = "unused";
    MembershipView membership;
    DurableLog log({"node", "instance", temp, {}}, store, io.provider->getNetwork(), clock,
        *io.lowLevelProvider, membership, {});
    const DurableLog::ObjectIdentity identity{std::string(64, '1'), std::string(64, '2'), "tenant", 1, 1, 0};
    const auto name = durableHostName(identity.namespaceId, identity.objectId, identity.dataEpoch);
    auto& object = log.objects[name];
    object.objectName = name;
    object.shardEpoch = identity.shardEpoch;
    object.state = DurableLog::ObjectState::REBUILDING;

    auto completed = kj::newPromiseAndFulfiller<void>();
    auto canceler = std::make_unique<kj::Canceler>();
    auto pending = canceler->wrap(kj::mv(completed.promise)).fork();
    log.rebuilding.emplace(name, kj::mv(pending));
    log.rebuildCancelers.emplace(name, std::move(canceler));
    auto firstOpen = log.openObject(identity, false).eagerlyEvaluate(nullptr);
    KJ_REQUIRE(!firstOpen.poll(io.waitScope), "the first open waits for the rebuild");

    // The rebuilt image is local, and the adapter still has to deliver the result to the waiter.
    object.state = DurableLog::ObjectState::LOCAL;
    log.settledRebuilds.insert(name);

    auto cleanup = log.healLoop().eagerlyEvaluate(nullptr);
    io.waitScope.poll();
    clock.advanceTo(clock.now() + 100 * kj::MILLISECONDS);
    io.waitScope.poll();
    KJ_REQUIRE(!log.rebuilding.contains(name) && !log.rebuildCancelers.contains(name),
        "the cleanup removes the settled rebuild");
    completed.fulfiller->fulfill();
    const auto result = firstOpen.wait(io.waitScope);
    KJ_REQUIRE(result.ready, result.code.c_str(), result.reason.c_str());
  }

#ifdef __linux__
  static void recoveryReplacement() {
    using Step = DurableLog::RebuildFileStep;
    auto scratch = (std::filesystem::temp_directory_path() / "coworkerd-recovery-files-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(scratch.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(scratch, ignored); });
    const auto root = makeRootStorageRef(std::string(64, '1'), std::string(64, '2'), 1);
    const auto name = durableHostName(root.namespaceId, root.objectId, root.dataEpoch);
    const std::string stage = ".rebuild-1-1";

    const auto write = [](const std::filesystem::path& path, std::string_view bytes) {
      std::ofstream file(path, std::ios::binary | std::ios::trunc);
      file << bytes;
      file.close();
      KJ_REQUIRE(file.good(), path.c_str());
    };
    const auto initialize = [&](const std::filesystem::path& disk) {
      std::filesystem::create_directories(root.directory(disk));
      for (uint32_t id : {0, 1}) {
        write(root.databasePath(disk, id), "old database");
        write(root.databasePath(disk, id, "-wal"), "old WAL");
        write(root.databasePath(disk, id, "-shm"), "old shared memory");
      }
      write(root.databasePath(disk, 2), "obsolete database");
      write(root.facetIndexPath(disk), "old facet index");
    };

    const std::vector<std::string> expected = {"sync-0", "sync-1", "wal-0", "shm-0", "wal-1", "shm-1",
      "install-0", "install-1", "obsolete-2", "index-open", "index-write", "index-sync"};
    const auto run = [&](const std::filesystem::path& disk, bool audit, size_t crashAfter) {
      auto io = kj::setupAsyncIo();
      ObjectStoreConfig store;
      store.backend = "directory"; store.directory = disk; store.endpoint = "unused";
      MembershipView membership;
      DurableLog log({"node", "instance", disk, {}}, store, io.provider->getNetwork(), io.provider->getTimer(),
          *io.lowLevelProvider, membership, {});
      const auto eventThread = std::this_thread::get_id();
      size_t observed = 0;
      auto step = [&](std::string operation) {
        KJ_REQUIRE(std::this_thread::get_id() != eventThread, "recovery files must use the worker");
        KJ_REQUIRE(observed < expected.size() && operation == expected[observed],
            "unexpected recovery file order", observed, operation.c_str());
        if (++observed == crashAfter) ::raise(SIGKILL);
      };
      KJ_DEFER(observeFsync = {});
      if (audit) {
        observeFsync = [&](int fd) {
          // Observe the real syscall, so deleting an fsync cannot satisfy the sequence.
          const auto path = std::filesystem::read_symlink("/proc/self/fd/" + std::to_string(fd));
          if (path == root.databasePath(disk, 0, "", stage)) step("sync-0");
          else if (path == root.databasePath(disk, 1, "", stage)) step("sync-1");
          else if (path == root.facetIndexPath(disk)) step("index-sync");
        };
        log.observeRebuildFileStep = [&](Step kind, uint32_t id) {
          switch (kind) {
            case Step::WAL_REMOVED: step("wal-" + std::to_string(id)); break;
            case Step::SHM_REMOVED: step("shm-" + std::to_string(id)); break;
            case Step::DATABASE_INSTALLED: step("install-" + std::to_string(id)); break;
            case Step::OBSOLETE_DATABASE_REMOVED: step("obsolete-" + std::to_string(id)); break;
            case Step::INDEX_OPENED: step("index-open"); break;
            case Step::INDEX_WRITTEN: step("index-write"); break;
          }
        };
      }
      // Simulate the same authoritative snapshot on every attempt. Force the
      // WAL replayer to open and synchronize both files without changing them.
      write(root.databasePath(disk, 0, "", stage), "confirmed root");
      write(root.databasePath(disk, 1, "", stage), "confirmed facet");
      std::vector<ManifestFacet> facets(2);
      facets[1].facetId = 1;
      facets[1].name = "facet";
      std::vector<LogRecord> records(2);
      for (uint32_t id : {0, 1}) {
        records[id].kind = LogRecordKind::SEAL;
        records[id].shardEpoch = 1;
        records[id].nodeSeq = id + 1;
        records[id].facetId = id;
      }
      auto rebuilt = log.replayRebuildFiles(name, root, 1, stage, std::move(records), std::move(facets), 1,
          {}, [] {}, [](double) {}, {}, {}).wait(io.waitScope);
      std::set<uint32_t> stagingFacets{0, 1};
      const auto gap = log.replaceRebuiltFiles(name, root, stage, stagingFacets, rebuilt.facets).wait(io.waitScope);
      KJ_REQUIRE(!gap && stagingFacets.empty() && log.pendingRebuildFiles.empty());
      if (audit) KJ_REQUIRE(observed == expected.size(), observed);
    };

    const auto control = std::filesystem::path(scratch) / "control";
    initialize(control);
    run(control, true, 0);
    const auto index = readFile(root.facetIndexPath(control));
    for (size_t boundary = 1; boundary <= expected.size(); ++boundary) {
      const auto disk = std::filesystem::path(scratch) / std::to_string(boundary);
      initialize(disk);
      const auto pid = ::fork();
      KJ_REQUIRE(pid >= 0);
      if (pid == 0) {
        try { run(disk, true, boundary); } catch (const kj::Exception& error) {
          std::cerr << error.getDescription().cStr() << std::endl;
        }
        ::_exit(1);
      }
      int status = 0;
      KJ_REQUIRE(::waitpid(pid, &status, 0) == pid && WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL,
          "child must die at the requested recovery boundary", boundary, status);
      run(disk, false, 0);
      KJ_REQUIRE(readFile(root.databasePath(disk, 0)) == "confirmed root");
      KJ_REQUIRE(readFile(root.databasePath(disk, 1)) == "confirmed facet");
      KJ_REQUIRE(readFile(root.facetIndexPath(disk)) == index);
      KJ_REQUIRE(!std::filesystem::exists(root.databasePath(disk, 2)));
      for (uint32_t id : {0, 1}) {
        KJ_REQUIRE(!std::filesystem::exists(root.databasePath(disk, id, "-wal")));
        KJ_REQUIRE(!std::filesystem::exists(root.databasePath(disk, id, "-shm")));
        KJ_REQUIRE(!std::filesystem::exists(root.databasePath(disk, id, "", stage)));
      }
    }
  }
#endif

  struct HeldFileStep {
    kj::PromiseCrossThreadFulfillerPair<void> entered = kj::newPromiseAndCrossThreadFulfiller<void>();
    std::promise<void> resume;
    std::future<void> resumed = resume.get_future();
    bool released = false;

    void block() {
      entered.fulfiller->fulfill();
      resumed.wait();
    }
    void release() {
      if (released) return;
      released = true;
      resume.set_value();
    }
  };

  static void recoveryFileShutdown() {
    using Step = DurableLog::RebuildFileStep;
    auto tmp = (std::filesystem::temp_directory_path() / "coworkerd-recovery-stop-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(tmp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(tmp, ignored); });
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    ObjectStoreConfig store;
    store.backend = "directory"; store.directory = tmp; store.endpoint = "unused";
    MembershipView membership;
    DurableLog::Settings settings{"node", "instance", tmp, {}};
    settings.config.rebuildConcurrency = 1;
    const std::string stage = ".rebuild-1-1";
    HeldFileStep installed;
    DurableLog log(settings, store, io.provider->getNetwork(), timer, *io.lowLevelProvider, membership, {});
    KJ_DEFER(installed.release());
    log.nodeEpoch = 1;
    std::filesystem::create_directories(log.logDirectory());
    KJ_REQUIRE(log.initializeRecovery());

    auto prepare = [&](char digit) -> DurableLog::Object& {
      const std::string ns(64, '1'), id(64, digit);
      const auto name = durableHostName(ns, id, 1);
      auto& object = log.objects[name];
      object.objectName = name;
      object.state = DurableLog::ObjectState::REBUILDING;
      log.locate(object, ns, id, 1);
      std::filesystem::create_directories(object.directory(tmp));
      std::ofstream(object.databasePath(tmp, 0, "", stage)) << "new database";
      return object;
    };
    auto& a = prepare('2');
    auto& b = prepare('3');
    std::ofstream(a.databasePath(tmp, 1, "", stage)) << "new facet";
    std::ofstream(a.databasePath(tmp, 2)) << "obsolete";
    a.facets.try_emplace(2);
    log.accountCacheSize(a);
    KJ_REQUIRE(a.cachedDiskBytes == 8);
    log.observeRebuildFileStep = [&](Step step, uint32_t id) {
      if (step == Step::DATABASE_INSTALLED && id == 0) installed.block();
    };
    std::map<uint32_t, DurableLog::Facet> rebuilt;
    rebuilt.try_emplace(0);
    rebuilt[1].facetName = "facet";
    std::set<uint32_t> aStages{0, 1};
    auto first = log.replaceRebuiltFiles(a.objectName, a, stage, aStages, rebuilt);
    timer.timeoutAfter(3 * kj::SECONDS, kj::mv(installed.entered.promise)).wait(io.waitScope);
    auto firstFinished = log.pendingRebuildFiles.at(a.objectName).addBranch();
    first = nullptr;
    // Scan after the first rename but before the second one. The latter
    // database must be counted once it appears, despite cancelling the waiter.
    log.accountCacheSize(a);
    KJ_REQUIRE(a.facets.empty() && a.cachedDiskBytes == 20);
    log.observeRebuildFileStep = {};
    rebuilt.erase(1);
    std::set<uint32_t> bStages{0};
    auto queued = log.replaceRebuiltFiles(b.objectName, b, stage, bStages, rebuilt);
    KJ_REQUIRE(!queued.poll(io.waitScope));
    timer.timeoutAfter(3 * kj::SECONDS, log.stop(monotonicTimeMs() + 1000)).wait(io.waitScope);
    KJ_REQUIRE(queued.poll(io.waitScope), "stop must discard queued file jobs while a worker is blocked");
    KJ_REQUIRE(!queued.then([](std::optional<uint32_t>) { return true; }, [](kj::Exception&&) { return false; })
        .wait(io.waitScope));
    KJ_REQUIRE(!std::filesystem::exists(b.databasePath(tmp, 0)) &&
        std::filesystem::exists(b.databasePath(tmp, 0, "", stage)));
    KJ_REQUIRE(!firstFinished.poll(io.waitScope), "stop permits the running replacement to finish");
    installed.release();
    timer.timeoutAfter(3 * kj::SECONDS, kj::mv(firstFinished)).wait(io.waitScope);
    KJ_REQUIRE(log.dirtyCacheSizes.contains(a.objectName), "the cancelled replacement must schedule accounting");
    log.accountCacheSize(a);
    KJ_REQUIRE(a.facets.empty() && a.cachedDiskBytes == 21 && log.cachedObjectDiskBytes == 21);
    KJ_REQUIRE(!std::filesystem::exists(a.databasePath(tmp, 2)));
  }

  static void recoveryLocalTailSlice() {
    auto io = kj::setupAsyncIo();
    kj::TimerImpl clock(kj::origin<kj::TimePoint>());
    MembershipView membership;
    DurableLog log({"node", "instance", {}, {}}, {}, io.provider->getNetwork(), clock,
        *io.lowLevelProvider, membership, {});
    auto canceled = log.waitForLocalTailSlice();
    auto pending = log.waitForLocalTailSlice();
    KJ_REQUIRE(!canceled.poll(io.waitScope) && !pending.poll(io.waitScope),
        "an exhausted slice must return control before servicing another page");
    canceled = nullptr;
    clock.advanceTo(clock.now() + 1 * kj::MICROSECONDS);
    pending.wait(io.waitScope);
    KJ_REQUIRE(!log.nextLocalTailSlice, "the shared timer is released after its last turn");
  }

  static void recoveryAdmission() {
    auto io = kj::setupAsyncIo();
    kj::TimerImpl clock(kj::origin<kj::TimePoint>());
    RecoveryGate metadata(clock, 2, 16, 4);
    auto advance = [&](kj::Duration by) { clock.advanceTo(clock.now() + by); io.waitScope.poll(); };
    auto one = metadata.acquire().wait(io.waitScope);
    auto two = metadata.acquire().wait(io.waitScope);
    auto three = metadata.acquire();
    auto four = metadata.acquire();
    auto five = metadata.acquire();
    KJ_REQUIRE(metadata.active() == 2 && !three.poll(io.waitScope));
    one = nullptr;
    two = nullptr;
    KJ_REQUIRE(three.poll(io.waitScope) && four.poll(io.waitScope));
    three = nullptr;
    four = nullptr;
    KJ_REQUIRE(metadata.started() == 4 && metadata.active() == 0 && !five.poll(io.waitScope));
    advance(62499 * kj::MICROSECONDS);
    KJ_REQUIRE(!five.poll(io.waitScope), "the fifth request must wait for the first refill");
    advance(kj::MICROSECONDS);
    KJ_REQUIRE(five.poll(io.waitScope) && metadata.started() == 5 && metadata.peakActive() == 2);
    five = nullptr;
    advance(kj::SECONDS);
    for (int i = 0; i != 4; ++i) metadata.acquire().wait(io.waitScope) = nullptr;
    KJ_REQUIRE(!metadata.acquire().poll(io.waitScope), "an idle bucket refills to four tokens");

    RecoveryGate sharedMetadata(clock, 1, 16, 1);
    auto held = sharedMetadata.acquire().wait(io.waitScope);
    auto canceled = sharedMetadata.acquireCoordination();
    auto bulkFirst = sharedMetadata.acquire();
    auto bulkSecond = sharedMetadata.acquire();
    auto discovery = sharedMetadata.acquireCoordination();
    auto heartbeat = sharedMetadata.acquireCoordination();
    canceled = nullptr;
    held = nullptr;
    KJ_REQUIRE(!discovery.poll(io.waitScope), "coordination waits for the same token bucket");
    advance(62500 * kj::MICROSECONDS);
    KJ_REQUIRE(discovery.poll(io.waitScope) && !bulkFirst.poll(io.waitScope));
    discovery = nullptr;
    advance(62500 * kj::MICROSECONDS);
    KJ_REQUIRE(bulkFirst.poll(io.waitScope) && !bulkSecond.poll(io.waitScope) && !heartbeat.poll(io.waitScope));
    bulkFirst = nullptr;
    advance(62500 * kj::MICROSECONDS);
    KJ_REQUIRE(heartbeat.poll(io.waitScope) && !bulkSecond.poll(io.waitScope));
    heartbeat = nullptr;
    advance(62500 * kj::MICROSECONDS);
    KJ_REQUIRE(bulkSecond.poll(io.waitScope) && sharedMetadata.started() == 5 && sharedMetadata.peakActive() == 1);

    RecoveryGate connections(clock, 4);
    std::vector<kj::Own<RecoveryGate::Permit>> connecting;
    for (const char* target : {"one", "two", "three", "four"})
      connecting.push_back(connections.acquire(target).wait(io.waitScope));
    auto repeat = connections.acquire("one");
    auto fifth = connections.acquire("five");
    KJ_REQUIRE(!repeat.poll(io.waitScope) && !fifth.poll(io.waitScope) && connections.active() == 4);
    connecting.back() = nullptr;
    KJ_REQUIRE(fifth.poll(io.waitScope) && !repeat.poll(io.waitScope), "a busy target cannot block a healthy target");
    connecting.front() = nullptr;
    KJ_REQUIRE(repeat.poll(io.waitScope) && connections.peakActive() == 4);
    repeat = nullptr;
    fifth = nullptr;
    connecting.clear();
    KJ_REQUIRE(connections.active() == 0, "abandoning a fulfilled promise returns its permit");

    struct Transport {
      explicit Transport(kj::Own<kj::AsyncIoStream> stream): stream(kj::mv(stream)) {}
      uint64_t getGeneration() const { return 2; }
      bool markTailFailed() { return !std::exchange(failed, true); }
      bool canFetchTails() const { return !failed; }
      kj::Own<kj::AsyncIoStream> stream;
      bool failed = false;
    };
    auto pipe = io.provider->newTwoWayPipe();
    PeerConnectionReuse<Transport> cached;
    cached.memberIdentity = "holder#19";
    cached.generation = 2;
    cached.connection = kj::rc<Transport>(kj::mv(pipe.ends[0]));
    auto replication = KJ_ASSERT_NONNULL(cached.connection).addRef();
    KJ_REQUIRE(!cached.markStale("holder#18", 2) && !cached.markStale("holder#19", 1) && !cached.stale);
    unsigned marks = 0;
    auto tail = bindDurableTailConnection(DurableTailTarget{"holder", "holder", "19", ""},
        replication.addRef(), [](auto, DurableTailAsk, std::string) -> kj::Promise<DurableTailAnswer> {
      return KJ_EXCEPTION(DISCONNECTED, "a test tail request failed");
    }, [&](uint64_t generation) {
      if (cached.markStale("holder#19", generation)) ++marks;
    });
    char byte = 0, sent = 'v';
    auto reading = replication->stream->tryRead(&byte, 1, 1).eagerlyEvaluate(nullptr);
    try {
      tail->page({}).wait(io.waitScope);
      KJ_FAIL_REQUIRE("the test tail should fail");
    } catch (const kj::Exception& error) {
      KJ_REQUIRE(error.getType() == kj::Exception::Type::DISCONNECTED);
      tail->failed();
    }
    tail->failed();
    KJ_REQUIRE(marks == 1 && cached.stale && cached.connection != kj::none && !tail->usable());
    cached.connection = kj::none;  // A replacement has removed the stale cache entry.
    tail.reset();
    pipe.ends[1]->write(kj::arrayPtr(&sent, 1).asBytes()).wait(io.waitScope);
    KJ_REQUIRE(reading.wait(io.waitScope) == 1 && byte == sent, "the existing stream survives a tail failure");
  }

  static void webSocketFrameBudget() {
    auto io = kj::setupAsyncIo();
    DurableSocketFrameBudget budget(16);
    auto submit = [&](uint64_t bytes, kj::Promise<void> delivery) -> kj::Promise<void> {
      auto reservation = budget.tryReserve(bytes);
      KJ_REQUIRE(reservation.has_value(), "delivery must fit");
      co_await delivery;
    };
    auto gate = kj::newPromiseAndFulfiller<void>();
    auto delivered = submit(3, kj::mv(gate.promise));
    auto cancelled = submit(5, kj::NEVER_DONE);
    KJ_REQUIRE(budget.usedBytes() == 16 && budget.limitBytes() == 16);
    KJ_REQUIRE(!budget.tryReserve(1).has_value());
    KJ_REQUIRE(budget.tryReserve(0).has_value() && budget.usedBytes() == 16);
    gate.fulfiller->fulfill();
    delivered.wait(io.waitScope);
    KJ_REQUIRE(budget.usedBytes() == 10);
    auto replacement = budget.tryReserve(3);
    KJ_REQUIRE(replacement.has_value() && budget.usedBytes() == 16);
    cancelled = nullptr;
    KJ_REQUIRE(budget.usedBytes() == 6);
    replacement.reset();
    KJ_REQUIRE(!budget.tryReserve(UINT64_MAX).has_value() && budget.refusals() == 2);
    KJ_REQUIRE(budget.usedBytes() == 0 && budget.tryReserve(8).has_value());
    KJ_REQUIRE(budget.usedBytes() == 0);

    KJ_REQUIRE(!durableSocketRefusal(123, true).has_value());
    KJ_REQUIRE(durableSocketRefusal(124, true)->code == 1002);
    KJ_REQUIRE(durableSocketRefusal(0, false)->code == 1013);

    DurableSocketFrameBudget shared(8);
    std::barrier phase(3);
    auto reserve = [&](bool& admitted) {
      phase.arrive_and_wait();
      auto reservation = shared.tryReserve(4);
      admitted = reservation.has_value();
      phase.arrive_and_wait();
      phase.arrive_and_wait(); // Retain the winner until the reader observes the full budget.
    };
    bool first = false, second = false;
    std::thread firstLoop(reserve, std::ref(first)), secondLoop(reserve, std::ref(second));
    phase.arrive_and_wait();
    phase.arrive_and_wait();
    const auto heldBytes = shared.usedBytes(), refused = shared.refusals();
    phase.arrive_and_wait();
    firstLoop.join();
    secondLoop.join();
    KJ_REQUIRE(first != second && heldBytes == 8 && refused == 1 && shared.usedBytes() == 0,
        "independent loops must share the same frame budget");

    auto surviving = [] {
      DurableSocketFrameBudget registry(8);
      return registry.tryReserve(4);
    }();
    KJ_REQUIRE(surviving.has_value());
    std::thread newOwner([credit = std::move(*surviving)] {
      // Destroy the retained credit on this owner after the registry has ended.
      (void)credit;
    });
    surviving.reset();
    newOwner.join();
  }

  static void webSocketUploadMetadata() {
    using Kind = ManagedWebSocketFrame::Kind;
    DurableSocketFrameBudget budget(6);
    auto payload = kj::heapArray<kj::byte>(3);
    payload[0] = 0;
    payload[1] = 0xff;
    payload[2] = 1;
    auto* original = payload.begin();
    auto upload = kj::heap<ManagedWebSocketUpload>(budget.tryReserve(3), kj::mv(payload), true, false);
    const auto binary = upload->metadata();
    KJ_REQUIRE(binary.kind == Kind::BINARY && binary.bytes == 3 && upload->body().begin() == original);
    KJ_REQUIRE(upload->body().size() == binary.bytes && budget.usedBytes() == 6);
    upload = nullptr;
    KJ_REQUIRE(budget.usedBytes() == 0 && binary.bytes == 3, "metadata must not hold the upload credit");

    ManagedWebSocketUpload closed(budget.tryReserve(0), kj::WebSocket::Close{1000, kj::str("end")}, true, false);
    const auto close = closed.metadata();
    KJ_REQUIRE(close.kind == Kind::CLOSE && close.closeCode == 1000 && close.wasClean && close.bytes == 3);
    KJ_REQUIRE(std::string_view(closed.body().asChars().begin(), closed.body().size()) == "end");
    ManagedWebSocketUpload failed(budget.tryReserve(0), kj::WebSocket::Close{1006, kj::str("lost")}, false, true);
    const auto error = failed.metadata();
    KJ_REQUIRE(error.kind == Kind::ERROR && !error.wasClean && error.closeCode == 0 && error.bytes == 0);
    KJ_REQUIRE(failed.body().size() == 0, "transport errors must not upload the synthetic close reason");
  }

  static void webSocketDelivery() {
    auto io = kj::setupAsyncIo();
    DurableSocketFrameBudget budget(8);
    kj::HttpHeaderTable::Builder builder;
    capnp::HttpOverCapnpFactory::HeaderIdBundle ids(builder);
    auto headers = builder.build();
    capnp::ByteStreamFactory streams;
    capnp::HttpOverCapnpFactory factory(streams, kj::mv(ids), capnp::HttpOverCapnpFactory::LEVEL_2);
    class Home final: public kj::HttpService {
    public:
      Home(kj::StringPtr reply, kj::PromiseFulfiller<void>& entered, kj::Promise<void> read)
          : reply(reply), entered(entered), read(kj::mv(read)) {}
      kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
          kj::AsyncInputStream& body, Response& response) override {
        KJ_REQUIRE(method == kj::HttpMethod::POST && url == "http://coworkerd-node/__coworkerd/durable-socket");
        KJ_REQUIRE(KJ_ASSERT_NONNULL(headers.get(kj::HttpHeaderId::CONTENT_TYPE)) == "application/octet-stream");
        entered.fulfill();
        if (reply.size() != 0) {
          auto out = response.send(503, "Unavailable", headers, uint64_t(reply.size()));
          co_await out->write(reply.asBytes());
          co_return;
        }
        co_await read;
        auto bytes = co_await body.readAllBytes();
        KJ_REQUIRE(bytes.size() == 4 && memcmp(bytes.begin(), "a\0bc", 4) == 0);
        response.send(204, "No Content", headers, uint64_t{0});
      }
    private:
      kj::StringPtr reply;
      kj::PromiseFulfiller<void>& entered;
      kj::Promise<void> read;
    };
    auto exercise = [&](kj::StringPtr reply, kj::StringPtr expected, bool cancel = false) {
      auto entered = kj::newPromiseAndFulfiller<void>();
      auto read = kj::newPromiseAndFulfiller<void>();
      auto home = factory.kjToCapnp(kj::heap<Home>(reply, *entered.fulfiller, kj::mv(read.promise)));
      auto credit = budget.tryReserve(4);
      KJ_REQUIRE(credit.has_value());
      auto data = kj::heapArray<kj::byte>(4);
      memcpy(data.begin(), "a\0bc", 4);
      auto request = deliverManagedWebSocketFrame(kj::mv(home), factory, *headers,
          kj::heap<ManagedWebSocketUpload>(std::move(credit), kj::mv(data), true, false));
      entered.promise.wait(io.waitScope);
      if (reply.size() == 0) {
        KJ_REQUIRE(budget.usedBytes() == 8);
        if (cancel) {
          request = nullptr;
          KJ_REQUIRE(budget.usedBytes() == 0);
          return;
        }
        read.fulfiller->fulfill();
      }
      auto result = request.wait(io.waitScope);
      KJ_REQUIRE(result.delivered == (reply.size() == 0));
      KJ_REQUIRE(result.terminalCode == expected.cStr() && budget.usedBytes() == 0);
    };
    exercise("", "");
    exercise("", "", true);
    exercise(R"({"code":"CPU_LIMIT_EXCEEDED"})", "CPU_LIMIT_EXCEEDED");
    exercise(R"({"code":"DO_CODE_UPDATED"})", "DO_CODE_UPDATED");
    exercise(R"({"code":"UNKNOWN"})", "");
    exercise("invalid", "");
    exercise(R"({"code":"CPU_LIMIT_EXCEEDED\u0000suffix"})", "");
    for (auto code : {"CPU_LIMIT_EXCEEDED", "MEMORY_LIMIT_EXCEEDED", "PROCESS_MEMORY_PRESSURE", "DO_CODE_UPDATED"}) {
      auto refusal = managedSocketRefusal(code);
      KJ_REQUIRE(!refusal.delivered && refusal.terminalCode == code);
    }
    auto stale = managedSocketRefusal("DO_SHARD_EPOCH_MISMATCH");
    KJ_REQUIRE(!stale.delivered && stale.terminalCode.empty());
  }

  static void webSocketUploadBudget() {
    auto io = kj::setupAsyncIo();
    DurableSocketFrameBudget budget(8);
    enum class Scenario { COMPLETE, CANCEL_REQUEST, REPLY_WITHOUT_READING };
    class Home final: public kj::HttpService {
    public:
      Home(kj::PromiseFulfiller<void>& entered, kj::Promise<void> allowRead,
          kj::Promise<void> allowResponse, const kj::HttpHeaderTable& headers, Scenario scenario)
          : entered(entered), allowRead(kj::mv(allowRead)), allowResponse(kj::mv(allowResponse)),
            headers(headers), scenario(scenario) {}
      kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
          kj::AsyncInputStream& body, Response& response) override {
        entered.fulfill();
        if (scenario != Scenario::REPLY_WITHOUT_READING) {
          co_await allowRead;
          char message[4];
          co_await body.read(kj::arrayPtr(message, sizeof(message)).asBytes());
          KJ_REQUIRE(std::string_view(message, sizeof(message)) == "hold");
          co_await allowResponse;
        }
        response.send(204, "No Content", kj::HttpHeaders(headers), uint64_t{0});
      }
    private:
      kj::PromiseFulfiller<void>& entered;
      kj::Promise<void> allowRead, allowResponse;
      const kj::HttpHeaderTable& headers;
      Scenario scenario;
    };
    class Reply final: public kj::HttpService::Response {
    public:
      kj::Own<kj::AsyncOutputStream> send(uint statusCode, kj::StringPtr, const kj::HttpHeaders&,
          kj::Maybe<uint64_t>) override {
        status = statusCode;
        return kj::heap<kj::NullStream>();
      }
      kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override {
        KJ_FAIL_REQUIRE("unexpected WebSocket upgrade");
      }
      uint status = 0;
    };
    kj::HttpHeaderTable::Builder builder;
    capnp::HttpOverCapnpFactory::HeaderIdBundle ids(builder);
    auto headers = builder.build();
    capnp::ByteStreamFactory streams;
    capnp::HttpOverCapnpFactory factory(streams, kj::mv(ids), capnp::HttpOverCapnpFactory::LEVEL_2);
    for (auto scenario : {Scenario::COMPLETE, Scenario::CANCEL_REQUEST, Scenario::REPLY_WITHOUT_READING}) {
      auto entered = kj::newPromiseAndFulfiller<void>();
      auto allowRead = kj::newPromiseAndFulfiller<void>();
      auto allowResponse = kj::newPromiseAndFulfiller<void>();
      auto home = factory.kjToCapnp(kj::heap<Home>(*entered.fulfiller, kj::mv(allowRead.promise),
          kj::mv(allowResponse.promise), *headers, scenario));
      auto credit = budget.tryReserve(4);
      KJ_REQUIRE(credit.has_value());
      auto message = kj::heap<ManagedWebSocketUpload>(std::move(credit), kj::str("hold"), true, false);
      const auto frame = message->metadata();
      auto bytes = message->body();
      KJ_REQUIRE(frame.kind == ManagedWebSocketFrame::Kind::TEXT && frame.bytes == bytes.size());
      auto service = factory.capnpToKj(kj::mv(home), kj::mv(message));
      auto pipe = kj::newOneWayPipe(bytes.size());
      auto upload = pipe.out->write(bytes)
          .then([out = kj::mv(pipe.out)]() mutable { out = nullptr; }).eagerlyEvaluate(nullptr);
      kj::HttpHeaders requestHeaders(*headers);
      Reply reply;
      auto request = service->request(kj::HttpMethod::POST, "http://coworkerd-node/socket",
          requestHeaders, *pipe.in, reply);
      entered.promise.wait(io.waitScope);
      if (scenario != Scenario::REPLY_WITHOUT_READING) {
        KJ_REQUIRE(budget.usedBytes() == 8, "the home has not read the request body");
      }
      switch (scenario) {
        case Scenario::COMPLETE:
          allowRead.fulfiller->fulfill();
          KJ_REQUIRE(!request.poll(io.waitScope) && budget.usedBytes() == 0,
              "the upload has settled and the home still holds the reply");
          upload.wait(io.waitScope);
          allowResponse.fulfiller->fulfill();
          request.wait(io.waitScope);
          KJ_REQUIRE(reply.status == 204);
          break;
        case Scenario::CANCEL_REQUEST:
          request = nullptr;
          KJ_REQUIRE(budget.usedBytes() == 0 && !upload.poll(io.waitScope),
              "canceling the request returns its credit while the pipe write is still waiting");
          upload = nullptr;
          break;
        case Scenario::REPLY_WITHOUT_READING:
          request.wait(io.waitScope);
          KJ_REQUIRE(reply.status == 204 && budget.usedBytes() == 0 && !upload.poll(io.waitScope),
              "a reply without a read returns credit while the pipe write is still waiting");
          upload = nullptr;
          break;
      }
    }
  }

  static void webSocketHandoffProgress() {
    auto io = kj::setupAsyncIo();
    auto progress = std::make_unique<WebSocketHandoffProgress>();
    auto first = progress->wait();
    KJ_REQUIRE(!first.poll(io.waitScope), "a waiter remains asleep before relay progress");
    progress->notify();
    KJ_REQUIRE(first.poll(io.waitScope), "completion wakes the pending boundary check");
    first.wait(io.waitScope);
    progress->notify(); // completion without a waiter must not be retained as a future wake
    auto second = progress->wait();
    KJ_REQUIRE(!second.poll(io.waitScope), "a second wait needs new progress");
    second = nullptr; // the other relay won exclusiveJoin
    auto rearmed = progress->wait();
    KJ_REQUIRE(!rearmed.poll(io.waitScope));
    progress->notify();
    KJ_REQUIRE(rearmed.poll(io.waitScope), "a canceled subscription does not steal the next completion");
    rearmed.wait(io.waitScope);
    auto closing = progress->wait();
    progress.reset();
    KJ_REQUIRE(closing.poll(io.waitScope), "relay destruction wakes its waiter");
    closing.wait(io.waitScope); // a successful wake, not a broken-fulfiller rejection
  }

  static void webSocketHandoffPosition() {
    using Socket = ParkedWebSocket;
    const Socket::Owner owner{4, 8}, staleOwner{4, 7};
    const Socket::Home home{"upgrade", 11};
    Socket socket(owner, home);
    KJ_REQUIRE(socket.handoffPosition(owner, home.generation) == 0);
    KJ_REQUIRE(!socket.handoffPosition(owner, home.generation + 1), "another home generation cannot hand off");
    KJ_REQUIRE(!socket.handoffPosition(staleOwner, home.generation), "a stale owner cannot hand off");
    const auto application = socket.receive(owner, "message");
    KJ_REQUIRE(!socket.handoffPosition(owner, home.generation), "an application frame is still in flight");
    KJ_REQUIRE(!socket.complete(owner, application.position), "no event was admitted");
    KJ_REQUIRE(!socket.beginDelivery(staleOwner, application.position));
    KJ_REQUIRE(!socket.beginDelivery(owner, application.position + 1));
    KJ_REQUIRE(socket.beginDelivery(owner, application.position));
    KJ_REQUIRE(!socket.beginDelivery(owner, application.position), "a replay cannot admit another event");
    KJ_REQUIRE(!socket.handoffPosition(owner, home.generation));
    KJ_REQUIRE(socket.complete(owner, application.position));
    KJ_REQUIRE(!socket.beginDelivery(owner, application.position));
    KJ_REQUIRE(socket.handoffPosition(owner, home.generation) == application.position);
    KJ_REQUIRE(socket.configure(owner, home, std::pair{std::string("ping"), std::string("pong")}));
    const auto automatic = socket.receive(owner, "ping");
    KJ_REQUIRE(automatic.action == Socket::Frame::Action::ANSWER);
    KJ_REQUIRE(!socket.handoffPosition(owner, home.generation), "an automatic reply is still in flight");
    KJ_REQUIRE(socket.answered(owner, automatic.position, 1000));
    KJ_REQUIRE(socket.handoffPosition(owner, home.generation) == automatic.position);
    const auto last = socket.receive(owner, "last");
    KJ_REQUIRE(socket.beginDelivery(owner, last.position));
    socket.fence(owner);
    KJ_REQUIRE(!socket.complete(owner, last.position));
    KJ_REQUIRE(!socket.beginDelivery(owner, last.position));
    KJ_REQUIRE(!socket.handoffPosition(owner, home.generation), "a fenced connection cannot hand off");
  }

  static void parkedWebSocket() {
    using Socket = ParkedWebSocket;
    using Action = Socket::Frame::Action;
    const Socket::Owner owner{4, 8}, staleOwner{4, 7};
    const Socket::Home first{"upgrade", 11}, next{"wake", 12};
    Socket socket(owner, first);
    KJ_REQUIRE(socket.configure(owner, first, std::pair{std::string("ping"), std::string("pong")}));
    const auto current = socket.receive(owner, "message");
    KJ_REQUIRE(current.action == Action::FORWARD && current.position == 1);
    KJ_REQUIRE(!socket.canPark(owner, first, current.position));
    KJ_REQUIRE(socket.beginDelivery(owner, current.position));
    KJ_REQUIRE(socket.complete(owner, current.position));
    KJ_REQUIRE(!socket.canPark(staleOwner, first, current.position));
    KJ_REQUIRE(!socket.canPark(owner, first, current.position - 1));

    const Socket::Snapshot saved{.tags = {"room", "member"}, .attachment = std::string("saved")};
    KJ_REQUIRE(socket.park(owner, first, current.position, saved));
    KJ_REQUIRE(!socket.authorized(owner, first));
    const auto automatic = socket.receive(owner, "ping");
    KJ_REQUIRE(automatic.action == Action::ANSWER && automatic.answer == "pong");
    KJ_REQUIRE(!socket.beginDelivery(owner, automatic.position));
    KJ_REQUIRE(!socket.complete(owner, automatic.position));
    KJ_REQUIRE(socket.answered(owner, automatic.position, 1000));

    const auto wake = socket.receive(owner, "ping ");
    KJ_REQUIRE(wake.action == Action::WAKE && wake.position == automatic.position + 1);
    KJ_REQUIRE(socket.receive(owner, std::nullopt).action == Action::BACKPRESSURE);
    const auto* restored = socket.parked(owner);
    KJ_REQUIRE(restored && restored->tags == saved.tags && restored->attachment == saved.attachment);
    KJ_REQUIRE(restored->autoResponseTime == 1000);
    KJ_REQUIRE(!socket.beginDelivery(owner, current.position));
    KJ_REQUIRE(socket.beginDelivery(owner, wake.position));
    KJ_REQUIRE(!socket.complete(staleOwner, wake.position));
    socket.adopt(staleOwner, next);
    KJ_REQUIRE(!socket.authorized(owner, next));
    socket.adopt(owner, next);
    KJ_REQUIRE(socket.authorized(owner, next));
    KJ_REQUIRE(socket.adoptable(owner, next) == restored);
    KJ_REQUIRE(!socket.adoptable(owner, first));
    KJ_REQUIRE(!socket.beginDelivery(owner, wake.position), "adoption cannot reopen delivery");
    KJ_REQUIRE(socket.complete(owner, wake.position));
    KJ_REQUIRE(!socket.park(owner, first, wake.position, saved));
    KJ_REQUIRE(socket.park(owner, next, wake.position, saved));
    socket.fence(owner);
    KJ_REQUIRE(socket.receive(owner, "ping").action == Action::REFUSE);
    KJ_REQUIRE(!socket.parked(owner));
  }

  // The log's reports reach the schedule in the same turn here.
  static void reportTo(DurableLog& log, AlarmSchedule& schedule) {
    log.setAlarmReportedHook([&](const auto& object, uint64_t at) { schedule.alarmReported(object, 0, at); });
    log.setObjectLocalHook([&](const auto& object, bool local) { schedule.objectLocal(object, local); });
  }

  static void threadedAlarms() {
    auto io = kj::setupAsyncIo();
    MembershipView membership;
    DurableLog log({.config = {}, .objectStore = false},
        {}, io.provider->getNetwork(), io.provider->getTimer(), *io.lowLevelProvider, membership, {});
    AlarmSchedule schedule({.config = {}, .objectStore = false},
        {}, io.provider->getNetwork(), io.provider->getTimer(), membership, {});
    reportTo(log, schedule);
    double now = 1000;
    uint64_t wall = 500000;
    schedule.alarmMonotonicForTest = [&] { return now; };
    schedule.alarmWallForTest = [&] { return wall; };
    struct Attempt {
      DurableAlarm alarm;
      kj::Own<kj::PromiseFulfiller<AlarmResult>> result;
    };
    std::vector<Attempt> attempts;
    schedule.setAlarmHook([&](DurableAlarm alarm) {
      KJ_REQUIRE(schedule.alarmFireIsCurrent(alarm));
      auto pending = kj::newPromiseAndFulfiller<AlarmResult>();
      attempts.push_back({std::move(alarm), kj::mv(pending.fulfiller)});
      return kj::mv(pending.promise);
    });
    auto flush = [&] {
      schedule.pumpAlarmFires();
      KJ_REQUIRE(io.waitScope.poll(1000) < 1000, "alarm scheduler did not become idle");
    };
    auto opened = [&](std::string objectId) {
      const auto name = durableHostName("namespace", objectId, 3);
      auto& object = log.objects[name];
      object.objectName = name;
      object.namespaceId = "namespace";
      object.objectId = objectId;
      object.tenant = "tenant";
      object.dataEpoch = 3;
      object.shardEpoch = 7;
      object.state = DurableLog::ObjectState::LOCAL;
      return name;
    };
    auto complete = [&](AlarmOutcome outcome, uint64_t atUnixMs = 0) {
      attempts.back().result->fulfill(AlarmResult{outcome, atUnixMs});
      flush();
    };

    const auto name = opened("retry");
    const auto key = "namespace/retry/0";
    log.alarmReported(name, 0, wall + 1);
    flush();
    KJ_REQUIRE(attempts.empty());
    ++wall;
    flush();
    KJ_REQUIRE(attempts.size() == 1 && attempts.back().alarm.retryCount == 0);
    complete(AlarmOutcome::UNAVAILABLE);
    KJ_REQUIRE(schedule.alarms.at(key).retries == 0);
    now += 1000;
    flush();
    KJ_REQUIRE(attempts.size() == 2 && attempts.back().alarm.retryCount == 0);
    for (uint32_t retry = 1; retry <= 6; ++retry) {
      const auto count = attempts.size();
      complete(AlarmOutcome::FAILED);
      const auto due = schedule.alarms.at(key).notBeforeMs;
      const double nominal = 2000u << (retry - 1);
      KJ_REQUIRE(due - now >= nominal * 0.875 && due - now < nominal * 1.125);
      now = due - 1;
      flush();
      KJ_REQUIRE(attempts.size() == count);
      now = due;
      flush();
      KJ_REQUIRE(attempts.size() == count + 1 && attempts.back().alarm.retryCount == retry &&
          !attempts.back().alarm.clear);
      if (retry == 1) {
        complete(AlarmOutcome::DEFERRED);
        KJ_REQUIRE(schedule.alarms.at(key).retries == 1 && attempts.size() == count + 1);
        schedule.alarmCapacityAvailable("node");
        flush();
        KJ_REQUIRE(attempts.size() == count + 2 && attempts.back().alarm.retryCount == 1);
      }
    }
    const auto count = attempts.size();
    complete(AlarmOutcome::FAILED);
    KJ_REQUIRE(attempts.size() == count + 1 && attempts.back().alarm.clear && schedule.alarmRetries == 6);
    // A failed clear request (its Worker does not load) stays clearing and is sent again after the last backoff step.
    complete(AlarmOutcome::FAILED);
    const auto clearDue = schedule.alarms.at(key).notBeforeMs;
    KJ_REQUIRE(schedule.alarms.at(key).clearing && schedule.alarms.at(key).retries == 7 && schedule.alarmRetries == 6);
    KJ_REQUIRE(clearDue - now >= 64000 * 0.875 && clearDue - now < 64000 * 1.125);
    now = clearDue - 1;
    flush();
    KJ_REQUIRE(attempts.size() == count + 1, "a failed clear request is not sent again before its step");
    now = clearDue;
    flush();
    KJ_REQUIRE(attempts.size() == count + 2 && attempts.back().alarm.clear);
    const auto exhausted = attempts.back().alarm;
    log.alarmReported(name, 0, ++wall);
    flush();
    KJ_REQUIRE(attempts.size() == count + 2 && !schedule.alarmFireIsCurrent(exhausted),
        "a replacement schedule must wait for the old dispatch, whose token was invalidated");
    complete(AlarmOutcome::CLEARED);
    KJ_REQUIRE(attempts.size() == count + 3 && attempts.back().alarm.retryCount == 0 &&
        !attempts.back().alarm.clear && schedule.alarmFireIsCurrent(attempts.back().alarm));

    complete(AlarmOutcome::FAILED);
    now = schedule.alarms.at(key).notBeforeMs;
    flush();
    KJ_REQUIRE(attempts.back().alarm.retryCount == 1);
    complete(AlarmOutcome::FIRED);
    now = schedule.alarms.at(key).notBeforeMs;
    flush();
    KJ_REQUIRE(attempts.back().alarm.retryCount == 0 && schedule.alarms.at(key).retries == 0);

    complete(AlarmOutcome::NOT_DUE, wall + 50);
    KJ_REQUIRE(schedule.alarms.at(key).atUnixMs == wall + 50);
    KJ_REQUIRE(schedule.reportedAlarms.at(name) == wall + 50);
    wall += 50;
    flush();
    KJ_REQUIRE(attempts.back().alarm.atUnixMs == wall);
    complete(AlarmOutcome::NOT_DUE);
    KJ_REQUIRE(!schedule.alarms.contains(key) && !schedule.reportedAlarms.contains(name));
    log.alarmReported(name, 0, wall);
    flush();
    const auto beforeStop = attempts.size();
    complete(AlarmOutcome::STOP);
    KJ_REQUIRE(attempts.size() == beforeStop + 1 && attempts.back().alarm.clear &&
        attempts.back().alarm.retryCount == 0);
    complete(AlarmOutcome::UNAVAILABLE);
    now += 1000;
    flush();
    KJ_REQUIRE(attempts.size() == beforeStop + 2 && attempts.back().alarm.clear);
    complete(AlarmOutcome::CLEARED);
    KJ_REQUIRE(!schedule.alarms.contains(key));
    log.alarmReported(name, 0, wall);
    flush();
    const auto beforeParallel = attempts.size();

    for (const auto* objectId : {"first", "second", "third"}) log.alarmReported(opened(objectId), 0, wall);
    flush();
    KJ_REQUIRE(schedule.activeAlarmFires == 4 && attempts.size() == beforeParallel + 3);
    log.shardGone("namespace", 0, 7, "test ownership change", schedule.shardGone("namespace", 0));
    KJ_REQUIRE(schedule.alarms.empty() && !schedule.alarmFireIsCurrent(attempts.back().alarm));
    for (auto& attempt : attempts) {
      if (attempt.result->isWaiting()) attempt.result->fulfill(AlarmResult{AlarmOutcome::UNAVAILABLE});
    }
    flush();
    KJ_REQUIRE(schedule.activeAlarmFires == 0 && schedule.alarms.empty());

    // What the schedule knows of an object comes from the log's reports, or from the dispatch that opens the object.
    log.alarmReported(durableHostName("namespace", "unknown", 3), 0, wall);
    log.alarmReported(name, 1, wall);
    KJ_REQUIRE(schedule.alarms.empty() && schedule.reportedAlarms.size() == 4);
    const auto hintedName = opened("hinted");
    const auto hintedKey = "namespace/hinted/0";
    const DurableLog::ObjectIdentity identity{"namespace", "hinted", "tenant", 3, 7, 0};
    schedule.alarmHeld = [](const std::string&, uint32_t) { return uint64_t(7); };
    schedule.adoptHint("namespace", "hinted", 0, 6, "tenant", 0);
    KJ_REQUIRE(!schedule.alarms.contains(hintedKey));
    schedule.adoptHint("namespace", "hinted", 0, 7, "tenant", 0);
    auto& hinted = schedule.alarms.at(hintedKey);
    KJ_REQUIRE(hinted.atUnixMs == wall && hinted.fromHint);
    KJ_REQUIRE(!schedule.alarmLocallyReady(hinted));
    flush();
    KJ_REQUIRE(attempts.back().alarm.objectId == "hinted" && attempts.back().alarm.dataEpoch == 0);
    schedule.alarmOpening(identity);
    KJ_REQUIRE(hinted.objectName == hintedName && hinted.dataEpoch == 3 && !schedule.alarmLocallyReady(hinted));
    KJ_REQUIRE(schedule.alarmFireIsCurrent(attempts.back().alarm));
    // The object's files are ready once it was opened or rebuilt, and no longer when the log says so.
    auto& object = log.objects.at(hintedName);
    const auto becomes = [&](DurableLog::ObjectState state, bool local) {
      log.setState(object, state);
      KJ_REQUIRE(schedule.alarmLocallyReady(hinted) == local);
    };
    schedule.objectLocal(identity, true);
    KJ_REQUIRE(schedule.alarmLocallyReady(hinted));
    becomes(DurableLog::ObjectState::REPAIR, false);
    becomes(DurableLog::ObjectState::REBUILDING, false);
    becomes(DurableLog::ObjectState::LOCAL, true);
    becomes(DurableLog::ObjectState::UNKNOWN, false);
    object.shardEpoch = 8;
    becomes(DurableLog::ObjectState::LOCAL, false);
    complete(AlarmOutcome::CLEARED);
    schedule.alarmOpening(identity);
    KJ_REQUIRE(schedule.alarms.empty());

    // Same owner, new partner set. A warm SQL result wins over a hint
    // only in its own term. The new delivery must reopen the object.
    schedule.alarmReported(identity, 0, wall + 50);
    schedule.adoptHint("namespace", "hinted", 0, 7, "tenant", 0);
    KJ_REQUIRE(!schedule.alarms.at(hintedKey).fromHint);
    schedule.alarmHeld = [](const std::string&, uint32_t) { return uint64_t(8); };
    schedule.adoptHint("namespace", "hinted", 0, 8, "tenant", 0);
    schedule.alarmReported(identity, 0, 0);
    flush();
    const auto& wake = attempts.back().alarm;
    KJ_REQUIRE(wake.objectId == "hinted" && wake.shardEpoch == 8 && !wake.dataEpoch &&
        schedule.alarmFireIsCurrent(wake) && !schedule.reportedAlarms.contains(hintedName));
    complete(AlarmOutcome::NOT_DUE);
    KJ_REQUIRE(schedule.alarms.empty());
  }

  // What the schedule needs of the node may be there before the schedule is, or come later and in parts.
  static void alarmHooks() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-alarm-hooks-test-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    kj::TimerImpl clock(kj::origin<kj::TimePoint>());
    kj::HttpHeaderTable::Builder builder;
    auto ifNoneMatch = builder.add("If-None-Match");
    auto table = builder.build();
    HeldStore held(*table, ifNoneMatch);
    const std::string ownMarkers = "alarm-wake/by-owner/node/";
    held.unreadable.insert(ownMarkers);
    auto listener = io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
    kj::HttpServer server(clock, *table, held);
    auto listening = server.listenHttp(*listener).eagerlyEvaluate(nullptr);
    ObjectStoreConfig store;
    store.bucket = "b";
    store.endpoint = "http://127.0.0.1:" + std::to_string(listener->getPort());
    store.accessKey = "test-only";
    store.secretKey = "test-only";
    MembershipView membership;
    membership.backend = "objectStore";
    membership.epoch = "5";
    membership.durableProcesses = 1;
    const std::string ns(64, 'a');
    std::filesystem::create_directories(std::filesystem::path(temp) / "alarm-pending");
    std::ofstream(std::filesystem::path(temp) / "alarm-pending" / (ns + "-3.pending")) << "\n";

    AlarmSchedule schedule({"node", temp, {}, true}, store, io.provider->getNetwork(), clock, membership, {});
    const auto tick = [&] {
      for (uint32_t i = 0; i < 3; ++i) {
        clock.advanceTo(clock.now() + 200 * kj::MILLISECONDS);
        schedule.alarmPublication->tick();
        KJ_REQUIRE(io.waitScope.poll(1000) < 1000);
        io.provider->getTimer().afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
      }
    };
    const auto take = [](std::string, uint32_t, uint32_t) -> kj::Promise<ShardRoute> {
      return ShardRoute::refuse(503, "DO_UNAVAILABLE", "test");
    };
    uint32_t asked = 0;
    tick();
    schedule.setAlarmTakeoverHook(take, {}, {}, {}, {});
    tick();
    schedule.setAlarmTakeoverHook(take, {}, {}, [&](const std::string& name, uint32_t shard) {
      KJ_REQUIRE(name == ns && shard == 3);
      ++asked;
      return false;
    }, {});
    tick();
    schedule.setNodeEpoch(5);
    tick();
    KJ_REQUIRE(asked == 0, "the log has not read yet what is on this node");
    auto running = schedule.run().eagerlyEvaluate(nullptr);
    tick();
    KJ_REQUIRE(asked != 0, "the discovery starts once it can ask for everything it needs");
    // The store's client repeats a request on its own; from then on the schedule waits, by the machine's clock.
    tick();
    const auto listed = held.listCalls[ownMarkers];
    for (uint32_t i = 0; i < 4; ++i) tick();
    KJ_REQUIRE(listed != 0 && held.listCalls[ownMarkers] == listed,
        "a listing of the own markers that failed is repeated after a pause", listed, held.listCalls[ownMarkers]);
    schedule.setNodeEpoch(6);
    for (uint32_t i = 0; i < 4; ++i) tick();
    KJ_REQUIRE(held.listCalls[ownMarkers] > listed, "the first listing of another epoch does not wait for that pause");
  }

  // A shard that leaves names the epoch it was held at, and what that epoch had on this node goes with it: its alarms,
  // and the objects' right to confirm. What the node serves at a later epoch stays.
  static void shardLeaves() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-shard-leaves-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    kj::HttpHeaderTable::Builder builder;
    auto ifNoneMatch = builder.add("If-None-Match");
    auto table = builder.build();
    HeldStore store(*table, ifNoneMatch);
    auto listener = io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
    kj::HttpServer server(timer, *table, store);
    auto listening = server.listenHttp(*listener).eagerlyEvaluate(nullptr);
    ObjectStoreConfig config;
    config.bucket = "b";
    config.endpoint = "http://127.0.0.1:" + std::to_string(listener->getPort());
    config.accessKey = "test-only";
    config.secretKey = "test-only";
    MembershipView membership;
    membership.epoch = "9";
    membership.conditionalPutAtomic = "true";
    std::unique_ptr<DurableShards> shards;
    DurableLogPort port({"node", "instance", temp, {}}, config, timer, membership, {}, {});
    duringLog(port, [](DurableLog& log) { return log.setNodeEpoch(9); }).wait(io.waitScope);
    AlarmSchedule schedule({.config = {}, .objectStore = false}, {}, io.provider->getNetwork(), timer, membership, {});
    schedule.setAlarmTakeoverHook({}, {}, {}, {}, [&](const std::string& ns, uint32_t shard) {
      return shards->heldShardEpoch(ns, shard);
    });
    port.listen({
        .shardLost = [&](const std::string& ns, uint32_t shard, uint64_t through) { shards->fenceOwner(ns, shard, through); },
        .objectChanged = [&](const DurableLogPort::ObjectNews& news) {
          if (news.alarmAtUnixMs) schedule.alarmReported(news.object, 0, *news.alarmAtUnixMs);
        }});
    shards = std::make_unique<DurableShards>(DurableShards::Settings{"node"}, config,
        io.provider->getNetwork(), timer, membership, [] { return false; });

    using Gone = std::tuple<uint32_t, uint64_t, std::string>;
    std::vector<Gone> gone;
    shards->onShardGone([&](const std::string& ns, uint32_t shard, uint64_t shardEpoch, const std::string& reason) {
      gone.emplace_back(shard, shardEpoch, reason);
      port.shardGone(ns, shard, shardEpoch, reason, schedule.shardGone(ns, shard));
    });
    shards->onEpochLearned([&](const std::string& ns, uint32_t shard, uint64_t shardEpoch,
        std::shared_ptr<const ObjectResponse> predecessor) {
      port.shardEpochLearned(ns, shard, shardEpoch, std::move(predecessor));
    });
    const auto settle = [&] { DurableLogChannelTest::settle(port, io.waitScope); };

    const std::string ns(64, 'a');
    // The node takes the shard and serves one object of it, which has an alarm. What this gives is the log's.
    const auto take = [&](uint32_t shard) -> DurableLog::Object& {
      const auto route = shards->accept(ns, shard, 0, "peer").wait(io.waitScope);
      KJ_REQUIRE(route.kind == ShardRoute::Kind::LOCAL && route.epoch == 1, route.code.c_str(), route.reason.c_str());
      char id[65];
      snprintf(id, sizeof(id), "%064x", shard + 1);
      auto& object = onLog(port, [&](DurableLog& log) -> DurableLog::Object& {
        const auto name = durableHostName(ns, id, 1);
        auto& object = log.objects[name];
        log.locate(object, ns, id, 1);
        object.objectName = name;
        object.state = DurableLog::ObjectState::LOCAL;
        object.shard = shard;
        object.shardEpoch = route.epoch;
        log.alarmReported(name, 0, UINT64_MAX / 2);
        return object;
      });
      settle();
      KJ_REQUIRE(schedule.alarms.contains(ns + "/" + id + "/0"));
      return object;
    };

    { // The log finds that another node owns the shard.
      auto& object = take(0);
      KJ_REQUIRE(schedule.alarms.size() == 1);
      onLog(port, [&](DurableLog& log) {
        log.fenceOwner(ns, 0, 1, "another node owns the shard", true);
        KJ_REQUIRE(object.state == DurableLog::ObjectState::GONE && log.ownerFenced(ns, 0, 1), "the log refuses at once");
        log.alarmReported(object.objectName, 0, UINT64_MAX / 3);  // The process does not know of it yet.
      });
      KJ_REQUIRE(gone.empty() && shards->holds(ns, 0), "the rest of the node learns of it in a turn of its own");
      settle();
      KJ_REQUIRE(gone == std::vector<Gone>({{0, 1, "fenced"}}) && !shards->holds(ns, 0));
      KJ_REQUIRE(schedule.alarms.empty(), "the alarms of the shard are the new owner's");
      onLog(port, [&](DurableLog& log) { log.alarmReported(object.objectName, 0, UINT64_MAX / 2); });
      settle();
      KJ_REQUIRE(schedule.alarms.empty(), "a late report brings none of them back");
      onLog(port, [&](DurableLog& log) {
        KJ_REQUIRE(!log.ownerFenced(ns, 0, 2), "the node may take the shard again");
        log.fenceOwner(ns, 0, 1, "another node owns the shard", true);
      });
      settle();
      KJ_REQUIRE(gone.size() == 1);
    }
    { // The word about an epoch arrives when the node serves the object at the next one already.
      gone.clear();
      auto& object = take(1);
      onLog(port, [&](DurableLog&) { object.shardEpoch = 2; });
      port.shardGone(ns, 1, 1, "late", 0);
      onLog(port, [&](DurableLog& log) {
        KJ_REQUIRE(object.state == DurableLog::ObjectState::LOCAL && log.ownerFenced(ns, 1, 1) && !log.ownerFenced(ns, 1, 2));
      });
      shards->fenceOwner(ns, 1, 0);
      KJ_REQUIRE(gone.empty() && shards->holds(ns, 1) && schedule.alarms.size() == 1);
    }
    { // The membership is lost: every shard goes, nothing is written.
      auto& object = take(2);
      KJ_REQUIRE(shards->dropAll("dropped") == 2);
      KJ_REQUIRE(gone == std::vector<Gone>({{1, 1, "dropped"}, {2, 1, "dropped"}}));
      settle();
      KJ_REQUIRE(onLog(port, [&](DurableLog&) { return object.state; }) == DurableLog::ObjectState::GONE &&
          schedule.alarms.empty());
    }
    { // The node drains.
      gone.clear();
      take(3);
      KJ_REQUIRE(shards->releaseAll(1e18).wait(io.waitScope).written == 1);
      KJ_REQUIRE(gone == std::vector<Gone>({{3, 1, "released"}}) && schedule.alarms.empty());
      KJ_REQUIRE(store.objects.contains(shardReleasedKey(ns, 3, 1)));
      gone.clear();
      take(4);
      KJ_REQUIRE(shards->releaseAll(0).wait(io.waitScope).failed == 1);
      KJ_REQUIRE(gone == std::vector<Gone>({{4, 1, "released-deadline"}}) && schedule.alarms.empty());
      KJ_REQUIRE(!store.objects.contains(shardReleasedKey(ns, 4, 1)));
    }
    { // What the node learns of a shard's owner, the log knows after it and does not forget.
      MembershipView others;
      others.epoch = "12";
      others.conditionalPutAtomic = "true";
      DurableShards other({"other"}, config, io.provider->getNetwork(), timer, others, [] { return false; });
      KJ_REQUIRE(other.accept(ns, 5, 0, "node").wait(io.waitScope).epoch == 1);
      Member member;
      member.id = "other"; member.epoch = "12"; member.durableProcesses = 1;
      membership.members["other"] = member;
      KJ_REQUIRE(shards->route(ns, 5).wait(io.waitScope).kind == ShardRoute::Kind::FORWARD);
      onLog(port, [&](DurableLog& log) {
        KJ_REQUIRE(log.knownEpoch(ns, 4) == 2 && log.knownEpoch(ns, 5) == 1 && log.knownEpoch(ns, 6) == 0,
            "the epoch at which this node gave shard 4 up is over");
      });
      shards->dropAll("dropped");
      KJ_REQUIRE(shards->knownShardEpoch(ns, 5) == 0);
      onLog(port, [&](DurableLog& log) {
        log.shardEpochLearned(ns, 5, 3);
        log.shardEpochLearned(ns, 5, 2);
        KJ_REQUIRE(log.knownEpoch(ns, 5) == 3);
        log.fenceOwner(ns, 5, 3, "test", false);
        KJ_REQUIRE(log.knownEpoch(ns, 5) == 4);
      });
      // Until the namespace is gone from the catalog. One that the catalog has never had is too new for it.
      const std::string another(64, 'b'), newer(64, 'c');
      const auto catalog = [&](std::vector<std::string> namespaces) {
        auto owners = std::make_shared<DeploymentState::NamespaceOwners>();
        for (auto& id : namespaces) owners->emplace(id, DeploymentState::NamespaceOwner{.tenant = "tenant"});
        for (int i = 0; i < 200; ++i) owners->emplace(std::to_string(i), DeploymentState::NamespaceOwner{});
        port.setCatalog({std::move(owners), {}});
      };
      for (const auto& id : {ns, another, newer})
        for (uint32_t shard : {0u, 7u, 1023u}) port.shardEpochLearned(id, shard, 8, {});
      catalog({ns, another});
      catalog({another});
      onLog(port, [](DurableLog&) {});
      catalog({ns, another});
      onLog(port, [](DurableLog&) {});
      catalog({another});
      onLog(port, [](DurableLog&) {});
      duringLog(port, [](DurableLog& log) { return log.timer.afterDelay(5 * kj::MILLISECONDS); }).wait(io.waitScope);
      onLog(port, [&](DurableLog& log) {
        for (uint32_t shard : {0u, 7u, 1023u})
          KJ_REQUIRE(log.knownEpoch(ns, shard) < 8 && log.knownEpoch(another, shard) == 8 && log.knownEpoch(newer, shard) == 8);
        KJ_REQUIRE(log.knownEpoch(ns, 5) == 4, "a fence stays");
      });
    }
  }

  // The log learns of a newer epoch of the node as a command. What is asked after it waits until the log writes under
  // the newest one, an epoch that was passed by leaves no file, and a change that fails ends the log and not only itself.
  static void epochCommand() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-epoch-command-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    ObjectStoreConfig store;
    store.backend = "directory";
    store.directory = std::filesystem::path(temp) / "store";
    store.endpoint = "unused";
    MembershipView membership;
    DurableLogPort port({"node", "instance", temp, {}}, store, io.provider->getTimer(), membership, {}, {});
    std::vector<uint64_t> written;
    port.listen({.epochWritten = [&](uint64_t epoch) { written.push_back(epoch); }});
    port.start(1).wait(io.waitScope);
    KJ_REQUIRE(onLog(port, [](DurableLog& log) { return log.nodeEpoch; }) == 1);
    auto running = port.run().eagerlyEvaluate(nullptr);

    kj::Promise<void> opening = nullptr;  // the log's
    std::future<void> asked;
    onLog(port, [&](DurableLog&) {
      // They wait behind this one and are delivered in one turn.
      for (uint64_t epoch: {2, 3, 4}) port.setNodeEpoch(epoch);
      asked = laterOnLog(port, [&](DurableLog& log) {
        KJ_REQUIRE(log.registeredEpoch == 4 && log.nodeEpoch == 1 && log.epochChanging,
            "the log is still changing to the first of them");
        opening = log.openObject({std::string(64, 'a'), std::string(64, '1'), "", 1, 1, 0}, false)
            .then([&log](DurableLog::ObjectReady) {
          KJ_REQUIRE(log.nodeEpoch == 4, "an object opened after the command is opened under the newest epoch");
        });
      });
    });
    asked.get();
    duringLog(port, [&](DurableLog&) { return kj::mv(opening); }).wait(io.waitScope);
    KJ_REQUIRE(written == std::vector<uint64_t>({1, 2, 4}) &&
        !std::filesystem::exists(onLog(port, [](DurableLog& log) { return log.logDirectory(); }) / (std::string(19, '0') + "3.log")));

    KJ_REQUIRE(!running.poll(io.waitScope));
    onLog(port, [&](DurableLog& log) { log.records.emplace(1, std::make_shared<const std::string>("not a record")); });
    port.setNodeEpoch(5);
    const auto failed = kj::runCatchingExceptions([&] { running.wait(io.waitScope); });
    KJ_REQUIRE(KJ_ASSERT_NONNULL(failed).getDescription().contains("a local record cannot be decoded"));
  }

  // At most one word about an object waits for the node at one ownership of it, however much happens to the object.
  static void objectNews() {
    auto io = kj::setupAsyncIo();
    MembershipView membership;
    DurableLogPort port({.config = {}, .objectStore = false}, {}, io.provider->getTimer(), membership, {}, {});
    std::vector<DurableLogPort::ObjectNews> heard;
    port.listen({.objectChanged = [&](const DurableLogPort::ObjectNews& news) { heard.push_back(news); }});
    onLog(port, [&](DurableLog& log) {
      auto& object = log.objects["host"];
      object.objectName = "host"; object.namespaceId = "namespace"; object.objectId = "object"; object.tenant = "tenant";
      object.dataEpoch = 3; object.shardEpoch = 7; object.shard = 2;
      object.state = DurableLog::ObjectState::LOCAL;
      const auto before = log.identityOf(object);
      log.alarmReported("host", 0, 100);
      log.facetDeletedHook(before, 4);
      log.actorResetHook(before, "FIRST");
      log.facetDeletedHook(before, 5);
      log.setState(object, DurableLog::ObjectState::REPAIR);
      log.actorResetHook(before, "SECOND");
      log.alarmReported("host", 0, 0);
      object.shardEpoch = 8;
      log.alarmReported("host", 0, 200);
    });
    KJ_REQUIRE(heard.empty() && port.shared.news.size() == 2);
    io.waitScope.poll();
    KJ_REQUIRE(heard.size() == 2 && port.shared.news.empty());
    KJ_REQUIRE(heard[0].object.shardEpoch == 7 && heard[0].object.shard == 2 && heard[0].object.tenant == "tenant");
    KJ_REQUIRE(heard[0].deletedFacets == std::set<uint32_t>({4, 5}) && heard[0].reset == "SECOND" &&
        heard[0].alarmAtUnixMs == 0 && heard[0].local == false);
    KJ_REQUIRE(heard[1].object.shardEpoch == 8 && heard[1].alarmAtUnixMs == 200 && !heard[1].reset &&
        heard[1].deletedFacets.empty());
    onLog(port, [&](DurableLog& log) { log.alarmReported("host", 0, 300); });
    io.waitScope.poll();
    KJ_REQUIRE(heard.size() == 3 && heard[2].alarmAtUnixMs == 300);
  }

  // The release of the shards rests on the log having stopped: its answer comes after it, or "no answer" does in time.
  static void boundedStop() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-bounded-stop-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    kj::TimerImpl clock(kj::origin<kj::TimePoint>());
    ObjectStoreConfig store;
    store.backend = "directory";
    store.directory = std::filesystem::path(temp) / "store";
    store.endpoint = "unused";
    MembershipView membership;
    const auto port = [&](const char* node) {
      auto made = kj::heap<DurableLogPort>(DurableLog::Settings{node, "instance", std::filesystem::path(temp) / node, {}},
          store, clock, membership, std::shared_ptr<NodeLease>(), DurableLog::Hooks{});
      made->start(1).wait(io.waitScope);
      return made;
    };
    const auto stopped = [](DurableLog& log) { return log.stopped; };
    {
      auto quiet = port("quiet");
      KJ_REQUIRE(quiet->stop(monotonicTimeMs()).wait(io.waitScope) && onLog(*quiet, stopped));
    }
    auto busy = port("busy");
    // A segment that is being put on the store and does not come back.
    onLog(*busy, [](DurableLog& log) { log.sealing = true; });
    auto stop = busy->stop(monotonicTimeMs() + 1000);
    KJ_REQUIRE(onLog(*busy, stopped) && !stop.poll(io.waitScope), "from here on nothing is confirmed");
    const auto advance = [&](uint32_t ms) { clock.advanceTo(clock.now() + ms * kj::MILLISECONDS); io.waitScope.poll(); };
    advance(10000);
    KJ_REQUIRE(!stop.poll(io.waitScope), "the flush has its time after the sealing's");
    advance(1001);
    KJ_REQUIRE(!stop.wait(io.waitScope), "there is no answer, and that is the answer");
    // The log's own stop was not given up with the question.
    busy->end.ask<void>(busy->shared.toLog, [](LogSide& side) {
      side.log.sealing = false;
      return KJ_ASSERT_NONNULL(side.stopping).addBranch();
    }).wait(io.waitScope);
    KJ_REQUIRE(onLog(*busy, [](DurableLog& log) { return log.sealDrainDeadlineMs; }) > 0);

    // The end of a process that the log does not come to the end of.
    auto reading = port("reading");
    reading->shared.toLog->send([](LogSide& side) { ++side.ending; });
    stop = reading->stop(monotonicTimeMs());
    advance(9000);
    KJ_REQUIRE(!stop.poll(io.waitScope));
    advance(1001);
    KJ_REQUIRE(!stop.wait(io.waitScope) && !onLog(*reading, stopped), "the stop went past the end of a process");

    // A second stop waits for the first one, which waits for the end of a process.
    auto twice = port("twice");
    twice->shared.toLog->send([](LogSide& side) { ++side.ending; });
    auto once = twice->stop(monotonicTimeMs() + 60000), again = twice->stop(monotonicTimeMs() + 60000);
    KJ_REQUIRE(!once.poll(io.waitScope) && !again.poll(io.waitScope) && !onLog(*twice, stopped));
    twice->shared.toLog->send([](LogSide& side) {
      if (--side.ending == 0) KJ_IF_SOME(waiting, side.allEnded) waiting->fulfill();
    });
    KJ_REQUIRE(once.wait(io.waitScope) && again.wait(io.waitScope) && onLog(*twice, stopped));
  }

  // The lease of a membership epoch, by the tracker alone. TTL 5 s, interval 1 s.
  static void leaseTracker() {
    using V = LeaseTracker::Verdict;
    {
      LeaseTracker lease(5000, 1000);
      lease.begin(7);
      // Before its first success an epoch holds nothing, and nothing is fenced by asking.
      KJ_REQUIRE(lease.judge(7, 0).verdict == V::NOT_HELD && !lease.fenced(7));
      const auto first = lease.sent(7, 0, 0);
      KJ_REQUIRE(first != 0 && lease.judge(7, 10).verdict == V::WAIT && lease.judge(7, 10).untilMs == 1000);
      KJ_REQUIRE(lease.settled(first, true, 20));
      const auto held = lease.judge(7, 4999.9);
      KJ_REQUIRE(held.verdict == V::HELD && held.untilMs == 5000);
      // At S + T exactly the slot on the TTL (5000) has come and not gone out: that slot's own window, to 6000, is
      // all that is left; at its end, with nothing in flight, expired and fenced for good.
      const auto last = lease.judge(7, 5000);
      KJ_REQUIRE(last.verdict == V::WAIT && last.untilMs == 6000 && !lease.fenced(7));
      KJ_REQUIRE(lease.judge(7, 6000).verdict == V::EXPIRED && lease.fenced(7));
      KJ_REQUIRE(lease.sent(7, 6001, 5000) == 0, "a fenced epoch sends no heartbeat");
      KJ_REQUIRE(lease.judge(7, 6002).verdict == V::EXPIRED);
    }
    // Case 3: a boundary heartbeat in flight -- in time (renews), failed, successful after its end.
    for (const auto outcome : {"in-time", "failed", "after-end"}) {
      LeaseTracker lease(5000, 1000);
      lease.begin(8);
      KJ_REQUIRE(lease.settled(lease.sent(8, 0, 0), true, 5));
      for (double slot = 1000; slot < 5000; slot += 1000) lease.settled(lease.sent(8, slot, slot), false, slot + 900);
      // The slot on the TTL itself goes out a little late: its end stays slot + I.
      const auto boundary = lease.sent(8, 5000.2, 5000);
      const auto wait = lease.judge(8, 5000.5);
      KJ_REQUIRE(wait.verdict == V::WAIT && wait.untilMs == 6000, outcome);
      if (std::string_view(outcome) == "in-time") {
        KJ_REQUIRE(lease.settled(boundary, true, 5500));
        const auto renewed = lease.judge(8, 10000.1);
        KJ_REQUIRE(renewed.verdict == V::HELD && std::abs(renewed.untilMs - 10000.2) < 1e-6, outcome, renewed.untilMs);
        // The next slot on the TTL from the new D (10000) has come but not gone out: its window to 11000 is left.
        KJ_REQUIRE(lease.judge(8, 10000.2).verdict == V::WAIT && lease.judge(8, 11000).verdict == V::EXPIRED, outcome);
      } else if (std::string_view(outcome) == "failed") {
        KJ_REQUIRE(!lease.settled(boundary, false, 5500));
        KJ_REQUIRE(lease.judge(8, 5500).verdict == V::EXPIRED, outcome);
      } else {
        // Its end passed while it was in flight: no WAIT past 6000, and the success handled later renews nothing.
        KJ_REQUIRE(lease.judge(8, 6000).verdict == V::EXPIRED, outcome);
        KJ_REQUIRE(!lease.settled(boundary, true, 6000.1) && lease.lateSuccesses == 1, outcome);
        KJ_REQUIRE(lease.judge(8, 6001).verdict == V::EXPIRED, outcome);
      }
    }
    {
      // A heartbeat sent after the stall, for a slot beyond D + T, never holds an answer back, and its success after
      // the lapse does not revive the epoch.
      LeaseTracker lease(5000, 1000);
      lease.begin(9);
      KJ_REQUIRE(lease.settled(lease.sent(9, 0, 0), true, 1));
      const auto late = lease.sent(9, 9000, 9000);
      KJ_REQUIRE(late != 0 && !lease.settled(late, true, 9100) && lease.fenced(9));
      KJ_REQUIRE(lease.judge(9, 9200).verdict == V::EXPIRED);
    }
    {
      // Out of order: a newer success first; the older one handled after its end moves nothing back, and an old
      // failure does not expire an epoch that a newer heartbeat renewed.
      LeaseTracker lease(5000, 1000);
      lease.begin(10);
      KJ_REQUIRE(lease.settled(lease.sent(10, 0, 0), true, 1));
      const auto older = lease.sent(10, 1000, 1000), newer = lease.sent(10, 2000, 2000);
      KJ_REQUIRE(lease.settled(newer, true, 2050));
      // Times only go forward here (a reading that goes back fences, see below): S stays 2000, so held until 7000.
      KJ_REQUIRE(!lease.settled(older, true, 2060) && lease.judge(10, 2070).untilMs == 7000);
      const auto third = lease.sent(10, 3000, 3000), fourth = lease.sent(10, 4000, 4000);
      KJ_REQUIRE(lease.settled(fourth, true, 4010) && !lease.settled(third, false, 4020));
      KJ_REQUIRE(lease.judge(10, 8999).verdict == V::HELD && lease.judge(10, 9000).verdict == V::WAIT);
      KJ_REQUIRE(lease.judge(10, 10000).verdict == V::EXPIRED);
    }
    {
      // A heartbeat whose request was abandoned holds nothing back any more; a given-up PUT that reaches the store
      // later has no callback here at all.
      LeaseTracker lease(5000, 1000);
      lease.begin(11);
      KJ_REQUIRE(lease.settled(lease.sent(11, 0, 0), true, 1));
      const auto abandoned = lease.sent(11, 5000, 5000);
      KJ_REQUIRE(lease.judge(11, 5100).verdict == V::WAIT);
      lease.forget(abandoned);
      KJ_REQUIRE(lease.judge(11, 5200).verdict == V::EXPIRED);
    }
    {
      // Case 4: after a new epoch is registered, the old epoch's answers and fences touch nothing of it.
      LeaseTracker lease(5000, 1000);
      lease.begin(12);
      KJ_REQUIRE(lease.settled(lease.sent(12, 0, 0), true, 1));
      // In flight, and still within its own end, when the next epoch is registered: its success is the old epoch's.
      const auto old = lease.sent(12, 4500, 4500);
      lease.begin(13);
      KJ_REQUIRE(!lease.settled(old, true, 4700) && lease.judge(13, 4701).verdict == V::NOT_HELD && !lease.fenced(13));
      lease.fence(12, "late");
      KJ_REQUIRE(lease.judge(12, 4702).verdict == V::EXPIRED && !lease.fenced(13));
      KJ_REQUIRE(lease.settled(lease.sent(13, 4703, 4703), true, 4704) && lease.judge(13, 4705).verdict == V::HELD);
    }
    {
      // The slot on the TTL after two failed heartbeats, with the production default (TTL 15 s, interval 5 s) and the
      // conversions writeHeartbeat makes: the epoch's first heartbeat takes its send reading as its slot, every later
      // one the renewing slot plus the cadence's own distance (cadenceSlot), so the slot on the TTL is exactly D + T
      // while S, a send reading, is a little later. Neither the moment between S + T and that heartbeat going out, nor
      // the heartbeat in flight, may expire the epoch (report problem A).
      LeaseTracker lease(15000, 5000);
      lease.begin(1);
      KJ_REQUIRE(lease.settled(lease.sent(1, 1000.300, 1000.300), true, 1000.400));
      KJ_REQUIRE(lease.settled(lease.sent(1, 6000.904, lease.cadenceSlot(5000)), true, 6001.000));  // D 6000.300, S 6000.904
      KJ_REQUIRE(!lease.settled(lease.sent(1, 11000.801, lease.cadenceSlot(5000)), false, 11010));
      KJ_REQUIRE(!lease.settled(lease.sent(1, 16000.502, lease.cadenceSlot(10000)), false, 16010));
      // S + T = 21000.904: the slot on the TTL (21000.300) has come, its heartbeat not gone out yet.
      const auto waiting = lease.judge(1, 21000.950);
      KJ_REQUIRE(waiting.verdict == V::WAIT && std::abs(waiting.untilMs - 26000.300) < 1e-6, waiting.untilMs);
      const auto boundary = lease.sent(1, 21001.200, lease.cadenceSlot(15000));
      KJ_REQUIRE(boundary != 0 && lease.judge(1, 21001.500).verdict == V::WAIT);
      KJ_REQUIRE(lease.settled(boundary, true, 21050) && lease.judge(1, 26000).verdict == V::HELD && !lease.fenced(1));
      // The same heartbeat never sent: the epoch expires at that slot's end, not before.
      LeaseTracker silent(15000, 5000);
      silent.begin(2);
      KJ_REQUIRE(silent.settled(silent.sent(2, 1000.300, 1000.300), true, 1000.400));
      KJ_REQUIRE(silent.judge(2, 16000.299).verdict == V::HELD && silent.judge(2, 16000.400).verdict == V::WAIT);
      KJ_REQUIRE(silent.judge(2, 21000.299).verdict == V::WAIT && silent.judge(2, 21000.300).verdict == V::EXPIRED);
    }
    {
      // slotFor, the computation writeHeartbeat uses, with jittered readings: the renewing heartbeat's send reading is
      // 0.604 ms after its slot and the one on the TTL is read 0.890 ms late, the one later than the other. Its slot
      // must still be D + T exactly (a slot from the readings, sent - late, lands 0.006 ms past it and never qualifies).
      LeaseTracker lease(15000, 5000);
      lease.begin(3);
      KJ_REQUIRE(lease.slotFor(true, 1000.300, 0.000, 0) == 1000.300, "an epoch's first heartbeat takes its reading");
      KJ_REQUIRE(lease.settled(lease.sent(3, 1000.300, lease.slotFor(false, 1000.300, 0, 0)), true, 1000.400));
      KJ_REQUIRE(lease.settled(lease.sent(3, 6000.904, lease.slotFor(true, 6000.904, 0.600, 5000)), true, 6001.000));
      // The distances are counted from the renewing heartbeat's own slot (writeHeartbeat: due - lastHeartbeatOkDue).
      KJ_REQUIRE(!lease.settled(lease.sent(3, 11000.801, lease.slotFor(true, 11000.801, 0.497, 5000)), false, 11010));
      KJ_REQUIRE(!lease.settled(lease.sent(3, 16000.950, lease.slotFor(true, 16000.950, 0.646, 10000)), false, 16010));
      const auto slot = lease.slotFor(true, 21001.200, 0.890, 15000);
      KJ_REQUIRE(std::abs(slot - 21000.300) < 1e-6, slot);
      const auto boundary = lease.sent(3, 21001.200, slot);
      KJ_REQUIRE(lease.judge(3, 21001.500).verdict == V::WAIT, "the heartbeat on the TTL must keep the answer back");
      KJ_REQUIRE(lease.settled(boundary, true, 21050) && lease.judge(3, 26000).verdict == V::HELD);
    }
    {
      // A clock that cannot be read, or goes back, fences.
      LeaseTracker unread(5000, 1000), back(5000, 1000);
      unread.begin(1);
      KJ_REQUIRE(unread.settled(unread.sent(1, 0, 0), true, 1));
      KJ_REQUIRE(unread.judge(1, -1).verdict == V::EXPIRED && unread.fenced(1));
      back.begin(1);
      KJ_REQUIRE(back.settled(back.sent(1, 100, 100), true, 101) && back.judge(1, 200).verdict == V::HELD);
      KJ_REQUIRE(back.judge(1, 150).verdict == V::EXPIRED && back.fenced(1));
    }
  }

  // The lease clock of a test: the real one, moved ahead by as much as the test wants. `read`, if set, runs inside
  // each reading, which is inside the lease's lock.
  struct LeaseTestClock {
    static inline double ahead = 0, last = 0;
    static inline std::function<void()> read;
    static double now() {
      if (read) read();
      return last = leaseClockMs() + ahead;
    }
  };

  // The confirmation path of the real log, with the real lease on a clock that a test moves. The log has no peers, so
  // each record is confirmed by the local flush (the path that can block on a slow disk).
  static void leaseConfirm(const char* scenario) {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-lease-test-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    // The event loop's timer never moves here: what decides is the lease clock read at each confirmation (case 5).
    kj::TimerImpl clock(kj::origin<kj::TimePoint>());
    ObjectStoreConfig store;
    store.backend = "directory";
    store.directory = temp;
    store.endpoint = "unused";
    MembershipView membership;
    const std::string_view name(scenario);
    // The membership's current epoch; "old-epoch": it registered epoch 2 while this log still writes under 1.
    membership.epoch = name == "old-epoch" ? "2" : "1";
    DurableLog log({"node", "instance", temp, {}}, store, io.provider->getNetwork(), clock, *io.lowLevelProvider,
        membership, {});
    log.settings.config.peers = 0;
    log.setNodeEpoch(1).wait(io.waitScope);
    KJ_REQUIRE(!log.logAppendFailed, "the test log could not be opened");
    using Clock = LeaseTestClock;
    const double ttl = 60000, interval = 1000;
    // Past the TTL and past the end of the last heartbeat that could still have renewed the lease.
    const double ended = ttl + 2 * interval;
    auto lease = std::make_shared<NodeLease>(ttl, interval, &Clock::now);
    const uint64_t current = name == "old-epoch" ? 2 : 1;
    lease->begin(current);
    const auto start = leaseClockMs();
    if (name != "not-held") KJ_REQUIRE(lease->settled(lease->sent(current, false, 0, 0), true));
    // The last heartbeat within the TTL is in flight, and the TTL is over: the lease waits for it.
    uint64_t beat = 0;
    const auto waitForHeartbeat = [&]() {
      Clock::ahead = ttl + interval / 2;
      beat = lease->sent(current, true, 0, ttl);
      KJ_REQUIRE(beat != 0 && lease->judge(current).verdict == LeaseTracker::Verdict::WAIT);
    };
    uint32_t lost = 0;
    uint64_t lostEpoch = 0;
    bool throwAfterAppend = name == "completion-error";
    Clock::read = [&]() {
      if (throwAfterAppend && log.appendedSeq == 1) {
        throwAfterAppend = false;
        KJ_FAIL_REQUIRE("fixture failed the first post-append lease check");
      }
    };
    KJ_DEFER(Clock::read = {});
    log.setLease(lease, [&](uint64_t epoch) { ++lost; lostEpoch = epoch; });
    const int peer = attachChannel(log, "d0", 1);
    auto& channel = log.channels.at("d0");
    const auto ns = std::string(64, '1'), id = std::string(64, '3');
    const auto host = durableHostName(ns, id, 1);
    auto& object = log.objects[host];
    log.locate(object, ns, id, 1);
    object.objectName = host;
    object.state = DurableLog::ObjectState::LOCAL;
    object.shardEpoch = 1;
    std::filesystem::create_directories(object.positionPath(temp).parent_path());
    auto take = [&](uint64_t request) {
      LogRecord record;
      record.kind = LogRecordKind::RESET;
      record.objectName = host;
      record.storageId = object.storageId;
      record.dataEpoch = 1;
      log.takeRecord(channel, std::move(record), request);
      io.waitScope.poll();
    };
    // Every TO_ACK the log wrote to the durable process so far: request -> status.
    std::map<uint64_t, uint8_t> acks;
    auto answers = [&]() {
      log.waitForLogWrites().wait(io.waitScope);
      io.waitScope.poll();
      char buffer[4096];
      std::string bytes;
      for (ssize_t n; (n = ::recv(peer, buffer, sizeof buffer, MSG_DONTWAIT)) > 0;) bytes.append(buffer, size_t(n));
      for (size_t at = 0; at + 4 <= bytes.size();) {
        uint32_t size = 0;
        std::memcpy(&size, bytes.data() + at, 4);
        const auto* message = reinterpret_cast<const unsigned char*>(bytes.data() + at + 4);
        if (size == 10 && message[0] == 1) {
          uint64_t request = 0;
          std::memcpy(&request, message + 1, 8);
          acks[request] = message[9];
        }
        at += 4 + size;
      }
      return acks;
    };
    const auto confirmed = [&]() { return log.confirmations; };
    // What a reservation of the object says. The channel of this log has no process, so it is never granted.
    const auto reserved = [&]() {
      return log.reserveObject({ns, id, "", 1, 1, object.shard}, "d0", 1).code;
    };
    if (name == "held") {
      take(41);
      KJ_REQUIRE(answers().at(41) == 0 && confirmed() == 1 && lost == 0, "a held lease confirms");
      KJ_REQUIRE(reserved() == "STORAGE_UNAVAILABLE", "a held lease lets a reservation pass on to the process");
    } else if (name == "expired" || name == "stale-timer") {
      // The lease ends by the lease clock while the event loop's timer still reads its origin.
      Clock::ahead = ended;
      KJ_REQUIRE(clock.now() == kj::origin<kj::TimePoint>());
      const auto before = log.nextSeq;
      take(42);
      KJ_REQUIRE(answers().at(42) == 1 && confirmed() == 0 && log.nextSeq == before && lost == 1,
          "an expired lease refuses the record before it enters the log");
      KJ_REQUIRE(lease->summary(1).closed && log.leaseRefusals == 1 && lostEpoch == 1);
      KJ_REQUIRE(reserved() == "DO_OWNER_EXPIRED", "no request may be sent under a lease that ended");
      if (name == "stale-timer") {
        // Case 5: what was judged is a fresh reading of the lease clock, past the TTL, not the event loop's time.
        KJ_REQUIRE(Clock::last - start >= ended && std::abs(leaseClockMs() + Clock::ahead - Clock::last) < 5000 &&
            clock.now() == kj::origin<kj::TimePoint>(), Clock::last - start);
      }
      // Closed: later records of the epoch are refused as well, and its end is not announced again.
      take(43);
      KJ_REQUIRE(answers().at(43) == 1 && confirmed() == 0 && lost == 1);
    } else if (name == "slow-flush" || name == "closed-elsewhere" || name == "stopped") {
      // Case 2: the lease ends during the local flush. Taken while held; judged again after the flush, the
      // confirmation is refused (a check only before the flush would have confirmed it). "closed-elsewhere": by the
      // clock it would still be held, but the membership closed it meanwhile and this log has not heard of that.
      // "stopped": the log was told to stop meanwhile. The record stays in the log, and nobody is answered.
      const auto trigger = std::filesystem::path(temp) / "slow-flush";
      { std::ofstream out(trigger); out << "300"; }
      log.slowFlushForTest = trigger.string();
      take(44);
      auto flushed = log.waitForLogWrites();
      io.provider->getTimer().afterDelay(20 * kj::MILLISECONDS).wait(io.waitScope);
      KJ_REQUIRE(!flushed.poll(io.waitScope) && log.inFlight.contains(1) && confirmed() == 0,
          "the main loop's timer runs while the output gate waits for the log worker");
      kj::Promise<void> stopping = nullptr;
      if (name == "slow-flush") Clock::ahead = ended;
      else if (name == "stopped") stopping = log.stop(monotonicTimeMs());
      else lease->close(1, "the membership gave the epoch up");
      flushed.wait(io.waitScope);
      KJ_REQUIRE(!std::filesystem::exists(trigger), "the slow flush did not run");
      if (name == "stopped") {
        stopping.wait(io.waitScope);
        KJ_REQUIRE(!answers().contains(44) && confirmed() == 0 && lost == 0 && log.isolated.empty() &&
            log.flushedSeq == 1, "a log that has stopped confirms nothing");
        log.closeChannel("d0");
        return;
      }
      KJ_REQUIRE(answers().at(44) == 1 && confirmed() == 0 && lost == 1 && lease->summary(1).closed,
          "a lease that ended during the local flush must refuse the confirmation");
      KJ_REQUIRE(log.isolated.size() == 1 && log.inFlight.empty(), "the refused record is excluded like any other");
    } else if (name == "completion-error") {
      take(61);
      KJ_REQUIRE(!answers().contains(61) && !log.logWriting && !throwAfterAppend,
          "an error after I/O must release the batch slot");
      take(62);
      KJ_REQUIRE(answers().at(61) == 0 && answers().at(62) == 0 && confirmed() == 2,
          "a later batch progresses and confirms both writes");
    } else if (name == "rotate") {
      const auto original = log.logPath;
      const auto trigger = std::filesystem::path(temp) / "slow-flush";
      { std::ofstream out(trigger); out << "150"; }
      log.slowFlushForTest = trigger.string();
      take(51);
      take(52);
      auto rotation = log.setNodeEpoch(2);
      KJ_REQUIRE(!rotation.poll(io.waitScope) && log.nodeEpoch == 1,
          "the descriptor remains on the old epoch while any append is outstanding");
      rotation.wait(io.waitScope);
      KJ_REQUIRE(answers().at(51) == 1 && answers().at(52) == 1 && confirmed() == 0,
          "the old epoch's pending records could not acknowledge after rotation");
      KJ_REQUIRE(log.nextSeq == 0 && log.appendedSeq == 0 && log.flushedSeq == 0 && log.nodeEpoch == 2);
      const auto old = std::filesystem::file_size(original);
      KJ_REQUIRE(old > 0 && std::filesystem::file_size(log.logPath) == 0,
          "the old epoch drained and the new append file is empty");
      KJ_REQUIRE(log.earlierExcluded.at(1).size() == 2 && log.predecessorLogs.at(1).complete);
    } else if (name == "wait") {
      // A heartbeat in flight keeps the answer back; nothing is confirmed until it settles.
      waitForHeartbeat();
      take(45);
      take(0);  // an internal record (request 0) is held back by the same rule
      KJ_REQUIRE(!answers().contains(45) && confirmed() == 0 && log.inFlight.size() == 2 && log.leaseWaits >= 1);
      bool scheduled = false;
      KJ_IF_SOME(wake, clock.nextEvent()) { scheduled = wake > clock.now(); }
      KJ_REQUIRE(scheduled, "a WAIT schedules its own judgment at the heartbeat's end");
      KJ_REQUIRE(lease->settled(beat, true));
      log.leaseSettled();
      KJ_REQUIRE(answers().at(45) == 0 && confirmed() == 2 && log.inFlight.empty() && lost == 0);
    } else if (name == "wait-expired") {
      waitForHeartbeat();
      take(46);
      take(0);
      KJ_REQUIRE(!answers().contains(46) && confirmed() == 0);
      lease->settled(beat, false);
      log.leaseSettled();
      KJ_REQUIRE(answers().at(46) == 1 && confirmed() == 0 && log.inFlight.empty() && log.isolated.size() == 2 &&
          lost == 1, "a WAIT that ends in expiry refuses every record that waited, internal ones included");
    } else if (name == "old-epoch") {
      // Report problem B: after the membership expired epoch 1 and registered 2 (and may already hold shards for it),
      // a write still judged under 1 is refused. What the log announces names epoch 1, whose shards went when it
      // expired; the membership does nothing for it (membership-test.c++, lease-ended-event).
      take(47);
      KJ_REQUIRE(answers().at(47) == 1 && confirmed() == 0 && lost == 1 && lostEpoch == 1 && !lease->summary(2).closed,
          "an older epoch's refusal must not touch the membership's current epoch");
    } else if (name == "not-held") {
      // Report problem F: a current epoch whose first heartbeat has not renewed it yet refuses the write and gives up
      // nothing (the membership's own expiry check decides that epoch).
      take(48);
      take(49);
      KJ_REQUIRE(answers().at(48) == 1 && answers().at(49) == 1 && confirmed() == 0 && lost == 0 && !lease->summary(1).closed);
    } else {
      KJ_FAIL_REQUIRE("unknown lease scenario", scenario);
    }
    log.closeChannel("d0");
  }

  // A peer that answers a newer epoch's tail request raises its floor for the shard.
  // "raise": a verified newer epoch fences older appends; what was held stays and is answered; the sequence answered
  // stays below the refused record until the owner drops it. "unverified": numbers the store does not show raise
  // nothing, and the real newer owner still gets in. "old-ask": an older request lowers nothing.
  static void peerFence(const char* scenario) {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-peer-fence-test-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    kj::TimerImpl clock(kj::origin<kj::TimePoint>());
    ObjectStoreConfig store;
    store.backend = "directory";
    store.directory = temp;
    store.endpoint = "unused";
    const std::string_view name(scenario);
    const std::string ns(64, '1');
    auto objectName = [&](unsigned n) { return ns + "/" + std::string(63, '2') + char('0' + n); };
    MembershipView membership;
    membership.heldEpochs.insert("9");
    DurableLog log({"peer", "instance", temp, {}}, store, io.provider->getNetwork(), clock, *io.lowLevelProvider,
        membership, {});
    log.nodeEpoch = 9;
    auto epochObject = [&](uint32_t shard, uint64_t epoch, std::optional<uint32_t> bodyShard = std::nullopt) {
      ShardEpoch record;
      record.namespaceId = ns; record.shard = bodyShard.value_or(shard); record.epoch = epoch;
      record.nodeId = "node-3"; record.nodeEpoch = 7; record.dataEpoch = 1; record.reason = "timeout";
      record.instance = "i"; record.nonce = "n"; record.acquiredAtUnixMs = 1;
      // The directory backend has no create-if-absent: a plain put stands in for the owner's create.
      log.store->put(shardEpochKey(ns, shard, epoch), shardEpochJson(record)).wait(io.waitScope);
    };
    auto record = [&](uint64_t ownerEpoch, uint64_t seq, uint32_t shard, uint64_t shardEpoch, unsigned object) {
      LogRecord r;
      r.nodeEpoch = ownerEpoch; r.nodeSeq = seq; r.shard = shard; r.shardEpoch = shardEpoch;
      r.objectName = objectName(object); r.dataEpoch = 1; r.kind = LogRecordKind::RESET; r.txn = seq;
      return encodeLogRecord(r);
    };
    uint64_t stream = 0;
    KJ_REQUIRE(log.openIncoming("owner", 2, "old", "9", 1, stream).empty());
    auto append = [&](uint64_t seq, uint32_t shard, uint64_t shardEpoch, unsigned object = 1) {
      return log.appendIncoming(stream, frameRecords({record(2, seq, shard, shardEpoch, object)}));
    };
    auto ask = [&](uint64_t shardEpoch) {
      DurableTailAsk out;
      out.namespaceId = ns; out.shard = 1; out.shardEpoch = shardEpoch; out.ownerNodeId = "owner"; out.ownerNodeEpoch = 2;
      return out;
    };
    auto raise = [&](uint64_t shardEpoch) { log.raisePeerFence(ask(shardEpoch)).wait(io.waitScope); };
    if (name == "raise") {
      epochObject(1, 4);
      KJ_REQUIRE(append(1, 1, 3).refusal.empty());
      raise(4);
      KJ_REQUIRE(log.peerFenceRaises == 1 && log.knownEpoch(ns, 1) == 4, "a verified newer epoch raises the floor",
          log.peerFenceRaises, log.knownEpoch(ns, 1));
      // What was held before the raise stays, and the newer owner gets it.
      auto tail = log.tailFor(ask(4));
      KJ_REQUIRE(tail.refusal.empty() && tail.records.size() == 1 && tail.records[0].record.nodeSeq == 1,
          "the held record is answered after the raise", tail.refusal.c_str(), tail.records.size());
      const auto refused = append(2, 1, 3);
      KJ_REQUIRE(refused.refusal.starts_with("fenced") && refused.accepted == 1, "an older epoch's append is refused",
          refused.refusal.c_str(), refused.accepted);
      // A later record of another shard is held, but the answer stays below the refused one.
      const auto other = append(3, 2, 3, 2);
      KJ_REQUIRE(other.refusal.empty() && other.accepted == 1 && log.incoming.at(stream).held.contains(3),
          "the answer must not reach a refused record", other.accepted);
      const auto again = log.tailFor(ask(4));
      KJ_REQUIRE(again.records.size() == 1 && again.records[0].record.nodeSeq == 1, "the refused record is in no answer");
      // The owner drops it (it was never confirmed): the answer moves on.
      log.dropIncoming(stream, {2});
      KJ_REQUIRE(append(4, 2, 3, 2).accepted == 4, "after the drop the answer covers what is held");
      // The same epoch again checks nothing more; a record of the floor's epoch itself is taken.
      raise(4);
      KJ_REQUIRE(log.peerFenceChecks == 1);
      uint64_t newer = 0;
      KJ_REQUIRE(log.openIncoming("node-3", 7, "new", "9", 1, newer).empty());
      LogRecord r;
      r.nodeEpoch = 7; r.nodeSeq = 1; r.shard = 1; r.shardEpoch = 4; r.objectName = objectName(1); r.dataEpoch = 1;
      r.kind = LogRecordKind::RESET; r.txn = 1;
      const auto taken = log.appendIncoming(newer, frameRecords({encodeLogRecord(r)}));
      KJ_REQUIRE(taken.refusal.empty() && taken.accepted == 1, "the newer owner's records are taken", taken.refusal.c_str());
    } else if (name == "unverified") {
      KJ_REQUIRE(append(1, 1, 3).refusal.empty());
      // No object at that epoch: an arbitrarily high number raises nothing.
      raise(9);
      // An object at the key whose bytes name another shard is not that epoch either.
      epochObject(1, 8, 2);
      raise(8);
      KJ_REQUIRE(log.peerFenceRaises == 0 && log.peerFenceUnverified == 2 && log.knownEpoch(ns, 1) == 0 &&
          log.ownerFenceThrough.empty(), "an unverified epoch must not raise the floor", log.peerFenceRaises,
          log.knownEpoch(ns, 1));
      const auto still = append(2, 1, 3);
      KJ_REQUIRE(still.refusal.empty() && still.accepted == 2, "nothing is fenced by an unverified number", still.refusal.c_str());
      auto tail = log.tailFor(ask(4));
      KJ_REQUIRE(tail.refusal.empty() && tail.records.size() == 2, "the legitimate newer owner still gets its tail");
      // The real newer owner, whose epoch the store shows, raises it as usual.
      epochObject(1, 4);
      raise(4);
      KJ_REQUIRE(log.peerFenceRaises == 1 && log.knownEpoch(ns, 1) == 4);
    } else if (name == "old-ask") {
      epochObject(1, 3);
      epochObject(1, 5);
      raise(5);
      KJ_REQUIRE(log.knownEpoch(ns, 1) == 5);
      // An older (also real) epoch's request comes late: the floor stays where it is.
      raise(3);
      KJ_REQUIRE(log.knownEpoch(ns, 1) == 5 && log.ownerFenceThrough.at({ns, 1}) == 4,
          "an older request must not lower the floor", log.knownEpoch(ns, 1));
      auto tail = log.tailFor(ask(3));
      KJ_REQUIRE(!tail.refusal.empty(), "an older epoch gets no tail once a newer one asked");
      KJ_REQUIRE(append(1, 1, 4).refusal.starts_with("fenced"), "an append below the floor stays refused");
    } else if (name == "coalesce") {
      // The store does not show epoch 6 yet: requests of it meanwhile share one read, a failure is kept for a
      // second (answered at once, no read), and a background read raises the floor once the store shows it.
      auto first = log.raisePeerFence(ask(6));
      auto second = log.raisePeerFence(ask(6));
      first.wait(io.waitScope);
      second.wait(io.waitScope);
      KJ_REQUIRE(log.peerFenceChecks == 1 && log.peerFenceUnverified == 1 && log.knownEpoch(ns, 1) == 0,
          "concurrent requests of one epoch share one read", log.peerFenceChecks, log.peerFenceUnverified);
      raise(6);
      KJ_REQUIRE(log.peerFenceChecks == 1 && log.peerFenceUnverified == 1, "a failure is kept for a second");
      // The first background read, a second later, still finds nothing (the next is due two seconds after it).
      clock.advanceTo(clock.now() + 1001 * kj::MILLISECONDS);
      io.waitScope.poll();
      KJ_REQUIRE(log.peerFenceUnverified == 2 && log.knownEpoch(ns, 1) == 0, log.peerFenceUnverified);
      // Past the second, a request of the epoch reads again and fails again, but starts no second chain of rereads:
      // the store showing the epoch now, nothing reads it before the one chain's next read.
      raise(6);
      KJ_REQUIRE(log.peerFenceChecks == 2 && log.peerFenceUnverified == 3, log.peerFenceChecks);
      epochObject(1, 6);
      clock.advanceTo(clock.now() + 1001 * kj::MILLISECONDS);
      io.waitScope.poll();
      KJ_REQUIRE(log.knownEpoch(ns, 1) == 0, "one chain of background rereads per epoch");
      clock.advanceTo(clock.now() + 1001 * kj::MILLISECONDS);
      io.waitScope.poll();
      KJ_REQUIRE(log.knownEpoch(ns, 1) == 6 && log.peerFenceRaises == 1 && log.fenceRereading.empty(),
          "a background read raises the floor", log.knownEpoch(ns, 1));
      // A newer epoch the store does not show is read on its own.
      raise(9);
      KJ_REQUIRE(log.peerFenceChecks == 3 && log.knownEpoch(ns, 1) == 6);
    } else if (name == "outage") {
      // The store never shows epoch 6 and a request of it comes every second for 40 s: about one read a second in
      // all -- the request's own once the failure kept for a second has expired, and one chain of background rereads
      // (1, 2, 4, 8, 16 s), started again only after it ends. Here: 40 + 5 + 3 = 48.
      for (int second = 0; second < 40; ++second) {
        raise(6);
        clock.advanceTo(clock.now() + 1000 * kj::MILLISECONDS);
        io.waitScope.poll();
      }
      KJ_REQUIRE(log.peerFenceUnverified <= 50 && log.knownEpoch(ns, 1) == 0, "the reads of one epoch are bounded",
          log.peerFenceUnverified);
    } else {
      KJ_FAIL_REQUIRE("unknown peer-fence scenario", scenario);
    }
  }

  // An owner reads a peer's answer as covering every record up to it. A record the peer refused
  // -- fenced, its buffer full, or anything else -- must never count as held there unless the peer takes it later.
  // The rule is the owner's (it knows the record of every call); the peer holds its answers back for the fence only.
  static LogRecord testRecord(const std::string& ns, uint64_t ownerEpoch, uint64_t seq, uint32_t shard,
      uint64_t shardEpoch, size_t padding = 0) {
    LogRecord r;
    r.nodeEpoch = ownerEpoch; r.nodeSeq = seq; r.shard = shard; r.shardEpoch = shardEpoch;
    r.objectName = ns + "/" + std::string(63, '2') + char('0' + shard); r.dataEpoch = 1;
    r.kind = LogRecordKind::RESET; r.txn = seq; r.facetName = std::string(padding, 'p');
    return r;
  }

  // Peer side, with fenced refusals holding back cumulative answers. "fenced" (an owner of the older version,
  // which reads answers cumulatively):
  // record 1 taken, record 2 refused as fenced, record 3 (another shard) taken -- every answer stays below 2, through
  // a reconnect too, until a trim covers 2. "full": a full buffer does not hold the answers back (that would stall
  // every later record of the stream until the owner gives 2 up); the owner of this version does not count 2 anyway.
  static void refusedPeer(const char* scenario) {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-refused-peer-test-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    kj::TimerImpl clock(kj::origin<kj::TimePoint>());
    ObjectStoreConfig store;
    store.backend = "directory"; store.directory = temp; store.endpoint = "unused";
    const std::string_view name(scenario);
    const std::string ns(64, '1');
    MembershipView membership;
    membership.heldEpochs.insert("9");
    DurableLog log({"peer", "instance", temp, {}}, store, io.provider->getNetwork(), clock, *io.lowLevelProvider,
        membership, {});
    log.nodeEpoch = 9;
    log.settings.config.peerBufferBytes = 32768;
    uint64_t stream = 0;
    KJ_REQUIRE(log.openIncoming("owner", 2, "old", "9", 1, stream).empty());
    uint64_t oldOwnerAcked = 0;  // what an owner using cumulative answers counts: the highest answer it saw
    auto send = [&](const LogRecord& r) {
      auto result = log.appendIncoming(stream, frameRecords({encodeLogRecord(r)}));
      oldOwnerAcked = std::max(oldOwnerAcked, result.accepted);
      return result;
    };
    const auto one = testRecord(ns, 2, 1, 2, 3), three = testRecord(ns, 2, 3, 2, 3), four = testRecord(ns, 2, 4, 2, 3);
    auto two = testRecord(ns, 2, 2, 1, 3);
    KJ_REQUIRE(send(one).accepted == 1);
    if (name == "fenced") {
      log.fenceOwner(ns, 1, 3, "test", false);
      KJ_REQUIRE(send(two).refusal.starts_with("fenced"));
      const auto later = send(three);
      KJ_REQUIRE(later.refusal.empty() && log.incoming.at(stream).held.contains(3) && later.accepted == 1,
          "a later record is taken, but the answer must not reach the refused one", later.accepted);
      uint64_t again = 0;
      KJ_REQUIRE(log.openIncoming("owner", 2, "old", "9", 1, again).empty() && again == stream);
      KJ_REQUIRE(send(one).accepted == 1 && send(three).accepted == 1 && send(two).refusal.starts_with("fenced"),
          "after a reconnect");
      KJ_REQUIRE(oldOwnerAcked < 2, "an owner reading the answers cumulatively would count the refused record");
      log.trimIncoming(stream, 2);
      KJ_REQUIRE(send(four).accepted == 4, "a trim covering the refused record releases the answer");
    } else if (name == "full") {
      two.facetName = std::string(40000, 'p');
      KJ_REQUIRE(send(two).refusal.starts_with("full"));
      const auto later = send(three);
      KJ_REQUIRE(later.refusal.empty() && later.accepted == 3 && log.incoming.at(stream).fencedSeqs.empty(),
          "a full buffer does not hold the answers back", later.accepted);
    } else if (name == "resend-held") {
      // A record this node holds, sent again after a reconnect once its shard's floor has gone up, is taken as a
      // duplicate (it was taken before the floor and is in the newer owner's tail); a new record below the floor is
      // still refused, and the answers are not held back by the duplicate.
      KJ_REQUIRE(send(two).accepted == 2);
      log.fenceOwner(ns, 1, 3, "test", false);
      uint64_t again = 0;
      KJ_REQUIRE(log.openIncoming("owner", 2, "old", "9", 1, again).empty() && again == stream);
      KJ_REQUIRE(send(one).accepted == 2, "a held record of another shard");
      const auto resent = send(two);
      KJ_REQUIRE(resent.refusal.empty() && resent.accepted == 2 && log.incoming.at(stream).fencedSeqs.empty(),
          "a held record below the floor is a duplicate, not refused", resent.refusal.c_str());
      auto five = testRecord(ns, 2, 5, 1, 3);
      KJ_REQUIRE(send(five).refusal.starts_with("fenced"), "a new record below the floor is refused");
      // Other bytes under the held sequence 2 are not that record: checked like a new one, and refused.
      auto changed = two;
      changed.txn = 99;
      KJ_REQUIRE(send(changed).refusal.starts_with("fenced"), "a different record under a held sequence is refused");
    } else if (name == "full-resend") {
      // At its limit, the peer still takes a record it already holds, sent again after a reconnect: that record needs
      // no room, and refusing it would fail a write the peer can confirm.
      log.settings.config.peerBufferBytes = log.incomingBytes + 1;
      uint64_t again = 0;
      KJ_REQUIRE(log.openIncoming("owner", 2, "old", "9", 1, again).empty() && again == stream);
      const auto resent = send(one);
      KJ_REQUIRE(resent.refusal.empty() && resent.accepted == 1, "a held record sent again is taken", resent.refusal.c_str());
      KJ_REQUIRE(send(three).refusal.starts_with("full"), "a new record is still refused");
    } else {
      KJ_FAIL_REQUIRE("unknown refused-peer scenario", scenario);
    }
  }

  struct FakeSink final: DurableLog::PeerSink {
    struct Call {
      uint64_t sequence = 0;  // 0: a piece that does not begin the record
      bool partial = false;
      kj::Own<kj::PromiseFulfiller<Accepted>> fulfiller;
    };
    explicit FakeSink(std::deque<Call>& calls): calls(calls) {}
    kj::Promise<Accepted> append(std::string records, bool partial, uint32_t recordOffset) override {
      uint64_t sequence = 0;
      if (recordOffset == 0 && records.size() >= 13 && records[4] >= 1 && records[4] <= 4)
        for (int i = 0; i < 8; ++i) sequence |= uint64_t(uint8_t(records[5 + i])) << (8 * i);
      auto paf = kj::newPromiseAndFulfiller<Accepted>();
      calls.push_back({sequence, partial, kj::mv(paf.fulfiller)});
      return kj::mv(paf.promise);
    }
    kj::Promise<void> trim(uint64_t) override { return kj::READY_NOW; }
    kj::Promise<void> drop(std::vector<uint64_t>) override { return kj::READY_NOW; }
    std::deque<Call>& calls;
  };

  // A peer in this process for the "pair" scenarios: the real append path of another DurableLog.
  struct LocalSink final: DurableLog::PeerSink {
    LocalSink(DurableLog& peer, uint64_t stream): peer(peer), stream(stream) {}
    kj::Promise<Accepted> append(std::string records, bool partial, uint32_t) override {
      auto result = peer.appendIncoming(stream, records, partial);
      return Accepted{result.accepted, result.refusal};
    }
    kj::Promise<void> trim(uint64_t upTo) override { peer.trimIncoming(stream, upTo); return kj::READY_NOW; }
    kj::Promise<void> drop(std::vector<uint64_t> sequences) override {
      peer.dropIncoming(stream, sequences);
      return kj::READY_NOW;
    }
    DurableLog& peer;
    uint64_t stream;
  };

  // Owner side, with acknowledgements accounted for per record. "<reason>" and "<reason>-reconnect"
  // (reason: fenced, full, cut-short, limit, corrupt), with a peer of the older version that answers with its
  // highest sequence: records 1, 2, 3 (three objects) go out; the peer answers 1 with 3, refuses 2 for the reason
  // and takes 3. Only 1 and 3 may be confirmed;
  // with "-reconnect" the session is then replaced and everything sent again, the peer answering as before. A full
  // buffer is tried again on the same session after FULL_RETRY_FIRST_MS: taken then, 2 is confirmed. "chunk": record
  // 2 is larger than APPEND_CHUNK_BYTES, its first piece answered with 3 and its last refused as fenced: 2 must not
  // count from its first piece's answer. "pair-full", "pair-fenced": the peer is a real DurableLog, its buffer too
  // small for 2, or its floor above 2's shard epoch. Full: 3 is confirmed at once, 2 after a retry once the buffer
  // has room. Fenced: the peer holds its answers back, 3 waits until the owner gives 2 up (the stream is opened again
  // without it), then 3 is confirmed.
  static void refusedOwner(const char* scenario) {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-refused-owner-test-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    const auto peerTemp = temp + "/peer";
    std::filesystem::create_directories(peerTemp);
    auto io = kj::setupAsyncIo();
    kj::TimerImpl clock(kj::origin<kj::TimePoint>());
    ObjectStoreConfig store;
    store.backend = "directory"; store.directory = temp; store.endpoint = "unused";
    ObjectStoreConfig peerStore = store;
    peerStore.directory = peerTemp;
    std::string name(scenario);
    const bool reconnect = name.ends_with("-reconnect");
    if (reconnect) name.resize(name.size() - 10);
    const bool pair = name.starts_with("pair-"), chunk = name == "chunk";
    const std::string ns(64, '1');
    MembershipView membership;
    membership.epoch = "1";
    Member member;
    member.id = "peer"; member.address = "unused:1"; member.epoch = "5"; member.startedAtUnixMs = 1;
    member.durableProcesses = 1;
    membership.members["peer"] = member;
    MembershipView peerMembership;
    peerMembership.heldEpochs.insert("5");
    DurableLog peer({"peer", "instance", peerTemp, {}}, peerStore, io.provider->getNetwork(), clock,
        *io.lowLevelProvider, peerMembership, {});
    peer.nodeEpoch = 5;
    peer.settings.config.peerBufferBytes = 32768;
    std::deque<FakeSink::Call> calls;
    uint32_t opened = 0;
    DurableLog::Hooks hooks;
    hooks.openStream = [&](std::string, uint64_t ownerEpoch, uint64_t firstSeq)
        -> kj::Promise<kj::Own<DurableLog::PeerSink>> {
      ++opened;
      if (name == "unreachable") return kj::NEVER_DONE;
      if (!pair) return kj::Own<DurableLog::PeerSink>(kj::heap<FakeSink>(calls));
      uint64_t stream = 0;
      KJ_REQUIRE(peer.openIncoming("node", ownerEpoch, "instance", "5", firstSeq, stream).empty());
      return kj::Own<DurableLog::PeerSink>(kj::heap<LocalSink>(peer, stream));
    };
    DurableLog log({"node", "instance", temp, {}}, store, io.provider->getNetwork(), clock, *io.lowLevelProvider,
        membership, std::move(hooks));
    log.settings.config.peers = 1;
    log.setNodeEpoch(1).wait(io.waitScope);
    KJ_REQUIRE(!log.logAppendFailed);
    const int process = attachChannel(log, "d0", 1);
    auto& channel = log.channels.at("d0");
    std::vector<std::string> hosts;
    for (char c : {'3', '4', '5'}) {
      const auto id = std::string(64, c);
      const auto host = durableHostName(ns, id, 1);
      auto& object = log.objects[host];
      log.locate(object, ns, id, 1);
      object.objectName = host;
      object.state = DurableLog::ObjectState::LOCAL;
      object.shardEpoch = 1;
      object.shard = uint32_t(c - '0');  // three shards: a fence of one leaves the others
      std::filesystem::create_directories(object.positionPath(temp).parent_path());
      hosts.push_back(host);
    }
    if (name == "pair-fenced") peer.fenceOwner(ns, log.objects.at(hosts[1]).shard, 1, "test", false);
    const bool drop = name == "fenced-drop" || name == "fenced-unshown" || name == "full-keeps" ||
        name == "fenced-known" || name == "reacquired";
    const bool resend = name == "fenced-drop-resend";
    if (name == "fenced-drop" || name == "full-keeps" || resend) {
      // The store shows the next epoch of record 2's shard (4): another node has taken it.
      ShardEpoch next;
      next.namespaceId = ns; next.shard = 4; next.epoch = 2; next.nodeId = "node-3"; next.nodeEpoch = 7;
      next.dataEpoch = 1; next.reason = "timeout"; next.instance = "i"; next.nonce = "n"; next.acquiredAtUnixMs = 1;
      log.store->put(shardEpochKey(ns, 4, 2), shardEpochJson(next)).wait(io.waitScope);
    }
    for (size_t i = 0; i < hosts.size(); ++i) {
      LogRecord record;
      record.kind = LogRecordKind::RESET;
      record.objectName = hosts[i];
      record.storageId = log.objects.at(hosts[i]).storageId;
      record.dataEpoch = 1;
      if (i == 1 && name == "pair-full") record.facetName = std::string(40000, 'p');  // too large for the peer
      if (i == 1 && chunk) record.frameBytes = std::string(5u << 20, 'f');  // two pieces
      log.takeRecord(channel, std::move(record), 101 + i);
    }
    log.waitForLogWrites().wait(io.waitScope);
    io.waitScope.poll();
    std::map<uint64_t, uint8_t> acks;
    auto answers = [&]() {
      log.waitForLogWrites().wait(io.waitScope);
      io.waitScope.poll();
      char buffer[4096];
      std::string bytes;
      for (ssize_t n; (n = ::recv(process, buffer, sizeof buffer, MSG_DONTWAIT)) > 0;) bytes.append(buffer, size_t(n));
      for (size_t at = 0; at + 4 <= bytes.size();) {
        uint32_t size = 0;
        std::memcpy(&size, bytes.data() + at, 4);
        const auto* message = reinterpret_cast<const unsigned char*>(bytes.data() + at + 4);
        if (size == 10 && message[0] == 1) {
          uint64_t request = 0;
          std::memcpy(&request, message + 1, 8);
          acks[request] = message[9];
        }
        at += 4 + size;
      }
      return acks;
    };
    auto later = [&](int64_t ms) {
      clock.advanceTo(clock.now() + ms * kj::MILLISECONDS);
      answers();
    };
    auto write = [&](size_t i, uint64_t request) {
      LogRecord record;
      record.kind = LogRecordKind::RESET;
      record.objectName = hosts[i];
      record.storageId = log.objects.at(hosts[i]).storageId;
      record.dataEpoch = 1;
      log.takeRecord(channel, std::move(record), request);
      log.waitForLogWrites().wait(io.waitScope);
    };
    if (name == "late-receipt") {
      // An answer counts only for the session that it was asked in: not when the peer has started again, not when the
      // connection was opened again, and not under a later node epoch, where the sequence numbers begin again.
      const auto taken = [&](std::deque<FakeSink::Call> sent, uint64_t last) {
        for (auto& call : sent) call.fulfiller->fulfill({last, ""});
        answers();
      };
      const auto reopen = [&]() {
        auto& session = log.peers.at("peer");
        session.attemptedAtMs = 0;
        log.drivePeers();
        answers();
      };
      KJ_REQUIRE(calls.size() == 3);
      membership.members.at("peer").epoch = "6";
      log.setMembers(membership);
      taken(std::exchange(calls, {}), 3);
      KJ_REQUIRE(log.confirmations == 0, "a peer that started again no longer holds what it took before");
      reopen();
      KJ_REQUIRE(opened == 2 && calls.size() == 3);
      auto replaced = std::exchange(calls, {});
      log.retirePeer(log.peers.at("peer"));
      reopen();
      KJ_REQUIRE(opened == 3 && calls.size() == 3);
      taken(std::move(replaced), 3);
      KJ_REQUIRE(log.confirmations == 0 && acks.empty(), "the answer of a session that was replaced");

      // A shard leaves while the answers are on their way. Its record must not count, so the sessions begin again.
      log.shardGone(ns, log.objects.at(hosts[0]).shard, 1, "test", 0);
      taken(std::exchange(calls, {}), 3);
      KJ_REQUIRE(log.confirmations == 0 && acks.size() == 1 && acks.at(101) != 0);
      reopen();
      KJ_REQUIRE(calls.size() == 2 && calls[0].sequence == 2);
      taken(std::exchange(calls, {}), 3);
      KJ_REQUIRE(log.confirmations == 2 && acks.at(102) == 0 && acks.at(103) == 0);

      // Confirmed records are sent again in a new session, so answers can be on their way while nothing waits for them.
      log.retirePeer(log.peers.at("peer"));
      reopen();
      KJ_REQUIRE(calls.size() == 2 && calls[1].sequence == 3);
      auto earlier = std::exchange(calls, {});
      log.setNodeEpoch(2).wait(io.waitScope);
      const auto id = std::string(64, '6');
      hosts.push_back(durableHostName(ns, id, 1));
      auto& object = log.objects[hosts.back()];
      log.locate(object, ns, id, 1);
      object.objectName = hosts.back();
      object.state = DurableLog::ObjectState::LOCAL;
      object.shardEpoch = 1;
      object.shard = 6;
      std::filesystem::create_directories(object.positionPath(temp).parent_path());
      write(3, 106);
      for (auto& call : earlier) {
        call.fulfiller->fulfill({3, ""});
        answers();
        KJ_REQUIRE(log.confirmations == 2 && !acks.contains(106), "the answer of an earlier node epoch");
        reopen();
      }
      KJ_REQUIRE(calls.size() == 1 && calls[0].sequence == 1);
      taken(std::exchange(calls, {}), 1);
      KJ_REQUIRE(log.confirmations == 3 && acks.at(106) == 0);

      write(3, 107);
      answers();
      KJ_REQUIRE(calls.size() == 1 && calls[0].sequence == 2);
      auto stopped = log.stop(monotonicTimeMs());
      taken(std::exchange(calls, {}), 2);
      stopped.wait(io.waitScope);
      answers();
      KJ_REQUIRE(log.confirmations == 3 && !acks.contains(107), "a log that has stopped confirms nothing");
    } else if (name == "unreachable") {
      log.waitForLogWrites().wait(io.waitScope);
      clock.advanceTo(KJ_ASSERT_NONNULL(clock.nextEvent()));
      answers();
      KJ_REQUIRE(opened == 1 && calls.empty() && acks.empty() && log.confirmations == 0 &&
          log.inFlight.size() == hosts.size(), "an unreachable selected peer must not allow local confirmation");
    } else if (resend) {
      // Records 1, 2, 3 (shards 3, 4, 5) are taken and confirmed; then a write to shard 4 is refused as fenced and
      // the store shows epoch 2 of it -- the shard is given up. When the session reopens, the given-up shard's
      // confirmed record (2) is not sent again; the others are, and a new write to shard 5 is confirmed as usual.
      for (uint64_t i = 0; i < 3; ++i) calls[i].fulfiller->fulfill({i + 1, ""});
      answers();
      KJ_REQUIRE(log.confirmations == 3);
      write(1, 104);
      answers();
      KJ_REQUIRE(calls.size() == 4 && calls[3].sequence == 4);
      calls[3].fulfiller->fulfill({3, "fenced: this node knows a newer epoch of the shard"});
      answers();
      answers();
      KJ_REQUIRE(log.ownerFenced(ns, 4, 1) && log.fencedShardsLost == 1 && acks.at(104) != 0);
      calls.clear();
      log.peers.at("peer").attemptedAtMs = 0;
      log.drivePeers();
      io.waitScope.poll();
      std::vector<uint64_t> again;
      for (const auto& call : calls) again.push_back(call.sequence);
      KJ_REQUIRE(opened == 2 && again == std::vector<uint64_t>({1, 3}), "a given-up shard's records are not sent again",
          again.size());
      for (auto& call : calls) call.fulfiller->fulfill({3, ""});
      calls.clear();
      write(2, 105);
      answers();
      KJ_REQUIRE(calls.size() == 1 && calls[0].sequence == 5);
      calls[0].fulfiller->fulfill({5, ""});
      answers();
      KJ_REQUIRE(acks.at(105) == 0 && log.confirmations == 4, "another shard's write is confirmed after the reopen");
    } else if (drop) {
      // "fenced-drop": a peer refuses record 2 as fenced and the store shows epoch 2 of its shard -- this node
      // gives the shard up at once: record 2 fails now (not at confirmTimeoutMs), a later write to that object is
      // refused at once, the other shards are untouched. "fenced-unshown": the store does not show it -- nothing is
      // given up, until a background read finds it. "full-keeps": a full buffer gives nothing up and reads nothing,
      // the next epoch shown or not. "fenced-known": this node has learned of epoch 2 already -- given up with no
      // read, epoch 1 only. "reacquired": this node holds the shard again at epoch 2 when the peer's refusal of
      // record 2 (epoch 1) comes back -- epoch 1 is fenced (record 2 fails), epoch 2 is not: the object, now at
      // epoch 2, takes writes.
      if (name == "fenced-known") log.shardEpochLearned(ns, 4, 2);
      if (name == "reacquired") {
        log.objects.at(hosts[1]).shardEpoch = 2;
        log.shardEpochLearned(ns, 4, 2);
      }
      calls[0].fulfiller->fulfill({1, ""});
      calls[1].fulfiller->fulfill({1, name == "full-keeps" ?
          "full: this node buffers durableObjects.peerBufferBytes for the owners it is a peer of" :
          "fenced: this node knows a newer epoch of the shard"});
      calls[2].fulfiller->fulfill({3, ""});
      answers();
      answers();
      KJ_REQUIRE(acks.at(101) == 0 && acks.at(103) == 0, "the other shards' records are confirmed");
      const bool lost = log.ownerFenced(ns, 4, 1);
      if (name == "fenced-drop") {
        KJ_REQUIRE(lost && !log.ownerFenced(ns, 4, 2) && log.fencedShardsLost == 1 && acks.contains(102) &&
            acks.at(102) != 0 && !log.inFlight.contains(2) &&
            log.objects.at(hosts[1]).state == DurableLog::ObjectState::GONE,
            "a shard the store shows lost is given up at once, epoch 1 only", log.fencedShardsLost);
        KJ_REQUIRE(!log.ownerFenced(ns, 3, 1) && !log.ownerFenced(ns, 5, 1), "only that shard is given up");
        for (size_t i : {1u, 2u}) {
          LogRecord record;
          record.kind = LogRecordKind::RESET;
          record.objectName = hosts[i];
          record.storageId = log.objects.at(hosts[i]).storageId;
          record.dataEpoch = 1;
          log.takeRecord(channel, std::move(record), 104 + i);
        }
        answers();
        KJ_REQUIRE(acks.contains(105) && acks.at(105) != 0 && !acks.contains(106) && log.inFlight.size() == 1,
            "a later write to the lost shard is refused at once; another shard's waits for its peer");
      } else if (name == "fenced-unshown") {
        KJ_REQUIRE(!lost && log.fencedShardChecks == 1 && log.fencedShardsLost == 0 && !acks.contains(102) &&
            log.inFlight.contains(2) && log.peerFenceUnverified == 1, "nothing is given up on an unshown epoch");
        // The store shows it later: the background read gives the shard up, counted and logged the same way.
        ShardEpoch next;
        next.namespaceId = ns; next.shard = 4; next.epoch = 2; next.nodeId = "node-3"; next.nodeEpoch = 7;
        next.dataEpoch = 1; next.reason = "timeout"; next.instance = "i"; next.nonce = "n"; next.acquiredAtUnixMs = 1;
        log.store->put(shardEpochKey(ns, 4, 2), shardEpochJson(next)).wait(io.waitScope);
        later(int64_t(DurableLog::OWNER_REREAD_MS) + 1);
        answers();
        KJ_REQUIRE(log.ownerFenced(ns, 4, 1) && log.fencedShardsLost == 1 && acks.at(102) != 0,
            "a background read that finds the epoch gives the shard up", log.fencedShardsLost);
      } else if (name == "fenced-known") {
        KJ_REQUIRE(lost && !log.ownerFenced(ns, 4, 2) && log.fencedShardsLost == 1 && log.peerFenceChecks == 0 &&
            acks.at(102) != 0, "a newer epoch this node already knows gives the shard up with no read, epoch 1 only",
            log.fencedShardsLost);
      } else if (name == "reacquired") {
        log.checkConfirmations();  // the epoch-1 record pending is excluded (what the next confirmation pass does)
        answers();
        KJ_REQUIRE(lost && !log.ownerFenced(ns, 4, 2) && log.fencedShardsLost == 1 && log.peerFenceChecks == 0 &&
            acks.at(102) != 0 && log.objects.at(hosts[1]).state == DurableLog::ObjectState::LOCAL,
            "only the refused epoch is fenced");
        write(1, 107);
        answers();
        KJ_REQUIRE(!acks.contains(107), "a write at the shard's new epoch is not refused");
      } else {
        KJ_REQUIRE(!lost && log.fencedShardChecks == 0 && log.peerFenceChecks == 0 && !acks.contains(102) &&
            log.inFlight.contains(2), "a full buffer gives nothing up");
      }
    } else if (name == "pair-full") {
      answers();
      KJ_REQUIRE(log.confirmations == 2 && acks.at(101) == 0 && acks.at(103) == 0 && !acks.contains(102) &&
          log.inFlight.contains(2), "record 2 refused (full) is not counted; 3 is not held up", log.confirmations);
      peer.settings.config.peerBufferBytes = 1u << 20;
      later(DurableLog::FULL_RETRY_FIRST_MS * 3 / 2 + 1);  // the first wait and its jitter
      KJ_REQUIRE(log.confirmations == 3 && acks.at(102) == 0 && log.fullRetriesSent == 1 && opened == 1,
          "record 2, sent again on the same session and taken, is confirmed", log.confirmations);
    } else if (name == "pair-fenced") {
      answers();
      KJ_REQUIRE(log.confirmations == 1 && acks.at(101) == 0 && !acks.contains(102) && !acks.contains(103),
          "the peer holds its answers back below the fenced record", log.confirmations);
      // The write of record 2 is given up (what confirmTimeoutMs does): isolated, dropped, the stream opened again.
      log.isolateObjectPending(log.objects.at(hosts[1]), "test: not confirmed in time");
      log.peers.at("peer").attemptedAtMs = 0;
      log.drivePeers();
      answers();
      KJ_REQUIRE(opened == 2 && acks.at(102) != 0 && acks.at(103) == 0 && log.confirmations == 2 && log.inFlight.empty(),
          "after record 2 is dropped, record 3 is confirmed", opened, log.confirmations);
    } else if (chunk) {
      KJ_REQUIRE(calls.size() == 4 && calls[1].sequence == 2 && calls[1].partial && !calls[2].partial &&
          calls[3].sequence == 3, "record 2 went in two pieces", calls.size());
      calls[0].fulfiller->fulfill({3, ""});
      calls[1].fulfiller->fulfill({3, ""});
      answers();
      KJ_REQUIRE(log.confirmations == 1 && !acks.contains(102), "the answer to a record's first piece does not hold "
          "the record", log.confirmations);
      calls[2].fulfiller->fulfill({3, "fenced: this node knows a newer epoch of the shard"});
      calls[3].fulfiller->fulfill({3, ""});
      answers();
      KJ_REQUIRE(log.confirmations == 2 && !acks.contains(102) && acks.at(103) == 0 && log.inFlight.contains(2));
    } else {
      const std::string reason = name == "fenced" ? "fenced: this node knows a newer epoch of the shard" :
          name == "full" ? "full: this node buffers durableObjects.peerBufferBytes for the owners it is a peer of" :
          name == "cut-short" ? "the records are cut short: a record is cut short" :
          name == "limit" ? "a record exceeds the recoverable RPC limit" :
          name == "corrupt" ? "a record does not add up: checksum" : "";
      KJ_REQUIRE(!reason.empty(), "unknown refused-owner scenario", scenario);
      KJ_REQUIRE(calls.size() == 3 && calls[0].sequence == 1 && calls[2].sequence == 3, "the backlog went to the peer",
          calls.size());
      calls[0].fulfiller->fulfill({3, ""});
      answers();
      KJ_REQUIRE(log.confirmations == 1 && acks.contains(101) && !acks.contains(102),
          "an answer to record 1 must not account for record 2, whose own answer has not come", log.confirmations);
      calls[1].fulfiller->fulfill({1, reason});
      calls[2].fulfiller->fulfill({3, ""});
      answers();
      KJ_REQUIRE(log.confirmations == 2 && acks.at(101) == 0 && acks.at(103) == 0 && !acks.contains(102) &&
          log.inFlight.contains(2), "a record the peer refused must never count as held there", scenario,
          log.confirmations);
      if (reconnect) {
        // The session is replaced (a broken connection): everything not sealed goes out again; the older peer
        // answers record 1 with its highest sequence before its refusal of 2 comes back.
        calls.clear();
        log.retirePeer(log.peers.at("peer"));
        log.peers.at("peer").attemptedAtMs = 0;
        log.drivePeers();
        io.waitScope.poll();
        KJ_REQUIRE(opened == 2 && calls.size() == 3 && calls[1].sequence == 2, calls.size());
        calls[0].fulfiller->fulfill({3, ""});
        answers();
        KJ_REQUIRE(log.confirmations == 2 && !acks.contains(102), "after a reconnect an old answer covers nothing new");
        calls[1].fulfiller->fulfill({3, reason});
        calls[2].fulfiller->fulfill({3, ""});
        answers();
        KJ_REQUIRE(log.confirmations == 2 && !acks.contains(102) && log.inFlight.contains(2),
            "a record refused again after a reconnect is not held", scenario);
      } else if (name == "full") {
        // Tried again on the same session after FULL_RETRY_FIRST_MS; taken this time.
        later(DurableLog::FULL_RETRY_FIRST_MS * 3 / 2 + 1);  // the first wait and its jitter
        KJ_REQUIRE(calls.size() == 4 && calls[3].sequence == 2 && log.fullRetriesSent == 1, calls.size());
        calls[3].fulfiller->fulfill({3, ""});
        answers();
        KJ_REQUIRE(log.confirmations == 3 && acks.at(102) == 0, "the record taken on its retry is confirmed");
      } else {
        later(10 * DurableLog::FULL_RETRY_FIRST_MS);
        KJ_REQUIRE(calls.size() == 3 && log.fullRetriesSent == 0, "only a full buffer is tried again");
      }
    }
    log.closeChannel("d0");
  }

  static void run(bool indexOnly) {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-channel-test-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    // Deliberately never advance this clock: the read yields after its first slice and stays
    // there until the same close callback the process pool uses when it reaps the peer.
    kj::TimerImpl clock(kj::origin<kj::TimePoint>());
    ObjectStoreConfig store;
    store.backend = "directory";
    store.directory = temp;
    store.endpoint = "unused";  // A nonempty endpoint enables the channel; the directory backend uses no network.
    MembershipView membership;
    DurableLog log({"node", "instance", temp, {}}, store, io.provider->getNetwork(), clock, *io.lowLevelProvider,
        membership, {});
    if (indexOnly) {
      const auto check = [&]() {
        decltype(log.unsealedByObject) expected;
        for (const auto& [sequence, record] : log.parsed) expected[record.objectName].insert(sequence);
        KJ_REQUIRE(bool(expected == log.unsealedByObject), "parsed records and object index differ");
      };
      const auto insert = [&](uint64_t sequence, const char* object) {
        LogRecord record;
        record.nodeSeq = sequence;
        record.objectName = object;
        log.rememberParsedRecord(record);
      };
      log.setNodeEpoch(1).wait(io.waitScope);
      insert(1, "object-a");
      insert(2, "object-b");
      insert(3, "object-a");
      check();
      // Seal commits and fenced-tail retirement both remove metadata through this path.
      log.forgetParsedRecord(1);
      log.forgetParsedRecord(1);
      check();
      KJ_REQUIRE(log.parsed.size() == 2 && log.unsealedByObject.at("object-a").contains(3));
      log.forgetParsedRecord(2);
      check();
      KJ_REQUIRE(!log.unsealedByObject.contains("object-b"));
      log.setNodeEpoch(2).wait(io.waitScope);
      check();
      KJ_REQUIRE(log.parsed.empty() && log.unsealedByObject.empty());
      return;
    }
    constexpr int COUNT = 256;
    std::vector<std::string> objects;
    std::string burst;
    const auto appendLe = [](std::string& out, uint64_t value, int bytes) {
      for (int i = 0; i < bytes; ++i) out.push_back(char(value >> (8 * i)));
    };
    const int peer = attachChannel(log, "d0-1", 1);
    auto& channel = log.channels.at("d0-1");
    channel.pid = 321;  // The child has completed the separately tested readiness handshake.
    for (int i = 0; i < COUNT; ++i) {
      auto hex = [](int i) { return i < 10 ? char('0' + i) : char('a' + i - 10); };
      auto ns = std::string(64, '1'), id = std::string(62, '2') + hex(i / 16) + hex(i % 16);
      const auto name = durableHostName(ns, id, 1);
      auto& object = log.objects[name];
      log.locate(object, ns, id, 1);
      std::filesystem::create_directories(object.positionPath(temp).parent_path());
      object.objectName = name;
      object.state = DurableLog::ObjectState::LOCAL;
      object.cacheOpen = true;
      object.openEpoch = 1;
      object.openGeneration = 2;
      auto& facet = object.facets[0];
      facet.open = true;
      facet.processId = channel.processId;
      facet.openEpoch = 1;
      facet.openGeneration = 2;
      const auto key = name + "/0";
      const uint64_t openId = i + 1;
      channel.openFacets.emplace(key, DurableLog::Channel::Open{{1, 2}, openId});
      std::string closed(1, '\x07');  // FROM_CLOSED, as the durable shipper writes it.
      appendLe(closed, openId, 8);
      appendLe(closed, key.size(), 2);
      closed += key;
      appendLe(closed, 1, 8);  // time of close
      appendLe(closed, 8192 + i, 8);
      appendLe(burst, closed.size(), 4);
      burst += closed;
      objects.push_back(name);
    }
    // A process can also leave a partial length-prefixed message; ignore rather than dispatch it.
    const auto completeBytes = burst.size();
    appendLe(burst, 25, 4);
    burst.push_back('\x07');
    // Queue the whole burst before polling so the first read can deliver all of it.
    int sendBuffer = 128 * 1024;
    KJ_REQUIRE(::setsockopt(peer, SOL_SOCKET, SO_SNDBUF, &sendBuffer, sizeof sendBuffer) == 0);
    KJ_REQUIRE(::send(peer, burst.data(), burst.size(), MSG_DONTWAIT) == static_cast<ssize_t>(burst.size()));
    ::close(peer);
    io.waitScope.poll();
    const auto handled = channel.messages;
    bool suspended = false;
    KJ_IF_SOME(wake, clock.nextEvent()) { suspended = wake == clock.now() + 1 * kj::MICROSECONDS; }
    KJ_REQUIRE(handled > 0 && handled <= 16 && suspended,
        "reader must be suspended between slices with the burst in memory", handled);
    const auto bytesLeft = channel.inbox.size();
    log.closeChannel("d0-1");
    KJ_REQUIRE(!log.channels.contains("d0-1"));
    for (int i = 0; i < COUNT; ++i) {
      const auto& object = log.objects.at(objects[i]);
      const auto& facet = object.facets.at(0);
      KJ_REQUIRE(facet.databaseBytes == uint64_t(8192 + i), "buffered close frame was lost", i);
      KJ_REQUIRE(!facet.open && !object.cacheOpen && object.state == DurableLog::ObjectState::LOCAL,
          "a confirmed close must not mark the object's files for repair", i);
    }
    KJ_REQUIRE(bytesLeft == burst.size() - (completeBytes / COUNT) * handled,
        "close drain would replay the processed prefix", handled, bytesLeft);
    KJ_IF_SOME(wake, clock.nextEvent()) {
      KJ_REQUIRE(wake > clock.now() + 1 * kj::MICROSECONDS, "close must cancel the suspended reader");
    }
  }

  // ---- The log's sessions with its peers (DurableLogPeers) ----
  // Calls `func` with the log's side on its thread, after everything that was sent to it so far, and waits for it. The
  // control loop makes no turn meanwhile.
  template <typename Func>
  static decltype(auto) onSide(DurableLogPort& port, Func func) {
    using Task = std::packaged_task<std::invoke_result_t<Func&, LogSide&>(LogSide&)>;
    auto task = new Task(std::move(func));
    auto result = task->get_future();
    port.shared.toLog->send([](LogSide& side, uintptr_t address) {
      const std::unique_ptr<Task> task(reinterpret_cast<Task*>(address));
      task->operator()(side);
    }, reinterpret_cast<uintptr_t>(task));
    return result.get();
  }
  static data::ControlPeers::StopWatch watchStops(DurableLogPort& port, data::Member owner,
      data::ControlPeers::Stop receive) {
    return port.dataControl->peers.watchStops(owner, std::move(receive));
  }

  // Observe the worker's published index. An additional marker read is
  // no guarantee that an earlier page of discards has reached disk.
  static bool idleJournal(DurableLogPort& port, uint64_t uploaded) {
    return onSide(port, [uploaded](LogSide& side) {
      auto page = side.log.partnerQueue().view->recover({}, {}, 3);
      if (!page.next.empty() || page.positions.size() != 2) return false;
      for (auto& row: page.positions) {
        if (row.uploadedThrough != uploaded || row.notifiedThrough ||
            row.firstRetained != (uploaded ? 0 : 1)) return false;
      }
      return true;
    });
  }

  static void selectFixtureGeneration(DurableLogPort& port) {
    onSide(port, [](LogSide& side) {
      KJ_REQUIRE(bool(side.dataSessions));
      side.dataSessions->binding->generation = 2;
    });
  }

  // For something that needs turns of the log's loop. This one goes on meanwhile.
  static kj::Promise<void> duringSide(DurableLogPort& port, std::function<kj::Promise<void>(LogSide&)> func) {
    auto held = kj::heap(std::move(func));
    const auto address = reinterpret_cast<uintptr_t>(held.get());
    return port.end.ask<void>(port.shared.toLog, [](LogSide& side, uintptr_t address) {
      return (*reinterpret_cast<std::function<kj::Promise<void>(LogSide&)>*>(address))(side);
    }, address).attach(kj::mv(held));
  }
  // Turns this loop until `done`.
  template <typename Done>
  static void waitUntil(kj::AsyncIoContext& io, Done done, const char* what) {
    for (const auto until = monotonicTimeMs() + 10000; !done();) {
      KJ_REQUIRE(monotonicTimeMs() < until, what);
      io.provider->getTimer().afterDelay(1 * kj::MILLISECONDS).wait(io.waitScope);
    }
  }
  // A key file of the cluster. Each key's secret is its digit, 64 times.
  static void writePeerKeys(const std::filesystem::path& path, std::vector<std::pair<std::string, char>> keys) {
    // Another file each time: a node notices a change by the file's identity and size.
    const auto staging = path.string() + ".new";
    {
      std::ofstream out(staging, std::ios::binary | std::ios::trunc);
      out << "{\"keys\":[";
      for (size_t i = 0; i < keys.size(); ++i) {
        out << (i ? "," : "") << "{\"id\":\"" << keys[i].first << "\",\"secret\":\"" << std::string(64, keys[i].second)
            << "\"}";
      }
      out << "]}";
    }
    std::filesystem::permissions(staging, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
    std::filesystem::rename(staging, path);
  }
  struct PeerTestIngress final: SelectedIngressOwner {
    void observeForwardingRefusals(uint64_t) override {}
    kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
        kj::AsyncInputStream&, Response&) override {
      KJ_FAIL_REQUIRE("unexpected public HTTP request in durable peer test");
    }
    kj::Promise<void> requestSelected(std::shared_ptr<const SelectedIngressRequest>, kj::HttpMethod method,
        kj::StringPtr url, const kj::HttpHeaders& headers, kj::AsyncInputStream& body, Response& response) override {
      return request(method, url, headers, body, response);
    }
  };

  // The production forwarding listener hands sessions to the log's loop.
  // CONTROL runs on the test thread.
  struct PeerNode {
    PeerNode(kj::AsyncIoContext& io, std::string nodeId, const std::filesystem::path& keys, uint32_t windowMs = 30000,
        uint64_t pendingHandshakes = PEER_PENDING_HANDSHAKES_MAX)
        : id(std::move(nodeId)), timer(io.provider->getTimer()), auth({keys.string(), windowMs}, id, timer),
          budget(std::make_shared<PeerInboundSessionBudget>(4, pendingHandshakes, 1000)),
          factory(bytes, tableBuilder, capnp::HttpOverCapnpFactory::LEVEL_2), table(tableBuilder.build()),
          forwarding(*io.lowLevelProvider, ingress, factory, routing,
              std::make_unique<NodeListenPlan>(io, "127.0.0.1:0", "127.0.0.1:0"), 1, {}, sockets, memory,
              nullptr, {}, ForwardingPeerConfig{
                .memberDirectory = &directory,
                .peerAuth = &auth,
                .inboundBudget = budget,
                .purposeRouter = router,
                .peerInvocationMailbox = std::make_shared<PeerInvocationMailbox>(),
                .createPeerControl = [] { return v1::rpc::PeerControl::Client(nullptr); },
              }),
          accepting(forwarding.run(timer).eagerlyEvaluate(nullptr)) {}
    std::string address() { return "127.0.0.1:" + std::to_string(forwarding.peerPort()); }
    void open(const std::filesystem::path& directory, const MemberTable& members) {
      std::filesystem::create_directories(directory);
      ObjectStoreConfig store;
      store.backend = "directory"; store.directory = directory / "store"; store.endpoint = "unused";
      port = kj::heap<DurableLogPort>(DurableLog::Settings{id, "instance-" + id, directory, {}}, store, timer, members,
          std::shared_ptr<NodeLease>(), DurableLog::Hooks{}, DurableLogPort::PeerSessions{&auth, 0, sockets});
    }

    const std::string id;
    kj::Timer& timer;
    PeerAuth auth;
    const std::shared_ptr<InvocationSocketBudget> sockets = std::make_shared<InvocationSocketBudget>(1024);
    const std::shared_ptr<PeerInboundSessionBudget> budget;
    const std::shared_ptr<PeerPurposeRouter> router = std::make_shared<PeerPurposeRouter>();
    capnp::ByteStreamFactory bytes;
    kj::HttpHeaderTable::Builder tableBuilder;
    capnp::HttpOverCapnpFactory factory;
    const kj::Own<const kj::HttpHeaderTable> table;
    IngressRoutingPublication routing;
    MemberDirectoryPublication directory;
    const std::shared_ptr<NativeExecutionByteBudget> memory = std::make_shared<NativeExecutionByteBudget>(64u << 20);
    PeerTestIngress ingress;
    ForwardingLoops forwarding;
    kj::Promise<void> accepting;
    kj::Own<DurableLogPort> port;
  };
  // Node `a` owns the records (epoch 7), node `b` holds them (epoch 9).
  static void openPeers(PeerNode& a, PeerNode& b, const std::filesystem::path& directory) {
    MemberTable members;
    members.members["a"] = {.id = "a", .address = a.address(), .epoch = "7", .startedAtUnixMs = 0};
    members.members["b"] = {.id = "b", .address = b.address(), .epoch = "9", .startedAtUnixMs = 0};
    auto forA = members;
    forA.heldEpochs = {"7"};
    members.heldEpochs = {"9"};
    a.open(directory / "a", forA);
    b.open(directory / "b", members);
  }
  // A CONNECT to a peer's log that `signer` signed, and the connection if it was accepted.
  struct Connected {
    uint32_t status;
    kj::Own<kj::NetworkAddress> address;
    kj::Own<kj::HttpClient> client;
    kj::Own<kj::AsyncIoStream> connection;
  };
  static kj::Promise<Connected> connectPeer(kj::AsyncIoContext& io, const kj::HttpHeaderTable& table, PeerAuth& signer,
      std::string target, std::string address, std::string protocol = "2") {
    auto parsed = co_await io.provider->getNetwork().parseAddress(address.c_str());
    auto client = kj::newHttpClient(io.provider->getTimer(), table, *parsed);
    kj::HttpHeaders headers(table);
    headers.addPtrPtr("X-Coworkerd-Peer-Protocol", protocol.c_str());
    headers.addPtrPtr("X-Coworkerd-Peer-Purpose", PEER_PURPOSE_DURABLE_LOG);
    signer.signConnect(headers, target, 0);
    auto tunnel = client->connect("coworkerd-peer", headers, {});
    const auto status = co_await kj::mv(tunnel.status);
    co_return Connected{status.statusCode, kj::mv(parsed), kj::mv(client), kj::mv(tunnel.connection)};
  }
  // A record of node a's log at its epoch 2, and the question for what node b holds of them.
  static std::string peerRecord(uint64_t seq) {
    LogRecord r;
    r.nodeEpoch = 2; r.nodeSeq = seq; r.shard = r.shardEpoch = 1;
    r.objectName = durableHostName(std::string(64, '1'), std::string(64, '2'), 1); r.dataEpoch = 1;
    r.kind = LogRecordKind::RESET; r.txn = seq;
    return frameRecords({encodeLogRecord(r)});
  }
  static DurableTailAsk peerAsk() {
    return {.namespaceId = std::string(64, '1'), .ownerNodeId = "a", .shard = 1, .shardEpoch = 1, .ownerNodeEpoch = 2};
  }

  // A node's log opens its sessions to its peers on its own loop and takes there those that peers open to it: the
  // records of a stream and the pages of a tail go from one log's loop to the other's, and the control loops only sign
  // and judge the handshakes. What waits for an answer is counted on the loop where it waits, a peer refuses what is
  // past its limits, and what the log keeps of a session it gives back when the session ends.
  static void peerSessions() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-peer-sessions-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    const std::filesystem::path dir(temp);
    auto io = kj::setupAsyncIo();
    auto& ws = io.waitScope;
    auto& timer = io.provider->getTimer();
    writePeerKeys(dir / "a.json", {{"k1", '1'}});
    writePeerKeys(dir / "b.json", {{"k1", '1'}});
    writePeerKeys(dir / "c.json", {{"k9", '9'}});
    PeerNode a(io, "a", dir / "a.json"), b(io, "b", dir / "b.json", 150);
    PeerAuth stranger({(dir / "c.json").string(), 30000}, "c", timer);
    openPeers(a, b, dir);
    const auto connect = [&](PeerAuth& signer, std::string protocol = "2") {
      return connectPeer(io, *a.table, signer, "b", b.address(), protocol).wait(ws);
    };
    using Counts = std::tuple<uint64_t, uint64_t, uint64_t>;
    const auto inbound = [&]() {
      const auto budget = b.budget->snapshot();
      return Counts(budget.pendingHandshakes, budget.activeSessions,
          b.sockets->snapshot().owned(InvocationSocket::PEER_INBOUND));
    };

    // Until the log has registered, the listener answers a CONNECT for it with 503.
    KJ_REQUIRE(connect(a.auth).status == 503);
    waitUntil(io, [&] { return inbound() == Counts(0, 0, 0); }, "the listener kept a refused handshake");
    a.port->start(7, a.router).wait(ws);
    b.port->start(9, b.router).wait(ws);
    KJ_REQUIRE(connect(stranger).status == 401);
    KJ_REQUIRE(b.auth.json().find("\"unknown-key\":1") != std::string::npos, b.auth.json().c_str());
    KJ_REQUIRE(connect(a.auth, "3").status == 409);
    KJ_REQUIRE(b.port->fences.empty(), "a refused session has a fence");
    {
      auto live = connect(a.auth);
      KJ_REQUIRE(live.status == 200 && b.port->fences.size() == 1);
      KJ_REQUIRE(inbound() == Counts(0, 1, 1), std::get<0>(inbound()), std::get<1>(inbound()), std::get<2>(inbound()));
    }
    waitUntil(io, [&] { return b.port->fences.empty() && inbound() == Counts(0, 0, 0); },
        "what a session holds is not given back when it ends");

    // The owner's stream, and the tail of what the peer holds of it, on one session.
    const DurableTailTarget target{"b", b.address(), "9", "instance-b"};
    const auto ask = peerAsk();
    kj::Own<DurableLog::PeerSink> sink;           // a's log's
    std::shared_ptr<DurableTailConnection> tail;  // a's log's
    const auto sequences = [](const DurableTailAnswer& answer) {
      std::vector<uint64_t> out;
      for (const auto& each : answer.records) out.push_back(each.record.nodeSeq);
      return out;
    };
    using Sequences = std::vector<uint64_t>;
    duringSide(*a.port, [&](LogSide& side) -> kj::Promise<void> {
      auto& hooks = side.log.hooks;
      sink = co_await hooks.openStream("b", 2, 1);
      auto first = sink->append(peerRecord(1), false, 0);
      auto second = sink->append(peerRecord(2), false, 0);
      auto third = sink->append(peerRecord(3), false, 0);
      KJ_REQUIRE((co_await first).sequence == 1 && (co_await second).sequence == 2 && (co_await third).sequence == 3);
      tail = co_await hooks.connectTail(target, {1, false});
      auto page = co_await tail->page(ask);
      KJ_REQUIRE(page.refusal.empty() && sequences(page) == Sequences({1, 2, 3}), page.refusal.c_str(), page.count);
      co_await sink->trim(1);
      co_await sink->drop({2});
      page = co_await tail->page(ask);
      KJ_REQUIRE(sequences(page) == Sequences({3}) && page.droppedTo == 1, page.count, page.droppedTo);
      bool refused = false;
      try { co_await hooks.openStream("c", 2, 1); } catch (const kj::Exception&) { refused = true; }
      KJ_REQUIRE(refused, "a stream to a node that is no member was opened");
    }).wait(ws);
    const auto sessions = [&](PeerNode& node) {
      return onSide(*node.port, [](LogSide& side) { return side.peers->json(); });
    };
    const auto opened = [](uint32_t attempts, uint32_t successes, uint32_t disconnects, uint32_t tailFailures) {
      return ",\"connectAttempts\":" + std::to_string(attempts) + ",\"successfulConnections\":" +
          std::to_string(successes) + ",\"disconnects\":" + std::to_string(disconnects) + ",\"tailFailures\":" +
          std::to_string(tailFailures) + "}}";
    };
    KJ_REQUIRE(sessions(a) == "{\"b\":{\"connected\":true,\"connecting\":false" + opened(1, 1, 0, 0), sessions(a).c_str());
    KJ_REQUIRE(sessions(b) == "{}", sessions(b).c_str());

    // What waits for an answer is counted where it waits: the peer's calls on the peer's log loop, the owner's records
    // on the owner's.
    const auto load = [&](PeerNode& node, const std::string& name) {
      const auto memory = node.port->memoryJson(0, 0).wait(ws), key = "\"" + name + "\":";
      const auto at = memory.find(key);
      KJ_REQUIRE(at != std::string::npos, memory.c_str());
      return memory.substr(at + key.size(), memory.find('}', at) + 1 - at - key.size());
    };
    const auto entries = [](uint64_t calls, uint64_t bytes) {
      return "{\"entries\":" + std::to_string(calls) + ",\"bytes\":" + std::to_string(bytes) + "}";
    };
    const auto gate = dir / "gate";
    onSide(*b.port, [&](LogSide& side) { side.log.peerAckGateForTest = gate; });
    std::ofstream(gate) << "closed";
    kj::Promise<DurableLog::PeerSink::Accepted> held = nullptr;  // a's log's
    onSide(*a.port, [&](LogSide&) { held = sink->append(peerRecord(4), false, 0); });
    const auto four = peerRecord(4).size();
    waitUntil(io, [&] { return load(b, "callsFromPeers") == entries(1, four); }, "a call that waits is not counted");
    KJ_REQUIRE(load(a, "recordsToPeers") == entries(1, four), load(a, "recordsToPeers").c_str());
    std::filesystem::remove(gate);
    duringSide(*a.port, [&](LogSide&) -> kj::Promise<void> {
      KJ_REQUIRE((co_await kj::mv(held)).sequence == 4);
      held = nullptr;
    }).wait(ws);
    KJ_REQUIRE(load(b, "callsFromPeers") == entries(0, 0) && load(a, "recordsToPeers") == entries(0, 0));

    // Past its limits the peer refuses what comes, and the owner sends it again. Here the calls that fill them are no
    // calls, and nobody answers them.
    std::vector<DurableLogPeers::Charge> charges;  // b's log's
    const auto fill = [&](std::string node, uint64_t calls, uint64_t bytes = 0) {
      onSide(*b.port, [&](LogSide& side) {
        const auto load = side.peers->nodeLoad(node);
        for (uint64_t i = 0; i < calls; ++i) charges.emplace_back(i == 0 ? bytes : 0, side.peers->fromPeers, load);
      });
    };
    const auto release = [&]() { onSide(*b.port, [&](LogSide&) { charges.clear(); }); };
    const auto full = [](const DurableLog::PeerSink::Accepted& answer) {
      return answer.sequence == 0 && answer.refusal.starts_with("full: ");
    };
    const auto sending = [&](std::function<kj::Promise<void>(LogSide&)> func) { duringSide(*a.port, std::move(func)).wait(ws); };
    sending([&](LogSide&) -> kj::Promise<void> {
      KJ_REQUIRE((co_await sink->append(peerRecord(10), false, 0)).sequence == 10);
      KJ_REQUIRE((co_await sink->append(peerRecord(11), false, 0)).sequence == 11);
    });
    // The calls of one node. A trim is left to the next one, a drop is taken all the same, and a tail is answered.
    fill("a", DurableLogPeers::MAX_CALLS_PER_NODE);
    sending([&](LogSide& side) -> kj::Promise<void> {
      KJ_REQUIRE(full(co_await sink->append(peerRecord(12), false, 0)), "a node's calls past its limit");
      co_await sink->trim(11);
      co_await sink->drop({10});
      bool refused = false;
      try {
        co_await side.log.hooks.openStream("b", 3, 1);
      } catch (const kj::Exception& error) {
        refused = std::string_view(error.getDescription().cStr()).find("full: ") != std::string_view::npos;
      }
      KJ_REQUIRE(refused, "a stream was opened for a node past its limit");
      auto page = co_await tail->page(ask);
      KJ_REQUIRE(page.refusal.empty() && sequences(page) == Sequences({3, 4, 11}), page.refusal.c_str(), page.count);
    });
    release();
    // The bytes of one node.
    fill("a", 1, DurableLogPeers::MAX_BYTES_PER_NODE);
    sending([&](LogSide&) -> kj::Promise<void> {
      KJ_REQUIRE(full(co_await sink->append(peerRecord(12), false, 0)), "a node's bytes past its limit");
    });
    release();
    // The end of a record whose first piece was taken. The piece does not spoil the next record, and the record after
    // that may come in pieces again.
    const auto thirteen = peerRecord(13), fifteen = peerRecord(15);
    sending([&](LogSide&) -> kj::Promise<void> {
      const auto piece = co_await sink->append(thirteen.substr(0, 5), true, 0);
      KJ_REQUIRE(piece.refusal.empty(), piece.refusal.c_str());
    });
    fill("a", DurableLogPeers::MAX_CALLS_PER_NODE);
    sending([&](LogSide&) -> kj::Promise<void> {
      KJ_REQUIRE(full(co_await sink->append(thirteen.substr(5), false, 5)));
    });
    release();
    sending([&](LogSide&) -> kj::Promise<void> {
      const auto next = co_await sink->append(peerRecord(14), false, 0);
      KJ_REQUIRE(next.sequence == 14, next.sequence, next.refusal.c_str());
      KJ_REQUIRE((co_await sink->append(fifteen.substr(0, 5), true, 0)).refusal.empty());
      KJ_REQUIRE((co_await sink->append(fifteen.substr(5), false, 5)).sequence == 15);
    });
    // The calls of all nodes: a tail is refused too.
    static_assert(DurableLogPeers::MAX_CALLS == 4 * DurableLogPeers::MAX_CALLS_PER_NODE);
    for (const char* node : {"w", "x", "y", "z"}) fill(node, DurableLogPeers::MAX_CALLS_PER_NODE);
    sending([&](LogSide&) -> kj::Promise<void> {
      KJ_REQUIRE(full(co_await sink->append(peerRecord(16), false, 0)), "the calls of all nodes past their limit");
      const auto page = co_await tail->page(ask);
      KJ_REQUIRE(page.refusal.starts_with("full: "), page.refusal.c_str());
    });
    release();
    KJ_REQUIRE(load(b, "callsFromPeers") == entries(0, 0), load(b, "callsFromPeers").c_str());

    // A failed page is counted once, and the session is not used for a tail again.
    sending([&](LogSide&) -> kj::Promise<void> {
      tail->failed();
      tail->failed();
      KJ_REQUIRE((co_await tail->page(ask)).sessionGone);
      tail = nullptr;
    });
    KJ_REQUIRE(sessions(a) == "{\"b\":{\"connected\":true,\"connecting\":false" + opened(1, 1, 0, 1), sessions(a).c_str());

    // A key that leaves the key file ends the sessions that it signed, windowMs after it left. The owner lets its
    // session go, and the peer gives back what the session held.
    writePeerKeys(dir / "b.json", {{"k2", '2'}});
    KJ_REQUIRE(b.auth.checkReload());
    timer.afterDelay(200 * kj::MILLISECONDS).wait(ws);
    b.auth.advanceRetirements();
    waitUntil(io, [&] { return sessions(a).find("\"disconnects\":1") != std::string::npos; },
        "the session of a retired key goes on");
    KJ_REQUIRE(onSide(*a.port, [](LogSide& side) { return side.peers->states.at("b").connection == kj::none; }),
        "the owner keeps a session that has ended");
    waitUntil(io, [&] { return b.port->fences.empty() && inbound() == Counts(0, 0, 0); },
        "what a retired session holds is not given back");
    KJ_REQUIRE(b.auth.json().find("\"retiredSessions\":1") != std::string::npos, b.auth.json().c_str());

    // The owner's next session is signed with its new key.
    bool refused = false;
    sending([&](LogSide& side) -> kj::Promise<void> {
      try { co_await side.log.hooks.openStream("b", 2, 16); } catch (const kj::Exception&) { refused = true; }
    });
    KJ_REQUIRE(refused, "a session signed with a key that the peer has not was opened");
    writePeerKeys(dir / "a.json", {{"k2", '2'}});
    KJ_REQUIRE(a.auth.checkReload());
    sending([&](LogSide& side) -> kj::Promise<void> {
      sink = co_await side.log.hooks.openStream("b", 2, 16);
      KJ_REQUIRE((co_await sink->append(peerRecord(16), false, 0)).sequence == 16);
      sink = nullptr;
    });
    KJ_REQUIRE(sessions(a) == "{\"b\":{\"connected\":true,\"connecting\":false" + opened(3, 2, 1, 1), sessions(a).c_str());

    // The peer goes. So does the owner's session, and nothing of either remains.
    b.port = nullptr;
    KJ_REQUIRE(b.router->ownerFor(PEER_PURPOSE_DURABLE_LOG) == nullptr, "a log that has gone still takes sessions");
    waitUntil(io, [&] { return sessions(a).find("\"disconnects\":2") != std::string::npos; }, "the peer's end is not seen");
    KJ_REQUIRE(onSide(*a.port, [](LogSide& side) { return side.peers->states.at("b").connection == kj::none; }),
        "the owner keeps a session that has ended");
    waitUntil(io, [&] { return inbound() == Counts(0, 0, 0); }, "a peer that has gone holds its sessions");

    // From then on the listener answers a CONNECT for the log 503 again, and each stream of the owner dials anew.
    KJ_REQUIRE(connect(a.auth).status == 503);
    const auto attempts = [&]() {
      return onSide(*a.port, [](LogSide& side) { return side.peers->states.at("b").connectAttempts; });
    };
    for (int i = 0; i < 2; ++i) {
      const auto before = attempts();
      std::string refusal;
      sending([&](LogSide& side) -> kj::Promise<void> {
        try {
          co_await side.log.hooks.openStream("b", 2, 17);
        } catch (const kj::Exception& error) {
          refusal = error.getDescription().cStr();
        }
      });
      KJ_REQUIRE(refusal.find("statusCode = 503") != std::string::npos && attempts() == before + 1,
          "the owner's stream is not refused by the listener, or is refused without a dial", refusal.c_str(), before,
          attempts());
    }
    waitUntil(io, [&] { return inbound() == Counts(0, 0, 0); }, "the listener kept a refused handshake");
  }

  // While the log stands still, no more of the node's pending handshakes wait for it than its inbox holds: the others
  // are closed, and the peers dial again. The acceptor checks the node's pending budget before reading a CONNECT.
  // A session that the log takes is counted as an active one and as a descriptor while it lives.
  static void peerInbox() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-peer-inbox-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    const std::filesystem::path dir(temp);
    auto io = kj::setupAsyncIo();
    auto& ws = io.waitScope;
    writePeerKeys(dir / "keys.json", {{"k1", '1'}});
    PeerAuth owner({(dir / "keys.json").string(), 30000}, "a", io.provider->getTimer());
    const auto standing = [&](uint64_t pendingHandshakes, uint32_t dials, uint32_t closed, uint64_t budgetRefused) {
      PeerNode b(io, "b", dir / "keys.json", 30000, pendingHandshakes);
      MemberTable members;
      members.heldEpochs = {"9"};
      b.open(dir / std::to_string(pendingHandshakes), members);
      b.port->start(9, b.router).wait(ws);
      std::atomic<bool> go = false;
      KJ_DEFER(go = true);
      b.port->shared.toLog->send([](LogSide&, uintptr_t go) {
        while (!reinterpret_cast<std::atomic<bool>*>(go)->load()) ::usleep(1000);
      }, reinterpret_cast<uintptr_t>(&go));
      std::vector<Connected> accepted;
      uint32_t closedSeen = 0;
      kj::Vector<kj::Promise<void>> dialing;
      for (uint32_t i = 0; i < dials; ++i) {
        dialing.add(connectPeer(io, *b.table, owner, "b", b.address()).then([&](Connected connected) {
          KJ_REQUIRE(connected.status == 200, connected.status);
          accepted.push_back(kj::mv(connected));
        }, [&](kj::Exception&&) { ++closedSeen; }).eagerlyEvaluate(nullptr));
      }
      const auto waiting = dials - closed;
      waitUntil(io, [&] { return closedSeen == closed && b.budget->snapshot().pendingHandshakes == waiting; },
          "the handshakes were not judged");
      io.provider->getTimer().afterDelay(20 * kj::MILLISECONDS).wait(ws);
      KJ_REQUIRE(closedSeen == closed && accepted.empty(), closedSeen, accepted.size());
      const auto pending = b.budget->snapshot();
      KJ_REQUIRE(pending.pendingHandshakes == waiting && pending.refused == budgetRefused,
          pending.pendingHandshakes, pending.refused);
      go = true;
      waitUntil(io, [&] { return accepted.size() == waiting; }, "the sessions that waited were not taken");
      const auto budget = b.budget->snapshot();
      const auto descriptors = b.sockets->snapshot().owned(InvocationSocket::PEER_INBOUND);
      KJ_REQUIRE(budget.pendingHandshakes == 0 && budget.activeSessions == waiting && descriptors == waiting,
          budget.pendingHandshakes, budget.activeSessions, descriptors);
      accepted.clear();
      waitUntil(io, [&] {
        const auto budget = b.budget->snapshot();
        return budget.activeSessions == 0 && budget.pendingHandshakes == 0 &&
            b.sockets->snapshot().owned(InvocationSocket::PEER_INBOUND) == 0;
      }, "sessions that ended are counted");
    };
    // The node's bound is below the inbox's, and then the inbox's below the node's.
    standing(4, 6, 2, 2);
    standing(PEER_PENDING_HANDSHAKES_MAX, DurableLogPeers::WAITING_SESSIONS + 8, 8, 0);
  }

  // Either log goes while its sessions have calls under way in both directions, or while a handshake is. Each thread
  // destroys what it made, and nothing of the sessions remains.
  static void peerSessionsEnd() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-peer-sessions-end-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    const std::filesystem::path dir(temp);
    auto io = kj::setupAsyncIo();
    auto& ws = io.waitScope;
    writePeerKeys(dir / "keys.json", {{"k1", '1'}});
    uint32_t heldRounds = 0;
    for (uint32_t round = 0; round < 12; ++round) {
      const auto directory = dir / std::to_string(round);
      PeerNode a(io, "a", dir / "keys.json"), b(io, "b", dir / "keys.json");
      openPeers(a, b, directory);
      a.port->start(7, a.router).wait(ws);
      b.port->start(9, b.router).wait(ws);
      const auto gate = directory / "gate";
      std::ofstream(gate) << "closed";
      onSide(*b.port, [&](LogSide& side) { side.log.peerAckGateForTest = gate; });
      const DurableTailTarget target{"b", b.address(), "9", "instance-b"};
      onSide(*a.port, [&](LogSide& side) {
        side.commands.add([](LogSide& side, DurableTailTarget target) -> kj::Promise<void> {
          auto sink = co_await side.log.hooks.openStream("b", 2, 1);
          auto tail = co_await side.log.hooks.connectTail(target, {1, false});
          kj::Vector<kj::Promise<void>> calls;
          for (uint64_t seq = 1; seq <= 20; ++seq) calls.add(sink->append(peerRecord(seq), false, 0).ignoreResult());
          calls.add(tail->page(peerAsk()).ignoreResult());
          co_await kj::joinPromises(calls.releaseAsArray());
          co_await kj::Promise<void>(kj::NEVER_DONE);
        }(side, target).catch_([](kj::Exception&&) {}));
      });
      // In a handshake, or with appends that wait for the peer's log.
      if (round % 3 != 0) {
        waitUntil(io, [&] { return onSide(*b.port, [](LogSide& side) { return side.peers->fromPeers->calls; }) == 20; },
            "the appends did not arrive");
        ++heldRounds;
      }
      if ((round / 3) % 2 == 0) {
        b.port = nullptr;
        waitUntil(io, [&] {
          return onSide(*a.port, [](LogSide& side) {
            const auto found = side.peers->states.find("b");
            return found == side.peers->states.end() || found->second.connection == kj::none;
          });
        }, "the owner keeps a session that has ended");
      }
      a.port = nullptr;
      b.port = nullptr;
      waitUntil(io, [&] {
        const auto budget = b.budget->snapshot();
        return budget.activeSessions == 0 && budget.pendingHandshakes == 0 &&
            b.sockets->snapshot().owned(InvocationSocket::PEER_INBOUND) == 0 &&
            a.sockets->snapshot().owned(InvocationSocket::PEER_OUTBOUND) == 0;
      }, "something of the sessions remains");
    }
    KJ_REQUIRE(heldRounds == 8);
  }

  // What one thread made, uses and destroys alone.
  struct OneThreadOnly {
    explicit OneThreadOnly(std::atomic<uint32_t>& alive): alive(alive) { ++alive; }
    ~OneThreadOnly() noexcept(false) { check(); --alive; }
    void check() const { KJ_ASSERT(home == std::this_thread::get_id(), "another thread's"); }
    const std::thread::id home = std::this_thread::get_id();
    std::atomic<uint32_t>& alive;
  };
  // A port whose log has two streams to a peer and the tail of another, with appends and pages there that are answered
  // at once, later and never. `held` counts what exists for that, all of it on the log's side.
  static kj::Own<DurableLogPort> busyPort(const std::filesystem::path& directory, kj::Timer& timer, std::atomic<uint32_t>& held,
      DurableLogConfig config = {}) {
    struct Sink final: DurableLog::PeerSink {
      Sink(kj::Timer& timer, std::atomic<uint32_t>& held): timer(timer), control(held) {}
      kj::Promise<Accepted> append(std::string records, bool, uint32_t) override {
        OneThreadOnly call(control.alive);
        if (records == "later") co_await timer.afterDelay(1 * kj::MILLISECONDS);
        if (records == "never") co_await kj::Promise<void>(kj::NEVER_DONE);
        call.check();
        co_return Accepted{records.size(), ""};
      }
      kj::Promise<void> trim(uint64_t) override { control.check(); return kj::READY_NOW; }
      kj::Promise<void> drop(std::vector<uint64_t>) override { control.check(); return kj::READY_NOW; }
      kj::Timer& timer;
      OneThreadOnly control;
    };
    ObjectStoreConfig store;
    store.backend = "directory"; store.directory = directory / "store"; store.endpoint = "unused";
    MembershipView membership;
    membership.heldEpochs.insert("1");
    auto port = kj::heap<DurableLogPort>(DurableLog::Settings{"node", "instance", directory, config}, store, timer,
        membership, std::shared_ptr<NodeLease>(), DurableLog::Hooks{});
    port->shared.toLog->send([](LogSide& side, uintptr_t address) {
      auto& held = *reinterpret_cast<std::atomic<uint32_t>*>(address);
      side.log.hooks.openStream = [&side, &held](std::string, uint64_t, uint64_t)
          -> kj::Promise<kj::Own<DurableLog::PeerSink>> {
        return kj::Own<DurableLog::PeerSink>(kj::heap<Sink>(side.timer, held));
      };
      side.log.hooks.connectTail = [&held](DurableTailTarget target, DurableTailRound)
          -> kj::Promise<std::shared_ptr<DurableTailConnection>> {
        auto connection = std::make_shared<DurableTailConnection>();
        connection->target = std::move(target);
        connection->page = [&held, own = std::make_shared<OneThreadOnly>(held)](DurableTailAsk ask)
            -> kj::Promise<DurableTailAnswer> {
          OneThreadOnly call(held);
          if (ask.afterSeq == 1) co_await kj::Promise<void>(kj::NEVER_DONE);
          co_return DurableTailAnswer{};
        };
        return connection;
      };
      side.commands.add([](LogSide& side, std::atomic<uint32_t>& held) -> kj::Promise<void> {
        OneThreadOnly own(held);
        auto first = co_await side.log.hooks.openStream("peer", 1, 1);
        auto second = co_await side.log.hooks.openStream("peer", 1, 2);
        auto tail = co_await side.log.hooks.connectTail(DurableTailTarget{"peer", "address", "5", "instance"}, {1, true});
        auto never = first->append("never", false, 0);
        auto neither = tail->page({.afterSeq = 1});
        for (;;) {
          auto later = second->append("later", false, 0);
          second->append("now", false, 0).detach([](kj::Exception&&) {});
          co_await tail->page({});
          co_await later;
          own.check();
        }
      }(side, held).catch_([](kj::Exception&&) {}));
    }, reinterpret_cast<uintptr_t>(&held));
    return port;
  }

  // Either side goes with entries, questions and answers under way in both directions. Each half is destroyed on its
  // own thread, and nothing of it remains.
  static void logEndsInFlight() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-log-in-flight-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    const std::string ns(64, '1');
    const DurableLog::ObjectIdentity object{ns, std::string(64, '2'), "tenant", 1, 1, 0};
    uint32_t answered = 0, refused = 0, news = 0;
    for (uint32_t round = 0; round < 60; ++round) {
      std::atomic<uint32_t> held = 0;
      const auto directory = std::filesystem::path(temp) / std::to_string(round);
      auto port = busyPort(directory, timer, held);
      port->listen({.objectChanged = [&](const DurableLogPort::ObjectNews&) { ++news; }});
      kj::Vector<kj::Promise<void>> asked;
      std::vector<kj::Own<void>> connections;
      const auto ask = [&](auto promise) {
        asked.add(promise.then([&answered, own = kj::heap<OneThreadOnly>(held)](auto&&...) { ++answered; },
            [&refused](kj::Exception&&) { ++refused; }));
      };
      port->start(1).then([&answered]() { ++answered; }, [&refused](kj::Exception&&) { ++refused; }).wait(io.waitScope);
      kj::Maybe<kj::Promise<void>> taken;
      for (uint32_t i = 0; i < 20; ++i) {
        ask(port->memoryJson(0, 0));
        ask(port->openObject(object, 1));
        ask(port->reserveObject(object, 1, "d0-1", 1, ""));
        connections.push_back(port->holdConnection(object, "d0-1", 1));
        port->setMembers({.heldEpochs = {"1"}});
        port->shared.toLog->send([](LogSide& side, uint32_t shard) {
          side.log.facetDeletedHook({"namespace", "object", "tenant", 1, 1, 0}, shard);
          side.log.hooks.line("in flight");
        }, i);
        if (round % 5 == 1) io.waitScope.poll(i % 4);
        // Some rounds end once the log has taken the questions up to a point and its answers to them have come back:
        // up to a point, not for a time, because the log's loop may get its turns late.
        if (round % 5 == 2 && i == round % 7 * 3) taken = port->end.ask<void>(port->shared.toLog, [](LogSide&) {
          return kj::Promise<void>(kj::READY_NOW);
        });
      }
      KJ_IF_SOME(promise, taken) promise.wait(io.waitScope);
      if (round % 5 == 3) {
        port->shared.toLog->send([](LogSide& side) { side.failed.fulfiller->reject(KJ_EXCEPTION(FAILED, "enough")); });
        if (round % 2) port->run().catch_([](kj::Exception&&) {}).wait(io.waitScope);
      }
      if (round % 2) { asked.clear(); connections.clear(); }
      port = nullptr;
      for (auto& promise : asked) promise.wait(io.waitScope);
      connections.clear();
      asked.clear();
      KJ_REQUIRE(held == 0, "something was left behind", round, held.load());
    }
    KJ_REQUIRE(answered > 100 && refused > 100 && news > 0, "no round met what it is for", answered, refused, news);

    // A line that the log writes just before its end, while the control loop does not turn, is written all the same.
    std::atomic<uint32_t> held = 0;
    auto port = busyPort(std::filesystem::path(temp) / "last", timer, held);
    port->start(1).wait(io.waitScope);
    std::atomic<bool> written = false;
    port->shared.toLog->send([](LogSide& side, uintptr_t written) {
      side.log.hooks.line("the last line");
      reinterpret_cast<std::atomic<bool>*>(written)->store(true);
    }, reinterpret_cast<uintptr_t>(&written));
    while (!written) ::usleep(1000);
    std::ostringstream out;
    auto* const before = std::cout.rdbuf(out.rdbuf());
    KJ_DEFER(std::cout.rdbuf(before));
    port = nullptr;
    KJ_REQUIRE(out.str().find("the last line") != std::string::npos, out.str().c_str());
  }

  // When the log cannot go on, the node hears why and ends (it waits for run()). Nobody waits for an answer for ever.
  static void logCannotGoOn() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-log-fails-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    const auto failure = [&](kj::Promise<void> promise) -> std::string {
      KJ_IF_SOME(error, kj::runCatchingExceptions([&]() { promise.wait(io.waitScope); })) return error.getDescription().cStr();
      return {};
    };
    std::atomic<uint32_t> held = 0;
    auto port = busyPort(temp, io.provider->getTimer(), held);
    port->start(1).wait(io.waitScope);
    auto running = port->run();
    auto waiting = port->end.ask<void>(port->shared.toLog, [](LogSide&) { return kj::Promise<void>(kj::NEVER_DONE); });
    settle(*port, io.waitScope);
    KJ_REQUIRE(held > 0 && !running.poll(io.waitScope) && !waiting.poll(io.waitScope));
    onLog(*port, [](DurableLog& log) {
      log.setNodeEpochHook([](uint64_t) { KJ_FAIL_REQUIRE("the epoch's log cannot be opened"); });
    });
    port->setNodeEpoch(2);
    const std::string reason = "the epoch's log cannot be opened";
    KJ_REQUIRE(failure(kj::mv(running)).ends_with(reason));
    KJ_REQUIRE(failure(kj::mv(waiting)).ends_with(reason), "the question that was open has another reason");
    KJ_REQUIRE(failure(port->stop(monotonicTimeMs()).ignoreResult()).ends_with(reason), "a later question has another reason");
    port->leaseSettled();
    port = nullptr;
    KJ_REQUIRE(held == 0);

    // It cannot even begin.
    DurableLogConfig config;
    config.segmentBytes = 1;
    DurableLogPort unusable({"node", "instance", temp, config}, {}, io.provider->getTimer(), MembershipView(), {}, {});
    KJ_REQUIRE(failure(unusable.run()).find("segmentBytes") != std::string::npos);
    KJ_REQUIRE(failure(unusable.start(1)).find("segmentBytes") != std::string::npos);
    // Its mailbox keeps nothing that is sent to it.
    const auto sent = std::make_shared<const int>(0);
    for (const auto until = monotonicTimeMs() + 5000;; ::usleep(1000)) {
      unusable.shared.toLog->send([](LogSide&, std::shared_ptr<const int>) {}, sent);
      if (sent.use_count() == 1) break;
      KJ_REQUIRE(monotonicTimeMs() < until, "the mailbox of a log that ended keeps what is sent", sent.use_count());
    }
  }

  // A log that turns as usual does not stand still, nor does one whose turn takes a few of the control loop's intervals,
  // even with the shortest confirmation timeout: nothing is refused, and the membership hears of no silence.
  static void logShortSilences() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-log-short-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    const DurableLog::ObjectIdentity object{std::string(64, '1'), std::string(64, '2'), "tenant", 1, 1, 0};
    std::atomic<uint32_t> held = 0;
    std::atomic<bool> go = false;
    DurableLogConfig config;
    config.confirmTimeoutMs = 100;
    auto port = busyPort(temp, timer, held, config);
    KJ_DEFER(go = true);
    port->start(1).wait(io.waitScope);
    const auto refused = [](const DurableLog::ObjectReady& answer) {
      return answer.status == 503 && answer.reason == "the durable log of this node stands still";
    };
    // As usual: the two loops' timers drift against each other.
    for (const auto until = monotonicTimeMs() + 2000; monotonicTimeMs() < until;) {
      KJ_REQUIRE(!refused(port->reserveObject(object, 1, "d0-1", 1, "").wait(io.waitScope)));
      KJ_REQUIRE(port->silentMs() == 0, port->silent);
      timer.afterDelay(5 * kj::MILLISECONDS).wait(io.waitScope);
    }
    // One turn of the log lasts until the control loop has counted 300 ms of it, and requests come before it and during
    // it. The turn ends by that count, not by the wall clock: where the timers fire late, fewer intervals fit in a given
    // time. The deadline only reports a hang.
    go = false;
    port->shared.toLog->send([](LogSide&, uintptr_t go) {
      while (!*reinterpret_cast<std::atomic<bool>*>(go)) ::usleep(1000);
    }, reinterpret_cast<uintptr_t>(&go));
    auto before = port->reserveObject(object, 1, "d0-1", 1, "");
    kj::Maybe<decltype(before)> during;
    double longest = 0;
    for (const auto until = monotonicTimeMs() + 10000; longest < 300 || during == kj::none;) {
      KJ_REQUIRE(monotonicTimeMs() < until, "the turn was not seen as one", longest);
      timer.afterDelay(5 * kj::MILLISECONDS).wait(io.waitScope);
      longest = std::max(longest, port->silent);
      if (during == kj::none && port->silent >= 200) during.emplace(port->reserveObject(object, 1, "d0-1", 1, ""));
      KJ_REQUIRE(port->silentMs() == 0, "the membership hears of a silence", port->silent);
    }
    go = true;
    KJ_REQUIRE(longest >= 300 && during != kj::none, "the turn was not seen as one", longest);
    KJ_REQUIRE(!refused(before.wait(io.waitScope)), "a request that waited for the turn is refused");
    KJ_REQUIRE(!refused(KJ_ASSERT_NONNULL(during).wait(io.waitScope)), "a request during the turn is refused");
  }

  // The log's loop stands still. The node goes on, says so where somebody looks, and refuses requests to objects after
  // the time that a write would wait. Then the log turns again.
  static void logStandsStill() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-log-stands-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    const std::string ns(64, '1');
    const DurableLog::ObjectIdentity object{ns, std::string(64, '2'), "tenant", 1, 1, 0};
    std::atomic<uint32_t> held = 0;
    std::atomic<bool> go = false, holding = false;
    DurableLogConfig config;
    config.confirmTimeoutMs = 2000;
    auto port = busyPort(temp, timer, held, config);
    KJ_DEFER(go = true);
    port->start(1).wait(io.waitScope);
    const auto pause = [&]() {
      go = false;
      holding = false;
      port->shared.toLog->send([](LogSide&, uintptr_t go, uintptr_t holding) {
        reinterpret_cast<std::atomic<bool>*>(holding)->store(true);
        while (!*reinterpret_cast<std::atomic<bool>*>(go)) ::usleep(1000);
      }, reinterpret_cast<uintptr_t>(&go), reinterpret_cast<uintptr_t>(&holding));
    };
    const std::string noAnswer = "{\"error\":\"the durable log has not answered\",\"silentMs\":";
    const auto refused = [](const DurableLog::ObjectReady& answer) {
      return !answer.ready && answer.status == 503 && answer.code == "STORAGE_UNAVAILABLE" &&
          answer.reason == "the durable log of this node stands still";
    };
    for (int round = 0; round < 2; ++round) {
      KJ_REQUIRE(!port->stateJson("null").wait(io.waitScope).starts_with(noAnswer));
      KJ_REQUIRE(!port->memoryJson(0, 0).wait(io.waitScope).starts_with(noAnswer));
      KJ_REQUIRE(!refused(port->reserveObject(object, 1, "d0-1", 1, "").wait(io.waitScope)));
      pause();
      const auto began = monotonicTimeMs();
      auto opening = port->openObject(object, 1);
      auto reserving = port->reserveObject(object, 1, "d0-1", 1, "");
      // The state is asked once the control loop counts the turn that holds the log. From then on each of its intervals
      // adds to the count, and the first one is due long before the state's limit, however late the timers fire. What
      // the control loop counts while the state waits says that the state did not stop it and waited less than the log
      // takes to stand still. The wall clock says only that the state waited its limit: a timer may fire late, never
      // early. The deadline only reports a hang.
      for (const auto until = monotonicTimeMs() + 10000; !holding;) {
        KJ_REQUIRE(monotonicTimeMs() < until, "the log does not take the turn that holds it");
        timer.afterDelay(1 * kj::MILLISECONDS).wait(io.waitScope);
      }
      const auto atHold = port->silent;
      for (const auto until = monotonicTimeMs() + 10000; port->silent <= atHold;) {
        KJ_REQUIRE(monotonicTimeMs() < until, "the control loop counts no silence", port->silent);
        timer.afterDelay(5 * kj::MILLISECONDS).wait(io.waitScope);
      }
      const auto counted = port->silent;
      const auto asked = monotonicTimeMs();
      KJ_REQUIRE(port->stateJson("null").wait(io.waitScope).starts_with(noAnswer));
      const auto answered = monotonicTimeMs();
      KJ_REQUIRE(answered - asked >= 990 && port->silent > counted && port->silent - counted < 1800, "the state waited",
          answered - asked, counted, port->silent);
      KJ_REQUIRE(!opening.poll(io.waitScope) && !reserving.poll(io.waitScope), "nobody waits for the log");
      KJ_REQUIRE(refused(opening.wait(io.waitScope)) && refused(reserving.wait(io.waitScope)));
      KJ_REQUIRE(port->silentMs() >= 2000 && monotonicTimeMs() - began >= 1800);
      // Nobody begins to wait now.
      auto state = port->stateJson("null"), memory = port->memoryJson(0, 0);
      KJ_REQUIRE(state.poll(io.waitScope) && state.wait(io.waitScope).starts_with(noAnswer));
      KJ_REQUIRE(memory.poll(io.waitScope) && memory.wait(io.waitScope).starts_with(noAnswer));
      auto late = port->openObject(object, 1);
      KJ_REQUIRE(late.poll(io.waitScope) && refused(late.wait(io.waitScope)));
      go = true;
      while (port->silentMs() != 0) timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
    }

    // What stops the whole node is no silence of the log.
    settle(*port, io.waitScope);
    pause();
    ::usleep(3'000'000);
    go = true;
    for (int i = 0; i < 50; ++i) {
      timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
      KJ_REQUIRE(port->silentMs() < 1500, "the log is blamed for what stopped the node", port->silentMs());
    }
  }

  // The event loop trace has a file for each of the two loops, and each loop writes to its own.
  static void logLoopTrace() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-log-trace-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    const auto path = temp + "/trace";
    KJ_SYSCALL(::setenv("COWORKERD_EVENT_LOOP_TRACE", path.c_str(), 1));
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    eventLoopTrace::openTrace();
    auto sampling = eventLoopTrace::runTimer(timer);
    std::atomic<uint32_t> held = 0;
    {
      auto port = busyPort(temp, timer, held);
      port->start(1).wait(io.waitScope);
      port->stateJson("null").wait(io.waitScope);
      // The log's loop has a sample by the time a timer that it sets now fires: the sample was set earlier and is due
      // sooner. On this loop a sample is recorded when it fires and sets the next one then, so the second one recorded
      // from now on was set after the state began. So many samples, not a time: where timers fire late, fewer fit in
      // one. The deadline only reports a hang.
      port->end.ask<void>(port->shared.toLog, [](LogSide& side) { return side.timer.afterDelay(2 * kj::MILLISECONDS); })
          .wait(io.waitScope);
      const auto from = eventLoopTrace::trace->count;
      const auto samples = [from]() {
        uint32_t found = 0;
        for (auto i = from; i < eventLoopTrace::trace->count; ++i) {
          found += eventLoopTrace::trace->data[i % eventLoopTrace::Trace::CAPACITY].kind == eventLoopTrace::TIMER;
        }
        return found;
      };
      for (const auto until = monotonicTimeMs() + 10000; samples() < 2;) {
        KJ_REQUIRE(monotonicTimeMs() < until, "this loop records no samples", samples());
        timer.afterDelay(1 * kj::MILLISECONDS).wait(io.waitScope);
      }
    }
    // By kind: how many, and when the last one began.
    const auto kinds = [](const std::string& path) {
      auto content = std::make_unique<eventLoopTrace::Trace>();
      std::ifstream in(path, std::ios::binary);
      KJ_REQUIRE(in.read(reinterpret_cast<char*>(content.get()), sizeof(*content)).good(), path.c_str());
      std::map<uint64_t, std::pair<uint32_t, uint64_t>> found;
      for (uint64_t i = 0; i < content->count; ++i) {
        auto& kind = found[content->data[i].kind];
        ++kind.first;
        kind.second = std::max(kind.second, content->data[i].beganNs);
      }
      return found;
    };
    auto control = kinds(path), log = kinds(path + ".durable-log");
    KJ_REQUIRE(log[eventLoopTrace::STATE_JSON].first == 1 && log[eventLoopTrace::TIMER].first > 0);
    KJ_REQUIRE(!control.contains(eventLoopTrace::STATE_JSON) && control[eventLoopTrace::TIMER].first > 0);
    KJ_REQUIRE(control[eventLoopTrace::TIMER].second > log[eventLoopTrace::STATE_JSON].second,
        "the control loop's samples after the log's start went elsewhere");
  }

  // What a process wrote before it ended is read and handled before its end is answered, and nobody hears of the end
  // before that: an image of the object that is made after the end holds all of it.
  static void processEnd() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-process-end-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    ObjectStoreConfig store;
    store.backend = "directory"; store.directory = temp; store.endpoint = "unused";
    MembershipView membership;
    DurableLog log({"node", "instance", temp, {}}, store, io.provider->getNetwork(), io.provider->getTimer(),
        *io.lowLevelProvider, membership, {});
    log.setNodeEpoch(1).wait(io.waitScope);

    int ends[2];
    KJ_SYSCALL(::socketpair(AF_UNIX, SOCK_STREAM, 0, ends));
    kj::OwnFd process(ends[1]);
    log.openChannel("d0-1", 1, kj::OwnFd(ends[0]));
    auto& channel = log.channels.at("d0-1");
    channel.pid = 321;

    const std::string ns(64, '1'), id(64, '2');
    const auto name = durableHostName(ns, id, 1);
    const auto key = name + "/0";
    auto& object = log.objects[name];
    log.locate(object, ns, id, 1);
    std::filesystem::create_directories(object.positionPath(temp).parent_path());
    object.objectName = name;
    object.state = DurableLog::ObjectState::LOCAL;
    object.cacheOpen = true;
    object.openEpoch = object.openGeneration = 1;
    auto& facet = object.facets[0];
    facet.open = true;
    facet.processId = channel.processId;
    facet.openEpoch = facet.openGeneration = 1;
    channel.openFacets.emplace(key, DurableLog::Channel::Open{{1, 1}, 9});

    const auto append = [](std::string& out, uint64_t value, int bytes) {
      for (int i = 0; i < bytes; ++i) out.push_back(char(value >> (8 * i)));
    };
    std::string written;
    const auto closed = [&](uint64_t openId, uint64_t databaseBytes) {
      append(written, 1 + 8 + 2 + key.size() + 8 + 8, 4);
      written.push_back('\x07');
      append(written, openId, 8);
      append(written, key.size(), 2);
      written += key;
      append(written, 1, 8);
      append(written, databaseBytes, 8);
    };
    // More than one read takes, and the one that counts is the last.
    while (written.size() <= 65536) closed(1, 4096);
    closed(9, 8192);
    int sendBuffer = 128 * 1024;
    KJ_SYSCALL(::setsockopt(process.get(), SOL_SOCKET, SO_SNDBUF, &sendBuffer, sizeof sendBuffer));
    KJ_REQUIRE(::send(process.get(), written.data(), written.size(), MSG_DONTWAIT) == ssize_t(written.size()));

    // The process's end of the socket stays open: another process may have inherited it.
    auto drained = log.drainChannel("d0-1");
    log.processEnded("d0-1").wait(io.waitScope);
    KJ_REQUIRE(!log.channels.contains("d0-1"));
    KJ_REQUIRE(!facet.open && facet.databaseBytes == 8192 && object.state == DurableLog::ObjectState::LOCAL,
        "the last words of the process were lost", facet.databaseBytes);
    drained.wait(io.waitScope);
    // It is asked for a process that has no channel, too.
    log.processEnded("d0-1").wait(io.waitScope);
    log.drainChannel("d0-1").wait(io.waitScope);

    // The end can be found at any step of a read that is under way.
    for (uint32_t steps = 0; steps < 20; ++steps) {
      const auto next = "d0-" + std::to_string(steps + 2);
      KJ_SYSCALL(::socketpair(AF_UNIX, SOCK_STREAM, 0, ends));
      process = kj::OwnFd(ends[1]);
      log.openChannel(next, steps + 2, kj::OwnFd(ends[0]));
      auto& reopened = log.channels.at(next);
      reopened.pid = 321;
      reopened.openFacets.emplace(key, DurableLog::Channel::Open{{1, 1}, 9});
      object.cacheOpen = facet.open = true;
      object.openEpoch = object.openGeneration = facet.openEpoch = facet.openGeneration = 1;
      facet.processId = next;
      io.waitScope.poll();
      written.clear();
      closed(9, 16384 + steps);
      KJ_REQUIRE(::send(process.get(), written.data(), written.size(), MSG_DONTWAIT) == ssize_t(written.size()));
      io.waitScope.poll(steps);
      log.processEnded(next).wait(io.waitScope);
      KJ_REQUIRE(!facet.open && facet.databaseBytes == 16384 + steps, steps, facet.databaseBytes);
    }

#ifdef __linux__
    // Somebody who has inherited the process's end writes to it whenever the log has read from it.
    KJ_SYSCALL(::socketpair(AF_UNIX, SOCK_STREAM, 0, ends));
    process = kj::OwnFd(ends[1]);
    KJ_SYSCALL(::setsockopt(process.get(), SOL_SOCKET, SO_SNDBUF, &sendBuffer, sizeof sendBuffer));
    log.openChannel("d0-inherited", 23, kj::OwnFd(ends[0]));
    log.channels.at("d0-inherited").pid = 321;
    written.clear();
    while (written.size() <= 65536) closed(1, 4096);
    const auto write = [&] {
      KJ_REQUIRE(::send(process.get(), written.data(), written.size(), MSG_DONTWAIT) == ssize_t(written.size()));
    };
    write();
    uint32_t reads = 0;
    observeRecv = [&] { if (++reads < 1000) write(); };
    log.processEnded("d0-inherited").wait(io.waitScope);
    observeRecv = nullptr;
    KJ_REQUIRE(reads == 2 && !log.channels.contains("d0-inherited"), "the log read more than the process can have written", reads);
#endif

    // The cluster tests cut a channel: its socket is gone before its process is.
    KJ_SYSCALL(::socketpair(AF_UNIX, SOCK_STREAM, 0, ends));
    process = kj::OwnFd(ends[1]);
    log.openChannel("d0-cut", 22, kj::OwnFd(ends[0]));
    log.cutChannelForTest = std::filesystem::path(temp) / "cut";
    std::ofstream(log.cutChannelForTest) << "d0-cut";
    {
      auto peers = log.peerLoop().eagerlyEvaluate(nullptr);
      io.waitScope.poll();
    }
    char byte;
    KJ_REQUIRE(!log.channels.at("d0-cut").open && ::recv(process.get(), &byte, 1, MSG_DONTWAIT) == 0);
    drained = log.drainChannel("d0-cut");
    log.processEnded("d0-cut").wait(io.waitScope);
    drained.wait(io.waitScope);
    KJ_REQUIRE(!log.channels.contains("d0-cut"));

    // The node opens a channel and ends it, and the log takes it over in the order of these words.
    DurableLogPort port({"node", "instance", temp, {}}, store, io.provider->getTimer(), membership, {}, {});
    for (uint32_t generation = 1; generation <= 20; ++generation) {
      const auto next = "d0-" + std::to_string(generation);
      KJ_SYSCALL(::socketpair(AF_UNIX, SOCK_STREAM, 0, ends));
      process = kj::OwnFd(ends[1]);
      port.channelOpened(next, generation, kj::OwnFd(ends[0]));
      auto& object = onLog(port, [&](DurableLog& log) -> DurableLog::Object& {
        auto& object = log.objects[name];
        log.locate(object, ns, id, 1);
        object.objectName = name;
        object.state = DurableLog::ObjectState::LOCAL;
        object.cacheOpen = object.facets[0].open = true;
        object.openEpoch = object.openGeneration = object.facets[0].openEpoch = object.facets[0].openGeneration = 1;
        object.facets[0].processId = next;
        log.channels.at(next).pid = 321;
        log.channels.at(next).openFacets.emplace(key, DurableLog::Channel::Open{{1, 1}, 9});
        return object;
      });
      written.clear();
      closed(9, 32768 + generation);
      KJ_REQUIRE(::send(process.get(), written.data(), written.size(), MSG_DONTWAIT) == ssize_t(written.size()));
      drained = port.drainChannel(next);
      if (generation < 20) {
        port.processEnded(next).wait(io.waitScope);
      } else {
        // The node's own end does not wait for this answer: the stop, which reaches the log with it, does.
        std::promise<void> together;
        auto held = laterOnLog(port, [&](DurableLog&) { together.get_future().wait(); });
        auto ended = port.processEnded(next);
        auto stopping = port.stop(monotonicTimeMs() + 1000);
        auto between = laterOnLog(port, [&](DurableLog& log) { return log.stopped && log.channels.contains(next); });
        together.set_value();
        KJ_REQUIRE(!between.get(), "the log refuses already what the process has yet to say");
        KJ_REQUIRE(stopping.wait(io.waitScope) && onLog(port, [](DurableLog& log) { return log.stopped; }));
        ended.wait(io.waitScope);
      }
      drained.wait(io.waitScope);
      KJ_REQUIRE(onLog(port, [&](DurableLog& log) {
        return !log.channels.contains(next) && !object.facets.at(0).open && object.facets.at(0).databaseBytes == 32768 + generation;
      }), "the last words of the process were lost", generation);
    }
  }

  static void threadedChannelEof() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-threaded-eof-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    kj::HttpHeaderTable::Builder builder;
    auto ifNoneMatch = builder.add("If-None-Match");
    auto table = builder.build();
    HeldStore store(*table, ifNoneMatch);
    auto listener = io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
    kj::HttpServer server(timer, *table, store);
    auto listening = server.listenHttp(*listener).eagerlyEvaluate(nullptr);
    ObjectStoreConfig config;
    config.bucket = "b";
    config.endpoint = "http://127.0.0.1:" + std::to_string(listener->getPort());
    config.accessKey = "test-only";
    config.secretKey = "test-only";
    MembershipView membership;
    membership.heldEpochs.insert("1");
    size_t closeCalls = 0;
    DurableLog::Hooks hooks;
    hooks.closeObjects = [&](std::string) -> kj::Promise<void> { ++closeCalls; co_return; };
    DurableLog log({"node", "instance", temp, {}}, config, io.provider->getNetwork(), timer,
        *io.lowLevelProvider, membership, std::move(hooks));
    log.setNodeEpoch(1).wait(io.waitScope);

    const std::string ns(64, '1'), id(64, '2');
    store.objects[shardEpochKey(ns, 0, 1)] =
        shardEpochJson({ns, "node", "first", "instance", "nonce", "", 0, 1, 1, 1, 1});
    const auto name = durableHostName(ns, id, 1);
    auto& object = log.objects[name];
    log.locate(object, ns, id, 1);
    object.objectName = name;
    object.tenant = "tenant";
    object.state = DurableLog::ObjectState::LOCAL;
    object.shardEpoch = object.openEpoch = object.openGeneration = 1;

    const int peer = attachChannel(log, "d0-7", 7);
    auto& channel = log.channels.at("d0-7");
    object.dispatchedChannel = channel.processId;
    auto& facet = object.facets[0];
    facet.processId = channel.processId;
    facet.open = true;
    channel.openFacets[name + "/0"] = {{object.openEpoch, object.openGeneration}, 1};
    ::close(peer);
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(channel.reader)).wait(io.waitScope);

    KJ_REQUIRE(!channel.open && channel.openFacets.empty() && !facet.open,
        "EOF must close the facet registration");
    KJ_REQUIRE(object.state == DurableLog::ObjectState::REPAIR,
        "EOF with an open facet must mark the local image for repair");
    log.closeChannel("d0-7");  // The pool has reaped the old generation.
    timer.timeoutAfter(5 * kj::SECONDS, log.rebuild(name, "repair after threaded EOF", false)).wait(io.waitScope);
    KJ_REQUIRE(object.state == DurableLog::ObjectState::LOCAL && closeCalls == 0,
        "repair after the generation exits must preserve the other durable processes");
  }

  static void threadedChannel() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-threaded-channel-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    kj::TimerImpl clock(kj::origin<kj::TimePoint>());
    ObjectStoreConfig store;
    store.backend = "directory"; store.directory = temp; store.endpoint = "unused";
    MembershipView membership;
    DurableLog log({"node", "instance", temp, {}}, store, io.provider->getNetwork(), clock,
        *io.lowLevelProvider, membership, {});
    log.setNodeEpoch(1).wait(io.waitScope);
    const int peer = attachChannel(log, "d0-7", 7);
    auto child = io.lowLevelProvider->wrapSocketFd(peer, kj::LowLevelAsyncIoProvider::TAKE_OWNERSHIP);
    auto& channel = log.channels.at("d0-7");
    const auto integer = [](std::string& out, uint64_t value, int size) {
      for (int i = 0; i < size; ++i) out.push_back(char(value >> (i * 8)));
    };
    const auto text = [&](std::string& out, std::string_view value) {
      integer(out, value.size(), 2);
      out += value;
    };
    const auto receive = [&]() {
      auto& timer = io.provider->getTimer();
      kj::byte length[4];
      timer.timeoutAfter(kj::SECONDS, child->read(kj::arrayPtr(length, sizeof(length)))).wait(io.waitScope);
      uint32_t size = 0;
      for (unsigned i = 0; i < sizeof(length); ++i) size |= uint32_t(length[i]) << (8 * i);
      KJ_REQUIRE(size > 0 && size <= 1024, "invalid node WAL reply length", size);
      std::string reply(size, '\0');
      timer.timeoutAfter(kj::SECONDS,
          child->read(kj::arrayPtr(reinterpret_cast<kj::byte*>(reply.data()), reply.size()))).wait(io.waitScope);
      return reply;
    };
    const auto expectReply = [&](uint8_t type, uint64_t id, std::optional<uint8_t> status = {}) {
      std::string expected(1, char(type));
      integer(expected, id, 8);
      if (status) integer(expected, *status, 1);
      KJ_REQUIRE(receive() == expected, "unexpected node WAL reply", type, id);
    };
    const auto hello = [&](uint64_t generation) {
      std::string body(1, '\x01');
      integer(body, 321, 4);
      integer(body, 0, 8);
      integer(body, 1, 4);
      integer(body, generation, 8);
      return body;
    };
    KJ_IF_SOME(error, kj::runCatchingExceptions([&] { log.onMessage(channel, hello(8)); })) {
      KJ_REQUIRE(error.getDescription().contains("threaded WAL readiness mismatch"));
    } else {
      KJ_FAIL_REQUIRE("another generation negotiated this WAL channel");
    }
    KJ_REQUIRE(channel.pid == 0);
    log.onMessage(channel, hello(7));
    KJ_REQUIRE(channel.pid == 321);
    std::string ready(1, '\x05');
    integer(ready, 1, 4);
    integer(ready, 7, 8);
    KJ_REQUIRE(receive() == ready);

    const std::string ns(64, '1'), id(64, '2');
    const auto name = durableHostName(ns, id, 1);
    const auto key = name + "/0";
    auto& object = log.objects[name];
    log.locate(object, ns, id, 1);
    std::filesystem::create_directories(object.positionPath(temp).parent_path());
    object.objectName = name;
    object.state = DurableLog::ObjectState::LOCAL;
    object.openEpoch = 1;
    object.openGeneration = 2;
    object.dispatchedChannel = channel.processId;
    const auto forOpen = [&](uint8_t type, uint64_t openId) {
      std::string body(1, char(type));
      integer(body, openId, 8);
      text(body, key);
      return body;
    };
    const auto open = [&](uint64_t openId, uint32_t frames = 0) {
      auto body = forOpen(3, openId);
      text(body, name);
      text(body, object.storageId);
      integer(body, 0, 4); // root facet
      integer(body, 0, 4); // parent
      text(body, "");
      integer(body, 0, 4); // salts
      integer(body, 0, 4);
      integer(body, frames, 4);
      integer(body, 0, 8); // WAL bytes
      integer(body, 8192, 8); // database bytes
      log.onMessage(channel, body);
    };
    const auto close = [&](uint64_t openId, uint64_t bytes) {
      auto body = forOpen(7, openId);
      integer(body, 0, 8);
      integer(body, bytes, 8);
      log.onMessage(channel, body);
    };
    const auto checkpoint = [&](uint64_t openId, uint64_t bytes) {
      auto body = forOpen(4, openId);
      integer(body, 0, 8); // WAL generation
      for (int i = 0; i < 4; ++i) integer(body, 0, 4); // salts, frames and confirmed frames
      integer(body, bytes, 8);
      log.onMessage(channel, body);
    };
    open(11);
    expectReply(7, 11, 0);
    close(11, 8192);
    open(21);
    expectReply(7, 21, 0);
    std::string staleFrames(1, '\x02');
    integer(staleFrames, 11, 8); // old open ID
    integer(staleFrames, 101, 8); // request ID
    text(staleFrames, key);
    text(staleFrames, name);
    text(staleFrames, object.storageId);
    integer(staleFrames, 0, 4); // root facet
    integer(staleFrames, 0, 4); // parent
    text(staleFrames, "");
    integer(staleFrames, 1, 8); // WAL generation
    for (const auto value : {0, 0, 4096, 1, 1, 1}) integer(staleFrames, value, 4);
    for (unsigned i = 0; i < 3; ++i) integer(staleFrames, 0, 8); // timestamps
    staleFrames.append(1 + 24 + 4096, '\0'); // no WAL header, one frame
    log.onMessage(channel, staleFrames);
    expectReply(1, 101, 1);
    KJ_REQUIRE(channel.frames == 0 && log.nextSeq == 0, "a stale open cannot submit frames");
    checkpoint(21, 12288);
    checkpoint(11, 1);
    close(11, 2);
    KJ_REQUIRE(channel.openFacets.at(key).id == 21 && object.facets.at(0).open && object.cacheOpen);
    KJ_REQUIRE(object.facets.at(0).databaseBytes == 12288 && log.checkpoints == 1);
    auto drained = log.drainChannel("d0-7");
    KJ_REQUIRE(!drained.poll(io.waitScope) && channel.draining, "drain must wait for the current SQLite open");
    expectReply(6, 21);
    close(21, 16384);
    KJ_REQUIRE(!channel.openFacets.contains(key) && !object.facets.at(0).open && !object.cacheOpen);
    KJ_REQUIRE(object.facets.at(0).databaseBytes == 16384);
    KJ_REQUIRE(drained.poll(io.waitScope), "the current database close completes the drain");

    channel.draining = false;
    const DurableLog::ObjectIdentity identity{ns, id, "tenant", 1, 1, 0};
    object.shardEpoch = 1;
    {
      // A request that was given to the process before the drain can still open files there.
      auto given = log.reserveObject(identity, "d0", 7);
      KJ_REQUIRE(given.ready);
      given.hold.sent();
      auto unsent = log.reserveObject(identity, "d0", 7);
      KJ_REQUIRE(unsent.ready);
      auto waits = log.drainChannel("d0-7");
      KJ_REQUIRE(!log.reserveObject(identity, "d0", 7).ready, "a draining process gets no request");
      KJ_REQUIRE(!waits.poll(io.waitScope));
      open(23);
      expectReply(7, 23, 0);
      expectReply(6, 23);
      close(23, 16384);
      KJ_REQUIRE(!waits.poll(io.waitScope), "a request of the process is still running");
      unsent.hold.neverSent();
      KJ_REQUIRE(!waits.poll(io.waitScope));
      given.hold.finish();
      KJ_REQUIRE(waits.poll(io.waitScope));
      channel.draining = false;
    }
    const auto send = [&](std::string_view definition) {
      auto reserved = log.reserveObject(identity, "d0", 7, definition);
      KJ_REQUIRE(reserved.ready);
      reserved.hold.sent();
      return kj::mv(reserved.hold);
    };
    auto call = send("old-definition");
    open(25);
    expectReply(7, 25, 0);
    KJ_REQUIRE(log.reserveObject(identity, "d0", 7, "new-definition").code == "DO_VERSION_DRAINING");
    expectReply(6, 25);
    close(25, 16384);
    KJ_REQUIRE(log.reserveObject(identity, "d0", 7, "new-definition").code == "DO_VERSION_DRAINING",
        "the live call keeps its old definition even after SQLite close");
    call.finish();
    const auto stored = object.storageId;
    auto replacing = log.reserveObject(identity, "d0", 7, "new-definition");
    KJ_REQUIRE(replacing.ready &&
        object.threadedDefinition == "new-definition" && object.storageId == stored);
    clock.advanceTo(clock.now() + kj::MILLISECONDS);
    call = kj::mv(replacing.hold);
    call.sent();
    open(24);
    expectReply(7, 24, 0);
    KJ_REQUIRE(log.reserveObject(identity, "d0", 7, "third-definition").code == "DO_VERSION_DRAINING");
    expectReply(6, 24);
    const auto forcedAt = clock.now() + 30 * kj::SECONDS;
    clock.advanceTo(forcedAt - kj::MILLISECONDS);
    {
      kj::byte unexpected;
      KJ_REQUIRE(!child->tryRead(&unexpected, 1, 1).poll(io.waitScope),
          "a completed drain must not close the replacement, and its own drain must wait for the deadline");
    }
    KJ_REQUIRE(log.reserveObject(identity, "d0", 7, "third-definition").code == "DO_VERSION_DRAINING");
    clock.advanceTo(forcedAt);
    expectReply(8, 24);
    KJ_REQUIRE(!log.reserveObject(identity, "d0", 7, "third-definition").generationMustClose,
        "an unacknowledged close can still finish within the confirmation interval");
    clock.advanceTo(forcedAt + 5 * kj::SECONDS);
    KJ_REQUIRE(log.reserveObject(identity, "d0", 7, "third-definition").generationMustClose,
        "lack of a close acknowledgement enables the generation fallback");
    close(24, 16384);
    const auto acknowledged = log.reserveObject(identity, "d0", 7, "third-definition");
    KJ_REQUIRE(acknowledged.code == "DO_VERSION_DRAINING" && !acknowledged.generationMustClose,
        "an acknowledged close does not replace the process while the last call unwinds");
    call.finish();
    call = send("third-definition");
    KJ_REQUIRE(log.reserveObject(identity, "d0", 7, "fourth-definition").code == "DO_VERSION_DRAINING");
    clock.advanceTo(clock.now() + 30 * kj::SECONDS);
    {
      kj::byte unexpected;
      KJ_REQUIRE(!child->tryRead(&unexpected, 1, 1).poll(io.waitScope),
          "the deadline has no open ID to address until the root registers");
    }
    open(28);
    expectReply(7, 28, 1);
    expectReply(8, 28);
    unsigned resetReports = 0;
    log.setActorResetHook([&](const DurableLog::ObjectIdentity& reset, std::string_view code) {
      KJ_REQUIRE(reset.namespaceId == ns && reset.objectId == id && reset.dataEpoch == 1);
      KJ_REQUIRE(code == "CPU_LIMIT_EXCEEDED");
      ++resetReports;
    });
    const auto reportReset = [&](uint64_t openId) {
      std::string body(1, char(11));
      integer(body, openId, 8);
      text(body, name);
      text(body, "CPU_LIMIT_EXCEEDED");
      log.onMessage(channel, body);
    };
    reportReset(24);
    reportReset(28);
    KJ_REQUIRE(resetReports == 1, "only the latest open can report an actor reset");
    close(28, 16384);
    call.finish();
    call = send("fourth-definition");
    const auto applied = [&](const char* status) {
      log.setCatalog({std::make_shared<const DeploymentState::NamespaceOwners>(DeploymentState::NamespaceOwners{
          {ns, {.tenant = "tenant", .className = "Root", .status = status}}}),
          std::make_shared<const TenantView::StorageQuotas>(TenantView::StorageQuotas{{"small", 4096}})});
    };
    KJ_REQUIRE(log.catalog.active(ns) && log.catalog.quotaBytes("small") == 0, "without a catalog nothing is refused");
    applied("active");
    KJ_REQUIRE(log.catalog.active(ns) && !log.catalog.active(std::string(64, 'f')));
    KJ_REQUIRE(log.catalog.quotaBytes("small") == 4096 &&
        log.catalog.quotaBytes("other") == TenantQuotas{}.durableObjectBytes);
    open(26);
    expectReply(7, 26, 0);
    applied("deleting");
    KJ_REQUIRE(log.drainThreadedNamespaces({ns}).empty());
    expectReply(6, 26);
    close(26, 16384);
    call.finish();
    open(27);  // A descriptor sent just before the deletion reached the child late.
    expectReply(7, 27, 1);
    expectReply(6, 27);
    close(27, 16384);
    KJ_REQUIRE(log.drainThreadedNamespaces({ns}) == std::vector<std::string>{ns});
    log.setCatalog({});

    open(29, 1);
    std::string broken(1, '\x03');
    integer(broken, 29, 8);
    KJ_REQUIRE(receive().starts_with(broken), "the node must report the position mismatch to this open");
    expectReply(7, 29, 1);
    KJ_REQUIRE(object.state == DurableLog::ObjectState::REPAIR);
    close(29, 16384);

    object.state = DurableLog::ObjectState::LOCAL;
    open(30);
    expectReply(7, 30, 0);
    object.state = DurableLog::ObjectState::REBUILDING;
    object.holders[channel.processId].requests = 1;
    auto closing = log.closeThreadedObject(name);
    KJ_REQUIRE(!closing.poll(io.waitScope), "recovery must wait for SQLite to close");
    expectReply(6, 30);
    close(30, 16384);
    clock.advanceTo(clock.now() + 10 * kj::MILLISECONDS);
    KJ_REQUIRE(!closing.poll(io.waitScope), "a dispatched call still holds the old image");
    object.holders[channel.processId].requests = 0;
    clock.advanceTo(clock.now() + 10 * kj::MILLISECONDS);
    KJ_REQUIRE(closing.poll(io.waitScope) && closing.wait(io.waitScope));

    object.state = DurableLog::ObjectState::LOCAL;
    open(31);
    expectReply(7, 31, 0);
    object.state = DurableLog::ObjectState::REBUILDING;
    auto lost = log.closeThreadedObject(name);
    KJ_REQUIRE(!lost.poll(io.waitScope));
    expectReply(6, 31);
    // Deliver a whole message with a truncated checkpoint body before EOF.
    const auto incompleteCheckpoint = forOpen(4, 31);
    integer(channel.inbox, incompleteCheckpoint.size(), 4);
    channel.inbox += incompleteCheckpoint;
    const auto completedCheckpoints = log.checkpoints;
    const auto receivedMessages = channel.messages;
    log.channelEnded(channel, "test channel EOF");
    KJ_REQUIRE(channel.messages == receivedMessages + 1 && log.checkpoints == completedCheckpoints,
        "a truncated checkpoint report cannot advance the checkpoint state");
    clock.advanceTo(clock.now() + 10 * kj::MILLISECONDS);
    KJ_REQUIRE(lost.poll(io.waitScope) && !lost.wait(io.waitScope),
        "EOF without process exit is not proof of close");

    // Model a ready image and replacement generation. Even then, EOF cannot
    // authorize dispatch while the process pool still tracks the old owner.
    object.state = DurableLog::ObjectState::LOCAL;
    const int replacement = attachChannel(log, "d0-8", 8);
    KJ_DEFER(::close(replacement));
    log.onMessage(log.channels.at("d0-8"), hello(8));
    KJ_REQUIRE(log.reserveObject(identity, "d0", 8).code == "DO_UNAVAILABLE");
    log.closeChannel("d0-7");  // Called by the process pool after reaping the generation.
    KJ_REQUIRE(log.reserveObject(identity, "d0", 8).ready,
        "generation exit can release the old image without a CLOSED record");
  }

  // A request registers with its object before it is handed over. One that never left leaves no trace: the object can be
  // opened by another process, and nothing waits for an open that nobody will make.
  static void objectHolds() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-object-holds-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    kj::TimerImpl clock(kj::origin<kj::TimePoint>());
    kj::HttpHeaderTable::Builder builder;
    auto ifNoneMatch = builder.add("If-None-Match");
    auto table = builder.build();
    HeldStore remote(*table, ifNoneMatch);
    auto listener = io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
    kj::HttpServer server(io.provider->getTimer(), *table, remote);
    auto listening = server.listenHttp(*listener).eagerlyEvaluate(nullptr);
    ObjectStoreConfig store;
    store.bucket = "b";
    store.endpoint = "http://127.0.0.1:" + std::to_string(listener->getPort());
    store.accessKey = "test-only"; store.secretKey = "test-only";
    MembershipView membership;
    DurableLog log({"node", "instance", temp, {}}, store, io.provider->getNetwork(), clock,
        *io.lowLevelProvider, membership, {});
    log.setNodeEpoch(1).wait(io.waitScope);

    const auto integer = [](std::string& out, uint64_t value, int size) {
      for (int i = 0; i < size; ++i) out.push_back(char(value >> (i * 8)));
    };
    const auto text = [&](std::string& out, std::string_view value) {
      integer(out, value.size(), 2);
      out += value;
    };
    std::map<std::string, kj::AutoCloseFd> children;
    const auto attach = [&](uint64_t generation) {
      const auto channel = "d0-" + std::to_string(generation);
      const int child = attachChannel(log, channel, generation);
      children.emplace(channel, kj::AutoCloseFd(child));
      std::string hello(1, '\x01');
      integer(hello, 321, 4);
      integer(hello, 0, 8);
      integer(hello, 1, 4);
      integer(hello, generation, 8);
      log.onMessage(log.channels.at(channel), hello);
    };
    attach(7);
    attach(8);

    const std::string ns(64, '1');
    using Hold = DurableLog::ObjectHold;
    struct Subject {
      DurableLog::ObjectIdentity identity;
      DurableLog::Object& object;
    };
    uint32_t created = 0;
    const auto subject = [&]() {
      char id[65];
      snprintf(id, sizeof(id), "%064x", ++created);
      const DurableLog::ObjectIdentity identity{ns, id, "tenant", 1, 1, created};
      const auto name = durableHostName(ns, id, 1);
      auto& object = log.objects[name];
      log.locate(object, ns, id, 1);
      std::filesystem::create_directories(object.positionPath(temp).parent_path());
      object.objectName = name;
      object.state = DurableLog::ObjectState::LOCAL;
      object.shardEpoch = 1;
      object.shard = created;
      return Subject{identity, object};
    };
    const auto reserve = [&](const Subject& on, uint64_t generation, std::string_view definition = {}) {
      auto reserved = log.reserveObject(on.identity, "d0", generation, definition);
      KJ_REQUIRE(reserved.ready, reserved.code.c_str(), reserved.reason.c_str());
      return kj::mv(reserved.hold);
    };
    const auto send = [&](const Subject& on, uint64_t generation, std::string_view definition = {}) {
      auto hold = reserve(on, generation, definition);
      hold.sent();
      return hold;
    };
    const auto refused = [&](const Subject& on, uint64_t generation) {
      return log.reserveObject(on.identity, "d0", generation).code == "DO_UNAVAILABLE";
    };
    const auto untouched = [&](const DurableLog::Object& object) {
      return object.holders.empty() && object.dispatchedChannel.empty() && object.dispatchPending == 0 &&
          !object.cacheOpen;
    };
    // FROM_OPEN and FROM_CLOSED of the object's root. An open that does not match the dispatch throws here, and ends
    // the channel with every object on it in production.
    uint64_t opens = 0;
    const auto open = [&](DurableLog::Object& object, const std::string& channel) {
      std::string body(1, '\x03');
      integer(body, ++opens, 8);
      text(body, object.objectName + "/0");
      text(body, object.objectName);
      text(body, object.storageId);
      integer(body, 0, 4); // root facet
      integer(body, 0, 4); // parent
      text(body, "");
      for (int i = 0; i < 3; ++i) integer(body, 0, 4); // salts and frames
      integer(body, 0, 8); // WAL bytes
      integer(body, 8192, 8); // database bytes
      log.onMessage(log.channels.at(channel), body);
      KJ_REQUIRE(object.facets.at(0).open);
    };
    const auto close = [&](DurableLog::Object& object, const std::string& channel) {
      std::string body(1, '\x07');
      integer(body, opens, 8);
      text(body, object.objectName + "/0");
      integer(body, 0, 8);
      integer(body, 8192, 8);
      log.onMessage(log.channels.at(channel), body);
      KJ_REQUIRE(!object.facets.at(0).open);
    };

    { // A request that is sent.
      const auto one = subject();
      auto& object = one.object;
      auto call = send(one, 7);
      KJ_REQUIRE(object.holders.at("d0-7").requests == 1 && object.dispatchedChannel == "d0-7" && object.cacheOpen &&
          object.dispatchPending == 1 && object.lastAccessMs != 0);
      KJ_REQUIRE(refused(one, 8));
      call.finish();
      call.neverSent();
      KJ_REQUIRE(object.holders.empty() && object.dispatchPending == 1 && object.cacheOpen);
      KJ_REQUIRE(refused(one, 8), "the generation may still open the files for the request that ended");
      open(object, "d0-7");
      KJ_REQUIRE(object.dispatchPending == 0);
      close(object, "d0-7");
      KJ_REQUIRE(!object.cacheOpen && object.dispatchedChannel == "d0-7" && refused(one, 8));
    }
    { // A request that never left: refused after it was handed over, or given up before that.
      const auto one = subject();
      auto call = send(one, 7);
      KJ_REQUIRE(refused(one, 8));
      call.neverSent();
      KJ_REQUIRE(untouched(one.object));
      call.finish();
      { auto dropped = reserve(one, 7); }
      KJ_REQUIRE(untouched(one.object));
      call = send(one, 8);
      open(one.object, "d0-8");
      KJ_REQUIRE(one.object.dispatchedChannel == "d0-8");
    }
    { // The definition of a request that never left does not drain anything.
      const auto one = subject();
      auto call = send(one, 7, "old-definition");
      KJ_REQUIRE(log.reserveObject(one.identity, "d0", 7, "new-definition").code == "DO_VERSION_DRAINING");
      call.neverSent();
      send(one, 7, "new-definition").neverSent();
      send(one, 7, "old-definition").neverSent();
      KJ_REQUIRE(untouched(one.object));
    }
    { // Moves. Only the last owner gives the place back, and only once.
      const auto one = subject();
      const auto two = subject();
      auto first = reserve(one, 7);
      Hold call = kj::mv(first);
      first.neverSent();
      first.finish();
      KJ_REQUIRE(one.object.holders.at("d0-7").requests == 1 && one.object.dispatchPending == 1);
      call = reserve(two, 7);
      KJ_REQUIRE(untouched(one.object) && two.object.holders.at("d0-7").requests == 1);
      auto other = reserve(two, 7);
      call.neverSent();
      call.neverSent();
      KJ_REQUIRE(two.object.holders.at("d0-7").requests == 1 && two.object.dispatchPending == 1);
      other.neverSent();
      KJ_REQUIRE(untouched(two.object));
    }
    { // Two requests that never left.
      const auto one = subject();
      auto& object = one.object;
      auto first = send(one, 7);
      auto second = send(one, 7);
      first.neverSent();
      KJ_REQUIRE(object.dispatchedChannel == "d0-7" && object.dispatchPending == 1 && object.cacheOpen);
      KJ_REQUIRE(refused(one, 8), "the other request still holds the object");
      second.neverSent();
      KJ_REQUIRE(untouched(object));
    }
    { // One that never left, before and after one that did.
      const auto one = subject();
      auto& object = one.object;
      auto before = send(one, 7);
      auto call = send(one, 7);
      auto after = send(one, 7);
      before.neverSent();
      KJ_REQUIRE(object.holders.at("d0-7").requests == 2 && object.dispatchPending == 2);
      call.finish();
      after.neverSent();
      KJ_REQUIRE(object.holders.empty() && object.dispatchPending == 1 && object.cacheOpen && refused(one, 8),
          "the open of the request that left is still on its way");
      open(object, "d0-7");
    }
    { // The generation opens and closes the files for others before the request is known never to have left.
      const auto one = subject();
      auto& object = one.object;
      auto unused = send(one, 7, "old-definition");
      auto first = send(one, 7, "old-definition");
      open(object, "d0-7");
      first.finish();
      close(object, "d0-7");
      auto second = send(one, 7, "old-definition");
      unused.neverSent();
      second.finish();
      KJ_REQUIRE(object.holders.empty() && object.dispatchPending == 1);
      KJ_REQUIRE(log.reserveObject(one.identity, "d0", 7, "new-definition").code == "DO_VERSION_DRAINING",
          "the open of the second request is still on its way");
      open(object, "d0-7");
    }
    { // The files are open, and then closed.
      const auto one = subject();
      auto& object = one.object;
      auto first = send(one, 7);
      open(object, "d0-7");
      auto unused = send(one, 7);
      KJ_REQUIRE(object.dispatchPending == 0, "the files are open already");
      unused.neverSent();
      KJ_REQUIRE(object.dispatchedChannel == "d0-7" && object.cacheOpen && object.facets.at(0).open);
      first.finish();
      close(object, "d0-7");
      KJ_REQUIRE(!object.cacheOpen);
      unused = send(one, 7);
      KJ_REQUIRE(object.dispatchPending == 1 && object.cacheOpen);
      unused.neverSent();
      KJ_REQUIRE(object.dispatchPending == 0 && !object.cacheOpen && object.dispatchedChannel == "d0-7");
      open(object, "d0-7"); // The generation knows the object and may open the files again by itself.
    }
    { // A rebuild waits for a request that may arrive, and for nothing after it is known never to have left.
      const auto one = subject();
      auto& object = one.object;
      auto first = send(one, 7);
      open(object, "d0-7");
      first.finish();
      auto unused = send(one, 7);
      object.state = DurableLog::ObjectState::REBUILDING;
      auto closing = log.closeThreadedObject(object.objectName);
      KJ_REQUIRE(!closing.poll(io.waitScope));
      close(object, "d0-7");
      clock.advanceTo(clock.now() + 10 * kj::MILLISECONDS);
      KJ_REQUIRE(!closing.poll(io.waitScope), "the request may still reach the generation");
      unused.neverSent();
      clock.advanceTo(clock.now() + 10 * kj::MILLISECONDS);
      KJ_REQUIRE(closing.poll(io.waitScope) && closing.wait(io.waitScope));
    }
    { // The shard is lost in the meantime.
      const auto one = subject();
      const auto two = subject();
      auto call = send(one, 7);
      auto late = send(two, 7);
      for (const auto* each : {&one, &two}) {
        log.fenceOwner(ns, each->identity.shard, 1, "test", false);
        KJ_REQUIRE(log.reserveObject(each->identity, "d0", 7).code == "DO_SHARD_EPOCH_MISMATCH");
      }
      const auto writes = log.positionWrites;
      call.neverSent();
      KJ_REQUIRE(one.object.holders.empty() && one.object.dispatchedChannel.empty() &&
          one.object.dispatchPending == 0 && log.positionWrites == writes,
          "the files of an object that is not this node's any more are left alone");
      // The node takes the shard again. One hold of the first epoch is still out.
      Subject again[] = {one, two};
      for (auto& each : again) {
        each.identity.shardEpoch = each.object.shardEpoch = 2;
        each.object.state = DurableLog::ObjectState::LOCAL;
        each.object.cacheOpen = false;
      }
      send(again[0], 8).neverSent();
      auto next = send(again[1], 7);
      late.neverSent();
      KJ_REQUIRE(two.object.holders.at("d0-7").requests == 1 && two.object.dispatchPending == 1);
      open(two.object, "d0-7");
    }
    { // The process ends in the meantime.
      attach(9);
      const auto one = subject();
      const auto two = subject();
      const auto three = subject();
      auto call = send(one, 9);
      auto late = send(two, 9);
      auto lateSent = send(three, 9);
      log.channelEnded(log.channels.at("d0-9"), "test channel EOF");
      KJ_REQUIRE(log.reserveObject(one.identity, "d0", 9).channelMissing);
      KJ_REQUIRE(refused(one, 8), "the request keeps the object until its end is known");
      call.neverSent();
      KJ_REQUIRE(untouched(one.object));
      send(one, 8).neverSent();
      // The process pool reaps the generation; the objects go on to the next one before the other holds end.
      log.closeChannel("d0-9");
      children.erase("d0-9");
      auto next = send(two, 8);
      late.neverSent();
      KJ_REQUIRE(two.object.dispatchedChannel == "d0-8" && two.object.dispatchPending == 1 &&
          two.object.holders.size() == 1 && two.object.cacheOpen);
      open(two.object, "d0-8");
      auto other = send(three, 8);
      lateSent.finish();
      KJ_REQUIRE(three.object.dispatchPending == 1);
      other.neverSent();
      KJ_REQUIRE(untouched(three.object));
    }
    { // The production bind wrapper settles the dispatch hold even while a
      // capability returned by that bind retains its native report source.
      namespace rpc = v1::rpc;
      const auto one = subject();
      auto held = send(one, 7);
      open(one.object, "d0-7");
      auto memory = std::make_shared<NativeExecutionByteBudget>(1 << 20);
      NativeStartReports reports(memory);
      auto sender = reports.reserve(1, 1, 7);
      KJ_REQUIRE(sender.has_value());
      auto source = std::move(*sender).activate();
      source->submitted(); source->admitted();
      class Value final: public rpc::JsRpcTarget::Server {
      public:
        explicit Value(std::shared_ptr<NativeStartReports::Source> source): source(std::move(source)) {}
        kj::Promise<void> call(CallContext context) override {
          context.getResults().getResult().setAs<capnp::Text>("retained");
          return kj::READY_NOW;
        }
      private:
        std::shared_ptr<NativeStartReports::Source> source;
      };
      class Target final: public rpc::JsRpcTarget::Server {
      public:
        explicit Target(std::shared_ptr<NativeStartReports::Source> source): source(std::move(source)) {}
        kj::Promise<void> call(CallContext context) override {
          context.getResults().getResult().setAs<rpc::JsRpcTarget>(kj::heap<Value>(std::move(source)));
          return kj::READY_NOW;
        }
      private:
        std::shared_ptr<NativeStartReports::Source> source;
      };
      rpc::JsRpcTarget::Client bound = kj::heap<binding_rpc::RpcDescriptorTarget>(
          rpc::JsRpcTarget::Client(kj::heap<Target>(source)), [source] {
        source->httpResponseStarted(); source->httpRequestFinished();
      });
      source.reset();
      auto request = bound.callRequest();
      request.setMethodName(binding_rpc::JS_RPC_BIND_METHOD);
      request.getOperation().setGetProperty();
      rpc::JsRpcTarget::Client retained = request.send().wait(io.waitScope).getResult().getAs<rpc::JsRpcTarget>();
      bound = nullptr;
      auto update = reports.take();
      KJ_REQUIRE(update.has_value() && !update->terminal && update->report.admitted &&
          update->report.httpEvents.requestFinished, "bind must settle before the retained capability ends");
      if (update->report.settlesDispatchHold(update->terminal)) held.finish();
      KJ_REQUIRE(one.object.holders.empty(), "a returned RPC capability must not retain the object's dispatch hold");
      KJ_REQUIRE(reports.size() == 1 && !reports.take().has_value(), "the retained capability still owns its session");

      // Run the full recovery path, including its real fallback hook. The
      // retained RPC capability must not force a reset of unrelated objects.
      unsigned fallbacks = 0;
      log.hooks.closeObjects = [&](std::string) -> kj::Promise<void> { ++fallbacks; co_return; };
      KJ_DEFER(log.hooks.closeObjects = {});
      membership.heldEpochs.insert("1");
      log.store->put(shardEpochKey(ns, one.object.shard, 1), shardEpochJson(
          {ns, "node", "first", "instance", "nonce", "", one.object.shard, 1, 1, 1, 1})).wait(io.waitScope);
      auto recovering = log.rebuild(one.object.objectName, "retained RPC capability fixture", false);
      KJ_REQUIRE(!recovering.poll(io.waitScope));
      close(one.object, "d0-7");
      clock.advanceTo(clock.now() + 10 * kj::MILLISECONDS);
      io.provider->getTimer().timeoutAfter(5 * kj::SECONDS, kj::mv(recovering)).wait(io.waitScope);
      KJ_REQUIRE(one.object.state == DurableLog::ObjectState::LOCAL && fallbacks == 0,
          "targeted recovery must finish without resetting the other durable processes");
      KJ_REQUIRE(retained.callRequest().send().wait(io.waitScope).getResult().getAs<capnp::Text>() == "retained");
      retained = nullptr;
      io.waitScope.poll();
      auto end = reports.take();
      KJ_REQUIRE(end.has_value() && end->terminal && reports.size() == 0);
      held.finish(); // A later terminal record cannot finish a second hold.
      KJ_REQUIRE(one.object.holders.empty());
    }
    { // The real grant/report queues can cross loops; the raw object hold cannot.
      // Delay consumption until after open+close, or process/shard loss on either
      // side of ticket take. A new process must then be able to open the object.
      for (unsigned mode = 0; mode < 5; ++mode) {
        const auto one = subject();
        const uint64_t generation = 20 + mode;
        attach(generation);
        const auto channel = "d0-" + std::to_string(generation);
        auto held = send(one, generation);
        auto memory = std::make_shared<NativeExecutionByteBudget>(1 << 20);
        NativeStartReports reports(memory);
        auto source = reports.reserve(1, 1, generation);
        auto receiver = ExecutionGrantHandoff::reserve(memory);
        KJ_REQUIRE(source.has_value() && receiver.has_value());
        ExecutionGrant grant("object-call", 1, 1, "d0", generation, "definition", "{}", false);
        grant.nativeStart = std::move(source);
        KJ_REQUIRE(receiver->sender().publish(std::move(grant)) == ExecutionGrantHandoff::Published::ACCEPTED);
        const bool taken = mode == 0 || mode == 2 || mode == 4;
        std::promise<void> reached, release;
        auto released = release.get_future();
        std::thread transport([receiver = std::move(*receiver), taken, &reached,
            released = std::move(released)]() mutable {
          if (taken) {
            auto delivery = receiver.take();
            KJ_REQUIRE(delivery.has_value());
            auto report = std::move(*delivery->grant.nativeStart).activate();
            report->submitted();
            reached.set_value(); released.wait();
          } else {
            reached.set_value(); released.wait();
            receiver.cancel();
          }
        });
        reached.get_future().wait();
        if (mode == 0) {
          open(one.object, channel);
          close(one.object, channel);
        } else if (mode <= 2) {
          log.channelEnded(log.channels.at(channel), "held grant process loss");
          log.closeChannel(channel); // Reaped, not merely EOF.
          children.erase(channel);
        } else {
          log.fenceOwner(ns, one.identity.shard, 1, "held grant shard loss", false);
        }
        release.set_value(); transport.join();
        auto end = reports.take();
        KJ_REQUIRE(end.has_value() && end->terminal && end->report.provesNeverSent() == !taken);
        if (end->report.provesNeverSent()) held.neverSent(); else held.finish();
        KJ_REQUIRE(reports.size() == 0 && one.object.holders.empty());
        if (mode == 0) {
          KJ_REQUIRE(one.object.dispatchPending == 0,
              "late terminal report must not wait for a second file open");
          log.closeChannel(channel);
          children.erase(channel);
        } else if (mode >= 3) {
          // The fenced generation is reaped before this node takes the shard again.
          log.closeChannel(channel);
          children.erase(channel);
          one.object.shardEpoch = 2;
          one.object.state = DurableLog::ObjectState::LOCAL;
          one.object.cacheOpen = false;
        }
        Subject next = one;
        next.identity.shardEpoch = next.object.shardEpoch;
        auto replacement = send(next, 8);
        open(next.object, "d0-8");
        close(next.object, "d0-8");
        replacement.finish();
        KJ_REQUIRE(next.object.dispatchPending == 0 && next.object.holders.empty(),
            "grant loss must not strand the next process's object");
      }
    }
    { // A refusal registers nothing. "Not ready" is said only of what can pass: the caller may start again.
      const auto one = subject();
      const auto answered = [&](const DurableLog::ObjectIdentity& identity, uint64_t generation,
          const std::string& code, bool notReady) {
        auto answer = log.reserveObject(identity, "d0", generation);
        KJ_REQUIRE(!answer.ready && answer.code == code && answer.notReady == notReady,
            answer.code.c_str(), answer.reason.c_str());
        answer.hold.sent();
        answer.hold.finish();
        KJ_REQUIRE(untouched(one.object) && one.object.lastAccessMs == 0);
        return answer.channelMissing;
      };
      log.channels.at("d0-8").draining = true;
      answered(one.identity, 8, "DO_UNAVAILABLE", true);
      log.channels.at("d0-8").draining = false;
      const auto pid = std::exchange(log.channels.at("d0-8").pid, 0);
      KJ_REQUIRE(!answered(one.identity, 8, "DO_UNAVAILABLE", true));
      log.channels.at("d0-8").pid = pid;
      for (const auto state : {DurableLog::ObjectState::UNKNOWN, DurableLog::ObjectState::REPAIR,
          DurableLog::ObjectState::REBUILDING}) {
        one.object.state = state;
        answered(one.identity, 8, "DO_RECOVERING", true);
      }
      one.object.state = DurableLog::ObjectState::LOCAL;
      log.epochChanging = true;
      answered(one.identity, 8, "STORAGE_UNAVAILABLE", true);
      log.epochChanging = false;

      KJ_REQUIRE(answered(one.identity, 99, "STORAGE_UNAVAILABLE", false));
      auto later = one.identity;
      later.shardEpoch = 2;
      answered(later, 8, "DO_SHARD_EPOCH_MISMATCH", false);
      one.object.state = DurableLog::ObjectState::GONE;
      answered(one.identity, 8, "DO_SHARD_EPOCH_MISMATCH", false);
      one.object.state = DurableLog::ObjectState::LOCAL;
      log.recoveryWriteFailed = true;
      answered(one.identity, 8, "STORAGE_UNAVAILABLE", false);
      log.recoveryWriteFailed = false;
      send(one, 8).neverSent();
    }
#if COWORKERD_TEST_FAILS_ALLOCATIONS
    { // Neither does a reservation that fails half-way.
      const auto one = subject();
      auto& object = one.object;
      auto call = send(one, 7);
      uint32_t failures = 0;
      for (bool done = false; !done;) {
        std::optional<DurableLog::ObjectReservation> answer;
        failAllocation = failures + 1;
        try {
          answer.emplace(log.reserveObject(one.identity, "d0", 7));
        } catch (const std::bad_alloc&) {
          ++failures;
        }
        done = std::exchange(failAllocation, 0) != 0;
        KJ_REQUIRE(done == answer.has_value());
        KJ_REQUIRE(object.holders.at("d0-7").requests == 1 + done && object.dispatchPending == 1u + done, failures);
      }
      KJ_REQUIRE(failures >= 3, "the check, the registration and the hold all need memory", failures);
      KJ_REQUIRE(object.holders.at("d0-7").requests == 1);
      call.neverSent();
      KJ_REQUIRE(untouched(object));
    }
#endif
    { // A hold that outlives the log finds it gone.
      auto other = kj::heap<DurableLog>(DurableLog::Settings{"node", "instance", temp, {}}, store,
          io.provider->getNetwork(), clock, *io.lowLevelProvider, membership, DurableLog::Hooks{});
      const auto present = other->present;
      KJ_REQUIRE(*present == other.get());
      other = nullptr;
      KJ_REQUIRE(*present == nullptr);
    }
  }

  // A request asks for the object's files and then for its place with a process, each in a turn of the log's own. What
  // changes between a question, its answer and the use of the answer leaves nothing behind.
  static void objectBoundary() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-object-boundary-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    ObjectStoreConfig store;
    store.backend = "directory"; store.directory = temp; store.endpoint = "unused";
    MembershipView membership;
    auto portOwn = kj::heap<DurableLogPort>(DurableLog::Settings{"node", "instance", temp, {}}, store,
        io.provider->getTimer(), membership, std::shared_ptr<NodeLease>(), DurableLog::Hooks{});
    auto& port = *portOwn;
    duringLog(port, [](DurableLog& log) { return log.setNodeEpoch(1); }).wait(io.waitScope);
    const auto settle = [&] { DurableLogChannelTest::settle(port, io.waitScope); };

    const auto integer = [](std::string& out, uint64_t value, int size) {
      for (int i = 0; i < size; ++i) out.push_back(char(value >> (i * 8)));
    };
    const auto text = [&](std::string& out, std::string_view value) {
      integer(out, value.size(), 2);
      out += value;
    };
    std::vector<kj::OwnFd> processes;
    const auto attach = [&](uint64_t generation) {
      const auto channel = "d0-" + std::to_string(generation);
      processes.emplace_back(onLog(port, [&](DurableLog& log) {
        const int process = attachChannel(log, channel, generation);
        log.channels.at(channel).pid = 321;
        return process;
      }));
    };
    attach(7);
    attach(8);

    const std::string ns(64, '1'), id(64, '2');
    const DurableLog::ObjectIdentity identity{ns, id, "tenant", 1, 1, 0};
    const auto name = durableHostName(ns, id, 1);
    // The log's, like everything below that is done `there`. What the test thread needs of it is a copy.
    std::string storageId;
    auto& object = onLog(port, [&](DurableLog& log) -> DurableLog::Object& {
      auto& object = log.objects[name];
      log.locate(object, ns, id, 1);
      std::filesystem::create_directories(object.positionPath(temp).parent_path());
      object.objectName = name;
      object.state = DurableLog::ObjectState::LOCAL;
      object.shardEpoch = 1;
      storageId = object.storageId;
      return object;
    });
    const auto there = [&](auto func) { return onLog(port, std::move(func)); };
    const auto untouched = [&] {
      settle();
      return there([&](DurableLog&) {
        return object.holders.empty() && object.dispatchedChannel.empty() && object.dispatchPending == 0 &&
            !object.cacheOpen;
      });
    };
    // As if no generation had ever had it.
    const auto fresh = [&] {
      there([&](DurableLog&) {
        object.dispatchedChannel.clear();
        object.dispatchSent = object.cacheOpen = false;
        object.dispatchPending = 0;
      });
      KJ_REQUIRE(untouched());
    };
    const auto setState = [&](DurableLog::ObjectState state) { there([&](DurableLog&) { object.state = state; }); };
    const auto setDraining = [&](bool draining) {
      there([&](DurableLog& log) { log.channels.at("d0-7").draining = draining; });
    };
    const auto ask = [&](uint64_t generation) { return port.reserveObject(identity, 1, "d0", generation, ""); };
    const auto reserve = [&](uint64_t generation) {
      auto reserved = ask(generation).wait(io.waitScope);
      KJ_REQUIRE(reserved.ready, reserved.code.c_str(), reserved.reason.c_str());
      return kj::mv(reserved.hold);
    };
    uint64_t opens = 0;
    const auto open = [&](const std::string& channel) {
      std::string body(1, '\x03');
      integer(body, ++opens, 8);
      text(body, name + "/0");
      text(body, name);
      text(body, storageId);
      integer(body, 0, 4); // root facet
      integer(body, 0, 4); // parent
      text(body, "");
      for (int i = 0; i < 3; ++i) integer(body, 0, 4); // salts and frames
      integer(body, 0, 8); // WAL bytes
      integer(body, 8192, 8); // database bytes
      there([&](DurableLog& log) { log.onMessage(log.channels.at(channel), body); });
    };
    const auto close = [&](const std::string& channel) {
      std::string body(1, '\x07');
      integer(body, opens, 8);
      text(body, name + "/0");
      integer(body, 0, 8);
      integer(body, 8192, 8);
      there([&](DurableLog& log) { log.onMessage(log.channels.at(channel), body); });
    };

    { // Both questions, and a request that is sent.
      KJ_REQUIRE(port.openObject(identity, 1).wait(io.waitScope).ready && untouched(), "the first one promises nothing");
      auto hold = reserve(7);
      KJ_REQUIRE(there([&](DurableLog&) { return object.holders.at("d0-7").requests == 1 && object.dispatchPending == 1; }));
      hold.sent();
      hold.finish();
      KJ_REQUIRE(there([&](DurableLog&) {
        return object.holders.empty() && object.dispatchPending == 1 && object.dispatchedChannel == "d0-7";
      }), "the generation may still open the files for it");
      open("d0-7");
      close("d0-7");
      fresh();
    }
    { // One that is not.
      { auto unused = reserve(7); }
      KJ_REQUIRE(untouched());
      auto refused = reserve(7);
      refused.sent();
      refused.neverSent();
      KJ_REQUIRE(untouched());
      refused.sent();
      refused.finish();
      KJ_REQUIRE(untouched(), "a hold is given back once");
      auto first = reserve(7);
      first.sent();
      auto second = kj::mv(first);
      first.neverSent();
      KJ_REQUIRE(there([&](DurableLog&) { return object.holders.at("d0-7").requests; }) == 1);
      second = {};
      KJ_REQUIRE(there([&](DurableLog&) { return object.holders.empty() && object.dispatchPending == 1; }),
          "it left, and it was not taken back");
      fresh();
    }
    { // Nobody waits for the answer any more, at any moment until it is there.
      const auto registered = [&] { return there([&](DurableLog&) { return object.holders.contains("d0-7"); }); };
      for (uint32_t round = 0; round < 200; ++round) {
        auto asked = ask(7);
        if (round % 4 == 1) std::this_thread::sleep_for(round * std::chrono::microseconds(1));
        if (round % 4 >= 2) KJ_REQUIRE(registered());  // and the answer is on its way
        if (round % 4 == 3) KJ_REQUIRE(asked.poll(io.waitScope));
        asked = nullptr;
        KJ_REQUIRE(untouched(), round);
      }
    }
    { // What was sent before the question counts for its answer, and what comes after it for the next one.
      setDraining(true);
      auto answer = ask(7).wait(io.waitScope);
      KJ_REQUIRE(!answer.ready && answer.notReady && answer.code == "DO_UNAVAILABLE");
      setDraining(false);

      auto hold = reserve(7);
      setState(DurableLog::ObjectState::REBUILDING);
      answer = ask(7).wait(io.waitScope);
      KJ_REQUIRE(!answer.ready && answer.notReady && answer.code == "DO_RECOVERING");
      hold.neverSent();
      KJ_REQUIRE(there([&](DurableLog&) { return object.holders.empty() && object.dispatchedChannel.empty(); }),
          "a rebuild waits for no such request");
      setState(DurableLog::ObjectState::LOCAL);
      fresh();

      hold = reserve(7);
      auto drained = port.drainChannel("d0-7");
      settle();
      KJ_REQUIRE(!drained.poll(io.waitScope), "the process may still get the request");
      hold.neverSent();
      drained.wait(io.waitScope);
      KJ_REQUIRE(untouched());

      hold = reserve(8);
      port.processEnded("d0-8").wait(io.waitScope);
      answer = ask(8).wait(io.waitScope);
      KJ_REQUIRE(!answer.ready && answer.channelMissing && !answer.notReady);
      hold.neverSent();
      KJ_REQUIRE(untouched());
      setDraining(false);
    }
    { // The log learns of an ended request after it has learnt of the connection that stays with the object.
      auto hold = reserve(7);
      hold.sent();
      open("d0-7");
      auto connection = port.holdConnection(identity, "d0", 7);
      hold.finish();
      KJ_REQUIRE(there([&](DurableLog&) {
        return object.holders.at("d0-7").requests == 0 && object.holders.at("d0-7").connections == 1;
      }));
      connection = nullptr;
      KJ_REQUIRE(there([&](DurableLog&) { return object.holders.empty(); }));
      { auto gone = port.holdConnection(identity, "d0", 7); }
      KJ_REQUIRE(there([&](DurableLog&) { return object.holders.empty(); }));
    }
    { // A process's attempts to move the sockets belong to one open of the files.
      const auto authority = [&](uint64_t generation, uint64_t openId) {
        return port.authorizeSocketOpen(identity, generation, openId).wait(io.waitScope);
      };
      KJ_REQUIRE(!authority(8, opens) && !authority(7, opens - 1) && !authority(7, 0));
      const auto first = authority(7, opens);
      KJ_REQUIRE(first.has_value() && first->process == "d0");
      first->transitions->park = {3, true};
      KJ_REQUIRE(authority(7, opens)->transitions->park.attempt == 3);
      close("d0-7");
      KJ_REQUIRE(!authority(7, opens));
      open("d0-7");
      const auto second = authority(7, opens);
      KJ_REQUIRE(second.has_value() && second->transitions->park.attempt == 0 && first->transitions->park.accepted);
      close("d0-7");
      fresh();
    }
    { // A caller that does not want to wait for a rebuild asks for its end.
      kj::Own<kj::PromiseFulfiller<void>> rebuilt;  // the log's
      there([&](DurableLog& log) {
        auto rebuild = kj::newPromiseAndFulfiller<void>();
        object.state = DurableLog::ObjectState::REBUILDING;
        log.rebuilding.insert({name, rebuild.promise.fork()});
        rebuilt = kj::mv(rebuild.fulfiller);
      });
      auto waits = port.openObject(identity, 1);
      KJ_REQUIRE(port.openObject(identity, 1, true, false).wait(io.waitScope).code == "DO_ALARM_REBUILDING");
      auto ended = port.waitForAlarmRebuild(identity);
      settle();
      KJ_REQUIRE(!ended.poll(io.waitScope) && !waits.poll(io.waitScope));
      there([&](DurableLog&) {
        object.state = DurableLog::ObjectState::LOCAL;
        rebuilt->fulfill();
        rebuilt = nullptr;
      });
      ended.wait(io.waitScope);
      KJ_REQUIRE(waits.wait(io.waitScope).ready);
      there([&](DurableLog& log) { log.rebuilding.erase(name); });
      port.waitForAlarmRebuild(identity).wait(io.waitScope);
    }
    { // A namespace that is being deleted. What the answer says holds from the catalog on that was set before.
      const auto catalog = [&](const char* status) {
        port.setCatalog({std::make_shared<const DeploymentState::NamespaceOwners>(DeploymentState::NamespaceOwners{
            {ns, {.tenant = "tenant", .className = "Room", .status = status}}}), {}});
      };
      // Whether the process may write to what it opened last, by the log's reply to that.
      std::string replies;
      const auto mayWrite = [&] {
        for (;;) {
          while (replies.size() >= 4 && replies.size() >= 4 + uint8_t(replies[0]) + (size_t(uint8_t(replies[1])) << 8)) {
            const auto reply = replies.substr(4, uint8_t(replies[0]) + (size_t(uint8_t(replies[1])) << 8));
            replies.erase(0, 4 + reply.size());
            if (reply[0] == '\x07' && uint8_t(reply[1]) + (uint64_t(uint8_t(reply[2])) << 8) == opens) return reply[9] == '\0';
          }
          pollfd ready{processes.at(0), POLLIN, 0};
          KJ_REQUIRE(::poll(&ready, 1, 10000) == 1, "the log did not reply");
          char bytes[4096];
          const auto size = ::recv(processes.at(0), bytes, sizeof(bytes), MSG_DONTWAIT);
          KJ_REQUIRE(size > 0);
          replies.append(bytes, size_t(size));
        }
      };
      auto hold = reserve(7);
      open("d0-7");
      KJ_REQUIRE(mayWrite());
      catalog("deleting");
      KJ_REQUIRE(port.closeNamespaces({ns}).wait(io.waitScope).empty());
      close("d0-7");
      hold = {};
      KJ_REQUIRE(port.closeNamespaces({ns, std::string(64, '9')}).wait(io.waitScope).size() == 2);
      open("d0-7");
      KJ_REQUIRE(!mayWrite(), "what is opened after the answer is closed again unused");
      close("d0-7");
      catalog("active");
      const auto closed = port.closeNamespaces({ns}).wait(io.waitScope);
      open("d0-7");
      KJ_REQUIRE(mayWrite() && closed == std::vector<std::string>{ns}, "the answer held for the earlier catalog only");
      close("d0-7");
      fresh();
    }
    { // A shard that leaves.
      auto hold = reserve(7);
      port.shardGone(ns, 0, 1, "test", 0);
      auto answer = ask(7).wait(io.waitScope);
      KJ_REQUIRE(!answer.ready && !answer.notReady && answer.code == "DO_SHARD_EPOCH_MISMATCH");
      KJ_REQUIRE(port.openObject(identity, 1).wait(io.waitScope).code == "DO_SHARD_EPOCH_MISMATCH");
      hold.neverSent();
      KJ_REQUIRE(there([&](DurableLog&) { return object.holders.empty() && object.dispatchedChannel.empty(); }));
    }
    { // What was asked under an earlier epoch of the node. The shard epochs of the two do not have to differ.
      setState(DurableLog::ObjectState::LOCAL);
      there([&](DurableLog&) { object.shardEpoch = 2; });
      fresh();
      auto again = identity;
      again.shardEpoch = 2;
      port.setNodeEpoch(2);
      KJ_REQUIRE(port.openObject(again, 1).wait(io.waitScope).code == "DO_SHARD_EPOCH_MISMATCH");
      auto answer = port.reserveObject(again, 1, "d0", 7, "").wait(io.waitScope);
      KJ_REQUIRE(!answer.ready && !answer.notReady && answer.code == "DO_SHARD_EPOCH_MISMATCH");
      KJ_REQUIRE(port.openObject(again, 2).wait(io.waitScope).ready);
      KJ_REQUIRE(port.reserveObject(again, 2, "d0", 7, "").wait(io.waitScope).ready);
      KJ_REQUIRE(untouched());

      // What is still out when the log ends does nothing.
      answer = port.reserveObject(again, 2, "d0", 7, "").wait(io.waitScope);
      auto hold = kj::mv(answer.hold);
      auto connection = port.holdConnection(again, "d0", 7);
      settle();
      hold.sent();
      portOwn = nullptr;
      hold.finish();
      connection = nullptr;
    }
  }

  // A database is seeded on the log's side, from what the log knows. A seed ends with the shard that it was asked under.
  static void seedBoundary() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-seed-boundary-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    kj::HttpHeaderTable::Builder builder;
    auto ifNoneMatch = builder.add("If-None-Match");
    auto table = builder.build();
    HeldStore store(*table, ifNoneMatch);
    auto listener = io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
    kj::HttpServer server(io.provider->getTimer(), *table, store);
    auto listening = server.listenHttp(*listener).eagerlyEvaluate(nullptr);
    ObjectStoreConfig config;
    config.bucket = "b";
    config.endpoint = "http://127.0.0.1:" + std::to_string(listener->getPort());
    config.accessKey = "test-only";
    config.secretKey = "test-only";
    MembershipView membership;
    DurableLogPort port(DurableLog::Settings{"node", "instance", temp, {}}, config, io.provider->getTimer(), membership,
        std::shared_ptr<NodeLease>(), DurableLog::Hooks{});
    uint32_t rootChanges = 0;
    auto epochTwoWritten = kj::newPromiseAndFulfiller<void>();
    port.listen({.epochWritten = [&](uint64_t epoch) {
      if (epoch == 2) epochTwoWritten.fulfiller->fulfill();
    }, .rootChanged = [&] { ++rootChanges; }});
    store.objects[DO_ROOT_FORMAT_KEY] = DO_ROOT_FORMAT_BYTES;
    port.guardRoot({.status = 200, .bytes = DO_ROOT_FORMAT_BYTES});
    duringLog(port, [](DurableLog& log) {
      log.diskLimitBytes = 64 << 20;
      return log.setNodeEpoch(1);
    }).wait(io.waitScope);

    const std::string source(64, '1');
    const auto root = [](const std::string& ns) { return durableObjectIdFromName(ns, DATABASE_OBJECT_NAME); };
    const auto manifestKey = [&](const std::string& ns) { return objectManifestKey(ns, root(ns), 1); };
    { // The database that is copied.
      const auto storage = makeRootStorageRef(source, root(source), 1);
      const auto path = storage.databasePath(temp, 0, "", "first");
      std::filesystem::create_directories(path.parent_path());
      std::ofstream(path, std::ios::binary) << std::string(8192, 'a') << std::string(4096, 'b');
      duringLog(port, [&](DurableLog& log) -> kj::Promise<void> {
        co_await log.publishSeed(storage, "tenant", 1, 12288, "first", {});
        KJ_REQUIRE(log.objects.empty(), "only the store has it");
      }).wait(io.waitScope);
    }
    const auto frozen = objectSha256(store.objects.at(manifestKey(source)));
    ShardRoute owner;
    owner.kind = ShardRoute::Kind::LOCAL;
    owner.nodeEpoch = owner.epoch = owner.dataEpoch = 1;
    const auto start = [&](const std::string& ns) {
      port.shardEpochLearned(ns, 0, 1, {});
      return port.startSeed(DatabaseSeedInput::parse(
          DatabaseSeedInput{source, root(source), frozen, 1, ns, root(ns), "tenant"}.json()), owner);
    };
    const auto end = [&](const std::string& ns) {
      for (int i = 0; i < 2000; ++i) {
        auto progress = port.seedProgress(ns).wait(io.waitScope);
        if (progress.find("\"finished\":true") != std::string::npos) return progress;
        io.provider->getTimer().afterDelay(5 * kj::MILLISECONDS).wait(io.waitScope);
      }
      KJ_FAIL_REQUIRE("the seed did not end");
    };
    const auto contains = [](const std::string& text, std::string_view part) { return text.find(part) != std::string::npos; };

    const std::string copy(64, '2');
    KJ_REQUIRE(port.seedProgress(copy).wait(io.waitScope) == "{\"known\":false}");
    KJ_REQUIRE(contains(start(copy).wait(io.waitScope), "\"known\":true"));
    auto result = end(copy);
    KJ_REQUIRE(contains(result, "\"phase\":\"completed\"") && contains(result, "\"bytes\":\"12288\""), result.c_str());
    const auto copied = parseObjectManifest(store.objects.at(manifestKey(copy))),
        original = parseObjectManifest(store.objects.at(manifestKey(source)));
    KJ_REQUIRE(copied->facets.at(0).sha256 == original->facets.at(0).sha256 && copied->namespaceId == copy);
    const auto leftNothing = [&] {
      return onLog(port, [](DurableLog& log) { return log.objects.empty() && log.seedReservedBytes == 0; });
    };
    KJ_REQUIRE(leftNothing(), "a seed leaves nothing on this node");

    onLog(port, [&](DurableLog& log) {
      KJ_REQUIRE(log.ownsShard(copy, 0, 1, 1) && !log.ownsShard(copy, 0, 2, 1) && !log.ownsShard(copy, 1, 1, 1));
      log.registeredEpoch = 2;
      KJ_REQUIRE(!log.ownsShard(copy, 0, 1, 1) && !log.ownsShard(copy, 0, 1, 2), "the log does not write under it yet");
      log.registeredEpoch = 1;
    });

    const auto refused = [&](const std::string& ns, std::string_view reason) {
      const auto result = end(ns);
      KJ_REQUIRE(contains(result, "\"phase\":\"failed\"") && contains(result, reason), result.c_str());
      KJ_REQUIRE(!store.objects.contains(manifestKey(ns)) && leftNothing());
    };
    // Something happens while the seed waits for its first object.
    const auto during = [&](const std::string& ns, auto happens) {
      auto read = kj::newPromiseAndFulfiller<void>();
      store.reads.emplace(manifestKey(source), read.promise.fork());
      start(ns).wait(io.waitScope);
      happens();
      onLog(port, [](DurableLog&) {});  // It has arrived.
      read.fulfiller->fulfill();
      const auto release = kj::defer([&]() { store.reads.clear(); });
      refused(ns, "destination ownership changed during database seed");
    };
    const std::string gone(64, '3'), taken(64, '4'), late(64, '6');
    during(gone, [&] { port.shardGone(gone, 0, 1, "test", 0); });
    during(taken, [&] { port.shardEpochLearned(taken, 0, 2, {}); });
    { // The namespace is in the catalog, so the database may be in use.
      const std::string ns(64, '5');
      port.setCatalog({std::make_shared<const DeploymentState::NamespaceOwners>(DeploymentState::NamespaceOwners{
          {ns, {.tenant = "tenant", .className = "Room", .status = "deleting"}}}), {}});
      start(ns).wait(io.waitScope);
      refused(ns, "destination namespace is already in the catalog");
    }
    // Hold the write-drain boundary: rejecting the old seed only proves the
    // new epoch was registered, not that its log descriptor has been opened.
    onLog(port, [](DurableLog& log) {
      KJ_REQUIRE(!log.logWriting && log.pendingLogAppends.empty() && !log.logFlushRequested);
      log.logWriting = true;
    });
    KJ_DEFER(onLog(port, [](DurableLog& log) { log.logWriting = false; log.driveLogWrites(); }));
    during(late, [&] { port.setNodeEpoch(2); });
    onLog(port, [](DurableLog& log) {
      KJ_REQUIRE(log.registeredEpoch == 2 && log.nodeEpoch == 1 && log.epochChanging);
      log.logWriting = false;
      log.driveLogWrites();
    });
    io.provider->getTimer().timeoutAfter(10 * kj::SECONDS, kj::mv(epochTwoWritten.promise)).wait(io.waitScope);
    onLog(port, [](DurableLog& log) {
      KJ_REQUIRE(log.nodeEpoch == 2 && log.registeredEpoch == 2 && !log.epochChanging);
    });
    owner.nodeEpoch = 2;
    for (char name : {'7', '8'}) {
      // Another format of the store: nothing of this node's is published there, and the node is told once.
      KJ_REQUIRE(rootChanges == (name == '7' ? 0 : 1));
      store.objects[DO_ROOT_FORMAT_KEY] = DO_ROOT_MULTIPART_BYTES;
      start(std::string(64, name)).wait(io.waitScope);
      refused(std::string(64, name), DO_ROOT_FORMAT_KEY);
      KJ_REQUIRE(rootChanges == 1);
    }
  }

  // The restored holder's reseal picks and builds its segments as it did on the event loop, byte for byte. The
  // reference is the 42af4392 selection, which encoded every record on the loop; it runs on a copy of what is left
  // before each segment, then selectEarlier (sizes computed, records copied in slices) and buildEarlierSegment run on
  // the log itself, and the segment's objects are retired the way a published manifest retires them.
  struct EarlierReference {
    SegmentHeader header;
    std::string body;
    std::set<std::string> touched;
    std::map<std::string, uint64_t> sourceEpochs;
  };
  static EarlierReference earlierReference(const std::map<uint64_t, LogRecord>& held, SegmentHeader header,
      uint64_t segmentBytes, const std::string& nodeId) {
    // 42af4392's constants and budgets (durable-log.c++): the store's read limit, the envelope and an index entry.
    constexpr uint64_t STORE_SEGMENT_BYTES = 64u << 20;
    const auto host = [](const LogRecord& record) { return record.objectName + "/" + std::to_string(record.dataEpoch); };
    EarlierReference out;
    std::vector<std::string> encoded;
    std::map<std::pair<std::string, uint32_t>, SegmentIndexEntry> index;
    uint64_t wireBytes = 1024 + json::quote(nodeId).size() + json::quote("earlier-epoch").size();
    for (const auto& [sequence, record] : held) {
      auto bytes = encodeLogRecord(record);
      const auto extra = bytes.size() + 4 +
          (index.contains({record.objectName, record.facetId}) ? 0 : 256 + json::quote(record.objectName).size());
      if (!encoded.empty() && (header.bytes + bytes.size() > segmentBytes || wireBytes + extra > STORE_SEGMENT_BYTES)) break;
      KJ_REQUIRE(wireBytes + extra <= STORE_SEGMENT_BYTES);
      wireBytes += extra;
      header.bytes += bytes.size();
      encoded.push_back(std::move(bytes));
      ++header.records;
      if (!header.firstSeq) header.firstSeq = sequence;
      header.lastSeq = sequence;
      auto& entry = index[{record.objectName, record.facetId}];
      entry.objectName = record.objectName;
      entry.facetId = record.facetId;
      if (!entry.records) entry.firstTxn = record.txn;
      entry.lastTxn = record.txn;
      ++entry.records;
      out.touched.insert(host(record));
      out.sourceEpochs[host(record)] = std::max(out.sourceEpochs[host(record)], record.shardEpoch);
    }
    for (auto& [key, entry] : index) header.objects.push_back(entry);
    out.body = encodeSegment(header, encoded);
    out.header = header;
    return out;
  }

  static void earlierSegment() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-earlier-segment-test-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    kj::TimerImpl clock(kj::origin<kj::TimePoint>());
    ObjectStoreConfig store;
    store.backend = "directory"; store.directory = temp; store.endpoint = "unused";
    MembershipView membership;
    membership.heldEpochs.insert("9");
    const std::string ns(64, 'a');
    constexpr uint64_t EPOCH = 3;
    std::mt19937 random(58);
    auto text = [&](size_t size) {
      std::string out(size, '\0');
      for (auto& c : out) c = char('a' + random() % 26);
      return out;
    };
    uint32_t segmentsSeen = 0, yieldsSeen = 0;
    for (int round = 0; round < 8; ++round) {
      DurableLog log({"peer", "instance", temp + "/" + std::to_string(round), {}}, store, io.provider->getNetwork(), clock,
          *io.lowLevelProvider, membership, {});
      log.nodeEpoch = 9;
      const uint64_t sizes[] = {12u << 10, 96u << 10, 16u << 20};
      log.settings.config.segmentBytes = sizes[round % 3];
      log.earlierSliceBytes = round % 2 ? 1 : 32u << 10;
      std::map<uint64_t, LogRecord> model;
      const int count = 150 + int(random() % 250);
      uint64_t sequence = 1 + random() % 5;
      for (int i = 0; i < count; ++i) {
        LogRecord r;
        r.kind = random() % 5 == 0 ? LogRecordKind::RESET : LogRecordKind::FRAMES;
        r.nodeEpoch = EPOCH; r.nodeSeq = sequence; r.shardEpoch = 1 + random() % 2; r.shard = 0;
        char id[65];
        std::snprintf(id, sizeof(id), "%016llx%048x", (unsigned long long) (1 + random() % 24) * 1024, 0);
        r.objectName = ns + "/" + id;
        r.dataEpoch = 1 + random() % 2;
        r.storageId = text(random() % 20);
        r.facetId = random() % 3; r.parentFacetId = 0; r.facetName = text(random() % 12);
        r.txn = uint64_t(i + 1); r.generation = random() % 4; r.salt1 = random(); r.salt2 = random();
        r.pageSize = 4096; r.firstFrame = random() % 100; r.frames = 1 + random() % 3; r.commits = 1;
        if (random() % 3 == 0) r.header = text(32);
        if (r.kind == LogRecordKind::FRAMES) r.frameBytes = text(random() % 3 == 0 ? random() % 40000 : random() % 3000);
        KJ_REQUIRE(encodedLogRecordSize(r) == encodeLogRecord(r).size(), "the computed size is the encoded size",
            encodedLogRecordSize(r), encodeLogRecord(r).size());
        model[sequence] = r;
        sequence += 1 + random() % 3;
      }
      if (round % 4 == 3) {
        // A segment that ends exactly at segmentBytes: the record that fills it is kept.
        uint64_t sum = 0;
        const int fill = 2 + int(random() % 5);
        int taken = 0;
        for (const auto& [seq, record] : model) {
          if (taken++ == fill) break;
          sum += encodedLogRecordSize(record);
        }
        log.settings.config.segmentBytes = sum;
      }
      auto& held = log.earlier[EPOCH];
      held = model;
      auto& info = log.predecessorLogs[EPOCH];
      for (const auto& [seq, record] : held) {
        log.indexEarlierRecord({EPOCH, seq}, record);
        log.noteEarlierUnpublished(info, record);
      }
      SegmentHeader base;
      base.nodeId = "peer"; base.nodeEpoch = EPOCH; base.sealedAtUnixMs = 1234; base.reason = "earlier-epoch";
      for (uint32_t segment = 1;; ++segment) {
        auto found = log.earlier.find(EPOCH);
        if (found == log.earlier.end()) break;
        KJ_REQUIRE(segment < 10000, "the reseal makes progress");
        auto expectedHeader = base;
        expectedHeader.segment = segment;
        const auto expected = earlierReference(found->second, expectedHeader, log.settings.config.segmentBytes, "peer");
        auto promise = log.selectEarlier(EPOCH, std::nullopt);
        while (!promise.poll(io.waitScope)) { clock.advanceTo(clock.now() + 1 * kj::MICROSECONDS); ++yieldsSeen; }
        auto selection = promise.wait(io.waitScope);
        KJ_REQUIRE(!selection.aborted && !selection.input.records.empty(), "a segment is chosen", round, segment);
        auto header = base;
        header.segment = segment;
        auto built = buildEarlierSegment(header, std::move(selection.input));
        KJ_REQUIRE(built.body == expected.body, "the segment's bytes are the event loop's", round, segment,
            built.body.size(), expected.body.size());
        KJ_REQUIRE(built.sha256 == objectSha256(expected.body), "the digest is the event loop's", round, segment);
        KJ_REQUIRE(built.header.records == expected.header.records && built.header.bytes == expected.header.bytes &&
            built.header.firstSeq == expected.header.firstSeq && built.header.lastSeq == expected.header.lastSeq,
            "the segment's header is the event loop's", round, segment);
        KJ_REQUIRE(built.touched == expected.touched && built.sourceEpochs == expected.sourceEpochs,
            "the segment names the same objects", round, segment);
        ++segmentsSeen;
        // The manifests are written: every object of the segment gives up its records in the segment's range.
        for (const auto& host : built.touched)
          log.retireEarlierObject(EPOCH, host, built.header.firstSeq, built.header.lastSeq);
        std::erase_if(model, [&](const auto& entry) {
          return entry.first >= built.header.firstSeq && entry.first <= built.header.lastSeq;
        });
        const auto left = log.earlier.find(EPOCH);
        KJ_REQUIRE((left == log.earlier.end() ? model.empty() : left->second.size() == model.size()),
            "retiring takes exactly the segment's records", round, segment);
        uint64_t counted = 0;
        for (const auto& [name, records] : info.unpublishedObjects) counted += records;
        KJ_REQUIRE(counted == model.size(), "the per-object counts follow the retired records", counted, model.size());
        for (const auto& [name, positions] : log.earlierByObject)
          for (const auto& position : positions)
            KJ_REQUIRE(position.first != EPOCH || model.contains(position.second), "no index entry outlives its record");
      }
      KJ_REQUIRE(model.empty());
    }
    KJ_REQUIRE(segmentsSeen > 16 && yieldsSeen > 100, "several segments per round and slices that yield",
        segmentsSeen, yieldsSeen);
  }

  // A restored holder answers a tail request naming its object for that object. Random objects in two shards of
  // one earlier epoch, each published, partly published, being published (a manifest write in flight) or untouched,
  // some with an excluded record; every per-object and per-shard answer against the truth computed from what was
  // generated. With a deliberately wrong decision (shard-wide only, or a write in flight taken for done) some answer
  // must differ, or the test would not see that bug.
  static bool restoredTailCase(unsigned seed, DurableLog::RestoredTailControl control) {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-restored-tail-test-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    kj::TimerImpl clock(kj::origin<kj::TimePoint>());
    ObjectStoreConfig store;
    store.backend = "directory"; store.directory = temp; store.endpoint = "unused";
    MembershipView membership;
    membership.heldEpochs.insert("9");
    DurableLog log({"peer", "instance", temp, {}}, store, io.provider->getNetwork(), clock, *io.lowLevelProvider,
        membership, {});
    log.nodeEpoch = 9;
    log.diskTrusted = true;
    log.sameBootCache = true;
    log.restoredTailControlForTest = control;
    constexpr uint64_t EPOCH = 3;
    auto& info = log.predecessorLogs[EPOCH];
    info.complete = true;
    const std::string ns(64, 'b');
    std::mt19937 random(seed);
    enum State { UNTOUCHED, PUBLISHED, PARTIAL, PUBLISHING };
    struct Object { std::string id, name; uint32_t shard; State state; std::vector<uint64_t> sequences; bool excluded; };
    std::vector<Object> objects;
    uint64_t sequence = 1;
    const int count = 12 + int(random() % 20);
    for (int i = 0; i < count; ++i) {
      char id[65];
      std::snprintf(id, sizeof(id), "%016llx%048x", (unsigned long long) (i + 1) * 1024, i);
      Object object{id, ns + "/" + id, uint32_t(i % 2), State(random() % 4), {}, random() % 6 == 0};
      // At least one published object in each shard beside unpublished ones, one write in flight, and one object
      // whose records are all named but for an excluded one.
      if (i < 2) object.state = PUBLISHED;
      if (i == 2 || i == 3) object.state = UNTOUCHED;
      if (i == 4) object.state = PUBLISHING;
      if (i == 5) { object.state = PUBLISHED; object.excluded = true; }
      if (i == 6) object.state = PUBLISHED;  // its data epoch 1 only: data epoch 2 below stays
      objects.push_back(object);
    }
    std::map<uint64_t, std::pair<size_t, LogRecord>> excludedRecords;
    // Interleaved records, as the fixture's writes are.
    for (int round = 0; round < 6; ++round) {
      for (size_t i = 0; i < objects.size(); ++i) {
        if (random() % 3 == 0) continue;
        LogRecord r;
        r.kind = LogRecordKind::RESET; r.nodeEpoch = EPOCH; r.nodeSeq = sequence; r.shard = objects[i].shard;
        r.shardEpoch = 1; r.objectName = objects[i].name; r.dataEpoch = 1; r.txn = sequence;
        log.earlier[EPOCH][sequence] = r;
        log.indexEarlierRecord({EPOCH, sequence}, r);
        log.noteEarlierUnpublished(info, r);
        objects[i].sequences.push_back(sequence++);
      }
    }
    {
      // Object 6 has records of a second data epoch too (the same object name, another host name).
      LogRecord r;
      r.kind = LogRecordKind::RESET; r.nodeEpoch = EPOCH; r.nodeSeq = sequence; r.shard = objects[6].shard;
      r.shardEpoch = 1; r.objectName = objects[6].name; r.dataEpoch = 2; r.txn = sequence;
      log.earlier[EPOCH][sequence] = r;
      log.indexEarlierRecord({EPOCH, sequence}, r);
      log.noteEarlierUnpublished(info, r);
      objects[6].sequences.push_back(sequence++);
    }
    for (size_t i = 0; i < objects.size(); ++i) {
      if (objects[i].sequences.empty()) {  // every object has a record
        LogRecord r;
        r.kind = LogRecordKind::RESET; r.nodeEpoch = EPOCH; r.nodeSeq = sequence; r.shard = objects[i].shard;
        r.shardEpoch = 1; r.objectName = objects[i].name; r.dataEpoch = 1; r.txn = sequence;
        log.earlier[EPOCH][sequence] = r;
        log.indexEarlierRecord({EPOCH, sequence}, r);
        log.noteEarlierUnpublished(info, r);
        objects[i].sequences.push_back(sequence++);
      }
      if (objects[i].excluded) {
        LogRecord r;
        r.kind = LogRecordKind::RESET; r.nodeEpoch = EPOCH; r.nodeSeq = sequence; r.shard = objects[i].shard;
        r.shardEpoch = 1; r.objectName = objects[i].name; r.dataEpoch = 1; r.txn = sequence;
        log.earlierExcluded[EPOCH][sequence] = r;
        log.noteEarlierUnpublished(info, r);
        excludedRecords[sequence++] = {i, r};
      }
    }
    std::vector<bool> truth(objects.size()), excludedLeft(objects.size());
    for (size_t i = 0; i < objects.size(); ++i) {
      auto& object = objects[i];
      const auto host = object.name + "/1";
      if (object.state == PUBLISHED || object.state == PARTIAL) {
        const auto upTo = object.state == PUBLISHED ? object.sequences.back()
            : object.sequences[object.sequences.size() / 2] - 1;
        log.retireEarlierObject(EPOCH, host, 0, upTo);
        if (object.state == PARTIAL && upTo < object.sequences.front()) object.state = UNTOUCHED;
      }
      if (object.state == PUBLISHED && object.excluded && (i == 5 || random() % 2 == 0)) excludedLeft[i] = true;
      else if (object.state == PUBLISHED && object.excluded) {
        for (auto it = log.earlierExcluded[EPOCH].begin(); it != log.earlierExcluded[EPOCH].end();) {
          if (it->second.objectName == object.name) { log.noteEarlierRetired(EPOCH, it->second); it = log.earlierExcluded[EPOCH].erase(it); }
          else ++it;
        }
      }
      if (object.state == PUBLISHING) log.earlierPublishing.insert(object.name);
      truth[i] = object.state != PUBLISHED || excludedLeft[i] || i == 6;
    }
    auto ask = [&](uint32_t shard, const std::string& id) {
      DurableTailAsk out;
      out.namespaceId = ns; out.shard = shard; out.shardEpoch = 2; out.ownerNodeId = "peer"; out.ownerNodeEpoch = EPOCH;
      out.objectId = id;
      return log.tailFor(out, false);
    };
    auto pending = [](const DurableTailAnswer& answer) {
      if (answer.refusal == "the restored owner shard still has unpublished records") return true;
      KJ_REQUIRE(answer.refusal.empty() && answer.ownerConfirmed && answer.records.empty(),
          "an answer is either pending or an owner's empty tail", answer.refusal.c_str());
      return false;
    };
    bool matched = true;
    for (size_t i = 0; i < objects.size(); ++i)
      if (pending(ask(objects[i].shard, objects[i].id)) != truth[i]) matched = false;
    for (uint32_t shard = 0; shard < 2; ++shard) {
      bool any = false;
      for (size_t i = 0; i < objects.size(); ++i) any = any || (objects[i].shard == shard && truth[i]);
      if (pending(ask(shard, "")) != any) matched = false;
    }
    // A shard count the per-object counts do not account for (durable-tail-equivalence makes one): requests
    // naming an object are answered for the shard again.
    ++info.unpublishedShards[{ns, 0}];
    for (size_t i = 0; i < objects.size(); ++i)
      if (objects[i].shard == 0 && !pending(ask(0, objects[i].id))) matched = false;
    return matched;
  }


  // An object's records leave its earlier epoch only after the manifest that names them is written. A stand-in
  // for S3 (listing, reads, create-if-absent) holds or fails the manifest create of one object: while it is held a
  // request naming that object is still told there is more, and after a failed create the records stay.
  class HeldStore final: public kj::HttpService {
  public:
    HeldStore(const kj::HttpHeaderTable& table, kj::HttpHeaderId ifNoneMatch): table(table), ifNoneMatch(ifNoneMatch) {}
    kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
        kj::AsyncInputStream& body, Response& response) override {
      const std::string target(url.cStr());
      const auto question = target.find('?');
      const auto path = decode(target.substr(0, question));
      const auto query = question == std::string::npos ? std::string() : target.substr(question + 1);
      const auto key = path.size() > 3 ? path.substr(3) : std::string();  // "/b/<key>"
      if (method == kj::HttpMethod::GET && query.find("list-type=2") != std::string::npos) {
        const auto prefix = decode(parameter(query, "prefix"));
        if (auto gate = reads.find(prefix); gate != reads.end()) {
          heldReads.insert(prefix);
          co_await gate->second.addBranch();
        }
        ++listCalls[prefix];
        if (unreadable.contains(prefix)) {
          co_await send(response, 503, "");
          co_return;
        }
        const auto token = decode(parameter(query, "continuation-token"));
        const auto after = token.empty() ? decode(parameter(query, "start-after")) : token;
        const auto limit = size_t(std::stoul(parameter(query, "max-keys")));
        auto at = after.empty() ? objects.lower_bound(prefix) : objects.upper_bound(after);
        std::string xml = "<ListBucketResult>", last;
        size_t keys = 0;
        for (; at != objects.end() && at->first.starts_with(prefix) && keys < limit; ++at, ++keys) {
          const auto& [name, bytes] = *at;
          xml += "<Contents><Key>" + name + "</Key><LastModified>2026-11-20T00:00:00.000Z</LastModified><Size>" +
              std::to_string(bytes.size()) + "</Size></Contents>";
          last = name;
        }
        listedKeys[prefix] += keys;
        if (at != objects.end() && at->first.starts_with(prefix))
          xml += "<IsTruncated>true</IsTruncated><NextContinuationToken>" + last + "</NextContinuationToken>";
        else xml += "<IsTruncated>false</IsTruncated>";
        co_await send(response, 200, xml + "</ListBucketResult>");
        co_return;
      }
      if (method == kj::HttpMethod::GET) {
        ++getCalls[key];
        if (auto gate = reads.find(key); gate != reads.end()) {
          heldReads.insert(key);
          co_await gate->second.addBranch();
        }
        if (unreadable.contains(key)) {
          co_await send(response, 503, "");
          co_return;
        }
        auto found = objects.find(key);
        co_await send(response, found == objects.end() ? 404 : 200, found == objects.end() ? std::string() : found->second);
        co_return;
      }
      auto bytes = co_await body.readAllBytes();
      std::string text(bytes.asChars().begin(), bytes.size());
      if (!measuredSegmentPrefix.empty() && key.starts_with(measuredSegmentPrefix)) {
        ++segmentUploads[key];
        segmentUploadBytes += text.size();
      }
      if (!hold.empty() && key.find(hold) != std::string::npos) {
        ++held;
        if (parked) parked->fulfill();
        co_await release.addBranch();
      }
      if (!fail.empty() && key.find(fail) != std::string::npos) {
        ++failed;
        co_await send(response, 503, "");
        co_return;
      }
      if (headers.get(ifNoneMatch) != kj::none && objects.contains(key)) {
        co_await send(response, 412, "");
        co_return;
      }
      objects[key] = std::move(text);
      ++written;
      co_await send(response, 200, "");
    }
    std::map<std::string, std::string> objects;
    std::string measuredSegmentPrefix;
    std::map<std::string, uint64_t> segmentUploads;
    uint64_t segmentUploadBytes = 0;
    std::set<std::string> unreadable;
    std::map<std::string, uint64_t> listCalls, listedKeys, getCalls;
    std::map<std::string, kj::ForkedPromise<void>> reads;
    std::set<std::string> heldReads;
    std::string hold, fail;
    bool sendStoreTimes = false;
    uint32_t held = 0, failed = 0, written = 0;
    kj::Own<kj::PromiseFulfiller<void>> parked;
    kj::PromiseFulfillerPair<void> gate = kj::newPromiseAndFulfiller<void>();
    kj::ForkedPromise<void> release = gate.promise.fork();
  private:
    static std::string decode(const std::string& text) {
      std::string out;
      for (size_t i = 0; i < text.size(); ++i) {
        if (text[i] == '%' && i + 2 < text.size()) { out.push_back(char(std::stoi(text.substr(i + 1, 2), nullptr, 16))); i += 2; }
        else out.push_back(text[i]);
      }
      return out;
    }
    static std::string parameter(const std::string& query, const std::string& name) {
      for (size_t at = 0; at <= query.size();) {
        const auto end = std::min(query.find('&', at), query.size());
        const auto pair = query.substr(at, end - at);
        if (pair.starts_with(name + "=")) return pair.substr(name.size() + 1);
        at = end + 1;
      }
      return {};
    }
    kj::Promise<void> send(Response& response, uint32_t status, std::string text) {
      kj::HttpHeaders out(table);
      if (sendStoreTimes) {
        out.add("Date", "Fri, 20 Nov 2026 00:00:10 GMT");
        out.add("Last-Modified", "Fri, 20 Nov 2026 00:00:00 GMT");
      }
      auto stream = response.send(status, status == 200 ? "OK" : "Error", out, uint64_t(text.size()));
      if (!text.empty()) co_await stream->write(kj::arrayPtr(text.data(), text.size()).asBytes());
    }
    const kj::HttpHeaderTable& table;
    kj::HttpHeaderId ifNoneMatch;
  };

#ifdef __linux__
  static void recoverySnapshotSuperseded() {
    auto tmp = (std::filesystem::temp_directory_path() / "coworkerd-recovery-snapshot-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(tmp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(tmp, ignored); });
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    const auto eventThread = std::this_thread::get_id();
    kj::HttpHeaderTable::Builder builder;
    auto ifNoneMatch = builder.add("If-None-Match");
    auto table = builder.build();
    HeldStore store(*table, ifNoneMatch);
    auto listener = io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
    kj::HttpServer server(timer, *table, store);
    auto listening = server.listenHttp(*listener).eagerlyEvaluate(nullptr);
    ObjectStoreConfig config;
    config.bucket = "b";
    config.endpoint = "http://127.0.0.1:" + std::to_string(listener->getPort());
    config.accessKey = "test-only";
    config.secretKey = "test-only";
    MembershipView membership;
    membership.heldEpochs.insert("1");
    const std::string ns(64, 'a'), id(64, '1'), otherId(64, '2');
    const size_t partBytes = 65536;
    const std::string firstPart(partBytes, 'a'), secondPart = "snapshot second part";
    const auto image = firstPart + secondPart;
    const auto root = makeRootStorageRef(ns, id, 1);
    const auto name = durableHostName(ns, id, 1);
    const auto staged = root.databasePath(tmp, 0, "", ".rebuild-1-1");
    ObjectManifest manifest;
    manifest.namespaceId = ns;
    manifest.objectId = id;
    manifest.revision = 1;
    manifest.shardEpoch = 1;
    manifest.hasSnapshot = true;
    manifest.snapshotSequence = 5;
    manifest.snapshotParts = 2;
    manifest.snapshotBytes = image.size();
    manifest.snapshotNodeId = "node";
    manifest.snapshotNodeEpoch = manifest.snapshotShardEpoch = 1;
    manifest.facets.push_back({0, 0, "", objectSha256(image), image.size(), 2, 5});
    store.objects[objectManifestKey(ns, id, 1)] = objectManifestJson(manifest);
    store.objects[objectSnapshotPartKey(ns, id, 5, 0, 0)] = firstPart;
    store.objects[objectSnapshotPartKey(ns, id, 5, 0, 1)] = secondPart;
    store.objects[shardEpochKey(ns, 0, 1)] = shardEpochJson(
        {ns, "node", "first", "instance", "nonce", "", 0, 1, 1, 1, 1});
    store.objects[shardEpochKey(ns, 0, 2)] = shardEpochJson(
        {ns, "node", "restart", "instance", "new-nonce", "node", 0, 2, 1, 1, 2, 1, 1});

    HeldFileStep flushed;
    KJ_DEFER(observeFsync = {});
    DurableLog::Settings settings{"node", "instance", tmp, {}, true, 250, 100};
    settings.config.rebuildConcurrency = 2;
    settings.config.snapshotPartBytes = partBytes;
    settings.config.recoverParallelism = 1;
    DurableLog log(settings, config, io.provider->getNetwork(), timer, *io.lowLevelProvider, membership, {});
    KJ_DEFER(flushed.release());
    log.nodeEpoch = 1;
    std::filesystem::create_directories(log.logDirectory());
    KJ_REQUIRE(log.initializeRecovery());
    observeFsync = [&](int fd) {
      const auto path = std::filesystem::read_symlink("/proc/self/fd/" + std::to_string(fd));
      if (path != staged) return;
      KJ_REQUIRE(std::this_thread::get_id() != eventThread, "the downloaded snapshot must be synced off-loop");
      flushed.block();
    };

    const auto firstIdentity = DurableLog::ObjectIdentity{ns, id, "", 1, 1, 0};
    auto first = log.openObject(firstIdentity, false).eagerlyEvaluate(nullptr);
    timer.timeoutAfter(3 * kj::SECONDS, kj::mv(flushed.entered.promise)).wait(io.waitScope);
    KJ_REQUIRE(readFile(staged) == image, "both snapshot parts must be at their respective offsets at fsync");
    const auto generation = log.objects.at(name).rebuildGeneration;

    auto nextIdentity = firstIdentity;
    nextIdentity.shardEpoch = 2;
    auto successor = log.openObject(nextIdentity, false).eagerlyEvaluate(nullptr);
    auto independent = log.openObject({ns, otherId, "", 1, 1, 0}, false);
    const auto other = timer.timeoutAfter(3 * kj::SECONDS, kj::mv(independent)).wait(io.waitScope);
    KJ_REQUIRE(other.ready, "another object can finish while the first object's file lane is held", other.reason.c_str());
    KJ_REQUIRE(!successor.poll(io.waitScope) && log.objects.at(name).rebuildGeneration == generation,
        "the newer generation must wait for the superseded worker before beginning");
    KJ_REQUIRE(readFile(staged) == image, "cancelled staging cleanup must wait for the ongoing fsync job");

    flushed.release();
    const auto result = timer.timeoutAfter(3 * kj::SECONDS, kj::mv(successor)).wait(io.waitScope);
    KJ_REQUIRE(result.ready, result.code.c_str(), result.reason.c_str());
    KJ_REQUIRE(log.objects.at(name).rebuildGeneration != generation && log.objects.at(name).rebuilds == 1,
        "only the successor may complete recovery");
    KJ_REQUIRE(!first.wait(io.waitScope).ready);
    KJ_REQUIRE(!std::filesystem::exists(staged) && readFile(root.databasePath(tmp, 0)) == image);
  }
#endif

  static void recoveryRequeue() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-recovery-queue-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    kj::HttpHeaderTable::Builder builder;
    auto ifNoneMatch = builder.add("If-None-Match");
    auto table = builder.build();
    HeldStore store(*table, ifNoneMatch);
    auto listener = io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
    kj::HttpServer server(timer, *table, store);
    auto listening = server.listenHttp(*listener).eagerlyEvaluate(nullptr);
    ObjectStoreConfig config;
    config.bucket = "b";
    config.endpoint = "http://127.0.0.1:" + std::to_string(listener->getPort());
    config.accessKey = "test-only";
    config.secretKey = "test-only";
    MembershipView membership;
    membership.heldEpochs.insert("9");
    const std::string ns(64, 'a');
    store.objects[shardEpochKey(ns, 1, 2)] = shardEpochJson(
        {ns, "new", "timeout", "new-instance", "nonce", "old", 1, 2, 9, 2, 1, 1, 7});
    store.objects[shardEpochKey(ns, 1, 1)] = shardEpochJson(
        {ns, "old", "first", "old-instance", "nonce", "", 1, 1, 7, 1, 1});
    store.objects[memberRegistrationKey("old", 7)] = memberRecordJson({"old", "old:8934", "active", "old-instance", 7});
    auto owner = kj::newPromiseAndFulfiller<void>();
    auto ownerReply = owner.promise.fork();
    unsigned ownerCalls = 0;
    DurableLog::Hooks hooks;
    hooks.fetchTail = [&](std::string node, DurableTailAsk) -> kj::Promise<DurableTailAnswer> {
      KJ_REQUIRE(node == "old");
      ++ownerCalls;
      co_await ownerReply.addBranch();
      co_return DurableTailAnswer{.ownerConfirmed = true};
    };
    DurableLog::Settings settings{"new", "new-instance", temp, {}};
    settings.config.rebuildConcurrency = 1;
    DurableLog log(settings, config, io.provider->getNetwork(), timer, *io.lowLevelProvider, membership, std::move(hooks));
    log.nodeEpoch = 9;
    std::filesystem::create_directories(log.logDirectory());
    KJ_REQUIRE(log.initializeRecovery());

    auto until = [&](const char* phase, auto predicate) {
      auto end = timer.now() + 4 * kj::SECONDS;
      while (!predicate() && timer.now() < end) timer.afterDelay(5 * kj::MILLISECONDS).wait(io.waitScope);
      KJ_REQUIRE(predicate(), "rebuild did not reach the expected phase", phase, ownerCalls, log.json("{}").c_str());
    };
    auto id = [&](char digit) { return DurableLog::ObjectIdentity{ns, std::string(64, digit), "", 2, 2, 1}; };
    auto name = [&](char digit) { return durableHostName(ns, id(digit).objectId, 2); };
    auto open = [&](char digit, bool background) {
      return log.openObject(id(digit), false, background, false).wait(io.waitScope);
    };
    auto holdManifest = [&](char digit) {
      const auto prefix = objectManifestPrefix(ns, id(digit).objectId) + "/";
      auto gate = kj::newPromiseAndFulfiller<void>();
      store.reads.emplace(prefix, gate.promise.fork());
      return std::pair(prefix, kj::mv(gate.fulfiller));
    };
    auto cancel = [&](char digit) { log.rebuildCancelers.at(name(digit))->cancel("fixture cancellation"); };
    auto check = [&](uint32_t active, uint32_t background) {
      KJ_REQUIRE(log.activeRebuilds == active && log.activeBackgroundRebuilds == background &&
          background <= active && active <= settings.config.rebuildConcurrency);
    };

    // A new shard reads its first epoch under the preparation slot even
    // while both waiting-recovery metadata permits are occupied.
    const std::string newNs(64, 'b');
    const auto newEpoch = shardEpochKey(newNs, 0, 1);
    store.objects[newEpoch] = shardEpochJson(
        {newNs, "new", "first", "new-instance", "nonce", "", 0, 1, 9, 1, 1});
    {
      auto busyOne = log.recoveryMetadata.acquire().wait(io.waitScope);
      auto busyTwo = log.recoveryMetadata.acquire().wait(io.waitScope);
      auto heldEpoch = kj::newPromiseAndFulfiller<void>();
      store.reads.emplace(newEpoch, heldEpoch.promise.fork());
      auto firstAccess = log.openObject({newNs, std::string(64, '1'), "", 1, 1, 0}, false)
          .eagerlyEvaluate(nullptr);
      until("first epoch read", [&] { return store.heldReads.contains(newEpoch); });
      check(1, 0);
      heldEpoch.fulfiller->fulfill();
      KJ_REQUIRE(firstAccess.wait(io.waitScope).ready && log.recoveryMetadata.started() == 2 &&
          log.waitingRecoveryPublication.started() == 0);
      check(0, 0);
    }

    auto first = holdManifest('1');
    KJ_REQUIRE(open('1', true).code == "DO_ALARM_REBUILDING");
    until("initial manifest read", [&] { return store.heldReads.contains(first.first); });
    check(1, 1);
    KJ_REQUIRE(open('2', true).code == "DO_ALARM_REBUILDING");
    KJ_REQUIRE(log.queuedRebuildIndex.contains(name('2')));
    cancel('2');
    check(1, 1);
    KJ_REQUIRE(!log.queuedRebuildIndex.contains(name('2')));
    first.second->fulfill();
    until("tail wait", [&] { return ownerCalls == 1 && log.rebuildRuns.at(name('1'))->parkedAtMs != 0; });
    check(0, 0);
    KJ_REQUIRE(log.objectOf(name('1'))->state == DurableLog::ObjectState::REBUILDING);
    KJ_REQUIRE(open('1', false).code == "DO_ALARM_REBUILDING");
    KJ_REQUIRE(!log.rebuildRuns.at(name('1'))->background && log.backgroundRebuildMetadataBytes == 0);

    auto blocker = holdManifest('3');
    KJ_REQUIRE(open('3', false).code == "DO_ALARM_REBUILDING");
    until("held foreground preparation", [&] { return store.heldReads.contains(blocker.first); });
    check(1, 0);
    owner.fulfiller->fulfill();
    until("replay admission", [&] { return log.queuedRebuildIndex.contains(name('1')); });
    KJ_REQUIRE(log.rebuildRuns.at(name('1'))->phase == DurableLog::RebuildPhase::RESUMING);
    cancel('3');
    check(1, 0);  // The waking rebuild owns the slot before its coroutine resumes.
    cancel('1');
    check(0, 0);
    KJ_REQUIRE(log.rebuildRuns.empty() && log.queuedRebuildIndex.empty() && log.rebuildMetadataBytes == 0);

    owner = kj::newPromiseAndFulfiller<void>();
    ownerReply = owner.promise.fork();
    KJ_REQUIRE(open('4', true).code == "DO_ALARM_REBUILDING");
    until("second tail wait", [&] { return ownerCalls == 2; });
    check(0, 0);
    cancel('4');
    check(0, 0);
    KJ_REQUIRE(log.rebuildMetadataBytes == 0 && log.backgroundRebuildMetadataBytes == 0);

    // A returning owner can release a waiting recovery with a complete proof.
    // Its publication takes the same permit as a bounded cut.
    const auto publications = log.waitingRecoveryPublication.started();
    auto returning = log.openObject(id('b'), false).eagerlyEvaluate(nullptr);
    until("waiting for the returning owner", [&] { return ownerCalls == 3 && log.rebuildRuns.at(name('b'))->parkedAtMs != 0; });
    owner.fulfiller->fulfill();
    KJ_REQUIRE(returning.wait(io.waitScope).ready && log.waitingRecoveryPublication.started() == publications + 1);
    check(0, 0);

    // Hold/cancel a real preparation after filling the background share with
    // queued jobs. A request can still enter the foreground queue.
    auto budgetBlocker = holdManifest('5');
    log.rebuildMetadataLimit = 4 * DurableLog::REBUILD_ENTRY_BYTES;
    for (char digit : {'5', '6', '7'}) KJ_REQUIRE(open(digit, true).code == "DO_ALARM_REBUILDING");
    KJ_REQUIRE(open('8', true).code == "DO_RECOVERING");
    KJ_REQUIRE(open('9', false).code == "DO_ALARM_REBUILDING" && log.queuedRebuildIndex.contains(name('9')));
    for (char digit : {'9', '7', '6', '5'}) cancel(digit);
    check(0, 0);

    // Let entry admission succeed and exhaust the remaining bytes inside
    // fetchTails. The real open must surface a retryable recovery refusal.
    log.rebuildMetadataLimit = DurableLog::REBUILD_ENTRY_BYTES + 32;
    const auto refused = log.openObject(id('a'), false).wait(io.waitScope);
    KJ_REQUIRE(!refused.ready && refused.status == 503 && refused.code == "DO_RECOVERING" &&
        log.rebuildMetadataRefusals == 2 && log.rebuildMetadataBytes == 0);

    const auto memberKey = memberRegistrationKey("old", 7);
    store.unreadable.insert(memberKey);
    log.recoveryDiscoveryAtMs = 0;
    const auto discovery = log.tailTargets().wait(io.waitScope);
    KJ_REQUIRE(discovery->addresses.contains("old/7@old:8934") && discovery->unresolved.contains(memberKey),
        "a failed later discovery preserves a previously known holder");

    // A first epoch that names a remote owner needs that owner's proof.
    // The rebuild parks and its discovery waits for a permit.
    const std::string foreignNs(64, 'c'), foreignId(64, '1');
    const auto foreignName = durableHostName(foreignNs, foreignId, 1);
    store.objects[shardEpochKey(foreignNs, 0, 1)] = shardEpochJson(
        {foreignNs, "old", "first", "old-instance", "nonce", "", 0, 1, 7, 1, 1});
    log.rebuildMetadataLimit = DurableLog::REBUILD_METADATA_LIMIT;
    log.recoveryDiscoveryAtMs = 0;
    auto busyOne = log.recoveryMetadata.acquire().wait(io.waitScope);
    auto busyTwo = log.recoveryMetadata.acquire().wait(io.waitScope);
    const auto metadataStarts = log.recoveryMetadata.started();
    auto heldDiscovery = kj::newPromiseAndFulfiller<void>();
    store.reads.emplace(MEMBERS_PREFIX, heldDiscovery.promise.fork());
    auto foreignAccess = log.openObject({foreignNs, foreignId, "", 1, 1, 0}, false).eagerlyEvaluate(nullptr);
    until("foreign first epoch parks", [&] {
      auto run = log.rebuildRuns.find(foreignName);
      return run != log.rebuildRuns.end() && run->second->parkedAtMs != 0;
    });
    check(0, 0);
    KJ_REQUIRE(!foreignAccess.poll(io.waitScope) && !store.heldReads.contains(MEMBERS_PREFIX) &&
        log.recoveryMetadata.started() == metadataStarts);
    busyOne = nullptr;
    until("foreign first epoch discovery", [&] { return store.heldReads.contains(MEMBERS_PREFIX); });
    KJ_REQUIRE(log.recoveryMetadata.started() == metadataStarts + 1 && !foreignAccess.poll(io.waitScope));
    check(0, 0);
    log.rebuildCancelers.at(foreignName)->cancel("fixture cancellation");
    heldDiscovery.fulfiller->fulfill();
    KJ_REQUIRE(!foreignAccess.wait(io.waitScope).ready);
    busyTwo = nullptr;

    // Exercise a real acquisition and reuse only the authority it read from
    // the store for that shard and ownership epoch.
    membership.epoch = "9";
    membership.conditionalPutAtomic = "true";
    DurableShards shards({"new"}, config, io.provider->getNetwork(), timer, membership, [] { return false; });
    const std::string reusedNs(64, 'd');
    const auto predecessorKey = shardEpochKey(reusedNs, 0, 1);
    const auto predecessor = shardEpochJson(
        {reusedNs, "old", "first", "old-instance", "nonce", "", 0, 1, 7, 1, 1});
    store.objects[predecessorKey] = predecessor;
    store.objects[shardReleasedKey(reusedNs, 0, 1)] = "";
    store.sendStoreTimes = true;
    ObjectStore rootStore(config, io.provider->getNetwork(), timer);
    store.objects[DO_ROOT_FORMAT_KEY] = DO_ROOT_FORMAT_BYTES;
    DurableRootGuard guard(rootStore, timer, rootStore.get(DO_ROOT_FORMAT_KEY).wait(io.waitScope));
    shards.setRootGuard(guard);
    shards.onEpochLearned([&](const std::string& ns, uint32_t shard, uint64_t shardEpoch,
        std::shared_ptr<const ObjectResponse> predecessor) {
      log.shardEpochLearned(ns, shard, shardEpoch, std::move(predecessor));
    });
    store.unreadable.insert(DO_ROOT_FORMAT_KEY);
    const auto unavailable = shards.accept(reusedNs, 0, 0, "peer").wait(io.waitScope);
    KJ_REQUIRE(unavailable.code == "STORAGE_UNAVAILABLE" && !store.objects.contains(shardEpochKey(reusedNs, 0, 2)));
    store.unreadable.erase(DO_ROOT_FORMAT_KEY);
    const auto acquired = shards.accept(reusedNs, 0, 0, "peer").wait(io.waitScope);
    KJ_REQUIRE(acquired.kind == ShardRoute::Kind::LOCAL && acquired.epoch == 2);
    const DurableLog::ObjectIdentity reused{reusedNs, std::string(64, '1'), "", 2, 2, 0};
    store.unreadable.insert(predecessorKey);
    const auto started = log.recoveryMetadata.started();
    const auto response = log.readSourceEpoch(reused, 1, false).wait(io.waitScope);
    KJ_REQUIRE(response->bytes == predecessor && response->lastModifiedUnixMs > 0 &&
        log.recoveryMetadata.started() == started && log.reusedPredecessorEpochs == 1);
    // It stands for this shard, this ownership and the epoch before it, and for nothing else.
    for (const auto& [ns, shard, held, source] : std::vector<std::tuple<std::string, uint32_t, uint64_t, uint64_t>>{
        {reusedNs, 0, 2, 2}, {reusedNs, 0, 3, 1}, {reusedNs, 0, 3, 2}, {reusedNs, 1, 2, 1}, {std::string(64, 'e'), 0, 2, 1}}) {
      auto other = reused;
      other.namespaceId = ns;
      other.shard = shard;
      other.shardEpoch = held;
      (void)kj::runCatchingExceptions([&] { log.readSourceEpoch(other, source, false).wait(io.waitScope); });
      KJ_REQUIRE(log.reusedPredecessorEpochs == 1, shard, held, source);
    }
    // The same read protects both recovery-only publication and snapshot replacement.
    log.guardRoot(guard.accepted(), [] {});
    auto& object = log.objects[durableHostName(reusedNs, reused.objectId, 2)];
    log.locate(object, reusedNs, reused.objectId, 2);
    object.shardEpoch = 2;
    store.unreadable.insert(DO_ROOT_FORMAT_KEY);
    for (bool snapshot : {false, true}) {
      bool failed = false;
      try {
        log.writeManifest(object, snapshot, 0).wait(io.waitScope);
      } catch (const kj::Exception& error) { failed = isStorageFailure(error); }
      KJ_REQUIRE(failed && !store.objects.contains(objectManifestKey(reusedNs, reused.objectId, 1)));
    }
    store.unreadable.erase(DO_ROOT_FORMAT_KEY);
    KJ_REQUIRE(log.writeManifest(object, false, 0).wait(io.waitScope));
    log.shardEpochLearned(reusedNs, 0, 2);
    KJ_REQUIRE(log.predecessorEpochs.size() == 1, "the owner's epoch is learnt more than once");
    log.fenceOwner(reusedNs, 0, 1, "fixture", false);
    KJ_REQUIRE(log.predecessorEpochs.size() == 1);
    log.shardGone(reusedNs, 0, 2, "fixture", 0);
    KJ_REQUIRE(log.predecessorEpochs.empty());
  }

  static std::vector<LogRecord> recoveryWal(const std::string& name,
      const std::vector<std::pair<std::string_view, bool>>& pages, uint32_t checkpoint = 0) {
    KJ_REQUIRE(!pages.empty());
    auto record = testRecord(name.substr(0, 64), 7, 1, 1, 1);
    record.objectName = name;
    record.kind = LogRecordKind::FRAMES;
    record.pageSize = pages.begin()->first.size();
    record.frames = record.firstFrame = record.commits = record.generation = 1;
    auto setWord = [](std::string& bytes, size_t at, uint32_t word) {
      for (unsigned i = 0; i < 4; ++i) bytes[at + i] = char(word >> (24 - 8 * i));
    };
    auto word = [](std::string_view bytes, size_t at) {
      uint32_t value = 0;
      for (unsigned i = 0; i < 4; ++i) value = (value << 8) | uint8_t(bytes[at + i]);
      return value;
    };
    uint32_t first = 0, second = 0;
    auto checksum = [&](std::string_view bytes, size_t at, size_t end) {
      for (; at < end; at += 8) {
        first += word(bytes, at) + second;
        second += word(bytes, at + 4) + first;
      }
    };
    record.header.resize(32);
    setWord(record.header, 0, 0x377f0683);
    setWord(record.header, 4, 3007000);
    setWord(record.header, 8, record.pageSize);
    setWord(record.header, 12, checkpoint);
    checksum(record.header, 0, 24);
    setWord(record.header, 24, first);
    setWord(record.header, 28, second);
    std::vector<LogRecord> records;
    for (const auto& [page, commit] : pages) {
      KJ_REQUIRE(page.size() == record.pageSize);
      auto next = record;
      next.nodeSeq = next.firstFrame = records.size() + 1;
      if (!records.empty()) next.header.clear();
      next.commits = commit;
      next.frameBytes.resize(24);
      setWord(next.frameBytes, 0, 1);  // All frames change the same page.
      setWord(next.frameBytes, 4, commit ? 1 : 0);
      checksum(next.frameBytes, 0, 8);
      checksum(page, 0, page.size());
      setWord(next.frameBytes, 16, first);
      setWord(next.frameBytes, 20, second);
      next.frameBytes += page;
      records.push_back(std::move(next));
    }
    return records;
  }

  static void continuedWal() {
    // SQLite resends this generation's header after a process restart.
    // Frame 2 must extend the checksum at frame 1 exactly once.
    auto batch = recoveryWal(std::string(64, 'a') + "/obj", {
        {std::string(512, 'a'), true}, {std::string(512, 'b'), true}});
    auto& first = batch.front();
    auto second = batch.back();
    second.header = first.header;
    auto end = first.frameBytes.substr(8, 16);
    auto salt = end, checksum = end, header = first.header;
    salt[7] ^= 1;
    checksum[15] ^= 1;
    header[31] ^= 1;
    DatabaseReplay valid({}, false, true);
    KJ_REQUIRE(!valid.resumeValidation(first.header + "x", 512, 1, end));
    KJ_REQUIRE(!valid.resumeValidation(first.header, 512, 1, end + "x"));
    KJ_REQUIRE(!valid.resumeValidation(header, 512, 1, end));
    KJ_REQUIRE(!valid.resumeValidation(first.header, 512, 1, salt));
    KJ_REQUIRE(!valid.resumeValidation(first.header, 4096, 1, end));
    KJ_REQUIRE(!valid.resumeValidation(first.header, 512, 0, end));
    KJ_REQUIRE(valid.resumeValidation(first.header, 512, 1, end));
    KJ_REQUIRE(!valid.resumeValidation(first.header, 512, 1, end));
    KJ_REQUIRE(valid.apply(second, nullptr) && valid.appliedFrames() == 1 &&
        !valid.apply(second, nullptr));
    // A validated new WAL header permits frame 1 with fresh checksums.
    auto replacement = recoveryWal(first.objectName, {{std::string(512, 'c'), true}}, 1);
    DatabaseReplay rollover({}, false, true);
    KJ_REQUIRE(rollover.resumeValidation(first.header, 512, 1, end) &&
        rollover.apply(replacement.front(), nullptr));
    DatabaseReplay lost({}, false, true), gap({}, false, true), duplicate({}, false, true);
    KJ_REQUIRE(lost.resumeValidation(first.header, 512, 1, checksum) && !lost.apply(second, nullptr));
    KJ_REQUIRE(gap.resumeValidation(first.header, 512, 2, end) && !gap.apply(second, nullptr));
    KJ_REQUIRE(duplicate.resumeValidation(first.header, 512, 1, end) && !duplicate.apply(first, nullptr));
  }

  static LogRecord recoveryPage(const std::string& name, const std::string& page) {
    return std::move(recoveryWal(name, {{page, true}}).front());
  }

  static void multipartPeerConfirmation(std::string_view mismatch = {}, uint32_t firstFrame = 1) {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-multipart-peers-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    ObjectStoreConfig store;
    store.backend = "directory"; store.directory = temp; store.endpoint = "unused";
    MembershipView membership;
    DurableLog log({"owner", "instance", temp, {}}, store, io.provider->getNetwork(), io.provider->getTimer(),
        *io.lowLevelProvider, membership, {});
    log.nodeEpoch = 9;
    using Reply = DurableLog::PeerSink::Accepted;
    using Calls = std::deque<kj::Own<kj::PromiseFulfiller<Reply>>>;
    struct Sink final: DurableLog::PeerSink {
      Sink(Calls& calls, bool persistent): calls(calls), persistent(persistent) {}
      bool usesPersistentAppend() const override { return persistent; }
      bool supportsMultipartAppend() const override { return true; }
      kj::Promise<Accepted> append(std::string bytes, bool partial, uint32_t) override {
        KJ_REQUIRE(!partial && isTransactionPart(std::string_view(bytes).substr(4)));
        auto pending = kj::newPromiseAndFulfiller<Accepted>();
        calls.push_back(kj::mv(pending.fulfiller));
        return kj::mv(pending.promise);
      }
      kj::Promise<void> trim(uint64_t) override { return kj::READY_NOW; }
      kj::Promise<void> drop(std::vector<uint64_t>) override { return kj::READY_NOW; }
      Calls& calls;
      bool persistent;
    };
    auto connect = [&](const std::string& id, Calls& calls, bool persistent = true) {
      auto& peer = log.peers[id];
      log.retirePeer(peer);
      peer.nodeId = id;
      peer.ownerEpoch = log.nodeEpoch;
      peer.broken = false;
      peer.sink = kj::rc<DurableLog::PeerStream::Sink>(kj::heap<Sink>(calls, persistent));
    };
    const std::string ns(64, '1'), object(64, '2'), page(512, 'p');
    auto wal = recoveryWal(ns + "/" + object, {{page, false}, {page, true}});
    wal.front().firstFrame = firstFrame;
    wal.back().firstFrame = firstFrame + 1;
    if (mismatch == "transaction") ++wal.back().txn;
    if (mismatch == "generation") ++wal.back().generation;
    const bool legacyFirst = mismatch == "legacy-first";
    if (legacyFirst) wal.front() = recoveryPage(ns + "/" + object, page);
    for (size_t i = 0; i < wal.size(); ++i) {
      auto& record = wal[i];
      record.nodeEpoch = 9;
      record.nodeSeq = 1 + i * 2;
      const auto part = legacyFirst && i == 0 ? std::nullopt :
          std::optional(TransactionPart{1, uint32_t(i), i == 1});
      auto bytes = std::make_shared<const std::string>(part ? encodeTransactionPart(record, *part) : encodeLogRecord(record));
      log.records.emplace(record.nodeSeq, bytes);
      log.rememberParsedRecord(record);
      auto& flight = log.inFlight[record.nodeSeq];
      flight.nodeSeq = record.nodeSeq;
      flight.part = part;
      flight.objectKey = record.key();
      flight.shipperKey = record.shipperKey();
      flight.peers = {"a", "b"};
    }
    log.appendedSeq = 3;
    if (legacyFirst) {
      // A stray continuation names the sequence of an independently flushed legacy commit.
      log.inFlight.at(1).peers.clear();
      log.flushedSeq = 1;
      log.checkConfirmations();
      KJ_REQUIRE(log.confirmations == 1 && log.confirmed.size() == 1 && log.confirmed.contains(1) &&
          log.inFlight.size() == 1 && log.inFlight.contains(3),
          "confirming a legacy request cannot grant credit to a continuation with no group leader");
      log.checkConfirmations();
      KJ_REQUIRE(log.confirmations == 1 && !log.confirmed.contains(3));
      return;
    }
    Calls a, oldB, replacementB, mixed;
    connect("a", a);
    connect("b", mixed, false);
    auto send = [&](const std::string& id, uint64_t sequence) {
      log.sendOne(log.peers.at(id), sequence, *log.records.at(sequence));
    };
    auto answer = [&](Calls& calls, uint64_t sequence) {
      KJ_REQUIRE(!calls.empty());
      auto pending = std::move(calls.front());
      calls.pop_front();
      pending->fulfill(Reply{sequence, {}});
      io.waitScope.poll();
    };
    send("b", 1);
    KJ_REQUIRE(mixed.empty() && log.confirmed.empty() && log.peers.at("b").refusedSeqs.contains(1));
    connect("b", oldB);
    send("a", 1); answer(a, 1);
    send("b", 3); answer(oldB, 3);
    KJ_REQUIRE(log.confirmed.empty(), "different holders cannot contribute different parts of the same group");
    send("a", 3); answer(a, 3);
    KJ_REQUIRE(log.confirmed.empty(), "a cumulative final receipt cannot prove the earlier part on the other holder");
    send("b", 1);
    connect("b", replacementB);
    answer(oldB, 1);  // The reply arrives after retirement.
    send("b", 3); answer(replacementB, 3);
    KJ_REQUIRE(log.confirmed.empty(), "a replacement must append the prefix on its own session");
    send("b", 1); answer(replacementB, 1);
    if (!mismatch.empty()) {
      for (const auto& id : {"a", "b"}) {
        const auto& receipts = log.peers.at(id).multipartReceipts;
        KJ_REQUIRE(receipts.contains(1) && receipts.contains(3));
      }
      KJ_REQUIRE(log.confirmations == 0 && log.confirmed.empty() && log.inFlight.size() == 2,
          "acknowledged positions cannot join different transactions or WAL generations", mismatch.data());
      return;
    }
    KJ_REQUIRE(log.confirmations == 1 && log.inFlight.empty());
    const std::set<uint64_t> expected{1, 3};
    KJ_REQUIRE(log.confirmed == expected);
    auto oldReader = log.tailForPage({ns, "owner", 1, 1, 9, 0, object}, true, 4096);
    KJ_REQUIRE(!oldReader.refusal.empty() && oldReader.records.empty());
  }

  static void recoveryTransactionExclusion() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-group-exclusion-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    ObjectStoreConfig config;
    config.backend = "directory"; config.directory = temp; config.endpoint = "unused";
    MembershipView membership;
    auto makeLog = [&] {
      return std::make_unique<DurableLog>(DurableLog::Settings{"owner", "instance", temp, {}},
          config, io.provider->getNetwork(), io.provider->getTimer(), *io.lowLevelProvider, membership, DurableLog::Hooks{});
    };
    const std::string ns(64, 'a'), id(64, 'b'), page(512, 'v');
    const auto host = durableHostName(ns, id, 1);
    auto log = makeLog();
    log->setNodeEpoch(9).wait(io.waitScope);
    auto& object = log->objects[host];
    object.objectName = host;
    log->locate(object, ns, id, 1);
    object.shard = 1;
    object.shardEpoch = 1;
    const auto logDirectory = log->logDirectory();
    const auto path = logDirectory / "00000000000000000009.recovery";
    auto remember = [&](LogRecord record, std::optional<TransactionPart> part = std::nullopt) {
      record.nodeEpoch = 9;
      auto encoded = std::make_shared<const std::string>(
          part ? encodeTransactionPart(record, *part) : encodeLogRecord(record));
      log->pendingLogAppends.push_back({encoded, record.nodeSeq, true});
      log->records.emplace(record.nodeSeq, std::move(encoded));
      log->rememberParsedRecord(record);
    };
    auto legacy = recoveryPage(ns + "/" + id, page);
    legacy.facetId = 1;
    remember(legacy);
    log->isolateRecords({1}, host, "earlier legacy exclusion");
    const auto prefix = readFile(path);
    auto wal = recoveryWal(ns + "/" + id, {{page, false}, {page, false}, {page, true}});
    wal[0].nodeSeq = 2; wal[1].nodeSeq = 3; wal[2].nodeSeq = 5;
    legacy.nodeSeq = 4;
    legacy.nodeEpoch = 9;
    for (size_t i = 0; i < wal.size(); ++i) {
      if (i == 2) remember(legacy);
      wal[i].nodeEpoch = 9;
      wal[i].txn = 2;
      remember(wal[i], TransactionPart{2, uint32_t(i), i == 2});
    }
    log->driveLogWrites();
    log->waitForLogWrites().wait(io.waitScope);
    KJ_REQUIRE(log->flushedSeq == 5);
    log->confirmed.insert(2);  // An earlier part may already have transport credit.
    log->isolateRecords({5}, host, "exclusion includes the entire group");
    KJ_REQUIRE(log->isolated.contains(2) && log->isolated.contains(3) && log->isolated.contains(5));
    KJ_REQUIRE(!log->isolated.contains(4));
    log.reset();
    const auto tail = readFile(path).substr(prefix.size());
    KJ_REQUIRE(splitRecords(tail).size() == 1, "the group must add just one recovery frame");

    auto reload = [&](std::string_view groupFrame) {
      std::ofstream file(path, std::ios::binary | std::ios::trunc);
      file << prefix << groupFrame;
      file.close();
      KJ_REQUIRE(file.good());
      auto reopened = makeLog();
      reopened->nodeEpoch = 10;
      reopened->readOwnLog(false).wait(io.waitScope);
      return reopened;
    };
    for (size_t length : {size_t(1), size_t(4), tail.size() / 2, tail.size() - 5, tail.size() - 1}) {
      auto reopened = reload(std::string_view(tail).substr(0, length));
      const auto& restored = reopened->recoveryStates.at(host);
      KJ_REQUIRE(restored.exclusions.size() == 1 && restored.exclusions.contains({1, 1}));
      KJ_REQUIRE(restored.groupExclusions.empty() && reopened->recoveryReadIncomplete);
      KJ_REQUIRE(reopened->earlier.at(9).size() == 4 && reopened->earlierParts.size() == 3,
          "a torn exclusion must retain every WAL part");
    }
    auto badCrc = tail;
    badCrc.back() ^= 1;
    KJ_REQUIRE(reload(badCrc)->recoveryStates.at(host).exclusions.size() == 1);
    auto reopened = reload(tail);
    const auto& restored = reopened->recoveryStates.at(host);
    const std::vector<std::pair<uint64_t, uint64_t>> exact{{2, 3}, {5, 5}};
    KJ_REQUIRE(!reopened->recoveryReadIncomplete && restored.exclusions.size() == 4);
    KJ_REQUIRE(restored.groupExclusions.at({9, 2}).group->ranges == exact);
    KJ_REQUIRE(reopened->earlier.at(9).size() == 1 && reopened->earlier.at(9).contains(4));
    KJ_REQUIRE(reopened->earlierParts.empty() && reopened->earlierExcluded.at(9).size() == 4);
    KJ_REQUIRE(!reopened->recoveryExcluded(legacy, std::nullopt), "an interleaved record is outside the ranges");
    auto reused = legacy;
    reused.nodeEpoch = 10;
    reused.nodeSeq = 5;
    KJ_REQUIRE(reopened->recoveryExcluded(reused, std::nullopt), "legacy exclusions remain position-only across epochs");
    auto wrongFacet = wal.back();
    ++wrongFacet.facetId;
    auto error = kj::runCatchingExceptions([&] {
      reopened->recoveryExcluded(wrongFacet, TransactionPart{2, 2, true});
    });
    KJ_REQUIRE(error != kj::none, "a different identity cannot use an excluded position");
    wal.back().nodeSeq = 6;
    KJ_REQUIRE(reopened->recoveryExcluded(wal.back(), TransactionPart{2, 3, true}), "a late part is fenced by identity");

    reopened = makeLog();
    reopened->readRecovery(false).wait(io.waitScope);
    reopened->setNodeEpoch(10).wait(io.waitScope);
    reopened->predecessorLogs[9].complete = true;
    reopened->cleanupClosedEpoch().wait(io.waitScope);
    KJ_REQUIRE(!std::filesystem::exists(path), "the old epoch is retired after carrying its exclusions");
    const auto carried = splitRecords(readFile(logDirectory / "00000000000000000010.recovery"));
    const auto groupFrames = std::count_if(carried.begin(), carried.end(), [](const auto& frame) {
      return frame.size() > 4 && uint8_t(frame[4]) == uint8_t(DurableLog::RecoveryKind::ISOLATED_GROUP);
    });
    KJ_REQUIRE(groupFrames == 1, "retiring an epoch must carry the whole group in one frame");
    reopened.reset();
    auto carriedLog = makeLog();
    carriedLog->readRecovery(false).wait(io.waitScope);
    const auto& carriedState = carriedLog->recoveryStates.at(host);
    KJ_REQUIRE(carriedState.exclusions.size() == 4 && !carriedState.exclusions.contains({1, 4}));
    KJ_REQUIRE(carriedState.groupExclusions.at({9, 2}).group->ranges == exact);
  }

  static void ownerWalPaging(const std::filesystem::path& disk, kj::AsyncIoContext& io, const ObjectStoreConfig& config,
      MembershipView& membership, const std::string& ns, std::string_view mode) {
    auto& timer = io.provider->getTimer();
    const std::string id(64, '1'), neighbor(64, '2'), page(64u << 10, 'p');
    const auto name = ns + "/" + id;
    const size_t parts = mode.ends_with("-12") ? 12 : 4;
    DurableLog::Settings settings{"owner", "owner-instance", disk, {}};
    settings.config.segmentBytes = 32u << 20;
    DurableLog log(settings, config, io.provider->getNetwork(), timer, *io.lowLevelProvider, membership, {});
    log.setNodeEpoch(9).wait(io.waitScope);
    if (mode.ends_with("-append-failure")) {
      auto wal = recoveryWal(name, {{page, false}, {page, true}});
      for (uint64_t sequence = 1; sequence <= 2; ++sequence) {
        auto& record = wal.at(sequence - 1);
        record.nodeEpoch = 9;
        record.nodeSeq = sequence == 1 ? 1 : 3;
        auto bytes = std::make_shared<const std::string>(
            encodeTransactionPart(record, {1, uint32_t(sequence - 1), sequence == 2}));
        log.records.emplace(sequence, bytes);
        log.pendingLogAppends.push_back({bytes, sequence, false});
      }
      log.driveLogWrites();
      log.waitForLogWrites().wait(io.waitScope);
      KJ_REQUIRE(log.logAppendFailed && log.appendedSeq == 0 && log.confirmed.empty() &&
          log.ownerWalParts.empty() && log.records.at(1) && log.records.at(2));
      DurableLog restarted(settings, config, io.provider->getNetwork(), timer, *io.lowLevelProvider, membership, {});
      restarted.readOwnLog(false).wait(io.waitScope);
      KJ_REQUIRE(restarted.ownerWalParts.size() == 1 && restarted.earlier.at(9).size() == 1);
      const auto& prefix = restarted.ownerWalParts.at({9, 1});
      KJ_REQUIRE(!prefix.part.final && prefix.offset == 0 && restarted.earlier.at(9).at(1).frameBytes.empty());
      return;
    }
    for (const auto& objectId : {id, neighbor}) {
      auto& object = log.objects[durableHostName(ns, objectId, 1)];
      object.objectName = durableHostName(ns, objectId, 1);
      object.shard = object.shardEpoch = 1;
      object.state = DurableLog::ObjectState::LOCAL;
      log.locate(object, ns, objectId, 1);
    }
    auto append = [&](LogRecord record, std::optional<TransactionPart> part, bool flush) {
      record.nodeEpoch = log.nodeEpoch;
      record.nodeSeq = ++log.nextSeq;
      auto bytes = std::make_shared<const std::string>(
          part ? encodeTransactionPart(record, *part) : encodeLogRecord(record));
      log.recordBytes += bytes->size();
      log.records.emplace(record.nodeSeq, bytes);
      std::string().swap(record.frameBytes);
      std::string().swap(record.header);
      log.rememberParsedRecord(record);
      if (part) {
        auto& flight = log.inFlight[record.nodeSeq];
        flight.nodeSeq = record.nodeSeq;
        flight.part = part;
        flight.objectKey = record.key();
        flight.shipperKey = record.shipperKey();
        flight.bytes = bytes->size();
        flight.peers = {"holder"};
      }
      log.pendingLogAppends.push_back({bytes, record.nodeSeq, flush});
      log.driveLogWrites();
      log.waitForLogWrites().wait(io.waitScope);
      KJ_REQUIRE(!log.logAppendFailed && log.appendedSeq == record.nodeSeq);
      return bytes->size();
    };
    const auto legacyBytes = append(recoveryPage(ns + "/" + neighbor, page), {}, true);
    log.confirmSealPosition(1);

    // The first part spans two RPC chunks. Continuations form one valid WAL
    // transaction, and an internal framed marker sits between two of them.
    const size_t firstFrames = 80, laterFrames = 8;
    const size_t frames = firstFrames + laterFrames * (parts - 1);
    std::vector<std::pair<std::string_view, bool>> pages(frames, {page, false});
    pages.back().second = true;
    auto records = recoveryWal(name, pages);
    const auto path = log.ownerWalPath(9);
    uint64_t offset = legacyBytes + 4, payloadBytes = 0;
    std::string firstFramesOnDisk;
    size_t frame = 0;
    for (size_t index = 0; index < parts; ++index) {
      if (index == 1) {
        LogRecord marker;
        marker.kind = LogRecordKind::SEAL;
        marker.nodeEpoch = 9;
        auto bytes = std::make_shared<const std::string>(encodeLogRecord(marker));
        offset += bytes->size() + 4;
        log.pendingLogAppends.push_back({std::move(bytes), 0, false});
      }
      const size_t count = index == 0 ? firstFrames : laterFrames;
      auto record = std::move(records.at(frame));
      for (size_t next = frame + 1; next < frame + count; ++next) record.frameBytes += records.at(next).frameBytes;
      record.frames = uint32_t(count);
      record.commits = index + 1 == parts;
      if (index == 0) firstFramesOnDisk = record.frameBytes;
      frame += count;
      const auto size = append(std::move(record), TransactionPart{2, uint32_t(index), index + 1 == parts}, false);
      const auto sequence = uint64_t(index + 2);
      const auto& saved = log.ownerWalParts.at({9, sequence});
      KJ_REQUIRE(!log.records.at(sequence) && saved.offset == offset && saved.size == size);
      offset += size + 4;
      payloadBytes += size;
    }
    std::vector<LogRecord>().swap(records);
    KJ_REQUIRE(std::filesystem::file_size(path) == offset && log.recordBytes == legacyBytes + payloadBytes &&
        log.records.at(1)->size() == legacyBytes && log.confirmed.size() == 1);

    auto memoryBytes = [](const DurableLog& source, const char* table) {
      capnp::MallocMessageBuilder result;
      auto root = result.initRoot<json::Json>();
      const auto bytes = source.memoryJson(0, 0);
      capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), root);
      return uint64_t(json::field(json::field(root, table), "bytes").getNumber());
    };
    auto metadataBytes = [&](const auto& entries) {
      uint64_t size = 0;
      for (const auto& [sequence, record] : entries) {
        if (sequence > 1) {
          KJ_REQUIRE(record.frameBytes.empty() && record.frameBytes.capacity() < page.size() &&
              record.header.empty() && record.header.capacity() < page.size());
        }
        size += record.header.size() + record.frameBytes.size() +
            record.objectName.size() + record.storageId.size() + record.facetName.size();
      }
      return size;
    };
    const auto parsedBytes = metadataBytes(log.parsed);
    KJ_REQUIRE(memoryBytes(log, "records") == legacyBytes && memoryBytes(log, "parsed") == parsedBytes);
    auto unconfirmedBytes = [&] {
      capnp::MallocMessageBuilder result;
      auto root = result.initRoot<json::Json>();
      const auto bytes = log.json("{}");
      capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), root);
      return json::integer(json::field(root, "confirm"), "unconfirmedBytes");
    };

    struct Receiving {
      std::string frame;
      std::vector<uint64_t> positions;
      uint64_t last = 0, window = 0, queued = 0;
      bool holdFinal = false;
      kj::Own<kj::PromiseFulfiller<DurableLog::PeerSink::Accepted>> final;
    };
    struct Sink final: DurableLog::PeerSink {
      Receiving& received;
      DurableLog& log;
      Sink(Receiving& received, DurableLog& log): received(received), log(log) {}
      bool usesPersistentAppend() const override { return true; }
      bool supportsMultipartAppend() const override { return true; }
      kj::Promise<Accepted> append(std::string bytes, bool partial, uint32_t offset) override {
        KJ_REQUIRE(offset == received.frame.size() && bytes.size() <= (4u << 20));
        const auto& peer = log.peers.at("holder");
        received.window = std::max(received.window, peer.inFlightBytes);
        uint64_t queuedBytes = 0;
        for (const auto& item : peer.queue) {
          if (item.readFromOwnerLog) KJ_REQUIRE(item.bytes.empty());
          queuedBytes += item.bytes.size();
        }
        KJ_REQUIRE(peer.queuedBytes == queuedBytes);
        received.queued = std::max(received.queued, queuedBytes);
        received.frame += bytes;
        if (partial) return Accepted{received.last, {}};
        const auto record = decodeTransactionMetadata(std::string_view(received.frame).substr(4));
        KJ_REQUIRE(record.has_value());
        const auto sequence = record->record.nodeSeq;
        received.positions.push_back(sequence);
        received.frame.clear();
        received.last = sequence;
        if (record->part && record->part->final && received.holdFinal) {
          auto reply = kj::newPromiseAndFulfiller<Accepted>();
          received.final = kj::mv(reply.fulfiller);
          return kj::mv(reply.promise);
        }
        return Accepted{sequence, {}};
      }
      kj::Promise<void> trim(uint64_t) override { return kj::READY_NOW; }
      kj::Promise<void> drop(std::vector<uint64_t>) override { return kj::READY_NOW; }
    };
    Receiving received;
    log.hooks.openStream = [&](std::string peer, uint64_t epoch, uint64_t first)
        -> kj::Promise<kj::Own<DurableLog::PeerSink>> {
      KJ_REQUIRE(peer == "holder" && epoch == 9 && first == 1);
      return kj::Own<DurableLog::PeerSink>(kj::heap<Sink>(received, log));
    };
    auto until = [&](auto ready) {
      const auto deadline = timer.now() + 10 * kj::SECONDS;
      while (!ready()) {
        KJ_REQUIRE(timer.now() < deadline, "the owner WAL fixture did not make progress");
        timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
      }
    };

    const auto saved = path.string() + ".saved";
    std::filesystem::rename(path, saved);
    log.openPeer("holder").wait(io.waitScope);
    until([&] { return log.peers.at("holder").broken; });
    KJ_REQUIRE(received.positions == std::vector<uint64_t>{1} && log.ownerWalParts.size() == parts &&
        log.inFlight.size() == parts && log.confirmed.size() == 1 && log.ownerWalReads == 0);
    std::filesystem::rename(saved, path);

    received = {};
    received.holdFinal = true;
    log.openPeer("holder").wait(io.waitScope);
    until([&] { return received.final.get() != nullptr; });
    KJ_REQUIRE(received.positions.size() == parts + 1 && received.window <= (8u << 20) &&
        received.queued == 0 && memoryBytes(log, "peerQueue") == 0 &&
        log.confirmed.size() == 1 && log.confirmations == 0 && unconfirmedBytes() == payloadBytes);
    for (size_t i = 0; i < received.positions.size(); ++i) KJ_REQUIRE(received.positions[i] == i + 1);
    const auto resendBytes = log.ownerWalReadBytes, resendPeak = log.largestOwnerWalRead;
    KJ_REQUIRE(resendBytes == payloadBytes + 4 * parts && resendPeak == (4u << 20));
    received.final->fulfill({uint64_t(parts + 1), {}});
    until([&] { return log.confirmations == 1; });
    KJ_REQUIRE(log.confirmed.size() == parts + 1 && log.inFlight.empty() && unconfirmedBytes() == 0);

    DurableTailAsk ask{ns, "owner", 1, 1, 9, 1, id, true};
    const auto pageLimit = log.ownerWalParts.at({9, 2}).size;
    auto pausedTail = [&](auto update, bool useDefaultPageLimit = false, bool cancel = false) {
      struct Pause {
        std::atomic<bool> started{false};
        std::promise<void> resume;
      };
      auto pause = std::make_shared<Pause>();
      log.ownerTailReadHookForTest = [pause] {
        if (pause->started.exchange(true)) return;
        KJ_REQUIRE(pause->resume.get_future().wait_for(std::chrono::seconds(10)) == std::future_status::ready);
      };
      auto waiting = (useDefaultPageLimit ? log.readRemoteTail(ask) : log.readRemoteTailPage(ask, pageLimit))
          .eagerlyEvaluate(nullptr);
      bool resumed = false;
      auto resume = [&] {
        if (!resumed) {
          pause->resume.set_value();
          resumed = true;
        }
      };
      KJ_DEFER({ resume(); log.ownerTailReadHookForTest = {}; });
      until([&] { return pause->started.load(); });
      // The owner WAL reader runs one job at a time, in order, so every read queued ahead of the held one has
      // finished. Its result can still be waiting for this event loop, and a read is counted only when its result
      // arrives: a resend to a peer whose session an isolation has retired meanwhile is one. Take those results
      // before counting. No other read can finish until the held one is resumed.
      io.waitScope.poll();
      const auto before = log.ownerWalReads;
      DurableTailAsk other{ns, "owner", 1, ask.shardEpoch, 9, 0, neighbor};
      const auto reply = timer.timeoutAfter(2 * kj::SECONDS, log.readRemoteTail(other)).wait(io.waitScope);
      // One condition per check, so that a failure names the condition and its values.
      KJ_REQUIRE(reply.refusal.empty(), "the neighbouring tail is refused", reply.refusal.c_str());
      KJ_REQUIRE(reply.ownerConfirmed && reply.count == 1 && reply.lastSeq == 1 && reply.records.size() == 1,
          "the neighbouring tail is not its one confirmed record", reply.ownerConfirmed, reply.count, reply.lastSeq,
          reply.records.size());
      const auto& neighborFrames = reply.records.front().record.frameBytes;
      KJ_REQUIRE(neighborFrames == recoveryPage(ns + "/" + neighbor, page).frameBytes,
          "the neighbouring tail has other frame bytes", neighborFrames.size());
      KJ_REQUIRE(!waiting.poll(io.waitScope), "the paused tail answered before it was resumed");
      // Checked after the poll, so that the check covers the whole time the page read is held.
      KJ_REQUIRE(log.ownerWalReads == before, "an owner WAL read was counted while the page read was held");
      update();
      if (cancel) {
        KJ_REQUIRE(log.ownerTailPages.active() == 1);
        waiting = nullptr;
        KJ_REQUIRE(log.ownerTailPages.active() == 0);
        auto next = timer.timeoutAfter(2 * kj::SECONDS, log.readRemoteTailPage(ask, pageLimit));
        resume();
        return next.wait(io.waitScope);
      }
      resume();
      return waiting.wait(io.waitScope);
    };
    auto refusedWithoutEvidence = [](const DurableTailAnswer& answer) {
      return !answer.refusal.empty() && !answer.ownerConfirmed && !answer.more && answer.records.empty() &&
          !answer.firstSeq && !answer.lastSeq && !answer.count && !answer.droppedTo;
    };
    const auto firstPageReads = log.ownerWalReads;
    const auto firstReadBytes = log.ownerWalReadBytes;
    const auto firstPage = pausedTail([] {});
    KJ_REQUIRE(firstPage.refusal.empty() && firstPage.ownerConfirmed && firstPage.count == 1 &&
        firstPage.firstSeq == 2 && firstPage.lastSeq == 2 && firstPage.more && firstPage.records.front().part &&
        firstPage.records.front().part->number == 0 && firstPage.records.front().record.frameBytes == firstFramesOnDisk &&
        log.ownerWalReads == firstPageReads + 1 && log.ownerWalReadBytes - firstReadBytes == pageLimit);
    auto next = ask;
    next.afterSeq = firstPage.lastSeq;
    const auto nextLimit = log.ownerWalParts.at({9, 3}).size;
    const auto nextReadBytes = log.ownerWalReadBytes;
    const auto nextPage = log.readRemoteTailPage(next, nextLimit - 1).wait(io.waitScope);
    KJ_REQUIRE(nextPage.refusal.empty() && nextPage.count == 1 && nextPage.firstSeq == 3 && nextPage.lastSeq == 3 &&
        nextPage.more && nextPage.records.front().part && nextPage.records.front().part->number == 1 &&
        log.ownerWalReadBytes - nextReadBytes == nextLimit);
    auto legacyAsk = ask;
    legacyAsk.acceptMultipart = false;
    const auto beforeLegacy = log.ownerWalReads;
    KJ_REQUIRE(refusedWithoutEvidence(log.readRemoteTail(legacyAsk).wait(io.waitScope)) &&
        log.ownerWalReads == beforeLegacy);

    if (mode.ends_with("-rotation")) {
      // An exclusion, a live owner advance, and node rotation each invalidate a page selected before I/O.
      KJ_REQUIRE(refusedWithoutEvidence(pausedTail([&] { log.isolated.insert(2); }, true)));
      log.isolated.erase(2);
      KJ_REQUIRE(refusedWithoutEvidence(pausedTail([&] {
        KJ_REQUIRE(log.openObject({ns, id, "", 1, 2, 1}, false).wait(io.waitScope).ready);
      })));
      const auto afterCancel = pausedTail([] {}, false, true);
      KJ_REQUIRE(afterCancel.refusal.empty() && afterCancel.count == 1 &&
          afterCancel.records.front().record.frameBytes == firstFramesOnDisk);

      // Abort a different transaction after its first part reaches disk. Its
      // exclusion survives rotation, while its payload index can be freed.
      const auto aborted = log.nextSeq + 1;
      auto prefix = recoveryWal(ns + "/" + neighbor, {{page, false}});
      append(std::move(prefix.front()), TransactionPart{aborted, 0, false}, false);
      log.isolate(log.parsed.at(aborted).shipperKey(), aborted, "the writer abandoned this transaction");
      KJ_REQUIRE(log.ownerWalParts.contains({9, aborted}) && log.isolated.contains(aborted) &&
          !log.recoveryWriteFailed);
      KJ_REQUIRE(refusedWithoutEvidence(pausedTail([&] { log.setNodeEpoch(10).wait(io.waitScope); })));
      KJ_REQUIRE(log.ownerWalParts.size() == parts && !log.ownerWalParts.contains({9, aborted}) &&
          log.records.empty() && memoryBytes(log, "records") == 0 &&
          log.earlier.at(9).at(2).frameBytes.empty() && log.earlier.at(9).at(parts + 1).frameBytes.empty());
      const auto& exclusion = log.earlierExcluded.at(9).at(aborted);
      KJ_REQUIRE(log.recoveryExcluded(exclusion, TransactionPart{aborted, 0, false}) &&
          std::filesystem::exists(path));
      KJ_REQUIRE(memoryBytes(log, "earlierRecords") ==
          metadataBytes(log.earlier.at(9)) + metadataBytes(log.earlierExcluded.at(9)));
      const auto before = log.ownerWalReads;
      const auto tail = log.readRemoteTailPage(ask, pageLimit).wait(io.waitScope);
      KJ_REQUIRE(tail.refusal.empty() && tail.count == 1 && tail.records.front().record.nodeEpoch == 9 &&
          tail.records.front().record.frameBytes == firstFramesOnDisk && log.ownerWalReads == before + 1);
      KJ_REQUIRE(append(recoveryPage(ns + "/" + neighbor, page), {}, true) == legacyBytes);
      KJ_REQUIRE(log.records.contains(1) && !log.ownerWalParts.contains({10, 1}));
      // The neighboring RPC repeats the same shard fence while this page is
      // in flight. An unchanged fence leaves both answers valid.
      ask.shardEpoch = 3;
      const auto sameFence = pausedTail([] {});
      KJ_REQUIRE(sameFence.refusal.empty() && sameFence.ownerConfirmed && sameFence.count == 1 &&
          sameFence.records.front().record.frameBytes == firstFramesOnDisk);
      std::cerr << "owner-tail unrelated-while-paused=1 exclusion-refused=1 owner-advance-refused=1 "
          "rotation-refused=1 cancellation-released-permit=1 repeated-fence-accepted=1 excluded-index-retired=1\n";
      return;
    }

    log.sealNow("seal-legacy-prefix").wait(io.waitScope);
    KJ_REQUIRE(log.sealedSeq == 1 && log.ownerWalParts.size() == parts);
    log.waitForLogWrites().wait(io.waitScope);
    log.settings.config.segmentBytes = 6u << 20;
    std::filesystem::rename(path, saved);
    const auto missing = log.readRemoteTailPage(ask, pageLimit).wait(io.waitScope);
    KJ_REQUIRE(refusedWithoutEvidence(missing));
    const auto readError = kj::runCatchingExceptions([&] { log.sealNow("missing-owner-log").wait(io.waitScope); });
    KJ_REQUIRE(readError != kj::none && isStorageFailure(KJ_ASSERT_NONNULL(readError)));
    KJ_REQUIRE(log.sealedSeq == 1 && !log.readManifest(ns, id).wait(io.waitScope) && log.ownerWalParts.size() == parts);
    std::filesystem::copy_file(saved, path);
    const auto replaced = log.readRemoteTailPage(ask, pageLimit).wait(io.waitScope);
    KJ_REQUIRE(refusedWithoutEvidence(replaced));
    std::filesystem::rename(saved, path);

    {
      // Change a payload byte in place, leaving the indexed inode, length
      // and first resend chunk intact.
      const auto& indexed = log.ownerWalParts.at({9, 2});
      constexpr uint32_t secondChunk = 4u << 20;
      const auto offset = std::streamoff(indexed.offset + secondChunk + 128);
      std::fstream file(path, std::ios::binary | std::ios::in | std::ios::out);
      file.seekg(offset);
      const auto original = file.get();
      KJ_REQUIRE(original != std::char_traits<char>::eof());
      auto writeByte = [&](char value) {
        file.seekp(offset);
        file.put(value);
        file.flush();
        KJ_REQUIRE(file.good());
      };
      writeByte(char(original ^ 1));
      KJ_DEFER(writeByte(char(original)));
      const auto changed = log.readRemoteTailPage(ask, pageLimit).wait(io.waitScope);
      KJ_REQUIRE(refusedWithoutEvidence(changed) && changed.refusal.find("frame changed after append") != std::string::npos);
      KJ_REQUIRE(log.pageOwnerWalPart(9, indexed, 0).wait(io.waitScope).size() == secondChunk);
      const auto error = kj::runCatchingExceptions([&] {
        log.pageOwnerWalPart(9, indexed, secondChunk).wait(io.waitScope);
      });
      KJ_REQUIRE(error != kj::none && isStorageFailure(KJ_ASSERT_NONNULL(error)) &&
          std::string_view(KJ_ASSERT_NONNULL(error).getDescription().cStr()).find("chunk changed after append") !=
              std::string_view::npos);
    }

    // A new process restores offsets from the same framed WAL for the
    // predecessor rather than retaining the decoded multipart bytes.
    uint64_t restoredMetadataBytes = 0;
    {
      const auto oldBoot = std::getenv("COWORKERD_BOOT_ID_FOR_TEST");
      const auto savedBoot = oldBoot ? std::optional<std::string>(oldBoot) : std::nullopt;
      KJ_REQUIRE(::setenv("COWORKERD_BOOT_ID_FOR_TEST", "owner-wal-restart", 1) == 0);
      KJ_DEFER({
        if (savedBoot) ::setenv("COWORKERD_BOOT_ID_FOR_TEST", savedBoot->c_str(), 1);
        else ::unsetenv("COWORKERD_BOOT_ID_FOR_TEST");
      });
      KJ_REQUIRE(log.writeCacheMarker(false));
      MembershipView restartedMembership;
      restartedMembership.epoch = "10";
      restartedMembership.heldEpochs.insert(restartedMembership.epoch);
      auto restartedSettings = settings;
      restartedSettings.instance = "owner-restarted";
      DurableLog restarted(restartedSettings, config, io.provider->getNetwork(), timer, *io.lowLevelProvider,
          restartedMembership, {});
      restarted.setNodeEpoch(10).wait(io.waitScope);
      restarted.start().wait(io.waitScope);
      KJ_REQUIRE(restarted.startupReady && restarted.restoredEpochs.contains(9) &&
          restarted.canAnswerRestoredTail(ask, "9") && !restartedMembership.heldEpochs.contains("9"));
      KJ_REQUIRE(restarted.ownerWalParts.size() == parts && restarted.earlier.at(9).at(2).frameBytes.empty() &&
          restarted.ownerWalParts.at({9, 2}).offset == log.ownerWalParts.at({9, 2}).offset);
      const auto restored = decodeTransactionRecord(restarted.pageOwnerWalPart(9, restarted.ownerWalParts.at({9, 2}))
          .wait(io.waitScope));
      KJ_REQUIRE(restored.has_value() && restored->part.has_value() &&
          restored->record.frameBytes == firstPage.records.front().record.frameBytes);
      // Being eligible to answer the destination is not a proof that this
      // object's restored history has been published.
      const auto pending = restarted.readRemoteTailPage(ask, pageLimit).wait(io.waitScope);
      KJ_REQUIRE(refusedWithoutEvidence(pending) && pending.refusal == "the restored owner shard still has unpublished records");
      restartedMembership.heldEpochs.insert("9");
      const auto heldPending = restarted.readRemoteTailPage(ask, pageLimit).wait(io.waitScope);
      KJ_REQUIRE(refusedWithoutEvidence(heldPending) && heldPending.refusal == pending.refusal);
      restoredMetadataBytes = metadataBytes(restarted.earlier.at(9));
      KJ_REQUIRE(memoryBytes(restarted, "earlierRecords") == restoredMetadataBytes);
    }
    const auto beforeSeal = log.ownerWalReadBytes;
    log.sealNow("owner-paged-seal").wait(io.waitScope);
    const auto manifest = log.readManifest(ns, id).wait(io.waitScope);
    KJ_REQUIRE(manifest.has_value() && manifest->segments.size() > 1 &&
        log.readTransactionSegments(*manifest, name, nullptr).wait(io.waitScope).size() == parts);
    KJ_REQUIRE(log.ownerWalReadBytes - beforeSeal == payloadBytes && log.records.empty() && log.ownerWalParts.empty() &&
        log.recordBytes == 0 && log.pagedRecordBytes == 0 && memoryBytes(log, "records") == 0 &&
        log.sealedSeq == parts + 1);
    std::cerr << "owner-wal parts=" << parts << " unsealed-multipart-bytes=" << payloadBytes
        << " resident-multipart-bytes=0 parsed-metadata-bytes=" << parsedBytes
        << " earlier-records-bytes=" << restoredMetadataBytes << " peer-queue-peak-bytes=" << received.queued
        << " first-tail-read-bytes=" << pageLimit << " resend-bytes=" << resendBytes << " largest-resend-read=" << resendPeak
        << " seal-payload-bytes=" << log.ownerWalReadBytes - beforeSeal << " trim=" << log.sealedSeq
        << " restart-refused=1 restored-held-refused=1 same-inode-integrity-checked=1" << '\n';
  }

  static void recoveryTransactionCut(std::string_view mode) {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-recovery-transaction-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    kj::HttpHeaderTable::Builder builder;
    const auto ifNoneMatch = builder.add("If-None-Match");
    auto table = builder.build();
    HeldStore store(*table, ifNoneMatch);
    auto listener = io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
    kj::HttpServer server(timer, *table, store);
    auto listening = server.listenHttp(*listener).eagerlyEvaluate(nullptr);
    ObjectStoreConfig config;
    config.bucket = "b";
    config.endpoint = "http://127.0.0.1:" + std::to_string(listener->getPort());
    config.accessKey = "test-only";
    config.secretKey = "test-only";
    MembershipView membership;
    membership.heldEpochs.insert("9");
    const std::string ns(64, 'a');
    if (mode.starts_with("seal-multipart-owner-wal-")) {
      ownerWalPaging(temp, io, config, membership, ns, mode);
      return;
    }
    if (mode.starts_with("seal-multipart-restart-")) {
      sealMultipartRestart(temp, io, store, config, membership, ns, mode == "seal-multipart-restart-publication");
      return;
    }
    if (mode.starts_with("seal-multipart")) {
      sealMultipartPublication(temp, io, store, config, membership, ns, mode);
      return;
    }
    if (mode == "recovery-transaction-segments") {
      recoveryTransactionSegments(temp, io, store, config, membership, ns);
      return;
    }
    if (mode != "recovery-transaction-cut") {
      recoveryTransactionDisk(mode, temp, io, store, config, membership, ns);
      return;
    }
    store.objects[shardEpochKey(ns, 1, 1)] = shardEpochJson(
        {ns, "old", "first", "old-instance", "nonce", "", 1, 1, 7, 1, 1});
    store.objects[shardEpochKey(ns, 1, 2)] = shardEpochJson(
        {ns, "new", "timeout", "new-instance", "nonce", "old", 1, 2, 9, 2, 1, 1, 7});
    store.objects[shardEpochKey(ns, 2, 1)] = shardEpochJson(
        {ns, "new", "first", "new-instance", "nonce", "", 2, 1, 9, 1, 1});
    store.objects[shardEpochKey(ns, 3, 1)] = shardEpochJson(
        {ns, "new", "first", "new-instance", "nonce", "", 3, 1, 9, 1, 1});
    store.objects[shardEpochKey(ns, 3, 2)] = shardEpochJson(
        {ns, "new", "timeout", "new-instance", "nonce", "new", 3, 2, 9, 2, 1, 1, 9});
    DurableLog log({"new", "new-instance", temp, {}, true, 0, 1000}, config, io.provider->getNetwork(),
        timer, *io.lowLevelProvider, membership, {});
    log.nodeEpoch = 9;
    std::filesystem::create_directories(log.logDirectory());
    KJ_REQUIRE(log.initializeRecovery());

    const std::string prior(512, 'a'), earlierPart(512, 'b'), laterPart(512, 'c'), committed(512, 'd');
    auto verify = [&](char id, bool final, bool gap, bool cut = true, bool otherDataEpoch = false) {
      const std::string objectId(64, id);
      const uint64_t epoch = cut || otherDataEpoch ? 2 : 1;
      const DurableLog::ObjectIdentity identity{ns, objectId, "", epoch, epoch, otherDataEpoch ? 3u : cut ? 1u : 2u};
      const auto host = durableHostName(ns, objectId, identity.dataEpoch);
      auto wal = recoveryWal(ns + "/" + objectId,
          {{prior, true}, {earlierPart, false}, {laterPart, false}, {committed, true}});
      const auto firstSeq = log.appendedSeq + 1;
      for (size_t i = 0; i < (final ? wal.size() : wal.size() - 1); ++i) {
        if (gap && i == 2) continue;
        auto& record = wal[i];
        record.nodeSeq = firstSeq + i;
        record.nodeEpoch = log.nodeEpoch;
        record.shard = identity.shard;
        record.shardEpoch = otherDataEpoch ? 1 : identity.shardEpoch;
        record.dataEpoch = otherDataEpoch ? 1 : identity.dataEpoch;
        record.txn = i ? 2 : 1;
        auto bytes = i ? encodeTransactionPart(record, {firstSeq + 1, uint32_t(i - 1), i == 3})
                       : encodeLogRecord(record);
        log.records.emplace(record.nodeSeq, std::make_shared<const std::string>(std::move(bytes)));
        log.rememberParsedRecord(record);
        log.appendedSeq = record.nodeSeq;
      }
      log.nextSeq = log.appendedSeq;
      const auto ready = timer.timeoutAfter(5 * kj::SECONDS, log.openObject(identity, false)).wait(io.waitScope);
      if (gap) {
        KJ_REQUIRE(!ready.ready && ready.code == "STORAGE_UNAVAILABLE", ready.code.c_str(), ready.reason.c_str());
        KJ_REQUIRE(!log.readManifest(ns, objectId).wait(io.waitScope), "unsafe replay cannot publish a new manifest");
        return;
      }
      KJ_REQUIRE(ready.ready, ready.code.c_str(), ready.reason.c_str());
      const auto* image = log.objectOf(host);
      const auto expectedSeq = firstSeq + (final ? 3 : 0);
      const auto checkpoint = otherDataEpoch ? 0 : expectedSeq;
      const auto& expectedPage = final ? committed : prior;
      const auto& facet = image->facets.at(0);
      KJ_REQUIRE(readFile(log.databasePath(*image, 0)) == expectedPage, "installed database has only complete commits");
      KJ_REQUIRE(facet.checkpointedSeq == checkpoint && facet.txn == (final ? 2 : 1));
      const auto position = readFile(image->positionPath(temp));
      KJ_REQUIRE(position.find("\"checkpointedSeq\":\"" + std::to_string(checkpoint) + "\"") != std::string::npos);
      const auto manifest = log.readManifest(ns, objectId).wait(io.waitScope);
      KJ_REQUIRE(manifest.has_value() && manifest->hasSnapshot == (cut || final));
      if (manifest->hasSnapshot) {
        KJ_REQUIRE(manifest->snapshotShardEpoch == identity.shardEpoch);
        KJ_REQUIRE(manifest->facets.size() == 1 && manifest->facets[0].upToSeq == checkpoint);
        KJ_REQUIRE(store.objects.at(objectSnapshotPartKey(ns, objectId, manifest->snapshotSequence, 0, 0)) == expectedPage);
      } else {
        const auto published = log.readSegments(*manifest, ns + "/" + objectId).wait(io.waitScope);
        KJ_REQUIRE(published.size() == 1 && published.front().nodeSeq == expectedSeq);
      }
      if (!final) {
        const auto sourceEpoch = otherDataEpoch ? 1 : identity.shardEpoch;
        const std::vector<std::pair<uint64_t, uint64_t>> excluded{{sourceEpoch, firstSeq + 1}, {sourceEpoch, firstSeq + 2}};
        KJ_REQUIRE(manifest->isolated == excluded, "the complete unfinished group is excluded from future recovery");
        KJ_REQUIRE(log.isolated.contains(firstSeq + 1) && log.isolated.contains(firstSeq + 2));
        if (otherDataEpoch) {
          const auto source = durableHostName(ns, objectId, 1);
          const DurableLog::RecoveryGroupKey key{9, firstSeq + 1};
          const auto& target = log.recoveryStates.at(host).groupExclusions.at(key);
          KJ_REQUIRE(target.objectName == host && target.group->sourceDataEpoch == 1 &&
              log.recoveryStates.at(source).groupExclusions.contains(key));
        }
      }
    };
    verify('1', false, false);
    verify('2', true, false);
    verify('3', true, true);
    verify('4', false, false, false);
    verify('5', true, false, false);
    verify('6', false, false, false, true);
    KJ_REQUIRE(log.replayStops == 1, "a fragmented history fails closed");
  }

  static void recoveryTransactionSegments(const std::filesystem::path& disk, kj::AsyncIoContext& io,
      HeldStore& store, const ObjectStoreConfig& config, MembershipView& membership, const std::string& ns) {
    auto& timer = io.provider->getTimer();
    store.objects[shardEpochKey(ns, 1, 1)] = shardEpochJson(
        {ns, "new", "first", "new-instance", "nonce", "", 1, 1, 9, 1, 1});
    DurableLog log({"new", "new-instance", disk, {}, true, 0, 1000}, config, io.provider->getNetwork(),
        timer, *io.lowLevelProvider, membership, {});
    log.setNodeEpoch(9).wait(io.waitScope);
    const std::string initial(512, 'a'), partial(512, 'b'), commit(512, 'c');
    uint64_t segment = 0;
    auto verify = [&](char id, std::vector<size_t> referenced, bool conflicting = false) {
      const std::string objectId(64, id);
      const auto object = makeRootStorageRef(ns, objectId, 1);
      ObjectManifest manifest;
      manifest.namespaceId = ns;
      manifest.objectId = objectId;
      manifest.shard = 1;
      manifest.shardEpoch = manifest.revision = 1;
      auto wal = recoveryWal(ns + "/" + objectId, {{initial, true}, {partial, false}, {commit, true}});
      for (auto& record : wal) {
        record.nodeEpoch = 9;
        record.txn = record.nodeSeq == 1 ? 1 : 2;
      }
      auto partOf = [](size_t i) -> std::optional<TransactionPart> {
        if (i == 0) return std::nullopt;
        return TransactionPart{2, uint32_t(i - 1), i == 2};
      };
      for (size_t i = 0; i < wal.size(); ++i) {
        const auto& record = wal[i];
        SegmentHeader header;
        header.nodeId = "new";
        header.nodeEpoch = 9;
        header.segment = ++segment;
        const auto target = i ? encodedTransactionPartSize(record) : encodedLogRecordSize(record);
        TransactionSegmentBuilder builder(std::move(header), target);
        KJ_REQUIRE(builder.add(record, partOf(i)));
        if (i + 1 < wal.size()) KJ_REQUIRE(!builder.add(wal[i + 1], partOf(i + 1)));
        const auto body = builder.finish();
        KJ_REQUIRE(builder.segmentHeader().records == 1 && builder.segmentHeader().bytes == target);
        if (i) KJ_REQUIRE(!decodeSegment(body), "a legacy segment decoder must refuse multipart WAL");
        store.objects[nodeSegmentKey("new", 9, segment)] = body;
        if (std::find(referenced.begin(), referenced.end(), i) != referenced.end()) {
          manifest.segments.push_back({"new", 9, segment, record.nodeSeq, record.nodeSeq, 1});
        }
      }
      if (conflicting) {
        auto other = wal.back();
        ++other.sentAtMonotonicNs;
        SegmentHeader header;
        header.nodeId = "new";
        header.nodeEpoch = 9;
        header.segment = ++segment;
        TransactionSegmentBuilder builder(std::move(header), encodedTransactionPartSize(other));
        KJ_REQUIRE(builder.add(other, partOf(2)));
        store.objects[nodeSegmentKey("new", 9, segment)] = builder.finish();
        manifest.segments.push_back({"new", 9, segment, other.nodeSeq, other.nodeSeq, 1});
      }
      store.objects[objectManifestKey(ns, objectId, 1)] = objectManifestJson(manifest);
      auto get = [&](std::string key) { return log.store->get(std::move(key)); };
      auto yield = [&] { return timer.afterDelay(0 * kj::MILLISECONDS); };
      HistoryBudget budget;
      auto checkedHistory = readRecoveryTransactions(get, manifest, ns + "/" + objectId, 1, {}, {}, &budget, yield)
          .wait(io.waitScope);
      KJ_REQUIRE(budget.records == checkedHistory.size() && budget.payloadBytes > 0);
      const bool invalid = conflicting || referenced.size() != wal.size();
      const auto stagedSeed = object.databasePath(disk, 0, "", ".seed-test");
      auto seedError = kj::runCatchingExceptions([&] {
        const auto replayed = log.replayToAsync(object, ns + "/" + objectId, 1, ".seed-test", std::move(checkedHistory),
            {}, 0, {}, {}, [] {}).wait(io.waitScope);
        KJ_REQUIRE(replayed.at(0).checkpointedSeq == 3 && replayed.at(0).txn == 2);
      });
      if (invalid) {
        KJ_REQUIRE(seedError != kj::none && !std::filesystem::exists(stagedSeed));
      } else {
        KJ_REQUIRE(seedError == kj::none && readFile(stagedSeed) == commit);
        HistoryBudget tooSmall;
        tooSmall.payloadLimit = 1;
        std::string refusal;
        tooSmall.refuse = [&](uint64_t, uint64_t, const std::string& what) { refusal = what; };
        auto tooLarge = kj::runCatchingExceptions([&] {
          readRecoveryTransactions(get, manifest, ns + "/" + objectId, 1, {}, {}, &tooSmall, yield).wait(io.waitScope);
        });
        KJ_REQUIRE(tooLarge != kj::none && refusal == "payloadBytes");
      }
      const auto ready = timer.timeoutAfter(5 * kj::SECONDS, log.openObject({ns, objectId, "", 1, 1, 1}, false))
          .wait(io.waitScope);
      if (invalid) {
        KJ_REQUIRE(!ready.ready && ready.code == "STORAGE_UNAVAILABLE", ready.code.c_str(), ready.reason.c_str());
        KJ_REQUIRE(!std::filesystem::exists(object.databasePath(disk, 0)));
        KJ_REQUIRE(log.readManifest(ns, objectId).wait(io.waitScope)->revision == 1);
        return;
      }
      KJ_REQUIRE(ready.ready, ready.code.c_str(), ready.reason.c_str());
      KJ_REQUIRE(readFile(object.databasePath(disk, 0)) == commit);
      const auto* image = log.objectOf(durableHostName(ns, objectId, 1));
      KJ_REQUIRE(image->facets.at(0).checkpointedSeq == 3 && image->facets.at(0).txn == 2);

      // The key still names the same cached bytes, but this manifest claims a different range.
      ++manifest.segments.back().lastSeq;
      const auto cachedError = kj::runCatchingExceptions([&] {
        log.readTransactionSegments(manifest, ns + "/" + objectId, nullptr).wait(io.waitScope);
      });
      const auto seedReadError = kj::runCatchingExceptions([&] {
        readRecoveryTransactions(get, manifest, ns + "/" + objectId, 1, {}, {}, nullptr, yield).wait(io.waitScope);
      });
      KJ_REQUIRE(cachedError != kj::none && seedReadError != kj::none, "both readers must check the new reference");
      KJ_REQUIRE(KJ_ASSERT_NONNULL(cachedError).getDescription().contains("manifest reference"));
      KJ_REQUIRE(KJ_ASSERT_NONNULL(seedReadError).getDescription().contains("manifest reference"));
    };
    verify('1', {0, 1, 2});
    verify('2', {0, 1});  // An uploaded final part is not proof until the manifest references it.
    verify('3', {0, 2});
    verify('4', {0, 1, 2}, true);

    const std::string missingId(64, '5');
    ObjectManifest missing;
    missing.namespaceId = ns;
    missing.objectId = missingId;
    missing.shard = missing.shardEpoch = missing.revision = 1;
    missing.segments.push_back({"new", 9, segment + 1, 1, 1, 1});
    const auto missingKey = nodeSegmentKey("new", 9, segment + 1);
    auto get = [&](std::string key) { return log.store->get(std::move(key)); };
    const auto cached = kj::runCatchingExceptions([&] {
      log.readTransactionSegments(missing, ns + "/" + missingId, nullptr).wait(io.waitScope);
    });
    const auto uncached = kj::runCatchingExceptions([&] {
      readRecoveryTransactions(get, missing, ns + "/" + missingId, 1, {}, {}).wait(io.waitScope);
    });
    KJ_REQUIRE(cached != kj::none && uncached != kj::none && isStorageFailure(KJ_ASSERT_NONNULL(cached)) &&
        isStorageFailure(KJ_ASSERT_NONNULL(uncached)) && store.getCalls[missingKey] == 2);

    const auto manifestKey = objectManifestKey(ns, missingId, 1);
    auto rejectWrongManifest = [&](const ObjectManifest& wrong) {
      store.objects[manifestKey] = objectManifestJson(wrong);
      const auto failure = kj::runCatchingExceptions([&] { log.readManifest(ns, missingId).wait(io.waitScope); });
      KJ_REQUIRE(failure != kj::none && isStorageFailure(KJ_ASSERT_NONNULL(failure)));
    };
    auto wrong = missing;
    ++wrong.revision;
    rejectWrongManifest(wrong);
    wrong = missing;
    wrong.namespaceId = std::string(64, 'b');
    rejectWrongManifest(wrong);
    wrong = missing;
    wrong.objectId = std::string(64, '6');
    rejectWrongManifest(wrong);
  }

  static void sealMultipartPublication(const std::filesystem::path& disk, kj::AsyncIoContext& io,
      HeldStore& store, const ObjectStoreConfig& config, MembershipView& membership, const std::string& ns,
      std::string_view mode) {
    auto& timer = io.provider->getTimer();
    DurableLog::Settings settings{"new", "new-instance", disk, {}};
    const bool verifyStore = mode == "seal-multipart-proof-store";
    const bool verifyDrain = mode == "seal-multipart-proof-drain";
    const bool verifyReopen = mode == "seal-multipart-proof-reopen";
    const bool measure = verifyStore || verifyDrain || verifyReopen || mode.starts_with("seal-multipart-idle-");
    settings.config.segmentBytes = measure ? 16u << 20 : 64u << 10;
    if (verifyStore) settings.config.segmentIntervalMs = 100;
    DurableLog log(settings, config, io.provider->getNetwork(), timer, *io.lowLevelProvider, membership, {});
    log.setNodeEpoch(9).wait(io.waitScope);
    // A 64 KiB WAL page plus framing occupies a segment by itself at this target.
    const std::string a(64, '1'), b(64, '2'), partial(64u << 10, 'p'), done(64u << 10, 'd');
    for (const auto& id : {a, b}) {
      const auto name = durableHostName(ns, id, 1);
      auto& object = log.objects[name];
      object.objectName = name;
      object.shard = 1;
      object.shardEpoch = 1;
      object.state = DurableLog::ObjectState::LOCAL;
      log.locate(object, ns, id, 1);
    }
    std::vector<uint64_t> trims;
    struct Sink final: DurableLog::PeerSink {
      explicit Sink(std::vector<uint64_t>& trims): trims(trims) {}
      kj::Promise<Accepted> append(std::string, bool, uint32_t) override { return Accepted{}; }
      kj::Promise<void> trim(uint64_t through) override { trims.push_back(through); return kj::READY_NOW; }
      kj::Promise<void> drop(std::vector<uint64_t>) override { return kj::READY_NOW; }
      std::vector<uint64_t>& trims;
    };
    log.peers["holder"].sink = kj::rc<DurableLog::PeerStream::Sink>(kj::heap<Sink>(trims));
    auto add = [&](LogRecord record, uint64_t sequence, std::optional<TransactionPart> part, bool confirm = true) {
      record.nodeEpoch = log.nodeEpoch;
      record.nodeSeq = sequence;
      auto bytes = part ? encodeTransactionPart(record, *part) : encodeLogRecord(record);
      log.recordBytes += bytes.size();
      log.records.emplace(sequence, std::make_shared<const std::string>(std::move(bytes)));
      log.rememberParsedRecord(record);
      if (confirm) log.confirmSealPosition(sequence);
      log.nextSeq = log.appendedSeq = sequence;
    };
    if (measure) {
      const uint64_t count = mode.ends_with("-4096") ? 4096 : 64;
      const uint64_t parts = count == 64 ? 2 : 128;
      const std::string page(512, 'p');
      const auto host = durableHostName(ns, a, 1);
      const auto manifestPrefix = objectManifestPrefix(ns, a) + "/";
      auto& owner = log.objects.at(host);
      uint64_t sequence = 0;
      for (uint64_t group = 0; group < parts / 2; ++group) {
        auto wal = recoveryWal(ns + "/" + a, {{page, false}, {page, true}});
        const auto first = sequence + 1;
        for (uint32_t part = 0; part < wal.size(); ++part) {
          wal[part].facetId = group;
          add(std::move(wal[part]), ++sequence, TransactionPart{first, part, part + 1 == wal.size()}, false);
        }
      }
      auto addLegacy = [&] {
        auto record = recoveryPage(ns + "/" + b, page);
        record.txn = record.generation = ++sequence;
        add(std::move(record), sequence, std::nullopt);
      };
      while (sequence < count) addLegacy();
      log.sealNow("warm").wait(io.waitScope);
      KJ_REQUIRE(log.sealedSeq == 0 && log.records.size() == count && log.segmentNumber == 1);
      auto idle = [&](const char* phase, uint64_t expectedPolls) {
        constexpr int ticks = 8;
        const auto segments = log.segmentNumber;
        for (int tick = 1; tick <= ticks; ++tick) {
          log.multipartSealWork = {};
          const auto pages = store.listCalls[manifestPrefix], keys = store.listedKeys[manifestPrefix];
          log.sealNow("idle").wait(io.waitScope);
          const auto pagesRead = store.listCalls[manifestPrefix] - pages, keysRead = store.listedKeys[manifestPrefix] - keys;
          KJ_REQUIRE(pagesRead == expectedPolls && keysRead == 0, pagesRead, keysRead);
          const auto& work = log.multipartSealWork;
          KJ_REQUIRE(work.positions == 1 && work.metadataDecodes == 0 &&
              work.successorPolls == expectedPolls && work.proofPasses == 0 && work.proofDecodes == 0,
              work.positions, work.metadataDecodes, work.successorPolls, work.proofPasses, work.proofDecodes);
          std::cerr << phase << " retained=" << log.records.size() << " parts=" << parts << " tick=" << tick
              << " visits=" << work.positions << " metadata=" << work.metadataDecodes << " polls=" << work.successorPolls
              << " pages=" << pagesRead << " keys=" << keysRead << " proof=" << work.proofPasses
              << " proofDecodes=" << work.proofDecodes << " uploads=" << log.segmentNumber - segments << '\n';
        }
        KJ_REQUIRE(log.segmentNumber == segments && log.sealedSeq == 0 && trims.empty());
      };
      idle("awaiting-confirmation", 0);
      addLegacy();
      log.multipartSealWork = {};
      log.sealNow("independent").wait(io.waitScope);
      KJ_REQUIRE(log.multipartSealWork.positions == 2 && log.multipartSealWork.metadataDecodes == 0);
      const auto neighbor = log.readManifest(ns, b).wait(io.waitScope);
      KJ_REQUIRE(neighbor.has_value() && neighbor->segments.size() == 2 && log.sealedSeq == 0 && trims.empty());
      for (uint64_t position = 1; position <= parts; ++position) log.confirmSealPosition(position);
      auto storeProof = [&](uint64_t segment) {
        SegmentHeader header;
        header.nodeId = "new";
        header.nodeEpoch = 9;
        header.segment = segment;
        TransactionSegmentBuilder builder(std::move(header), settings.config.segmentBytes);
        for (uint64_t position = 1; position <= parts; ++position)
          KJ_REQUIRE(builder.addEncoded(log.parsed.at(position), log.records.at(position)));
        const auto ref = builder.segmentHeader();
        store.objects[nodeSegmentKey(ref.nodeId, ref.nodeEpoch, ref.segment)] = builder.finish();
        return ManifestSegment{ref.nodeId, ref.nodeEpoch, ref.segment, ref.firstSeq, ref.lastSeq, 1};
      };
      const auto ref = storeProof(9000);
      const auto key = nodeSegmentKey(ref.nodeId, ref.nodeEpoch, ref.segment);
      ObjectManifest successor;
      successor.namespaceId = ns;
      successor.objectId = a;
      successor.shard = 1;
      successor.shardEpoch = 1;
      successor.writerNodeId = "new";
      const uint64_t history = count == 4096 ? 2305 : 8;
      for (successor.revision = 1; successor.revision < history; ++successor.revision)
        store.objects[objectManifestKey(ns, a, successor.revision)] = objectManifestJson(successor);
      successor.shardEpoch = 2;
      successor.writerNodeId = "successor";
      const auto checkedKey = objectManifestKey(ns, a, successor.revision);
      store.objects[checkedKey] = objectManifestJson(successor);
      KJ_REQUIRE(!log.writeManifest(owner, false).wait(io.waitScope));
      KJ_REQUIRE(store.listCalls[manifestPrefix] == (history + 999) / 1000 &&
          store.listedKeys[manifestPrefix] == history && store.getCalls[checkedKey] == 1);
      std::cerr << "manifest-history=" << history << " full-list-pages=" << store.listCalls[manifestPrefix]
          << " full-list-keys=" << store.listedKeys[manifestPrefix] << '\n';
      idle("awaiting-successor-proof", 1);
      KJ_REQUIRE(store.getCalls[checkedKey] == 1);

      // StartAfter still works when the last checked key and an intermediate
      // revision have been removed. Read the newest revision in the range.
      store.objects.erase(checkedKey);
      successor.revision += 2;
      const auto intermediate = objectManifestKey(ns, a, successor.revision);
      store.objects[intermediate] = objectManifestJson(successor);
      successor.revision += 2;
      successor.segments.push_back(ref);
      if (verifyDrain) {
        store.unreadable.insert(manifestPrefix);
        addLegacy();
        const auto failures = log.multipartSealWork.proofFailures;
        log.stop(monotonicTimeMs() + 5000).wait(io.waitScope);
        const auto drained = log.readManifest(ns, b).wait(io.waitScope);
        KJ_REQUIRE(log.multipartSealWork.proofFailures == failures + 1 && drained.has_value() &&
            drained->revision == neighbor->revision + 1 && drained->segments.back().lastSeq == sequence);
        KJ_REQUIRE(log.sealedSeq == 0 && log.records.contains(1) && log.records.contains(parts));
        return;
      }
      if (verifyReopen) {
        const auto latest = objectManifestKey(ns, a, successor.revision);
        store.objects[latest] = objectManifestJson(successor);
        auto gate = kj::newPromiseAndFulfiller<void>();
        store.reads.emplace(key, gate.promise.fork());
        const auto oldInput = log.multipartSuccessors.at(host).inputRevision;
        auto reading = log.sealNow("proof-in-flight").eagerlyEvaluate(nullptr);
        const auto until = timer.now() + 5 * kj::SECONDS;
        while (!store.heldReads.contains(key)) {
          KJ_REQUIRE(timer.now() < until, "the successor segment GET never reached the store");
          timer.afterDelay(1 * kj::MILLISECONDS).wait(io.waitScope);
        }
        log.openObject({ns, a, "", 1, 1, 1}, false, false, false).wait(io.waitScope);
        KJ_REQUIRE(!log.multipartSuccessors.contains(host), "same-epoch reopen removes the old watch");
        auto more = recoveryWal(ns + "/" + a, {{page, false}, {page, true}});
        more[0].facetId = more[1].facetId = 2;
        const auto first = sequence + 1;
        add(std::move(more[0]), ++sequence, TransactionPart{first, 0, false});
        add(std::move(more[1]), ++sequence, TransactionPart{first, 1, true});
        log.markObjectGone(owner);
        if (const auto rebuild = log.rebuildCancelers.find(host); rebuild != log.rebuildCancelers.end())
          rebuild->second->cancel("the fixture fenced the reopened object");
        KJ_REQUIRE(log.multipartSuccessors.at(host).inputRevision > oldInput);
        gate.fulfiller->fulfill();
        reading.wait(io.waitScope);
        KJ_REQUIRE(log.records.contains(1) && log.records.contains(sequence) &&
            log.multipartSuccessors.at(host).checkedRevision != successor.revision && !log.transferredTailRecords);
        log.sealNow("recheck-new-input").wait(io.waitScope);
        KJ_REQUIRE(log.transferredTailRecords == parts && log.records.contains(first) && log.records.contains(sequence) &&
            log.sealedSeq == count + 1 && !trims.empty() && trims.back() == count + 1);
        return;
      }
      if (verifyStore) {
        auto neighborRevision = neighbor->revision;
        auto publishesBeside = [&](const char* reason, bool fails) {
          addLegacy();
          const auto failures = log.multipartSealWork.proofFailures;
          log.sealNow(reason).wait(io.waitScope);
          KJ_REQUIRE(log.multipartSealWork.proofFailures == failures + (fails ? 1 : 0), reason);
          const auto after = log.readManifest(ns, b).wait(io.waitScope);
          KJ_REQUIRE(after.has_value() && after->revision == ++neighborRevision &&
              after->segments.back().lastSeq == sequence, reason);
          KJ_REQUIRE(log.sealedSeq == 0 && trims.empty() && log.records.contains(1) &&
              log.records.contains(parts) && !log.transferredTailRecords);
        };
        store.unreadable.insert(manifestPrefix);
        publishesBeside("list-failed", true);
        const auto listCalls = store.listCalls[manifestPrefix];
        auto& listRetry = log.multipartSuccessors.at(host);
        const auto listAt = listRetry.proofRetryAt;
        listRetry.proofRetryAt = timer.now() + kj::HOURS;
        publishesBeside("list-cooldown", false);
        KJ_REQUIRE(store.listCalls[manifestPrefix] == listCalls);
        listRetry.proofRetryAt = listAt;
        timer.atTime(listAt).wait(io.waitScope);
        store.unreadable.erase(manifestPrefix);

        const auto malformed = objectManifestKey(ns, a, successor.revision);
        store.objects[malformed] = "{}";
        publishesBeside("invalid-manifest", true);
        KJ_REQUIRE(store.getCalls[malformed] == 1 && store.getCalls[intermediate] == 0);
        const auto manifestAt = log.multipartSuccessors.at(host).proofRetryAt;
        log.multipartSuccessors.at(host).proofRetryAt = timer.now() + kj::HOURS;
        publishesBeside("manifest-cooldown", false);
        KJ_REQUIRE(store.getCalls[malformed] == 1);
        log.multipartSuccessors.at(host).proofRetryAt = manifestAt;

        auto invalidProof = successor;
        ++invalidProof.revision;
        invalidProof.segments = {storeProof(9001)};
        ++invalidProof.segments.front().firstSeq;
        store.objects[objectManifestKey(ns, a, invalidProof.revision)] = objectManifestJson(invalidProof);
        publishesBeside("invalid-proof-range", true);

        // A changed suffix can itself take several pages. Take only one on
        // this turn and leave the newest manifest unread until listing ends.
        auto waiting = invalidProof;
        waiting.segments.clear();
        for (uint64_t offset = 1; offset <= 1000; ++offset) {
          waiting.revision = invalidProof.revision + 2 * offset;
          store.objects[objectManifestKey(ns, a, waiting.revision)] = objectManifestJson(waiting);
        }
        successor.revision = waiting.revision + 3;
        const auto latest = objectManifestKey(ns, a, successor.revision);
        store.objects[latest] = objectManifestJson(successor);
        const auto pages = store.listCalls[manifestPrefix], keys = store.listedKeys[manifestPrefix];
        publishesBeside("one-page", false);
        KJ_REQUIRE(store.listCalls[manifestPrefix] == pages + 1 && store.listedKeys[manifestPrefix] == keys + 1000 &&
            store.getCalls[latest] == 0 && store.getCalls[objectManifestKey(ns, a, waiting.revision)] == 0);
        store.unreadable.insert(latest);
        publishesBeside("manifest-get-failed", true);
        KJ_REQUIRE(store.listCalls[manifestPrefix] == pages + 2 && store.listedKeys[manifestPrefix] == keys + 1001);
        store.unreadable.erase(latest);
        timer.atTime(log.multipartSuccessors.at(host).proofRetryAt).wait(io.waitScope);

        store.unreadable.insert(key);
        constexpr uint64_t failedReads = 5;
        const auto initialGets = store.getCalls[key];
        const auto retryInterval = settings.config.segmentIntervalMs * kj::MILLISECONDS;
        for (uint64_t failure = 0; failure < failedReads; ++failure) {
          const auto started = timer.now();
          const auto gets = store.getCalls[key];
          publishesBeside("proof-segment-get-failed", true);
          KJ_REQUIRE(store.getCalls[key] > gets && store.listCalls[manifestPrefix] == pages + 3 + failure &&
              store.listedKeys[manifestPrefix] == keys + 1001);
          const auto& scheduled = log.multipartSuccessors.at(host);
          KJ_REQUIRE(scheduled.proofRetryRevision == successor.revision && scheduled.proofRetryAt >= started + retryInterval);
          if (failure + 1 < failedReads) timer.atTime(scheduled.proofRetryAt).wait(io.waitScope);
        }
        auto& retry = log.multipartSuccessors.at(host);
        const auto readyAt = retry.proofRetryAt;
        const auto waitingManifestGets = store.getCalls[latest], failedGets = store.getCalls[key];
        retry.proofRetryAt = timer.now() + kj::HOURS;
        publishesBeside("proof-cooldown", false);
        KJ_REQUIRE(store.getCalls[latest] == waitingManifestGets && store.getCalls[key] == failedGets);
        retry.proofRetryAt = readyAt;
        timer.atTime(readyAt).wait(io.waitScope);
        store.unreadable.erase(key);
        log.sealNow("retry-same-revision").wait(io.waitScope);
        KJ_REQUIRE(store.getCalls[key] == failedGets + 1 && log.transferredTailRecords == parts && log.records.empty() &&
            log.sealedSeq == sequence && !trims.empty() && trims.back() == sequence);
        const auto manifestGets = store.getCalls[latest], proofPasses = log.multipartSealWork.proofPasses;
        for (int tick = 0; tick < 8; ++tick) log.sealNow("proof-already-checked").wait(io.waitScope);
        KJ_REQUIRE(store.getCalls[latest] == manifestGets && store.getCalls[key] == failedGets + 1 &&
            log.multipartSealWork.proofPasses == proofPasses);
        std::cerr << "proof-retry revision=" << successor.revision << " failed-gets=" << failedGets - initialGets
            << " recovery-gets=1 quiet-gets=0 neighbor-revisions=" << neighborRevision - neighbor->revision
            << " trim=" << log.sealedSeq << '\n';
        return;
      }
      const auto latest = objectManifestKey(ns, a, successor.revision);
      store.objects[latest] = objectManifestJson(successor);
      const auto pagesBefore = store.listCalls[manifestPrefix], keysBefore = store.listedKeys[manifestPrefix];
      log.sealNow("proof").wait(io.waitScope);
      KJ_REQUIRE(store.listCalls[manifestPrefix] == pagesBefore + 1 && store.listedKeys[manifestPrefix] == keysBefore + 2 &&
          store.getCalls[intermediate] == 0 && store.getCalls[latest] == 1);
      log.sealNow("trim").wait(io.waitScope);
      KJ_REQUIRE(log.transferredTailRecords == parts && log.records.empty() &&
          log.sealedSeq == count + 1 && !trims.empty() && trims.back() == count + 1);
      return;
    }
    auto wal = recoveryWal(ns + "/" + a, {{partial, false}, {done, true}});
    add(std::move(wal[0]), 1, TransactionPart{1, 0, false});
    auto addNeighbor = [&] { add(recoveryPage(ns + "/" + b, done), 2, std::nullopt); };
    if (mode == "seal-multipart-hot-prefix" || mode == "seal-multipart-hot-open") {
      addNeighbor();
      add(std::move(wal[1]), 3, TransactionPart{1, 1, true});
      const bool open = mode == "seal-multipart-hot-open";
      // Keep the trailing writes below the automatic byte trigger so the fixture controls
      // exactly which pass sees the final part arrive.
      const std::string smallPage(512, 't');
      auto newest = recoveryWal(ns + "/" + a, {{smallPage, false}, {smallPage, true}});
      for (auto& record : newest) { record.facetId = 1; ++record.txn; }
      add(std::move(newest[0]), 4, TransactionPart{4, 0, false});
      if (!open) log.confirmed.erase(4);
      // A confirmed legacy commit from a different facet cannot pass position four.
      add(recoveryPage(ns + "/" + a, smallPage), 5, std::nullopt);
      if (!open) add(std::move(newest[1]), 6, TransactionPart{4, 1, true}, false);
      log.sealNow("busy").wait(io.waitScope);
      auto prefix = log.readManifest(ns, a).wait(io.waitScope);
      KJ_REQUIRE(prefix.has_value() && prefix->segments.size() == 2 && prefix->segments.back().lastSeq == 3);
      KJ_REQUIRE(log.sealedSeq == 3 && log.records.contains(4) && log.records.contains(5) &&
          !trims.empty() && trims.back() == 3);
      log.waitForLogWrites().wait(io.waitScope);
      log.multipartSealWork = {};
      log.sealNow("quiet").wait(io.waitScope);
      KJ_REQUIRE(log.multipartSealWork.positions == 1 && log.multipartSealWork.metadataDecodes == 0);
      log.confirmSealPosition(4);
      if (open) add(std::move(newest[1]), 6, TransactionPart{4, 1, true});
      else log.confirmSealPosition(6);  // A confirmation alone must wake the parked object.
      log.sealNow("completed").wait(io.waitScope);
      const auto completed = log.readManifest(ns, a).wait(io.waitScope);
      io.waitScope.poll();
      KJ_REQUIRE(completed.has_value() && completed->revision > prefix->revision &&
          log.records.empty() && log.sealedSeq == 6 && !trims.empty() && trims.back() == 6,
          log.records.size(), log.sealedSeq, trims.size(), trims.empty() ? 0 : trims.back());
      return;
    }
    if (mode == "seal-multipart-open-group" || mode == "seal-multipart-invalid-group" ||
        mode == "seal-multipart-unselected-change" || mode == "seal-multipart-exclusion-wake" ||
        mode == "seal-multipart-unopened") {
      const bool invalid = mode == "seal-multipart-invalid-group";
      if (mode == "seal-multipart-unopened") log.objects.erase(durableHostName(ns, b, 1));
      addNeighbor();
      if (invalid) {
        ++wal[1].txn;  // Same facet and order, but a different transaction identity.
        add(std::move(wal[1]), 3, TransactionPart{1, 1, true});
      } else log.confirmed.erase(1);  // Only transport credit while final is absent.
      if (mode == "seal-multipart-unselected-change") {
        auto parked = kj::newPromiseAndFulfiller<void>();
        store.parked = kj::mv(parked.fulfiller);
        store.hold = nodeSegmentKey("new", 9, 1);
        auto publishing = log.sealNow("test").eagerlyEvaluate(nullptr);
        timer.timeoutAfter(5 * kj::SECONDS, kj::mv(parked.promise)).wait(io.waitScope);

        // A's head is in the scan interval but outside B's selected positions.
        // Fail the unconfirmed local write while B's upload is parked.
        const auto host = durableHostName(ns, a, 1);
        KJ_REQUIRE(!log.confirmed.contains(1));
        log.isolateRecords({1}, host, "fixture abandoned an unconfirmed local WAL head");
        KJ_REQUIRE(log.isolated.contains(1));
        log.peers["holder"].sink = kj::rc<DurableLog::PeerStream::Sink>(kj::heap<Sink>(trims));
        store.gate.fulfiller->fulfill();
        publishing.wait(io.waitScope);
        const auto bManifest = log.readManifest(ns, b).wait(io.waitScope);
        KJ_REQUIRE(bManifest.has_value() && bManifest->segments.size() == 1 &&
            bManifest->segments.front().segment == 1 && log.sealedSeq == 0 && trims.empty());

        log.sealNow("carry-exclusion").wait(io.waitScope);
        static const std::vector<std::pair<uint64_t, uint64_t>> excluded{{1, 1}};
        const auto aManifest = log.readManifest(ns, a).wait(io.waitScope);
        KJ_REQUIRE(aManifest.has_value() && aManifest->isolated == excluded && aManifest->segments.empty());
        KJ_REQUIRE(log.readManifest(ns, b).wait(io.waitScope)->revision == bManifest->revision &&
            log.segmentNumber == 1 && log.sealedSeq == 2 && log.records.empty() &&
            trims.size() == 1 && trims.front() == 2);
        return;
      }
      log.sealNow("test").wait(io.waitScope);
      KJ_REQUIRE(!log.readManifest(ns, a).wait(io.waitScope) && log.isolated.empty() &&
          log.records.contains(1) && log.records.contains(2) && log.sealedSeq == 0 && trims.empty());
      if (mode == "seal-multipart-unopened") {
        const auto name = durableHostName(ns, b, 1);
        KJ_REQUIRE(!log.readManifest(ns, b).wait(io.waitScope) && !log.multipartSealDirty.contains(name));
        store.objects[shardEpochKey(ns, 1, 1)] = shardEpochJson(
            {ns, "new", "first", "new-instance", "nonce", "", 1, 1, 9, 1, 1});
        const auto ready = timer.timeoutAfter(5 * kj::SECONDS, log.openObject({ns, b, "", 1, 1, 1}, false))
            .wait(io.waitScope);
        KJ_REQUIRE(ready.ready && log.multipartSealDirty.contains(name), ready.reason.c_str());
        log.sealNow("opened").wait(io.waitScope);
        KJ_REQUIRE(log.multipartPublished.contains(2) && log.sealedSeq == 0);
        return;
      }
      const auto neighbor = log.readManifest(ns, b).wait(io.waitScope);
      KJ_REQUIRE(neighbor.has_value() && neighbor->segments.size() == 1 && neighbor->segments[0].firstSeq == 2 &&
          neighbor->segments[0].lastSeq == 2);
      if (mode == "seal-multipart-exclusion-wake") {
        log.sealNow("parked").wait(io.waitScope);
        KJ_REQUIRE(log.multipartSealDirty.empty());
        log.isolateRecords({1}, durableHostName(ns, a, 1), "fixture abandoned the parked transaction");
        log.peers["holder"].sink = kj::rc<DurableLog::PeerStream::Sink>(kj::heap<Sink>(trims));
        log.sealNow("excluded").wait(io.waitScope);
        const auto excluded = log.readManifest(ns, a).wait(io.waitScope);
        const std::vector<std::pair<uint64_t, uint64_t>> exact{{1, 1}};
        KJ_REQUIRE(excluded.has_value() && excluded->isolated == exact && log.sealedSeq == 2 &&
            log.records.empty() && !trims.empty() && trims.back() == 2);
        return;
      }
      if (invalid) {
        KJ_REQUIRE(log.confirmed.contains(1) && log.confirmed.contains(3) && log.records.contains(3));
        log.sealNow("retry").wait(io.waitScope);
        const auto unchanged = log.readManifest(ns, b).wait(io.waitScope);
        KJ_REQUIRE(unchanged->revision == neighbor->revision && unchanged->segments.size() == 1 &&
            log.segmentNumber == neighbor->segments[0].segment && log.sealedSeq == 0 && trims.empty());
      } else {
        add(std::move(wal[1]), 3, TransactionPart{1, 1, true});
        log.confirmSealPosition(1);
        log.sealNow("complete").wait(io.waitScope);
        const auto manifest = log.readManifest(ns, a).wait(io.waitScope);
        KJ_REQUIRE(manifest.has_value() && manifest->segments.size() == 2);
        KJ_REQUIRE(log.readTransactionSegments(*manifest, ns + "/" + a, nullptr).wait(io.waitScope).size() == 2);
        KJ_REQUIRE(log.readManifest(ns, b).wait(io.waitScope)->revision == neighbor->revision);
        KJ_REQUIRE(log.sealedSeq == 3 && log.records.empty() && trims.size() == 1 && trims[0] == 3);
      }
      return;
    }
    log.sealNow("test").wait(io.waitScope);
    KJ_REQUIRE(store.objects.empty() && log.sealedSeq == 0 && trims.empty());
    addNeighbor();
    add(std::move(wal[1]), 3, TransactionPart{1, 1, true});
    auto parked = kj::newPromiseAndFulfiller<void>();
    store.parked = kj::mv(parked.fulfiller);
    store.hold = nodeSegmentKey("new", 9, 3);
    auto publishing = log.sealNow("test").eagerlyEvaluate(nullptr);
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(parked.promise)).wait(io.waitScope);
    KJ_REQUIRE(store.objects.contains(nodeSegmentKey("new", 9, 1)) &&
        store.objects.contains(nodeSegmentKey("new", 9, 2)) &&
        !store.objects.contains(nodeSegmentKey("new", 9, 3)));
    KJ_REQUIRE(!log.readManifest(ns, a).wait(io.waitScope) && log.sealedSeq == 0 && trims.empty());
    auto& object = log.objects.at(durableHostName(ns, a, 1));
    // A concurrent write of this object's manifest must not pick up a partial set of references.
    KJ_REQUIRE(log.writeManifest(object, false).wait(io.waitScope));
    KJ_REQUIRE(log.readManifest(ns, a).wait(io.waitScope)->segments.empty() && object.segments.empty());
    if (mode == "seal-multipart") {
      // A new record outside the fixed prefix can fail while the last upload is in flight.
      const std::string unrelated(64, '3');
      const auto host = durableHostName(ns, unrelated, 1);
      auto& failed = log.objects[host];
      failed.objectName = host;
      failed.shard = failed.shardEpoch = 1;
      failed.state = DurableLog::ObjectState::LOCAL;
      log.locate(failed, ns, unrelated, 1);
      add(recoveryPage(ns + "/" + unrelated, std::string(512, 'x')), 4, std::nullopt);
      log.confirmed.erase(4);
      log.isolateRecords({4}, host, "fixture failed a later object");
      KJ_REQUIRE(log.isolated.contains(4));
      log.peers["holder"].sink = kj::rc<DurableLog::PeerStream::Sink>(kj::heap<Sink>(trims));
    }

    // Interrupt after A publishes but before B can publish. The retry must reuse the same uploads.
    store.fail = objectManifestKey(ns, b, 1);
    store.gate.fulfiller->fulfill();
    kj::runCatchingExceptions([&] { publishing.wait(io.waitScope); });
    KJ_REQUIRE(store.failed > 0 && log.sealedSeq == 0 && trims.empty());
    KJ_REQUIRE(log.readManifest(ns, a).wait(io.waitScope)->segments.size() == 2);
    KJ_REQUIRE(!log.readManifest(ns, b).wait(io.waitScope));
    store.fail.clear();
    if (mode == "seal-multipart-published-rotation") {
      const std::set<uint64_t> published{1, 3};
      KJ_REQUIRE(log.multipartPublished == published && log.sealedSeq == 0);
      log.setNodeEpoch(10).wait(io.waitScope);
      KJ_REQUIRE(log.multipartPublished.empty() && log.records.empty() &&
          log.sealedSeq == 0 && log.earlier.at(9).size() == 3 && log.earlierParts.size() == 2);
      const auto oldRevision = log.readManifest(ns, a).wait(io.waitScope)->revision;
      // The new epoch reuses sequence one. Only its own publication can advance its marker.
      auto next = recoveryPage(ns + "/" + b, done);
      next.nodeEpoch = 10;
      next.nodeSeq = 1;
      auto bytes = std::make_shared<const std::string>(encodeLogRecord(next));
      log.records.emplace(1, bytes);
      log.recordBytes = bytes->size();
      log.rememberParsedRecord(next);
      log.nextSeq = log.appendedSeq = 1;
      log.sealNow("new-epoch-wait").wait(io.waitScope);
      KJ_REQUIRE(!log.multipartSeal && log.records.contains(1) && log.sealedSeq == 0 &&
          !log.readManifest(ns, b).wait(io.waitScope));
      log.confirmed.insert(1);
      log.sealNow("new-epoch-ready").wait(io.waitScope);
      const auto current = log.readManifest(ns, b).wait(io.waitScope);
      KJ_REQUIRE(current.has_value() && current->segments.size() == 1 && current->segments.front().nodeEpoch == 10 &&
          log.sealedSeq == 1 && log.readManifest(ns, a).wait(io.waitScope)->revision == oldRevision);
      KJ_REQUIRE(log.earlier.at(9).size() == 3 && log.earlierParts.size() == 2);
      return;
    }
    if (mode == "seal-multipart-owner-advance") {
      auto successor = *log.readManifest(ns, a).wait(io.waitScope);
      KJ_REQUIRE(object.state == DurableLog::ObjectState::LOCAL && log.multipartPublished.contains(1) &&
          log.multipartPublished.contains(3) && log.multipartSeal.has_value());
      const auto ready = log.openObject({ns, a, "", 1, 2, 1}, false).wait(io.waitScope);
      KJ_REQUIRE(ready.ready && object.shardEpoch == 2 && !log.multipartPublished.contains(1) &&
          !log.multipartPublished.contains(3));
      log.sealNow("new-owner-without-proof").wait(io.waitScope);
      KJ_REQUIRE(log.readManifest(ns, b).wait(io.waitScope).has_value() && log.sealedSeq == 0 &&
          log.confirmed.contains(1) && log.confirmed.contains(3) && trims.empty());
      successor.shardEpoch = 2;
      ++successor.revision;
      store.objects[objectManifestKey(ns, a, successor.revision)] = objectManifestJson(successor);
      auto newer = recoveryPage(ns + "/" + a, done);
      newer.shardEpoch = 2;
      const auto token = log.multipartSuccessors.at(object.objectName).inputRevision;
      add(std::move(newer), 4, std::nullopt);
      KJ_REQUIRE(log.multipartSuccessors.at(object.objectName).inputRevision == token);
      log.sealNow("new-owner-proof").wait(io.waitScope);
      KJ_REQUIRE(log.transferredTailRecords == 2 && log.sealedSeq == 4 && log.records.empty() && !trims.empty() &&
          trims.back() == 4 &&
          log.readManifest(ns, a).wait(io.waitScope)->segments.back().lastSeq == 4);
      return;
    }
    if (mode.starts_with("seal-multipart-fenced")) {
      // A has published but the old owner still holds both parts until B publishes.
      auto successor = *log.readManifest(ns, a).wait(io.waitScope);
      const auto complete = successor.segments;
      ++successor.shardEpoch;
      successor.writerNodeId = "successor";
      ++successor.revision;
      if (mode == "seal-multipart-fenced-requeue") {
        KJ_REQUIRE(log.multipartSeal.has_value() && log.multipartSeal->remaining.size() == 1 &&
            log.multipartSealDirty.empty());
        log.markObjectGone(object);
        store.objects[objectManifestKey(ns, a, successor.revision)] = objectManifestJson(successor);
        log.sealNow("proof-invalidates-plan").wait(io.waitScope);
        const auto republished = log.readManifest(ns, b).wait(io.waitScope);
        KJ_REQUIRE(republished.has_value() && republished->segments.front().firstSeq == 2 &&
            log.transferredTailRecords == 2 && log.sealedSeq == 2 && log.records.empty() && !trims.empty() &&
            trims.back() == 2);
        return;
      }
      if (mode == "seal-multipart-fenced-published") {
        KJ_REQUIRE(log.multipartPublished.contains(1) && log.multipartPublished.contains(3));
        log.markObjectGone(object);
        KJ_REQUIRE(!log.multipartPublished.contains(1) && !log.multipartPublished.contains(3));
        successor.segments.resize(1);  // A readable revision naming only the first part is still pending.
        store.objects[objectManifestKey(ns, a, successor.revision)] = objectManifestJson(successor);
        // B can finish publication using the same segment. Its trim remains
        // blocked on A until a later poll sees the successor's complete proof.
        log.sealNow("finish-neighbor").wait(io.waitScope);
        KJ_REQUIRE(log.sealedSeq == 0 && trims.empty() && log.records.contains(1) && log.records.contains(3));
        const auto proofPasses = log.multipartSealWork.proofPasses;
        log.sealNow("require-successor").wait(io.waitScope);
        KJ_REQUIRE(proofPasses == 1 && log.multipartSealWork.proofPasses == proofPasses);
        KJ_REQUIRE(!log.multipartPublished.contains(1) && !log.multipartPublished.contains(3) &&
            log.records.contains(1) && log.records.contains(3) && log.sealedSeq == 0);
        successor.segments = complete;
        ++successor.revision;
        store.objects[objectManifestKey(ns, a, successor.revision)] = objectManifestJson(successor);
        add(recoveryPage(ns + "/" + b, done), 4, std::nullopt);
        log.sealNow("successor").wait(io.waitScope);
        log.sealNow("trim").wait(io.waitScope);
        KJ_REQUIRE(log.transferredTailRecords == 2 && log.records.empty() && log.sealedSeq == 4 && trims.back() == 4);
        return;
      }
      if (mode == "seal-multipart-fenced-pending") {
        successor.segments.clear();
        store.objects[objectManifestKey(ns, a, successor.revision)] = objectManifestJson(successor);
        KJ_REQUIRE(!log.writeManifest(object, false).wait(io.waitScope));
        log.sealNow("test").wait(io.waitScope);
        log.sealNow("test").wait(io.waitScope);
        const auto neighbor = log.readManifest(ns, b).wait(io.waitScope);
        KJ_REQUIRE(neighbor.has_value() && !neighbor->segments.empty() && log.records.contains(1) &&
            log.records.contains(3) && !log.sealedSeq && trims.empty(),
            "a pending fenced transaction holds its own bytes and the global trim while the neighbor publishes");
        // While A awaits proof, each new B commit causes one upload. Empty ticks cannot
        // resend the history that B has already published, even when the global trim stays at zero.
        store.measuredSegmentPrefix = nodeLogPrefix("new");
        uint64_t expectedBytes = 0;
        const uint64_t finalSequence = 27;
        auto revision = neighbor->revision;
        for (uint64_t seq = 4; seq <= finalSequence; ++seq) {
          add(recoveryPage(ns + "/" + b, done), seq, std::nullopt);
          log.sealNow("neighbor").wait(io.waitScope);
          const auto latest = log.readManifest(ns, b).wait(io.waitScope);
          KJ_REQUIRE(latest.has_value() && latest->revision == revision + 1 &&
              !latest->segments.empty() && latest->segments.back().lastSeq == seq);
          revision = latest->revision;
          const auto key = nodeSegmentKey("new", 9, latest->segments.back().segment);
          expectedBytes += store.objects.at(key).size();
          log.sealNow("unchanged").wait(io.waitScope);
          KJ_REQUIRE(log.sealedSeq == 0 && trims.empty() && store.segmentUploads.size() == seq - 3 &&
              store.segmentUploads.at(key) == 1 && store.segmentUploadBytes == expectedBytes &&
              log.readManifest(ns, b).wait(io.waitScope)->revision == revision);
        }
        successor.segments = complete;
        ++successor.revision;
        store.objects[objectManifestKey(ns, a, successor.revision)] = objectManifestJson(successor);
        log.sealNow("test").wait(io.waitScope);
        log.sealNow("test").wait(io.waitScope);
        KJ_REQUIRE(log.transferredTailRecords == 2 && log.records.empty() && log.sealedSeq == finalSequence &&
            !trims.empty() && trims.back() == finalSequence && store.segmentUploadBytes == expectedBytes, "the later proof unblocks the complete published prefix");
        return;
      }
      successor.segments.pop_back();
      store.objects[objectManifestKey(ns, a, successor.revision)] = objectManifestJson(successor);
      KJ_REQUIRE(!log.writeManifest(object, false).wait(io.waitScope));
      KJ_REQUIRE(log.records.size() == 3 && log.transferredTailRecords == 0,
          "a successor naming only the first part cannot prove a transfer");
      successor.segments = complete;
      ++successor.revision;
      store.objects[objectManifestKey(ns, a, successor.revision)] = objectManifestJson(successor);
      if (mode == "seal-multipart-fenced-rotation") {
        log.setNodeEpoch(10).wait(io.waitScope);
        KJ_REQUIRE(log.earlier.at(9).size() == 3 && log.earlierParts.size() == 2);
        // The restart path also marks an earlier epoch as restored. A successor's
        // ownership alone still cannot account for the group's only complete copy.
        log.restoredEpochs.insert(9);
        successor.segments.clear();
        ++successor.revision;
        store.objects[objectManifestKey(ns, a, successor.revision)] = objectManifestJson(successor);
        log.sealNow("check-old-epoch").wait(io.waitScope);
        KJ_REQUIRE(log.earlier.at(9).size() == 3 && log.earlierParts.size() == 2 && !log.restoredUnaccountedRecords);
        successor.segments = complete;
        ++successor.revision;
        store.objects[objectManifestKey(ns, a, successor.revision)] = objectManifestJson(successor);
        log.sealNow("proof-for-old-epoch").wait(io.waitScope);
        KJ_REQUIRE(log.earlier.at(9).size() == 1 && log.earlier.at(9).contains(2) && log.earlierParts.empty() &&
            log.transferredTailRecords == 2 && !log.earlierByObject.contains(ns + "/" + a),
            "retirement removes both predecessor records and their indexes");
        add(recoveryPage(ns + "/" + b, done), 1, std::nullopt);
        log.sealNow("new-epoch").wait(io.waitScope);
        const auto neighbor = log.readManifest(ns, b).wait(io.waitScope);
        KJ_REQUIRE(neighbor.has_value() && neighbor->segments.back().nodeEpoch == 10 &&
            neighbor->segments.back().firstSeq == 1 && log.sealedSeq == 1 && log.records.empty());
        return;
      }
      auto original = log.records.at(3);
      auto changed = *decodeTransactionRecord(*original);
      ++changed.record.txn;
      log.records.at(3) = std::make_shared<const std::string>(encodeTransactionPart(changed.record, *changed.part));
      KJ_REQUIRE(!log.writeManifest(object, false).wait(io.waitScope));
      KJ_REQUIRE(log.records.size() == 3 && log.transferredTailRecords == 0,
          "a matching first part cannot retire while its confirmed sibling differs");
      log.records.at(3) = original;
      KJ_REQUIRE(!log.writeManifest(object, false).wait(io.waitScope));
      KJ_REQUIRE(log.records.size() == 1 && log.records.contains(2) && log.transferredTailRecords == 2,
          "a successor naming the whole transaction releases exactly the fenced object's parts");
      add(recoveryPage(ns + "/" + b, done), 4, std::nullopt);
      log.sealNow("test").wait(io.waitScope);
      log.sealNow("test").wait(io.waitScope);
      KJ_REQUIRE(log.sealedSeq == 4 && !trims.empty() && trims.back() == 4 && log.records.empty() &&
          log.readManifest(ns, b).wait(io.waitScope)->segments.size() == 2,
          "unrelated work advances its manifest and the peer trim");
      return;
    }
    log.sealNow("test").wait(io.waitScope);
    const auto manifest = log.readManifest(ns, a).wait(io.waitScope);
    KJ_REQUIRE(manifest.has_value() && manifest->revision == 2 && manifest->segments.size() == 2);
    KJ_REQUIRE(log.segmentNumber == 3 && manifest->segments.front().segment == 1 && manifest->segments.back().segment == 3);
    const auto other = log.readManifest(ns, b).wait(io.waitScope);
    KJ_REQUIRE(other.has_value() && other->segments.size() == 1 && other->segments[0].segment == 2);
    KJ_REQUIRE(log.readTransactionSegments(*manifest, ns + "/" + a, nullptr).wait(io.waitScope).size() == 2);
    KJ_REQUIRE(log.sealedSeq == 3 && log.records.size() == 1 && log.records.contains(4) &&
        trims.size() == 1 && trims[0] == 3);
  }

  static void sealMultipartRestart(const std::filesystem::path& disk, kj::AsyncIoContext& io,
      HeldStore& store, const ObjectStoreConfig& config, MembershipView& membership, const std::string& ns,
      bool publishedFirst) {
    auto& timer = io.provider->getTimer();
    const auto oldBoot = std::getenv("COWORKERD_BOOT_ID_FOR_TEST");
    const auto savedBoot = oldBoot ? std::optional<std::string>(oldBoot) : std::nullopt;
    KJ_REQUIRE(::setenv("COWORKERD_BOOT_ID_FOR_TEST", "seal-multipart-restart", 1) == 0);
    KJ_DEFER({
      if (savedBoot) ::setenv("COWORKERD_BOOT_ID_FOR_TEST", savedBoot->c_str(), 1);
      else ::unsetenv("COWORKERD_BOOT_ID_FOR_TEST");
    });
    membership.heldEpochs.insert("7");
    store.objects[shardEpochKey(ns, 1, 1)] = shardEpochJson(
        {ns, "new", "first", "old-instance", "nonce", "", 1, 1, 7, 1, 1});
    store.objects[shardEpochKey(ns, 1, 2)] = shardEpochJson(
        {ns, "new", "timeout", "new-instance", "nonce", "new", 1, 2, 9, 2, 1, 1, 7});
    const std::string a(64, '1'), b(64, '2');
    const std::string head(64u << 10, 'h'), complete(64u << 10, 'c'), neighbor(64u << 10, 'b');
    auto makeLog = [&] {
      DurableLog::Settings settings{"new", "new-instance", disk, {}, true, 0, 1000};
      settings.config.segmentBytes = 64u << 10;
      return std::make_unique<DurableLog>(std::move(settings), config, io.provider->getNetwork(), timer,
          *io.lowLevelProvider, membership, DurableLog::Hooks{});
    };
    store.measuredSegmentPrefix = nodeLogPrefix("new");
    auto log = makeLog();
    log->setNodeEpoch(7).wait(io.waitScope);
    KJ_REQUIRE(log->writeCacheMarker(false));
    for (const auto& id : {a, b}) {
      const auto name = durableHostName(ns, id, 1);
      auto& object = log->objects[name];
      object.objectName = name;
      object.shard = object.shardEpoch = 1;
      object.state = DurableLog::ObjectState::LOCAL;
      log->locate(object, ns, id, 1);
    }

    auto append = [&](LogRecord record, std::optional<TransactionPart> part) {
      record.nodeSeq = ++log->nextSeq;
      auto encoded = std::make_shared<const std::string>(
          part ? encodeTransactionPart(record, *part) : encodeLogRecord(record));
      log->pendingLogAppends.push_back({encoded, record.nodeSeq, true});
      log->records.emplace(record.nodeSeq, encoded);
      log->rememberParsedRecord(record);
      log->recordBytes += encoded->size();
      log->confirmed.insert(record.nodeSeq);
    };
    auto wal = recoveryWal(ns + "/" + a, {{head, false}, {complete, true}});
    append(std::move(wal[0]), TransactionPart{1, 0, false});
    append(recoveryPage(ns + "/" + b, neighbor), std::nullopt);
    append(std::move(wal[1]), TransactionPart{1, 1, true});
    log->sealing = true;  // Let the real appender finish before starting this fixture's controlled seal.
    log->driveLogWrites();
    log->waitForLogWrites().wait(io.waitScope);
    KJ_REQUIRE(log->flushedSeq == 3 && splitRecords(readFile(log->logPath)).size() == 3);
    log->sealing = false;
    store.fail = objectManifestKey(ns, publishedFirst ? b : a, 1);
    kj::runCatchingExceptions([&] { log->sealNow("before-restart").wait(io.waitScope); });
    KJ_REQUIRE(store.failed > 0 && log->sealedSeq == 0 && log->records.size() == 3);
    std::map<std::string, uint64_t> expectedUploads;
    uint64_t expectedBytes = 0;
    for (uint64_t number : {1, 2, 3}) {
      const auto key = nodeSegmentKey("new", 7, number);
      expectedUploads.emplace(key, 1);
      expectedBytes += store.objects.at(key).size();
    }
    KJ_REQUIRE(store.segmentUploads == expectedUploads && store.segmentUploadBytes == expectedBytes);
    const auto before = log->readManifest(ns, a).wait(io.waitScope);
    KJ_REQUIRE(bool(before) == publishedFirst && !log->readManifest(ns, b).wait(io.waitScope));
    if (before) KJ_REQUIRE(before->segments.size() == 2);
    log.reset();
    store.fail.clear();

    membership.heldEpochs.erase("7");
    log = makeLog();
    log->setNodeEpoch(9).wait(io.waitScope);
    log->start().wait(io.waitScope);
    KJ_REQUIRE(log->startupReady && log->predecessorLogs.at(7).complete);
    for (const auto& [id, expected] : {std::pair{a, complete}, std::pair{b, neighbor}}) {
      const auto ready = timer.timeoutAfter(5 * kj::SECONDS, log->openObject({ns, id, "", 2, 2, 1}, false))
          .wait(io.waitScope);
      KJ_REQUIRE(ready.ready, ready.code.c_str(), ready.reason.c_str());
      const auto* image = log->objectOf(durableHostName(ns, id, 2));
      KJ_REQUIRE(image && readFile(log->databasePath(*image, 0)) == expected && image->facets.at(0).txn == 1);
      const auto manifest = log->readManifest(ns, id).wait(io.waitScope);
      KJ_REQUIRE(manifest.has_value());
      std::set<std::tuple<std::string, uint64_t, uint64_t>> identities;
      for (const auto& ref : manifest->segments) {
        KJ_REQUIRE(identities.emplace(ref.nodeId, ref.nodeEpoch, ref.segment).second);
      }
      if (id == a && !publishedFirst) {
        KJ_REQUIRE(manifest->hasSnapshot && !identities.contains({"new", 7, 1}) &&
            !identities.contains({"new", 7, 3}), "unreferenced uploads cannot supply the recovered group");
      }
    }
    // Recovery writes one current-epoch segment. Count request bodies as well as stored keys so a
    // repeated conditional upload cannot disappear behind the store's immutable-key response.
    const auto successor = nodeSegmentKey("new", 9, 1);
    expectedUploads.emplace(successor, 1);
    expectedBytes += store.objects.at(successor).size();
    KJ_REQUIRE(store.segmentUploads == expectedUploads && store.segmentUploadBytes == expectedBytes);
  }

  static void recoveryTransactionDisk(std::string_view mode, const std::filesystem::path& disk,
      kj::AsyncIoContext& io, HeldStore& store, const ObjectStoreConfig& config, MembershipView& membership,
      const std::string& ns) {
    auto& timer = io.provider->getTimer();
    const bool rotate = mode == "recovery-transaction-rotation";
    const bool rollback = mode == "recovery-transaction-rollback";
    const auto oldBoot = std::getenv("COWORKERD_BOOT_ID_FOR_TEST");
    const auto savedBoot = oldBoot ? std::optional<std::string>(oldBoot) : std::nullopt;
    KJ_REQUIRE(::setenv("COWORKERD_BOOT_ID_FOR_TEST", "transaction-test-boot", 1) == 0);
    KJ_DEFER({
      if (savedBoot) ::setenv("COWORKERD_BOOT_ID_FOR_TEST", savedBoot->c_str(), 1);
      else ::unsetenv("COWORKERD_BOOT_ID_FOR_TEST");
    });
    membership.heldEpochs.insert("7");
    store.objects[shardEpochKey(ns, 1, 1)] = shardEpochJson(
        {ns, "new", "first", "old-instance", "nonce", "", 1, 1, 7, 1, 1});
    store.objects[shardEpochKey(ns, 1, 2)] = shardEpochJson(
        {ns, "new", "timeout", "new-instance", "nonce", "new", 1, 2, 9, 2, 1, 1, 7});
    auto makeLog = [&] {
      return std::make_unique<DurableLog>(DurableLog::Settings{"new", "new-instance", disk, {}, true, 0, 1000},
          config, io.provider->getNetwork(), timer, *io.lowLevelProvider, membership, DurableLog::Hooks{});
    };
    auto log = makeLog();
    log->setNodeEpoch(7).wait(io.waitScope);
    KJ_REQUIRE(log->writeCacheMarker(false));
    const std::string prior(512, 'a'), pending(512, 'b'), committed(512, 'c'), later(512, 'd');
    const std::string incomplete(64, '1'), complete(64, '2'), unrelated(64, '3'), late(64, '4');
    auto append = [&](LogRecord record, std::optional<TransactionPart> part = std::nullopt) {
      record.nodeSeq = ++log->nextSeq;
      auto encoded = std::make_shared<const std::string>(
          part ? encodeTransactionPart(record, *part) : encodeLogRecord(record));
      // The process protocol still emits legacy records only. Give the real
      // append worker the fixture's encoded records at its normal queue.
      log->pendingLogAppends.push_back({encoded, record.nodeSeq, true});
      log->records.emplace(record.nodeSeq, encoded);
      log->rememberParsedRecord(record);
    };
    auto group = [&](const std::string& objectId, bool final) {
      auto wal = recoveryWal(ns + "/" + objectId, {{prior, true}, {pending, false}, {committed, true}, {later, true}});
      append(std::move(wal[0]));
      const auto first = log->nextSeq + 1;
      wal[1].txn = wal[2].txn = 2;
      append(std::move(wal[1]), TransactionPart{first, 0, false});
      if (final) {
        append(std::move(wal[2]), TransactionPart{first, 1, true});
        wal[3].txn = 3;
        append(std::move(wal[3]));
      }
    };
    group(incomplete, false);
    group(complete, true);
    append(recoveryPage(ns + "/" + unrelated, later));
    log->driveLogWrites();
    log->waitForLogWrites().wait(io.waitScope);
    KJ_REQUIRE(log->flushedSeq == 7 && !log->logAppendFailed);
    KJ_REQUIRE(splitRecords(readFile(log->logPath)).size() == 7);

    if (rollback) {
      // The channel's timeout is authoritative here: this owner has no peer
      // sessions or selected holders, and it never received a final part.
      KJ_REQUIRE(log->peers.empty() && log->peerCount() == 0);
      const auto name = durableHostName(ns, incomplete, 1);
      auto& object = log->objects[name];
      object.objectName = name;
      object.shard = object.shardEpoch = object.openEpoch = 1;
      log->locate(object, ns, incomplete, 1);
      log->confirmed.insert(1);
      const auto key = name + "/0";
      auto& channel = log->channels["writer"];
      channel.pid = 1;
      channel.processId = "writer";
      channel.openFacets.emplace(key, DurableLog::Channel::Open{{object.openEpoch, object.openGeneration}, 1});
      auto& flight = log->inFlight[2];
      flight.nodeSeq = 2;
      flight.part = TransactionPart{2, 0, false};
      flight.processId = channel.processId;
      flight.objectKey = log->parsed.at(2).key();
      flight.shipperKey = key;

      std::string gaveUp(1, 8);  // FROM_GAVE_UP
      auto put = [&](uint64_t value, unsigned bytes) {
        for (unsigned i = 0; i < bytes; ++i) gaveUp.push_back(char(value >> (8 * i)));
      };
      put(1, 8);  // Current open.
      put(0, 8);  // No final request.
      put(key.size(), 2);
      gaveUp += key;
      log->onMessage(channel, gaveUp);
      KJ_REQUIRE(log->isolated.contains(2) && !log->inFlight.contains(2) && log->confirmed.contains(1) &&
          object.state == DurableLog::ObjectState::REPAIR && !log->recoveryWriteFailed);
      const auto& decision = log->recoveryStates.at(name).groupExclusions.at({7, 2});
      KJ_REQUIRE(decision.group->ranges.size() == 1 &&
          decision.group->ranges[0] == std::make_pair(uint64_t(2), uint64_t(2)));
    }
    if (rotate) {
      const auto name = durableHostName(ns, late, 1);
      auto& object = log->objects[name];
      object.objectName = name;
      object.shard = 1;
      object.shardEpoch = 1;
      log->locate(object, ns, late, 1);
      auto wal = recoveryWal(ns + "/" + late, {{pending, false}, {committed, true}});
      append(std::move(wal[0]), TransactionPart{8, 0, false});
      log->isolateRecords({8}, name, "unfinished multipart transaction");
      append(std::move(wal[1]), TransactionPart{8, 1, true});
      KJ_REQUIRE(log->isolated.contains(8) && !log->isolated.contains(9));
      log->driveLogWrites();
      log->setNodeEpoch(9).wait(io.waitScope);
      KJ_REQUIRE(log->earlierExcluded.at(7).contains(8) && log->earlierExcluded.at(7).contains(9));
    } else {
      log.reset();
      membership.heldEpochs.erase("7");
      log = makeLog();
      log->setNodeEpoch(9).wait(io.waitScope);
      log->start().wait(io.waitScope);
      KJ_REQUIRE(log->startupReady && log->diskTrusted && !log->recoveryReadIncomplete);
    }
    KJ_REQUIRE(log->records.empty() && log->predecessorLogs.at(7).complete);
    KJ_REQUIRE(log->earlier.at(7).size() == (rollback ? 6 : 7) && log->earlierParts.size() == (rollback ? 2 : 3));
    if (rollback) {
      KJ_REQUIRE(log->earlierExcluded.at(7).contains(2) && !log->earlier.at(7).contains(2));
    } else {
      KJ_REQUIRE(log->earlierParts.at({7, 2}).firstSequence == 2 && !log->earlierParts.at({7, 2}).final);
    }
    KJ_REQUIRE(log->earlierParts.at({7, 5}).firstSequence == 4 && log->earlierParts.at({7, 5}).final);
    const auto oldReader = log->tailForPage({ns, "new", 1, 1, 7, 0, complete}, true, 4096);
    KJ_REQUIRE(!oldReader.refusal.empty() && oldReader.records.empty(), "legacy RPC cannot expose a partial group");
    const auto legacySeal = log->selectEarlier(7, std::nullopt).wait(io.waitScope);
    const std::vector<uint64_t> legacySequences{1, 3, 7};
    KJ_REQUIRE(legacySeal.input.sequences == legacySequences,
        "resealing can still select legacy records after a multipart transaction");
    log->resealEarlier().wait(io.waitScope);
    KJ_REQUIRE(log->earlier.at(7).contains(6), "the later legacy record of the same facet stays behind the group");
    const auto retainedManifest = log->readManifest(ns, complete).wait(io.waitScope);
    const auto retainedHistory = log->readSegments(retainedManifest.value(), ns + "/" + complete).wait(io.waitScope);
    KJ_REQUIRE(retainedHistory.size() == 1 && retainedHistory.front().nodeSeq == 3,
        "a reader of the published manifest sees only the legacy record before the multipart group");
    KJ_REQUIRE(log->earlierParts.size() == (rollback ? 2 : 3), "the legacy seal must retain all multipart records");
    KJ_REQUIRE(log->predecessorLogs.at(7).sealedTo == (rollback ? 3 : 1),
        "the seal watermark must stay before the first retained part");

    auto verify = [&](const std::string& objectId, const std::string& page, uint64_t txn) {
      const DurableLog::ObjectIdentity identity{ns, objectId, "", 2, 2, 1};
      const auto ready = timer.timeoutAfter(5 * kj::SECONDS, log->openObject(identity, false)).wait(io.waitScope);
      KJ_REQUIRE(ready.ready, ready.code.c_str(), ready.reason.c_str());
      const auto* image = log->objectOf(durableHostName(ns, objectId, 2));
      KJ_REQUIRE(readFile(log->databasePath(*image, 0)) == page);
      const auto& facet = image->facets.at(0);
      KJ_REQUIRE(facet.txn == txn && facet.checkpointedSeq == 0,
          "the new shard epoch must not inherit the predecessor's sequence numbers");
      return log->readManifest(ns, objectId).wait(io.waitScope).value();
    };
    const auto first = verify(incomplete, prior, 1);
    const std::vector<std::pair<uint64_t, uint64_t>> exclusions{{1, 2}};
    KJ_REQUIRE(first.isolated == exclusions);
    const auto last = verify(complete, later, 3);
    KJ_REQUIRE(last.hasSnapshot && last.facets.at(0).upToSeq == 0);
    KJ_REQUIRE(store.objects.at(objectSnapshotPartKey(ns, complete, last.snapshotSequence, 0, 0)) == later);
    verify(unrelated, later, 1);
    if (rotate) {
      const auto ready = timer.timeoutAfter(5 * kj::SECONDS, log->openObject({ns, late, "", 2, 2, 1}, false))
          .wait(io.waitScope);
      KJ_REQUIRE(ready.ready, ready.reason.c_str());
      const auto* image = log->objectOf(durableHostName(ns, late, 2));
      KJ_REQUIRE(image->facets.empty(), "the late continuation cannot reenter reconstruction after rotation");
    }
    KJ_REQUIRE(log->earlierParts.empty());
    log.reset();
    log = makeLog();
    log->readRecovery(false).wait(io.waitScope);
    for (uint64_t dataEpoch : {1, 2}) {
      if (rollback && dataEpoch == 2) break;  // The source decision was already in both the journal and the manifest.
      const auto host = durableHostName(ns, incomplete, dataEpoch);
      KJ_REQUIRE(log->recoveryStates.at(host).exclusions.contains({1, 2}),
          "the exclusion must survive a fresh read");
    }
    if (rollback) {
      auto lateFinal = recoveryPage(ns + "/" + incomplete, committed);
      lateFinal.nodeSeq = 9;
      lateFinal.txn = 2;
      KJ_REQUIRE(log->recoveryExcluded(lateFinal, TransactionPart{2, 1, true}),
          "a late, unlisted continuation must still match the restarted group's identity");
      ++lateFinal.txn;
      const auto mismatch = kj::runCatchingExceptions([&] {
        log->recoveryExcluded(lateFinal, TransactionPart{2, 1, true});
      });
      KJ_REQUIRE(mismatch != kj::none && KJ_ASSERT_NONNULL(mismatch).getDescription().contains("changed identity"));
    }
  }

  static void recoveryFinalPerObject() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-recovery-page-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    kj::HttpHeaderTable::Builder builder;
    auto ifNoneMatch = builder.add("If-None-Match");
    auto table = builder.build();
    HeldStore store(*table, ifNoneMatch);
    auto listener = io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
    kj::HttpServer server(timer, *table, store);
    auto listening = server.listenHttp(*listener).eagerlyEvaluate(nullptr);
    ObjectStoreConfig config;
    config.bucket = "b";
    config.endpoint = "http://127.0.0.1:" + std::to_string(listener->getPort());
    config.accessKey = "test-only";
    config.secretKey = "test-only";
    MembershipView membership;
    membership.heldEpochs.insert("9");
    const std::string ns(64, 'c'), slow(64, '1'), healthy(64, '2'), page(512, 'v');
    store.objects[shardEpochKey(ns, 1, 2)] = shardEpochJson(
        {ns, "new", "timeout", "new-instance", "nonce", "old", 1, 2, 9, 2, 1, 1, 7});
    store.objects[shardEpochKey(ns, 1, 1)] = shardEpochJson(
        {ns, "old", "first", "old-instance", "nonce", "", 1, 1, 7, 1, 1});
    store.objects[memberRegistrationKey("old", 7)] = memberRecordJson({"old", "old:8934", "active", "old-instance", 7});
    store.objects[memberRegistrationKey("peer", 8)] = memberRecordJson({"peer", "peer:8934", "active", "peer-instance", 8});
    auto started = kj::newPromiseAndFulfiller<void>();
    auto bothBorrowed = kj::newPromiseAndFulfiller<void>();
    bool failed = false;
    unsigned firstBorrows = 0, replacements = 0, healthyPages = 0;
    std::shared_ptr<DurableTailConnection> first;
    DurableLog::Hooks hooks;
    hooks.connectTail = [&](DurableTailTarget target, DurableTailRound round)
        -> kj::Promise<std::shared_ptr<DurableTailConnection>> {
      if (target.nodeId == "old") throw KJ_EXCEPTION(DISCONNECTED, "the source owner is gone");
      KJ_REQUIRE(round.final);
      if (!failed) {
        if (!first) {
          first = std::make_shared<DurableTailConnection>();
          first->target = target;
          first->generation = 1;
          first->failed = [&] { failed = true; };
          first->page = [&](DurableTailAsk ask) -> kj::Promise<DurableTailAnswer> {
            if (failed) {
              DurableTailAnswer answer;
              answer.sessionGone = true;
              co_return kj::mv(answer);
            }
            KJ_REQUIRE(ask.ownerNodeId == "old" && ask.ownerNodeEpoch == 7,
                "the local owner proof must settle before peers are queued");
            KJ_REQUIRE(ask.objectId == slow && started.fulfiller->isWaiting());
            started.fulfiller->fulfill();
            co_await kj::Promise<void>(kj::NEVER_DONE);
            KJ_UNREACHABLE;
          };
        }
        if (++firstBorrows == 2) bothBorrowed.fulfiller->fulfill();
        co_return first;
      }
      ++replacements;
      auto replacement = std::make_shared<DurableTailConnection>();
      replacement->target = target;
      replacement->generation = 2;
      replacement->page = [&](DurableTailAsk ask) -> kj::Promise<DurableTailAnswer> {
        KJ_REQUIRE(ask.ownerNodeId == "old" && ask.ownerNodeEpoch == 7,
            "the replacement only serves the remote source");
        KJ_REQUIRE(ask.objectId == healthy);
        ++healthyPages;
        co_return DurableTailAnswer{.records = {{recoveryPage(ns + "/" + healthy, page), std::nullopt}},
            .firstSeq = 1, .lastSeq = 1, .count = 1};
      };
      co_return replacement;
    };
    DurableLog::Settings settings{"new", "new-instance", temp, {}, true, 0, 1000};
    settings.config.confirmTimeoutMs = 100;
    settings.config.peerBufferBytes = 1u << 20;
    settings.config.recoverParallelism = 1;
    DurableLog log(settings, config, io.provider->getNetwork(), timer, *io.lowLevelProvider, membership, std::move(hooks));
    log.nodeEpoch = 9;
    std::filesystem::create_directories(log.logDirectory());
    KJ_REQUIRE(log.initializeRecovery());
    auto a = log.openObject({ns, slow, "", 2, 2, 1}, false).eagerlyEvaluate(nullptr);
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(started.promise)).wait(io.waitScope);
    auto b = log.openObject({ns, healthy, "", 2, 2, 1}, false).eagerlyEvaluate(nullptr);
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(bothBorrowed.promise)).wait(io.waitScope);
    KJ_REQUIRE(!failed && log.tailPages.active() == 1, "both objects borrow the same connection before its failure");
    KJ_REQUIRE(a.wait(io.waitScope).ready && b.wait(io.waitScope).ready);
    KJ_REQUIRE(log.waitingRecoveryPublication.started() == 2, "each cut takes a publication permit");
    KJ_REQUIRE(failed && replacements == 1 && healthyPages == 1, "the queued object gets its own final page");
    const auto* image = log.objectOf(durableHostName(ns, healthy, 2));
    std::ifstream file(log.databasePath(*image, 0), std::ios::binary);
    KJ_REQUIRE(std::string(std::istreambuf_iterator<char>(file), {}) == page,
        "the second object's only surviving page is in its rebuilt image");
  }

  static void recoveryCollection(bool live, bool local = false) {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-recovery-test-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    kj::HttpHeaderTable::Builder builder;
    const auto ifNoneMatch = builder.add("If-None-Match");
    auto table = builder.build();
    HeldStore store(*table, ifNoneMatch);
    store.sendStoreTimes = true;
    auto listener = io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
    kj::HttpServer server(timer, *table, store);
    auto listening = server.listenHttp(*listener).eagerlyEvaluate(nullptr);
    ObjectStoreConfig config;
    config.bucket = "b";
    config.endpoint = "http://127.0.0.1:" + std::to_string(listener->getPort());
    config.accessKey = "test-only";
    config.secretKey = "test-only";
    MembershipView membership;
    membership.heldEpochs.insert("9");
    membership.grantedTtlSeconds = 15;
    membership.livenessGraceMs = 10000;
    const std::string ns(64, 'b'), id(64, '1');
    store.objects[shardEpochKey(ns, 1, 2)] = shardEpochJson(
        {ns, "new", "timeout", "new-instance", "nonce", local ? "new" : "old", 1, 2, 9, local ? 1u : 2u, 1, 1, 7});
    store.objects[shardEpochKey(ns, 1, 1)] = shardEpochJson(
        {ns, local ? "new" : "old", "first", "old-instance", "nonce", "", 1, 1, 7, 1, 1});
    store.objects[memberRegistrationKey("old", 7)] = memberRecordJson({"old", "old:8934", "active", "old-instance", 7});
    store.objects[memberRegistrationKey("peer", 8)] = memberRecordJson({"peer", "peer:8934", "active", "peer-instance", 8});
    if (live)
      store.objects[memberHeartbeatKey("old", 7)] = store.objects.at(memberRegistrationKey("old", 7));
    auto ownerReply = kj::newPromiseAndFulfiller<void>();
    auto ownerReady = ownerReply.promise.fork();
    unsigned peerCalls = 0, earlyFinalCalls = 0, ownerFailures = 0, ownerCalls = 0;
    bool ownerReleased = false;
    const auto started = monotonicTimeMs();
    constexpr unsigned WAIT_MS = 300;
    DurableLog::Hooks hooks;
    hooks.connectTail = [&](DurableTailTarget target, DurableTailRound round) -> kj::Promise<std::shared_ptr<DurableTailConnection>> {
      auto handle = std::make_shared<DurableTailConnection>();
      handle->target = target;
      handle->generation = 1;
      handle->failed = [&] { ++ownerFailures; };
      handle->page = [&, target, round](DurableTailAsk ask) -> kj::Promise<DurableTailAnswer> {
        if (target.nodeId == "old") {
          ++ownerCalls;
          if (live) {
            if (ask.afterSeq == 0) {
              auto first = testRecord(ns, 7, 1, 1, 1);
              first.objectName = ns + "/" + id;
              co_return DurableTailAnswer{.records = {{std::move(first), std::nullopt}}, .firstSeq = 1, .lastSeq = 1,
                  .count = 1, .more = true, .ownerConfirmed = true};
            }
            if (!ownerReleased) {
              co_return DurableTailAnswer{.refusal = "the owner has not finished preparing its answer"};
            }
            co_await ownerReady.addBranch();
            co_return DurableTailAnswer{.ownerConfirmed = true};
          }
          throw KJ_EXCEPTION(DISCONNECTED, "test owner transport failed");
        }
        if (round.final) {
          ++peerCalls;
          if (monotonicTimeMs() < started + WAIT_MS) ++earlyFinalCalls;
        }
        co_return DurableTailAnswer{};
      };
      co_return handle;
    };
    DurableLog log({"new", "new-instance", temp, {}, true, WAIT_MS}, config, io.provider->getNetwork(),
        timer, *io.lowLevelProvider, membership, std::move(hooks));
    log.nodeEpoch = 9;
    const auto dataEpoch = local ? 1u : 2u;
    const auto name = durableHostName(ns, id, dataEpoch);
    auto& object = log.objects[name];
    object.namespaceId = ns;
    object.objectId = id;
    object.objectName = name;
    object.shard = 1;
    object.shardEpoch = 2;
    object.dataEpoch = dataEpoch;
    object.state = DurableLog::ObjectState::REBUILDING;
    DurableLog::RebuildRun run;
    std::optional<ObjectManifest> manifest;
    if (local) {
      log.diskTrusted = log.sameBootCache = true;
      log.predecessorLogs[7].complete = true;
      run.reserved = true;
      auto prepared = kj::newPromiseAndFulfiller<bool>();
      auto collection = log.fetchTails({ns, id, "", dataEpoch, 2, 1}, manifest, started, run,
          kj::mv(prepared.fulfiller)).eagerlyEvaluate(nullptr);
      KJ_REQUIRE(timer.timeoutAfter(5 * kj::SECONDS, kj::mv(prepared.promise)).wait(io.waitScope),
          "a trusted restart with complete local evidence keeps its preparation slot");
      KJ_REQUIRE(!collection.wait(io.waitScope).cut && log.recoveryMetadata.started() == 0 &&
          ownerCalls == 0 && peerCalls == 0, "local evidence needs no waiting-recovery probes");
      return;
    }
    auto collection = log.fetchTails({ns, id, "", 2, 2, 1}, manifest, started, run).eagerlyEvaluate(nullptr);
    if (live) {
      const auto limit = timer.now() + 3 * kj::SECONDS;
      while (log.cutsHeldOwnerLive == 0 && timer.now() < limit) timer.afterDelay(20 * kj::MILLISECONDS).wait(io.waitScope);
      KJ_REQUIRE(!collection.poll(io.waitScope) && log.cutsHeldOwnerLive == 1 && run.owner == "old" && peerCalls == 0);
      KJ_REQUIRE(object.recoveryTails.size() == 1, "the incomplete proof retains its verified prefix while waiting");
      // Release the final page of the owner's proof.
      ownerReleased = true;
      ownerReply.fulfiller->fulfill();
    }
    const auto result = timer.timeoutAfter(5 * kj::SECONDS, kj::mv(collection)).wait(io.waitScope);
    KJ_REQUIRE(ownerCalls > 0 && result.cut != live && earlyFinalCalls == 0);
    if (!live) KJ_REQUIRE(peerCalls > 0 && ownerFailures > 0, "a real tail failure marks the transfer handle");
    else KJ_REQUIRE(peerCalls == 0 && ownerFailures == 0);
    log.rebuildMetadataBytes -= run.metadataBytes;
    log.rebuildMetadataBytes = DurableLog::REBUILD_METADATA_LIMIT;
    const auto ready = log.openObject({ns, std::string(64, '2'), "", 2, 2, 1}, false).wait(io.waitScope);
    KJ_REQUIRE(!ready.ready && ready.status == 503 && ready.code == "DO_RECOVERING" && log.rebuildMetadataRefusals == 1);
  }

  static void publishGate() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-publish-gate-test-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    kj::TimerImpl clock(kj::origin<kj::TimePoint>());
    kj::HttpHeaderTable::Builder builder;
    const auto ifNoneMatch = builder.add("If-None-Match");
    auto table = builder.build();
    HeldStore store(*table, ifNoneMatch);
    auto listener = io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
    kj::HttpServer server(io.provider->getTimer(), *table, store);
    auto http = server.listenHttp(*listener).eagerlyEvaluate(nullptr);
    ObjectStoreConfig config;
    config.endpoint = "http://127.0.0.1:" + std::to_string(listener->getPort());
    config.bucket = "b";
    config.accessKey = "test-only";
    config.secretKey = "test-only";
    // This test holds the clock while checking the publication fence. Deliver the terminal store failure directly.
    config.max503Retries = 0;
    MembershipView membership;
    membership.heldEpochs.insert("9");
    DurableLog log({"peer", "instance", temp, {}}, config, io.provider->getNetwork(), clock, *io.lowLevelProvider,
        membership, {});
    log.nodeEpoch = 9;
    log.diskTrusted = true;
    log.sameBootCache = true;
    constexpr uint64_t EPOCH = 3;
    auto& info = log.predecessorLogs[EPOCH];
    info.complete = true;
    const std::string ns(64, 'c');
    auto id = [](int n) {
      char out[65];
      std::snprintf(out, sizeof(out), "%016llx%048x", (unsigned long long) n * 1024, n);
      return std::string(out);
    };
    for (uint64_t sequence = 1; sequence <= 6; ++sequence) {
      LogRecord r;
      r.kind = LogRecordKind::RESET; r.nodeEpoch = EPOCH; r.nodeSeq = sequence; r.shard = 0; r.shardEpoch = 1;
      r.objectName = ns + "/" + id(sequence % 2 ? 1 : 2); r.dataEpoch = 1; r.txn = sequence;
      log.earlier[EPOCH][sequence] = r;
      log.indexEarlierRecord({EPOCH, sequence}, r);
      log.noteEarlierUnpublished(info, r);
    }
    SegmentHeader header;
    header.nodeId = "peer"; header.nodeEpoch = EPOCH; header.segment = 1; header.firstSeq = 1; header.lastSeq = 6;
    header.reason = "earlier-epoch";
    auto pending = [&](const std::string& objectId) {
      DurableTailAsk ask;
      ask.namespaceId = ns; ask.shard = 0; ask.shardEpoch = 2; ask.ownerNodeId = "peer"; ask.ownerNodeEpoch = EPOCH;
      ask.objectId = objectId;
      const auto answer = log.tailFor(ask, false);
      if (answer.refusal == "the restored owner shard still has unpublished records") return true;
      KJ_REQUIRE(answer.refusal.empty() && answer.ownerConfirmed, "an answer is pending or an owner's empty tail",
          answer.refusal.c_str());
      return false;
    };
    // The first object's manifest create is held.
    store.hold = id(1);
    auto parked = kj::newPromiseAndFulfiller<void>();
    store.parked = kj::mv(parked.fulfiller);
    auto publishing = log.publishEarlierObject(EPOCH, header, ns + "/" + id(1) + "/1", 1).eagerlyEvaluate(nullptr);
    parked.promise.wait(io.waitScope);
    KJ_REQUIRE(pending(id(1)), "while its manifest write is held, a request naming the object is told there is more");
    KJ_REQUIRE(log.earlierPublishing.contains(ns + "/" + id(1)) && log.earlier.at(EPOCH).size() == 6,
        "a manifest being written retires nothing");
    store.gate.fulfiller->fulfill();
    publishing.wait(io.waitScope);
    KJ_REQUIRE(store.written == 1 && log.earlierManifests == 1 && log.earlierPublishing.empty(), store.written);
    KJ_REQUIRE(!pending(id(1)) && log.earlier.at(EPOCH).size() == 3, "once the manifest is written the object's tail is empty");
    // The second object's manifest create fails.
    store.fail = id(2);
    log.publishEarlierObject(EPOCH, header, ns + "/" + id(2) + "/1", 1).wait(io.waitScope);
    KJ_REQUIRE(store.failed == 1 && log.earlierManifests == 1, store.failed);
    KJ_REQUIRE(pending(id(2)) && log.earlier.at(EPOCH).size() == 3, "a failed manifest write retires nothing");
  }

  static void restoredTail(bool negativeControls) {
    using Control = DurableLog::RestoredTailControl;
    if (!negativeControls) {
      for (unsigned seed = 1; seed <= 40; ++seed)
        KJ_REQUIRE(restoredTailCase(seed, Control::NONE), "per-object answers match the generated truth", seed);
      return;
    }
    for (const auto control : {Control::SHARD_ONLY, Control::IGNORE_PUBLISHING}) {
      bool caught = false;
      for (unsigned seed = 1; seed <= 40 && !caught; ++seed) caught = !restoredTailCase(seed, control);
      KJ_REQUIRE(caught, "a wrong per-object decision is detected", int(control));
    }
  }
  static void peerConnectCapabilities() {
    auto temp = (std::filesystem::temp_directory_path() / "peer-connect-capabilities-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    const auto path = std::filesystem::path(temp) / "keys.json";
    std::ofstream(path) << "{\"keys\":[{\"id\":\"fixture\",\"secret\":\"" << std::string(64, '1') << "\"}]}";
    std::filesystem::permissions(path, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    PeerAuth owner({path.string(), 30000}, "owner", timer);
    PeerAuth holder({path.string(), 30000}, "holder", timer);
    kj::HttpHeaderTable::Builder builder;
    auto table = builder.build();
    using Direction = PeerAuth::ConnectDirection;
    constexpr auto both = PEER_PROTECTED_APPEND | PEER_MULTIPART_WAL;
    constexpr auto future = 1ull << 63;

    // The signed request still verifies through the revision-2 verifier.
    kj::HttpHeaders request(*table);
    const auto challenge = owner.signConnect(request, "holder", both | future);
    const auto verified = holder.verify(request, "CONNECT", "coworkerd-peer");
    KJ_REQUIRE(verified.refusal.empty());
    const auto advertisedOwner = holder.verifyConnectCapabilities(request, verified.connect, Direction::REQUEST);
    KJ_REQUIRE(advertisedOwner == both);
    kj::HttpHeaders response(*table);
    holder.addConnectCapabilities(response, verified.connect, Direction::RESPONSE, both | future);
    const auto advertisedHolder = owner.verifyConnectCapabilities(response, challenge, Direction::RESPONSE);
    KJ_REQUIRE(advertisedHolder == both && peerStreamAcceptsMultipart(true, advertisedOwner, advertisedHolder));
    KJ_REQUIRE(!peerStreamAcceptsMultipart(false, both, both));
    KJ_REQUIRE(!peerStreamAcceptsMultipart(true, PEER_MULTIPART_WAL, both));
    KJ_REQUIRE(!peerStreamAcceptsMultipart(true, both, PEER_PROTECTED_APPEND));
    KJ_REQUIRE(!peerStreamAcceptsMultipart(true, both, 0));

    // A positive response belongs to this nonce and direction. An unsigned
    // status header and a legacy request/response negotiate no new format.
    kj::HttpHeaders otherRequest(*table);
    const auto other = owner.signConnect(otherRequest, "holder", both);
    KJ_REQUIRE(owner.verifyConnectCapabilities(response, other, Direction::RESPONSE) == 0);
    KJ_REQUIRE(owner.verifyConnectCapabilities(response, challenge, Direction::REQUEST) == 0);
    kj::HttpHeaders unsignedResponse(*table);
    unsignedResponse.addPtrPtr("X-Coworkerd-Peer-Capabilities", "3");
    KJ_REQUIRE(owner.verifyConnectCapabilities(unsignedResponse, challenge, Direction::RESPONSE) == 0);
    kj::HttpHeaders legacy(*table);
    owner.sign(legacy, "CONNECT", "coworkerd-peer", "holder");
    const auto legacyVerdict = holder.verify(legacy, "CONNECT", "coworkerd-peer");
    KJ_REQUIRE(legacyVerdict.refusal.empty() &&
        holder.verifyConnectCapabilities(legacy, legacyVerdict.connect, Direction::REQUEST) == 0);
    kj::HttpHeaders anonymousRequest(*table);
    PeerAuth anonymous({}, "owner", timer);
    KJ_REQUIRE(anonymous.signConnect(anonymousRequest, "holder", both).nonce.empty());
    KJ_REQUIRE(owner.verifyConnectCapabilities(response, {}, Direction::RESPONSE) == 0);

    MemberRecord record{"owner", "owner:8934", "active", "owner-instance", 7};
    record.peerCapabilities = both | future;
    const auto advertised = parseMemberRecord(memberRecordJson(record));
    KJ_REQUIRE(advertised.has_value() && advertised->peerCapabilities == both);
    const auto oldMember = parseMemberRecord(R"({"nodeId":"holder","epoch":"9","instance":"legacy"})");
    KJ_REQUIRE(oldMember.has_value() && oldMember->peerCapabilities == 0);
    const auto invalid = parseMemberRecord(
        R"({"nodeId":"holder","epoch":"9","instance":"legacy","peerCapabilities":"18446744073709551616"})");
    KJ_REQUIRE(invalid.has_value() && invalid->peerCapabilities == 0);
  }

  static void persistentPeerAppend() {
    capnp::MallocMessageBuilder legacyResponse;
    legacyResponse.initRoot<tailtest::legacy::DurableLogOpenResult>();
    capnp::SegmentArrayMessageReader legacyBytes(legacyResponse.getSegmentsForOutput());
    KJ_REQUIRE(!legacyBytes.getRoot<v1::rpc::PeerServer::OpenDurableLogResults>().getPersistentAppend(),
        "a legacy stream response cannot opt in to filesystem acknowledgements");

    auto temp = (std::filesystem::temp_directory_path() / "persistent-peer-append-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    ObjectStoreConfig store;
    store.backend = "directory";
    store.directory = temp;
    store.endpoint = "unused";
    MembershipView membership;
    membership.heldEpochs.insert("9");
    DurableLog::Settings settings{"peer", "receiver", temp, {}};
    settings.config.peerBufferBytes = 6u << 20;
    const auto limit = settings.config.peerBufferBytes;
    const auto file = std::filesystem::path(temp) / "journal";
    PeerJournalFile writer(file, limit);
    DurableLog log(std::move(settings), store, io.provider->getNetwork(), timer,
        *io.lowLevelProvider, membership, {});
    log.nodeEpoch = 9;
    auto framed = [&](uint64_t sequence) {
      LogRecord record;
      record.kind = LogRecordKind::RESET;
      record.nodeEpoch = 7;
      record.nodeSeq = sequence;
      record.shardEpoch = 1;
      record.objectName = std::string(64, 'a') + "/" + std::string(64, 'b');
      return frameRecords({encodeLogRecord(record)});
    };

    uint64_t stream = 0;
    KJ_REQUIRE(!log.openIncoming("sender", 7, "owner", "9", 1, stream, true).empty());
    KJ_REQUIRE(log.openIncoming("sender", 7, "owner", "9", 1, stream).empty());
    const auto legacy = stream;
    const auto firstBytes = framed(1);
    KJ_REQUIRE(log.appendIncoming(legacy, firstBytes).accepted == 1);
    KJ_REQUIRE(std::filesystem::file_size(file) == 0);

    auto firstWrite = kj::newPromiseAndFulfiller<void>();
    auto firstGate = firstWrite.promise.fork();
    auto fencedWrite = kj::newPromiseAndFulfiller<void>();
    auto fencedGate = fencedWrite.promise.fork();
    auto retiredWrite = kj::newPromiseAndFulfiller<void>();
    auto retiredGate = retiredWrite.promise.fork();
    std::vector<uint64_t> submitted;
    log.hooks.appendPeerJournal = [&](PeerJournalSource source, std::shared_ptr<const std::string> encoded)
        -> kj::Promise<PeerJournalFile::Position> {
      const auto record = decodeLogRecord(*encoded);
      KJ_REQUIRE(record.has_value() && source.nodeId == "sender" && source.nodeEpoch == 7 && source.receiverEpoch == 9);
      submitted.push_back(record->nodeSeq);
      if (record->nodeSeq == 1) co_await firstGate.addBranch();
      if (record->nodeSeq == 3) KJ_FAIL_REQUIRE("the append worker failed");
      if (record->nodeSeq == 4) co_await fencedGate.addBranch();
      if (record->nodeSeq == 5) co_await retiredGate.addBranch();
      co_return writer.append(source, *encoded);
    };
    KJ_REQUIRE(log.openIncoming("sender", 7, "owner", "9", 1, stream, true).empty());
    KJ_REQUIRE(stream != legacy && !log.appendIncoming(stream, firstBytes).refusal.empty());

    const auto splitAt = firstBytes.size() / 2;
    auto fragment = log.appendPersistentIncoming(stream, std::string_view(firstBytes).substr(0, splitAt), true, 0)
        .wait(io.waitScope);
    KJ_REQUIRE(fragment.accepted == 0 && fragment.refusal.empty() && submitted.empty());
    auto first = log.appendPersistentIncoming(stream, std::string_view(firstBytes).substr(splitAt), false, splitAt);
    auto second = log.appendPersistentIncoming(stream, framed(2), false, 0);
    KJ_REQUIRE(!first.poll(io.waitScope) && !second.poll(io.waitScope));
    KJ_REQUIRE(submitted.size() == 1 && submitted.front() == 1 && std::filesystem::file_size(file) == 0);
    auto full = log.appendPersistentIncoming(stream, std::string(limit, 'x'), true, 0);
    KJ_REQUIRE(!full.poll(io.waitScope), "refusals wait behind earlier receipts");
    firstWrite.fulfiller->fulfill();
    KJ_REQUIRE(first.wait(io.waitScope).accepted == 1 && second.wait(io.waitScope).accepted == 2);
    const auto refused = full.wait(io.waitScope);
    KJ_REQUIRE(refused.accepted == 0 && refused.refusal.starts_with("full:"));
    KJ_REQUIRE(log.pendingPeerAppendBytes == 0 && log.pendingPeerAppendCalls == 0);
    KJ_REQUIRE(log.appendPersistentIncoming(stream, firstBytes, false, 0).wait(io.waitScope).accepted == 1);
    KJ_REQUIRE(submitted.size() == 2, "a duplicate with a receipt needs no new write");
    KJ_REQUIRE(!log.appendPersistentIncoming(stream, framed(3), false, 0).wait(io.waitScope).refusal.empty());
    KJ_REQUIRE(!log.incoming.at(stream).held.contains(3));

    auto fourth = log.appendPersistentIncoming(stream, framed(4), false, 0);
    KJ_REQUIRE(!fourth.poll(io.waitScope) && submitted.back() == 4);
    log.shardEpochLearned(std::string(64, 'a'), 0, 2);
    log.shardEpochLearned(std::string(64, 'a'), 0, 1);
    fencedWrite.fulfiller->fulfill();
    const auto fenced = fourth.wait(io.waitScope);
    KJ_REQUIRE(fenced.accepted == 2 && fenced.refusal.starts_with("fenced:") && log.incoming.at(stream).uncredited.contains(4));
    const auto fenceRetry = log.appendPersistentIncoming(stream, framed(4), false, 0).wait(io.waitScope);
    KJ_REQUIRE(fenceRetry.accepted == 2 && fenceRetry.refusal.starts_with("fenced:") && submitted.size() == 4);
    log.learnedShardEpochs.clear();
    auto fifth = log.appendPersistentIncoming(stream, framed(5), false, 0);
    KJ_REQUIRE(!fifth.poll(io.waitScope) && submitted.back() == 5);
    const auto oldStream = stream;
    KJ_REQUIRE(log.openIncoming("sender", 7, "owner", "9", 1, stream, true).empty());
    KJ_REQUIRE(stream != oldStream && log.incoming.at(stream).held.size() == 3 && !log.incoming.contains(oldStream));
    retiredWrite.fulfiller->fulfill();
    const auto retired = fifth.wait(io.waitScope);
    KJ_REQUIRE(retired.accepted == 0 && !retired.refusal.empty() && log.incoming.at(stream).uncredited.contains(5));
    KJ_REQUIRE(!log.appendPersistentIncoming(oldStream, framed(6), false, 0).wait(io.waitScope).refusal.empty());

    std::vector<uint64_t> onDisk;
    const auto scanned = PeerJournalFile::scan(file, limit, [&](PeerJournalFile::Entry&& entry) {
      onDisk.push_back(decodeLogRecord(entry.encoded)->nodeSeq);
    });
    const std::vector<uint64_t> expected{1, 2, 4, 5};
    KJ_REQUIRE(scanned.end == PeerJournalFile::Scan::End::COMPLETE && onDisk == expected);

    // Fill the real peer buffer, including a separate legacy fragment for the
    // four framing bytes that are released when the last record is appended.
    KJ_REQUIRE(log.openIncoming("capacity", 7, "owner", "9", 1, stream, true).empty());
    log.hooks.appendPeerJournal = [&](PeerJournalSource source, std::shared_ptr<const std::string> encoded)
        -> kj::Promise<PeerJournalFile::Position> { return writer.append(source, *encoded); };
    auto last = *decodeLogRecord(std::string_view(firstBytes).substr(4));
    last.kind = LogRecordKind::FRAMES;
    last.pageSize = 512;
    last.firstFrame = 1;
    const auto frameBytes = last.pageSize + 24;
    const auto overhead = encodeLogRecord(last).size();
    const auto target = limit - log.incomingBytes - 4;
    KJ_REQUIRE(target > overhead + frameBytes);
    last.frames = (target - overhead) / frameBytes;
    last.frameBytes.resize(last.frames * frameBytes);
    last.facetName.resize(target - overhead - last.frameBytes.size(), 'x');
    auto outgoingRecord = [&]() {
      DurableLog::PeerStream outgoing;
      log.sendOne(outgoing, last.nodeSeq, encodeLogRecord(last));
      KJ_REQUIRE(outgoing.queuedBytes == target + 4 && outgoing.queue.size() == 2);
      KJ_REQUIRE(outgoing.queue.front().partial && outgoing.queue.front().recordOffset == 0 &&
          outgoing.queue.front().bytes.size() == (4u << 20));
      KJ_REQUIRE(!outgoing.queue.back().partial && outgoing.queue.back().recordOffset == outgoing.queue.front().bytes.size());
      return std::move(outgoing.queue);
    };
    auto forward = [&](const DurableLog::Queued& chunk) {
      return log.appendPersistentIncoming(stream, chunk.bytes, chunk.partial, chunk.recordOffset);
    };
    const auto atCapacity = outgoingRecord();
    {
      auto originalPrefix = forward(atCapacity.front());
      auto lostReply = forward(atCapacity.back());
      const auto prefixReply = originalPrefix.wait(io.waitScope);
      KJ_REQUIRE(prefixReply.accepted == 0 && prefixReply.refusal.empty());
    }
    log.incoming.at(stream).appendTail->addBranch().wait(io.waitScope);
    KJ_REQUIRE(log.incoming.at(stream).held.contains(last.nodeSeq));
    KJ_REQUIRE(log.appendIncoming(legacy, std::string_view(firstBytes).substr(0, 4), true).refusal.empty());
    KJ_REQUIRE(log.incomingBytes == limit && log.pendingPeerAppendBytes == 0);

    KJ_REQUIRE(log.openIncoming("capacity", 7, "owner", "9", 1, stream, true).empty());
    const auto end = std::filesystem::file_size(file);
    last.frameBytes.back() ^= 1;
    const auto conflicting = outgoingRecord();
    KJ_REQUIRE(conflicting.front().bytes == atCapacity.front().bytes && conflicting.back().bytes != atCapacity.back().bytes);
    std::vector<unsigned> replyOrder;
    auto observe = [&](const DurableLog::Queued& chunk, unsigned step) {
      return forward(chunk).then([&, step](DurableLog::AppendResult result) {
        replyOrder.push_back(step);
        return result;
      }).eagerlyEvaluate(nullptr);
    };
    auto conflictPrefix = observe(conflicting.front(), 1);
    auto conflictEnd = observe(conflicting.back(), 2);
    auto retryPrefix = observe(atCapacity.front(), 3);
    auto recovered = observe(atCapacity.back(), 4);
    KJ_REQUIRE(log.pendingPeerAppendBytes == 0);
    const auto replayed = recovered.wait(io.waitScope);
    for (auto* reply : {&conflictPrefix, &retryPrefix}) {
      const auto accepted = reply->wait(io.waitScope);
      KJ_REQUIRE(accepted.accepted == 0 && accepted.refusal.empty(), "a prefix never grants credit for the record");
    }
    const auto rejected = conflictEnd.wait(io.waitScope);
    const std::vector<unsigned> ordered{1, 2, 3, 4};
    KJ_REQUIRE(replayed.accepted == 1 && replayed.refusal.empty(), replayed.accepted, replayed.refusal.c_str());
    KJ_REQUIRE(replyOrder == ordered, "the conflict is refused before the good retry is credited");
    KJ_REQUIRE(rejected.accepted == 0 && rejected.refusal.starts_with("conflicting"));

    auto truncated = atCapacity.back();
    truncated.bytes.pop_back();
    KJ_REQUIRE(forward(atCapacity.front()).wait(io.waitScope).refusal.empty());
    const auto shortRetry = forward(truncated).wait(io.waitScope);
    KJ_REQUIRE(shortRetry.accepted == 0 && shortRetry.refusal.starts_with("conflicting"));
    const auto orphan = forward(atCapacity.back()).wait(io.waitScope);
    KJ_REQUIRE(orphan.accepted == 0 && !orphan.refusal.empty());

    KJ_REQUIRE(forward(atCapacity.front()).wait(io.waitScope).refusal.empty());
    auto beforeFence = forward(atCapacity.back());
    log.shardEpochLearned(std::string(64, 'a'), 0, 2);
    const auto fencedDuplicate = beforeFence.wait(io.waitScope);
    KJ_REQUIRE(fencedDuplicate.accepted == 0 && fencedDuplicate.refusal.starts_with("fenced:"));
    KJ_REQUIRE(log.incomingBytes == limit && log.pendingPeerAppendBytes == 0 && log.pendingPeerAppendCalls == 0);

    log.learnedShardEpochs.clear();
    KJ_REQUIRE(forward(atCapacity.front()).wait(io.waitScope).refusal.empty());
    auto beforeTrim = forward(atCapacity.back());
    log.trimIncoming(stream, last.nodeSeq);
    const auto trimmedDuplicate = beforeTrim.wait(io.waitScope);
    KJ_REQUIRE(trimmedDuplicate.accepted == 0 && trimmedDuplicate.refusal.find("retired") != std::string::npos);
    KJ_REQUIRE(!log.incoming.at(stream).held.contains(last.nodeSeq));
    // A terminal piece with space available still needs its own start, even
    // if its bytes could parse as an independent record.
    const auto misplaced = log.appendPersistentIncoming(stream, framed(2), false, atCapacity.back().recordOffset)
        .wait(io.waitScope);
    KJ_REQUIRE(misplaced.accepted == 0 && misplaced.refusal.starts_with("missing pieces"));
    KJ_REQUIRE(std::filesystem::file_size(file) == end);
  }

  static void persistentPeerAppendWorker() {
    auto temp = (std::filesystem::temp_directory_path() / "persistent-peer-worker-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    const auto directory = std::filesystem::path(temp) / "peer-log";
    std::filesystem::create_directory(directory);
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    constexpr uint32_t mib = 1u << 20;
    auto worker = std::make_shared<PeerJournalWorker>(PeerJournalWorker::Settings{
        directory, mib, mib, 4 * mib, mib, 16, std::chrono::milliseconds(1000), PeerJournalWorker::Clock::time_point{}});
    const auto deadline = timer.now() + 30 * kj::SECONDS;
    while (!worker->creditRefusal().empty()) {
      KJ_REQUIRE(timer.now() < deadline, "peer journal failed to prepare files");
      timer.afterDelay(2 * kj::MILLISECONDS).wait(io.waitScope);
    }
    MembershipView membership;
    membership.heldEpochs.insert("9");
    DurableLog::Hooks hooks;
    hooks.peerJournal = worker;
    ObjectStoreConfig store;
    store.backend = "directory";
    store.directory = temp;
    store.endpoint = "unused";
    DurableLog log({"receiver", "receiver-instance", temp, {}}, store, io.provider->getNetwork(), timer,
        *io.lowLevelProvider, membership, std::move(hooks));
    log.nodeEpoch = 9;
    uint64_t stream = 0;
    KJ_REQUIRE(log.openIncoming("sender", 7, "owner", "9", 1, stream, true).empty());
    LogRecord record;
    record.kind = LogRecordKind::RESET;
    record.nodeSeq = record.shardEpoch = 1;
    record.nodeEpoch = 7;
    record.objectName = std::string(64, 'a') + "/" + std::string(64, 'b');
    auto encoded = encodeLogRecord(record);
    auto corrupt = encoded;
    corrupt.back() ^= 1;
    const auto rejected = log.appendPersistentIncoming(stream, frameRecords({corrupt}), false, 0).wait(io.waitScope);
    KJ_REQUIRE(rejected.accepted == 0 && !rejected.refusal.empty() && worker->snapshot().appendedBytes == 0);
    const auto accepted = log.appendPersistentIncoming(stream, frameRecords({encoded}), false, 0).wait(io.waitScope);
    KJ_REQUIRE(accepted.accepted == 1 && accepted.refusal.empty());
    const auto snapshot = worker->snapshot();
    KJ_REQUIRE(snapshot.appendedBytes > encoded.size() && log.pendingPeerAppendBytes == 0);
    const auto retry = log.appendPersistentIncoming(stream, frameRecords({encoded}), false, 0).wait(io.waitScope);
    KJ_REQUIRE(retry.accepted == 1 && retry.refusal.empty() && worker->snapshot().appendedBytes == snapshot.appendedBytes);
  }

  static void persistentPeerMultipartIngress() {
    auto temp = (std::filesystem::temp_directory_path() / "persistent-peer-multipart-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    const auto directory = std::filesystem::path(temp) / "peer-log";
    std::filesystem::create_directory(directory);
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    constexpr uint32_t mib = 1u << 20;
    const std::string ns(64, 'a'), object(64, 'b'), other(64, 'c'), page(512, 'p');
    auto wal = recoveryWal(ns + "/" + object, {{page, false}, {page, true}});
    wal[1].nodeSeq = 3;  // The unrelated object occupies sequence 2.
    auto neighboring = recoveryPage(ns + "/" + other, page);
    neighboring.nodeSeq = 2;
    const auto first = encodeTransactionPart(wal.front(), {1, 0, false});
    const auto legacy = encodeLogRecord(neighboring);
    const auto final = encodeTransactionPart(wal.back(), {1, 1, true});
    {
      auto worker = std::make_shared<PeerJournalWorker>(PeerJournalWorker::Settings{directory, mib, mib, 4 * mib,
          mib, 16, std::chrono::milliseconds(1000), PeerJournalWorker::Clock::time_point{}});
      const auto deadline = timer.now() + 5 * kj::SECONDS;
      while (!worker->creditRefusal().empty()) {
        KJ_REQUIRE(timer.now() < deadline, "peer journal failed to prepare files");
        timer.afterDelay(2 * kj::MILLISECONDS).wait(io.waitScope);
      }
      MembershipView membership;
      membership.heldEpochs.insert("9");
      DurableLog::Hooks hooks;
      hooks.peerJournal = worker;
      ObjectStoreConfig store;
      store.backend = "directory";
      store.directory = temp;
      store.endpoint = "unused";
      DurableLog log({"receiver", "receiver-instance", temp, {}}, store, io.provider->getNetwork(), timer,
          *io.lowLevelProvider, membership, std::move(hooks));
      log.nodeEpoch = 9;
      uint64_t stream = 0;
      auto open = [&](bool persistent, bool multipart) {
        return log.openIncoming("sender", 7, "owner", "9", 1, stream, persistent, multipart);
      };
      auto append = [&](const std::string& encoded) {
        return log.appendPersistentIncoming(stream, frameRecords({encoded}), false, 0).wait(io.waitScope);
      };
      KJ_REQUIRE(!open(false, true).empty());
      KJ_REQUIRE(open(false, false).empty());
      KJ_REQUIRE(!log.appendIncoming(stream, frameRecords({first})).refusal.empty());
      KJ_REQUIRE(open(true, false).empty() && !append(first).refusal.empty());
      KJ_REQUIRE(worker->snapshot().appendedBytes == 0);

      KJ_REQUIRE(open(true, true).empty());
      auto forged = wal.back();
      forged.commits = 0;  // The WAL frame itself still commits.
      KJ_REQUIRE(!append(encodeTransactionPart(forged, {1, 1, false})).refusal.empty(),
          "a nonfinal part cannot end with a SQLite commit");
      KJ_REQUIRE(worker->snapshot().appendedBytes == 0);
      KJ_REQUIRE(append(first).accepted == 1 && append(legacy).accepted == 2 && append(final).accepted == 3);
      const auto& positions = log.incoming.at(stream).positions;
      KJ_REQUIRE(positions.at(1).part.has_value() && positions.at(1).part->firstSequence == 1 && !positions.at(1).part->final);
      KJ_REQUIRE(!positions.at(2).part && positions.at(3).part && positions.at(3).part->final);
      KJ_REQUIRE(!open(true, false).empty());
      const auto size = worker->snapshot().appendedBytes;
      KJ_REQUIRE(open(true, true).empty() && append(final).accepted == 3 && worker->snapshot().appendedBytes == size);
      const auto older = log.tailForPage({ns, "sender", wal[0].shard, 1, 7, 0, object}, true, mib);
      KJ_REQUIRE(older.records.empty() && older.refusal == "this tail includes multipart WAL");
      const auto unrelated = log.tailForPage({ns, "sender", neighboring.shard, 1, 7, 0, other}, true, mib);
      KJ_REQUIRE(unrelated.refusal.empty() && unrelated.count == 1 && unrelated.lastSeq == 2);

      DurableTailAsk ask{ns, "sender", wal[0].shard, 1, 7, 0, object, true};
      const auto firstPage = log.tailForPage(ask, true, first.size());
      KJ_REQUIRE(firstPage.refusal.empty() && firstPage.count == 1 && firstPage.more && firstPage.lastSeq == 1);
      const auto& head = firstPage.records.front();
      KJ_REQUIRE(head.part.has_value() && !head.part->final && encodeTransactionPart(head.record, *head.part) == first);
      ask.afterSeq = firstPage.lastSeq;
      const auto nextPage = log.tailForPage(ask, true, final.size());
      KJ_REQUIRE(nextPage.refusal.empty() && nextPage.count == 1 && !nextPage.more && nextPage.lastSeq == 3);
      const auto& tail = nextPage.records.front();
      KJ_REQUIRE(tail.part.has_value() && tail.part->final && encodeTransactionPart(tail.record, *tail.part) == final);
    }

    std::vector<std::string> restored;
    const auto scan = PeerJournalFile::scan(directory / "1.data", mib, [&](PeerJournalFile::Entry&& entry) {
      restored.push_back(std::move(entry.encoded));
    });
    const std::vector<std::string> expected{first, legacy, final};
    KJ_REQUIRE(scan.end == PeerJournalFile::Scan::End::COMPLETE && restored == expected);
  }

  static void persistentPeerAppendQueueLimit() {
    auto temp = (std::filesystem::temp_directory_path() / "persistent-peer-queue-limit-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    ObjectStoreConfig store;
    store.backend = "directory";
    store.directory = temp;
    store.endpoint = "unused";
    MembershipView membership;
    membership.heldEpochs.insert("9");
    auto& member = membership.members["receiver"];
    member.id = "receiver";
    member.address = "unused:1";
    member.epoch = "9";

    const auto file = std::filesystem::path(temp) / "journal";
    constexpr uint32_t recordLimit = 1 << 20;
    PeerJournalFile writer(file, recordLimit);
    auto firstWrite = kj::newPromiseAndFulfiller<void>();
    auto firstGate = firstWrite.promise.fork();
    DurableLog::Hooks hooks;
    hooks.appendPeerJournal = [&](PeerJournalSource source, std::shared_ptr<const std::string> encoded)
        -> kj::Promise<PeerJournalFile::Position> {
      if (source.nodeId == "sender" && decodeLogRecord(*encoded)->nodeSeq == 1) co_await firstGate.addBranch();
      co_return writer.append(source, *encoded);
    };
    DurableLog receiver({"receiver", "peer", temp, {}}, store, io.provider->getNetwork(), timer,
        *io.lowLevelProvider, membership, std::move(hooks));
    receiver.nodeEpoch = 9;
    auto open = [&](const char* node, uint64_t epoch = 7) {
      uint64_t stream = 0;
      KJ_REQUIRE(receiver.openIncoming(node, epoch, "instance", "9", 1, stream, true).empty());
      return stream;
    };
    auto encoded = [](uint64_t sequence) {
      LogRecord record;
      record.kind = LogRecordKind::RESET;
      record.nodeEpoch = 7;
      record.nodeSeq = sequence;
      record.shardEpoch = 1;
      record.objectName = std::string(64, 'a') + "/" + std::string(64, 'b');
      return encodeLogRecord(record);
    };

    struct Sink final: DurableLog::PeerSink {
      Sink(DurableLog& receiver, uint64_t stream, bool& fullArrived)
          : receiver(receiver), stream(stream), fullArrived(fullArrived) {}
      bool usesPersistentAppend() const override { return true; }
      kj::Promise<Accepted> append(std::string bytes, bool partial, uint32_t recordOffset) override {
        return receiver.appendPersistentIncoming(stream, bytes, partial, recordOffset).then(
            [this](DurableLog::AppendResult result) {
          if (result.refusal.starts_with("full:")) fullArrived = true;
          return Accepted{result.accepted, std::move(result.refusal)};
        }).eagerlyEvaluate(nullptr);
      }
      kj::Promise<void> trim(uint64_t) override { return kj::READY_NOW; }
      kj::Promise<void> drop(std::vector<uint64_t>) override { return kj::READY_NOW; }
      DurableLog& receiver;
      uint64_t stream;
      bool& fullArrived;
    };

    const auto senderStream = open("sender");
    const auto otherStream = open("other");
    bool fullArrived = false;
    DurableLog owner({"sender", "instance", temp, {}}, store, io.provider->getNetwork(), timer,
        *io.lowLevelProvider, membership, {});
    owner.nodeEpoch = 7;
    auto& peer = owner.peers["receiver"];
    peer.nodeId = "receiver";
    peer.identity = owner.peerIdentity(peer.nodeId);
    peer.ownerEpoch = owner.nodeEpoch;
    const auto session = peer.session = ++owner.nextPeerSession;
    peer.sink = kj::rc<DurableLog::PeerStream::Sink>(kj::heap<Sink>(receiver, senderStream, fullArrived));
    owner.sendOne(peer, 1, encoded(1));

    constexpr auto ownerLimit = DurableLog::MAX_PENDING_PEER_APPEND_CALLS_PER_OWNER;
    constexpr auto nodeLimit = DurableLog::MAX_PENDING_PEER_APPEND_CALLS;
    std::vector<kj::Promise<DurableLog::AppendResult>> padding;
    auto fill = [&](uint64_t stream, size_t calls) {
      for (size_t i = 0; i < calls; ++i) padding.push_back(receiver.appendPersistentIncoming(stream, {}, false, 0));
    };
    fill(senderStream, ownerLimit - 1);
    const auto bytesBefore = receiver.pendingPeerAppendBytes;
    owner.sendOne(peer, 2, encoded(2));
    KJ_REQUIRE(receiver.pendingPeerAppendCalls == ownerLimit && receiver.pendingPeerAppendBytes == bytesBefore);
    io.waitScope.poll();
    KJ_REQUIRE(fullArrived && peer.ackedSeq == 0 && peer.refusals == 0 && peer.inFlightBytes > 0,
        "the wire refusal arrived early and still waits for the first receipt at the owner");

    const auto sameOwner = receiver.appendPersistentIncoming(open("sender", 8), {}, false, 0).wait(io.waitScope);
    KJ_REQUIRE(sameOwner.accepted == 0 && sameOwner.refusal.starts_with("full:"));
    const auto credited = receiver.appendPersistentIncoming(otherStream, frameRecords({encoded(1)}), false, 0)
        .wait(io.waitScope);
    KJ_REQUIRE(credited.accepted == 1 && credited.refusal.empty() && peer.ackedSeq == 0,
        "another owner's stream appends and earns credit while the first owner is saturated");

    const auto thirdStream = open("third");
    const auto fourthStream = open("fourth");
    for (const auto stream : {otherStream, thirdStream, fourthStream}) fill(stream, ownerLimit);
    KJ_REQUIRE(receiver.pendingPeerAppendCalls == nodeLimit);
    const auto bytesAtNodeLimit = receiver.pendingPeerAppendBytes;
    auto overNodeLimit = receiver.appendPersistentIncoming(open("fifth"), frameRecords({encoded(1)}), false, 0);
    KJ_REQUIRE(receiver.pendingPeerAppendCalls == nodeLimit && receiver.pendingPeerAppendBytes == bytesAtNodeLimit);
    const auto refused = overNodeLimit.wait(io.waitScope);
    KJ_REQUIRE(refused.accepted == 0 && refused.refusal.starts_with("full:"));

    firstWrite.fulfiller->fulfill();
    for (const auto stream : {senderStream, otherStream, thirdStream, fourthStream}) {
      receiver.incoming.at(stream).appendTail->addBranch().wait(io.waitScope);
    }
    io.waitScope.poll();
    KJ_REQUIRE(peer.session == session && !peer.broken && owner.peerSwitches == 0 && peer.inFlightBytes == 0);
    KJ_REQUIRE(peer.ackedSeq == 1 && peer.refusals == 1 && peer.refusedSeqs.contains(2));
    KJ_REQUIRE(receiver.pendingPeerAppendCalls == 0 && receiver.pendingPeerAppendCallsByOwner.empty());

    const auto orphan = receiver.appendPersistentIncoming(senderStream, frameRecords({encoded(2)}), false, 4)
        .wait(io.waitScope);
    KJ_REQUIRE(orphan.accepted == 0 && orphan.refusal.starts_with("full:") && receiver.pendingPeerAppendCalls == 0);
    owner.sendOne(peer, 3, encoded(3));
    KJ_REQUIRE(peer.appendReplyTail.has_value());
    peer.appendReplyTail->addBranch().wait(io.waitScope);
    KJ_REQUIRE(peer.ackedSeq == 3 && peer.refusedSeqs.contains(2) && peer.session == session);

    std::vector<std::pair<std::string, uint64_t>> journal;
    const auto scan = PeerJournalFile::scan(file, recordLimit, [&](PeerJournalFile::Entry&& entry) {
      journal.emplace_back(entry.source.nodeId, decodeLogRecord(entry.encoded)->nodeSeq);
    });
    const std::vector<std::pair<std::string, uint64_t>> expected{{"other", 1}, {"sender", 1}, {"sender", 3}};
    KJ_REQUIRE(scan.end == PeerJournalFile::Scan::End::COMPLETE && journal == expected);
  }
};

}  // namespace coworkerd

namespace coworkerd::data {
void nodePortTest(std::string_view mode);
bool idleJournal(DurableLogPort& port, uint64_t uploaded) {
  return DurableLogChannelTest::idleJournal(port, uploaded);
}
void selectFixtureGeneration(DurableLogPort& port) { DurableLogChannelTest::selectFixtureGeneration(port); }
ControlPeers::StopWatch watchStops(DurableLogPort& port, Member owner, ControlPeers::Stop receive) {
  return DurableLogChannelTest::watchStops(port, std::move(owner), std::move(receive));
}

void withDataListener(kj::AsyncIoContext& io,
    std::function<void(DurableLogPort::PeerSessions, std::shared_ptr<PeerPurposeRouter>, uint16_t)> serve) {
  DurableLogChannelTest::PeerNode peer(io, "peer", "peer.json");
  serve({&peer.auth, 0, peer.sockets}, peer.router, peer.forwarding.peerPort());
}
}
namespace coworkerd { void runDurableTailTests(bool negativeControls); }
namespace coworkerd { void runDurableSegmentTests(bool negativeControls); }
namespace coworkerd { void runDurableSegmentCacheTests(); }
namespace coworkerd { void runDurableTransactionTests(); }
namespace coworkerd { void runPeerJournalTests(); }
namespace coworkerd { void runPeerJournalControlTests(); }
#ifdef __linux__
namespace coworkerd { void runPeerJournalWorkerTests(); }
namespace coworkerd { void runPeerJournalCreditTests(); }
namespace coworkerd { void runPeerJournalReceiverEpochTests(); }
namespace coworkerd { void runProtectedPeerControlTests(); }

static void peerJournalControlDirectorySync() {
  auto temp = (std::filesystem::temp_directory_path() / "peer-journal-control-sync-XXXXXX").string();
  KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
  KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
  const auto path = std::filesystem::path(temp) / "control";
  coworkerd::PeerJournalControlFile writer(path, 1024, 1024);
  const coworkerd::PeerJournalSource source{"source-a", 2, "instance", 3};
  using Trim = coworkerd::PeerJournalControl::Trim;
  failNextControlDirectorySync = true;
  KJ_REQUIRE(kj::runCatchingExceptions([&] { writer.appendAndSync({source, Trim{4}}); }) != nullptr);
  KJ_REQUIRE(!failNextControlDirectorySync, "a control receipt requires a successful parent sync");
  const auto sizeAfterFailure = std::filesystem::file_size(path);
  KJ_REQUIRE(sizeAfterFailure > 0);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { writer.appendAndSync({source, Trim{5}}); }) != nullptr);
  KJ_REQUIRE(std::filesystem::file_size(path) == sizeAfterFailure);
}
#endif

int main(int argc, char* argv[]) {
  const std::string_view mode = argc >= 2 ? argv[1] : "";
  if (mode == "tail" || mode == "tail-negative") coworkerd::runDurableTailTests(mode == "tail-negative");
  else if (mode == "peer-journal") coworkerd::runPeerJournalTests();
  else if (mode == "peer-journal-controls") {
    coworkerd::runPeerJournalControlTests();
#ifdef __linux__
    peerJournalControlDirectorySync();
#endif
  }
#ifdef __linux__
  else if (mode == "peer-journal-worker") {
    coworkerd::runPeerJournalWorkerTests();
    coworkerd::DurableLogChannelTest::persistentPeerAppendWorker();
  }
  else if (mode == "peer-journal-credit") coworkerd::runPeerJournalCreditTests();
  else if (mode == "peer-journal-epoch") coworkerd::runPeerJournalReceiverEpochTests();
  else if (mode == "protected-peer-controls") coworkerd::runProtectedPeerControlTests();
#endif
  else if (mode == "peer-connect-capabilities") coworkerd::DurableLogChannelTest::peerConnectCapabilities();
  else if (mode == "persistent-peer-append") coworkerd::DurableLogChannelTest::persistentPeerAppend();
  else if (mode == "persistent-peer-multipart-ingress") coworkerd::DurableLogChannelTest::persistentPeerMultipartIngress();
  else if (mode == "persistent-peer-append-queue-limit") coworkerd::DurableLogChannelTest::persistentPeerAppendQueueLimit();
  else if (mode == "segment" || mode == "segment-negative") coworkerd::runDurableSegmentTests(mode == "segment-negative");
  else if (mode == "segment-cache") coworkerd::runDurableSegmentCacheTests();
  else if (mode == "transaction-boundaries") {
    coworkerd::runDurableTransactionTests();
    coworkerd::DurableLogChannelTest::continuedWal();
  }
  else if (mode == "lease-tracker") coworkerd::DurableLogChannelTest::leaseTracker();
  else if (mode == "lease-confirm") coworkerd::DurableLogChannelTest::leaseConfirm(argc == 3 ? argv[2] : "");
  else if (mode == "peer-fence") coworkerd::DurableLogChannelTest::peerFence(argc == 3 ? argv[2] : "");
  else if (mode == "refused-peer") coworkerd::DurableLogChannelTest::refusedPeer(argc == 3 ? argv[2] : "");
  else if (mode == "refused-owner") coworkerd::DurableLogChannelTest::refusedOwner(argc == 3 ? argv[2] : "");
  else if (mode == "earlier-segment") coworkerd::DurableLogChannelTest::earlierSegment();
  else if (mode == "threaded-channel") coworkerd::DurableLogChannelTest::threadedChannel();
  else if (mode == "object-holds") coworkerd::DurableLogChannelTest::objectHolds();
  else if (mode == "peer-sessions") coworkerd::DurableLogChannelTest::peerSessions();
  else if (mode == "peer-inbox") coworkerd::DurableLogChannelTest::peerInbox();
  else if (mode == "peer-sessions-end") coworkerd::DurableLogChannelTest::peerSessionsEnd();
  else if (mode == "log-ends-in-flight") coworkerd::DurableLogChannelTest::logEndsInFlight();
  else if (mode == "log-cannot-go-on") coworkerd::DurableLogChannelTest::logCannotGoOn();
  else if (mode == "log-short-silences") coworkerd::DurableLogChannelTest::logShortSilences();
  else if (mode == "log-stands-still") coworkerd::DurableLogChannelTest::logStandsStill();
  else if (mode == "log-loop-trace") coworkerd::DurableLogChannelTest::logLoopTrace();
  else if (mode == "process-end") coworkerd::DurableLogChannelTest::processEnd();
  else if (mode == "threaded-channel-eof") coworkerd::DurableLogChannelTest::threadedChannelEof();
  else if (mode == "parked-websocket") coworkerd::DurableLogChannelTest::parkedWebSocket();
  else if (mode == "websocket-handoff-progress") coworkerd::DurableLogChannelTest::webSocketHandoffProgress();
  else if (mode == "websocket-handoff-position") coworkerd::DurableLogChannelTest::webSocketHandoffPosition();
  else if (mode == "websocket-frame-budget") coworkerd::DurableLogChannelTest::webSocketFrameBudget();
  else if (mode == "websocket-upload-metadata") coworkerd::DurableLogChannelTest::webSocketUploadMetadata();
  else if (mode == "websocket-delivery") coworkerd::DurableLogChannelTest::webSocketDelivery();
  else if (mode == "websocket-upload-budget") coworkerd::DurableLogChannelTest::webSocketUploadBudget();
  else if (mode == "threaded-alarms") coworkerd::DurableLogChannelTest::threadedAlarms();
  else if (mode == "alarm-hooks") coworkerd::DurableLogChannelTest::alarmHooks();
  else if (mode == "shard-leaves") coworkerd::DurableLogChannelTest::shardLeaves();
  else if (mode == "data-port" || mode == "data-port-bucket" || mode == "data-port-race" ||
      mode == "data-port-open" || mode == "data-port-writer" || mode == "data-port-process" || mode == "data-port-log" || mode == "data-port-fenced" ||
      mode == "data-port-cold" || mode == "data-port-switch" || mode == "data-port-finish" ||
      mode == "data-port-resume" || mode == "data-port-tail-return" || mode == "data-port-tail-release" ||
      mode == "data-port-recover" || mode == "data-port-return" || mode == "data-port-release" ||
      mode == "data-port-remote" || mode == "data-port-holder" ||
      mode == "data-port-contest" || mode == "data-port-void") {
    coworkerd::data::nodePortTest(mode);
  }
  else if (mode == "epoch-command") coworkerd::DurableLogChannelTest::epochCommand();
  else if (mode == "bounded-stop") coworkerd::DurableLogChannelTest::boundedStop();
  else if (mode == "object-news") coworkerd::DurableLogChannelTest::objectNews();
  else if (mode == "object-boundary") coworkerd::DurableLogChannelTest::objectBoundary();
  else if (mode == "seed-boundary") coworkerd::DurableLogChannelTest::seedBoundary();
  else if (mode == "publish-gate") coworkerd::DurableLogChannelTest::publishGate();
  else if (mode == "recovery-admission") coworkerd::DurableLogChannelTest::recoveryAdmission();
  else if (mode == "recovery-local-tail-slice") coworkerd::DurableLogChannelTest::recoveryLocalTailSlice();
  else if (mode == "recovery-completion") coworkerd::DurableLogChannelTest::recoveryCompletion();
  else if (mode == "recovery-file-shutdown") coworkerd::DurableLogChannelTest::recoveryFileShutdown();
#ifdef __linux__
  else if (mode == "recovery-replacement") coworkerd::DurableLogChannelTest::recoveryReplacement();
  else if (mode == "recovery-snapshot-superseded") coworkerd::DurableLogChannelTest::recoverySnapshotSuperseded();
#endif
  else if (mode == "recovery-requeue") coworkerd::DurableLogChannelTest::recoveryRequeue();
  else if (mode == "recovery-final-per-object") coworkerd::DurableLogChannelTest::recoveryFinalPerObject();
  else if (mode == "recovery-transaction-cut" || mode == "recovery-transaction-startup" ||
      mode == "recovery-transaction-rotation" || mode == "recovery-transaction-rollback" ||
      mode == "recovery-transaction-segments" || mode.starts_with("seal-multipart"))
    coworkerd::DurableLogChannelTest::recoveryTransactionCut(mode);
  else if (mode == "recovery-transaction-exclusion") coworkerd::DurableLogChannelTest::recoveryTransactionExclusion();
  else if (mode == "peer-multipart-confirmation") {
    coworkerd::DurableLogChannelTest::multipartPeerConfirmation();
    coworkerd::DurableLogChannelTest::multipartPeerConfirmation({}, UINT32_MAX - 1);
  }
  else if (mode == "peer-multipart-confirmation-identity") {
    coworkerd::DurableLogChannelTest::multipartPeerConfirmation("transaction");
    coworkerd::DurableLogChannelTest::multipartPeerConfirmation("generation");
    coworkerd::DurableLogChannelTest::multipartPeerConfirmation("legacy-first");
  }
  else if (mode == "recovery-final-round" || mode == "recovery-live-owner" || mode == "recovery-local-restart")
    coworkerd::DurableLogChannelTest::recoveryCollection(mode == "recovery-live-owner", mode == "recovery-local-restart");
  else if (mode == "restored-tail" || mode == "restored-tail-negative")
    coworkerd::DurableLogChannelTest::restoredTail(mode == "restored-tail-negative");
  else coworkerd::DurableLogChannelTest::run(mode == "index");
}
