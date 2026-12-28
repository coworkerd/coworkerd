#include "durable-log.h"
#include "data/replay-job.h"
#include "data/upload-test-policy.h"
#include "data/writer-host.h"
#include "data/owner-files.h"
#include "data/settlement-links.h"
#include "data/departure-store.h"
#include "data/owner-handover.h"
#include "data/partner-disk.h"
#include "data/local-partner.h"
#include "data/open-image.h"
#include "state/keys.h"
#include "durable-root-guard.h"
#include "event-loop-trace.h"
#include "background-value.h"

#include "memory-observation.h"
#include "json.h"
#include "support.h"

#include <capnp/compat/json.h>
#include <capnp/message.h>
#include <fcntl.h>
#include <kj/debug.h>
#include <kj/io.h>
#include <openssl/evp.h>
#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>
#include <condition_variable>
#include <mutex>
#include <iostream>
#include <iterator>
#include <sstream>

namespace coworkerd {
namespace {
using json::quote;

uint64_t decimal(const std::string& text) {
  uint64_t value = 0;
  for (char c : text) {
    KJ_REQUIRE(c >= '0' && c <= '9' && value < (1ull << 60), "a number of decimal digits");
    value = value * 10 + uint64_t(c - '0');
  }
  return value;
}

bool syncFile(int fd) {
#ifdef __APPLE__
  return ::fsync(fd) == 0;
#else
  return ::fdatasync(fd) == 0;
#endif
}
class StartupSlice {
public:
  bool elapsed() {
    if (++items < 64 && monotonicTimeMs() < deadline) return false;
    return true;
  }
  void reset() { items = 0; deadline = monotonicTimeMs() + 0.75; }
private:
  unsigned items = 0;
  double deadline = monotonicTimeMs() + 0.75;
};

uint64_t peakResidentBytes() {
  struct rusage usage;
  if (::getrusage(RUSAGE_SELF, &usage) != 0) return 0;
#ifdef __APPLE__
  return uint64_t(usage.ru_maxrss);
#else
  return uint64_t(usage.ru_maxrss) * 1024;
#endif
}
bool syncDirectory(const std::filesystem::path& directory) {
  const int fd = ::open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (fd < 0) return false;
  const bool ok = ::fsync(fd) == 0;
  ::close(fd);
  return ok;
}
bool atomicLocalFile(const std::filesystem::path& path, const std::string& bytes, bool sync) {
  const auto temporary = std::filesystem::path(path.string() + ".new");
  const int fd = ::open(temporary.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
  if (fd < 0) return false;
  size_t done = 0;
  while (done < bytes.size()) {
    const auto written = ::write(fd, bytes.data() + done, bytes.size() - done);
    if (written < 0 && errno == EINTR) continue;
    if (written <= 0) break;
    done += size_t(written);
  }
  bool ok = done == bytes.size() && (!sync || syncFile(fd));
  if (::close(fd) != 0) ok = false;
  if (!ok) return false;
  std::error_code code;
  std::filesystem::rename(temporary, path, code);
  return !code && (!sync || syncDirectory(path.parent_path()));
}

std::string hmacSha256(const std::string& key, const std::string& message) {
  unsigned char out[EVP_MAX_MD_SIZE];
  size_t length = 0;
  KJ_REQUIRE(EVP_Q_mac(nullptr, "HMAC", nullptr, "SHA256", nullptr, key.data(), key.size(),
                 reinterpret_cast<const unsigned char*>(message.data()), message.size(), out, sizeof(out), &length) !=
          nullptr,
      "HMAC-SHA256 failed");
  return std::string(reinterpret_cast<char*>(out), length);
}

std::string sha256Bytes(std::string_view value) {
  unsigned char out[EVP_MAX_MD_SIZE];
  unsigned int length = 0;
  auto* context = EVP_MD_CTX_new();
  KJ_REQUIRE(context != nullptr, "no digest context");
  EVP_DigestInit_ex(context, EVP_sha256(), nullptr);
  EVP_DigestUpdate(context, value.data(), value.size());
  EVP_DigestFinal_ex(context, out, &length);
  EVP_MD_CTX_free(context);
  return std::string(reinterpret_cast<char*>(out), length);
}

std::string hexOf(std::string_view bytes) {
  static const char* digits = "0123456789abcdef";
  std::string out;
  out.reserve(bytes.size() * 2);
  for (unsigned char c : bytes) {
    out.push_back(digits[c >> 4]);
    out.push_back(digits[c & 0xf]);
  }
  return out;
}

}  // namespace

std::string nodeDurableUsageKey(const std::string& nodeId) { return state::key(state::DurableUsageKey{nodeId}); }

std::string durableHostId(const std::string& uniqueKey, const std::string& name) {
  const auto key = sha256Bytes(uniqueKey);
  auto base = hmacSha256(key, name).substr(0, 16);
  auto mac = hmacSha256(key, base).substr(0, 16);
  return hexOf(base + mac);
}

std::string durableHostName(const std::string& namespaceId, const std::string& objectId, uint64_t dataEpoch) {
  return namespaceId + "/" + objectId + "/" + std::to_string(dataEpoch);
}

std::optional<DurableObjectRef> parseDurableHostName(const std::string& name) {
  auto first = name.find('/');
  if (first == std::string::npos) return std::nullopt;
  auto second = name.find('/', first + 1);
  if (second == std::string::npos) return std::nullopt;
  DurableObjectRef ref;
  ref.namespaceId = name.substr(0, first);
  ref.objectId = name.substr(first + 1, second - first - 1);
  const auto epoch = name.substr(second + 1);
  if (ref.namespaceId.empty() || ref.objectId.empty() || epoch.empty()) return std::nullopt;
  if (!safeName(ref.namespaceId) || !safeName(ref.objectId)) return std::nullopt;
  for (char c : epoch) {
    if (c < '0' || c > '9') return std::nullopt;
  }
  ref.dataEpoch = decimal(epoch);
  return ref;
}

namespace {
constexpr size_t RECORD_BYTES_LIMIT = 256u << 20;
// The production peer clients/servers use default ReaderOptions. Reserve space
// for the RPC/result structs, the record length and word alignment.
constexpr uint64_t RECORD_HEADROOM_BYTES = 4096;
constexpr size_t CONFIRM_SAMPLES = 4096;

double percentile(std::vector<double> values, double fraction) {
  if (values.empty()) return 0;
  std::sort(values.begin(), values.end());
  auto at = size_t(fraction * double(values.size() - 1) + 0.5);
  return values[std::min(at, values.size() - 1)];
}
}  // namespace

// Jobs run in order and own their inputs even if a caller stops waiting.
class DurableLog::FileWorker {
public:
  FileWorker(): thread([this] { run(); }) {}
  ~FileWorker() {
    lifetime.reset();
    {
      std::lock_guard lock(mutex);
      stopping = true;
    }
    ready.notify_one();
    thread.join();
    if (!behind.joinable()) return;
    {
      std::lock_guard lock(mutex);
      finished = true;
    }
    dirty.notify_one();
    behind.join();
  }

  // `record`: writes a new record that this disk alone will have.
  void enqueue(kj::Function<void()> work, bool record = false) {
    {
      std::lock_guard lock(mutex);
      jobs.push_back({kj::mv(work), record});
    }
    ready.notify_one();
  }

  // Answered once the record is on the disk, together with those that wait
  // right behind it. Every other job finds all earlier records there.
  template <typename Function>
  auto submitRecord(Function work) {
    using Result = std::invoke_result_t<Function, data::RecordGroup&>;
    auto pair = kj::newPromiseAndCrossThreadFulfiller<Result>();
    enqueue([this, work = std::move(work), fulfiller = kj::mv(pair.fulfiller)]() mutable {
      try {
        auto result = work(group);
        group.answer([result = std::move(result), fulfiller = kj::mv(fulfiller)](
            kj::Maybe<kj::Exception> error) mutable {
          KJ_IF_SOME(e, error) fulfiller->reject(kj::mv(e));
          else fulfiller->fulfill(std::move(result));
        });
      } catch (kj::Exception& error) {
        fulfiller->reject(kj::mv(error));
      } catch (...) {
        fulfiller->reject(KJ_EXCEPTION(FAILED, "durable file I/O job failed"));
      }
    }, true);
    return kj::mv(pair.promise);
  }

  template <typename Function>
  auto submit(Function work) {
    using Result = std::invoke_result_t<Function>;
    auto pair = kj::newPromiseAndCrossThreadFulfiller<Result>();
    enqueue([work = std::move(work), fulfiller = kj::mv(pair.fulfiller)]() mutable {
      try {
        fulfiller->fulfill(work());
      } catch (kj::Exception& error) {
        fulfiller->reject(kj::mv(error));
      } catch (...) {
        fulfiller->reject(KJ_EXCEPTION(FAILED, "durable file I/O job failed"));
      }
    });
    return kj::mv(pair.promise);
  }

  data::OwnerReceiptNames receiptNames;  // only its jobs use them

  // Install both inventories before any peer can use this worker.
  // A cancelled caller cannot let a second scan overtake disk writes.
  auto restoreJournals(std::filesystem::path stack) {
    KJ_REQUIRE(!partnerView, "partner journal already requested");
    partnerView = std::make_shared<data::PartnerFileIndex>();
    behind = std::thread([this, stack] { writeBack(stack); });
    return submit([this, stack = std::move(stack)]() {
      auto root = kj::newDiskDirectory(KJ_SYSCALL_FD(open(stack.c_str(), O_DIRECTORY | O_CLOEXEC | O_RDONLY)));
      auto directory = root->openSubdir(kj::Path({"partner-records"}),
          kj::WriteMode::CREATE | kj::WriteMode::MODIFY);
      root->sync();
      finishRound();
      auto inventory = std::make_shared<const data::OwnerInventory>(data::OwnerInventory::load(stack));
      partners = std::make_unique<data::PartnerWorker>(kj::mv(root), kj::mv(directory), partnerView,
          late("partner-records"));
      return inventory;
    });
  }

  // Only for jobs of this worker.
  data::LateDisk late(const char* folder) {
    return {[this] {
      {
        std::lock_guard lock(mutex);
        written = true;
      }
      dirty.notify_one();
    }, [this, folder](const kj::Directory&, kj::Path name) {
      std::lock_guard lock(mutex);
      covered.push_back(kj::str(folder, "/", name.toString()));
    }, [this, folder](const kj::Directory&, kj::Path name, std::string body) {
      std::lock_guard lock(mutex);
      replacements.insert_or_assign(std::string(folder) + "/" + name.toString().cStr(), std::move(body));
    }, [this] { finishRound(); }};
  }

  auto rescanOwners(std::filesystem::path stack) {
    KJ_REQUIRE(bool(partnerView), "owner rescan before startup");
    return submit([this, stack = std::move(stack)]() {
      finishRound();
      return std::make_shared<const data::OwnerInventory>(data::OwnerInventory::load(stack));
    });
  }

  data::PartnerQueue partnerQueue() {
    KJ_REQUIRE(bool(partnerView), "partner journal before startup");
    (void)partnerView->admissionClosed();  // Require a complete, recovered view.
    return {partnerView, [this, ticket = std::weak_ptr(lifetime)](data::PartnerMutation mutation) {
      KJ_REQUIRE(!ticket.expired(), "partner file worker stopped");
      return submit([this, mutation = std::move(mutation)]() mutable {
        return partners->run(std::move(mutation));
      });
    }};
  }

private:
  // The queue and ticket belong to LOG. Only the file worker uses the
  // writable journal, including during startup and shutdown.
  std::shared_ptr<const uint8_t> lifetime = std::make_shared<const uint8_t>(0);
  std::shared_ptr<data::PartnerFileIndex> partnerView;
  std::unique_ptr<data::PartnerWorker> partners;

  // A round that begins after this call takes all that is there now.
  void finishRound() {
    std::unique_lock lock(mutex);
    auto wanted = rounds + 1;
    written = true;
    dirty.notify_one();
    ended.wait(lock, [&] { return finishedRounds >= wanted; });
    KJ_REQUIRE(!roundFailed, "the Durable Object records do not reach the disk");
  }

  // One round after another writes back what the jobs have left behind,
  // for as long as there is anything. No answer waits for it. A position
  // gets its name after its contents are on the disk, and the files that it
  // covers go after that name is there too.
  void writeBack(const std::filesystem::path& stack) {
    auto root = KJ_SYSCALL_FD(open(stack.c_str(), O_DIRECTORY | O_CLOEXEC | O_RDONLY));
    auto flush = [&] {
#if __linux__
      KJ_SYSCALL(::syncfs(root));
#else
      ::sync();
#endif
    };
    std::vector<kj::String> done;
    for (;;) {
      std::map<std::string, std::string> next;
      {
        std::unique_lock lock(mutex);
        dirty.wait(lock, [this] { return written || finished; });
        if (!written) return;
        written = false;
        ++rounds;
        next.swap(replacements);
        for (auto& name: covered) done.push_back(kj::mv(name));
        covered.clear();
      }
      auto temporary = [](const std::string& name) { return name + "~"; };
      auto error = kj::runCatchingExceptions([&] {
        for (auto& [name, body]: next) {
          auto fd = KJ_SYSCALL_FD(openat(root, temporary(name).c_str(), O_CREAT | O_TRUNC | O_WRONLY | O_CLOEXEC, 0600));
          kj::FdOutputStream(fd.get()).write(kj::arrayPtr(body.data(), body.size()).asBytes());
        }
        flush();
        for (auto& [name, _]: next)
          KJ_SYSCALL(::renameat(root, temporary(name).c_str(), root, name.c_str()));
        if (!next.empty()) flush();
        for (auto& name: done) ::unlinkat(root, name.cStr(), 0);
        done.clear();
      });
      std::lock_guard lock(mutex);
      roundFailed = error != kj::none;
      KJ_IF_SOME(e, error) {
        // A later round that succeeds says nothing about this one. Write the
        // positions again and leave the files that they cover to the next start.
        KJ_LOG(ERROR, "cannot write the Durable Object records back to the disk", e);
        done.clear();
        replacements.merge(next);  // A newer one of the same file stays.
      }
      finishedRounds = rounds;
      ended.notify_all();
    }
  }

  struct Job {
    kj::Function<void()> work;
    bool record;
  };
  data::RecordGroup group;  // only between the jobs of one turn
  static constexpr size_t RECORDS_AT_ONCE = 64;  // each holds an open file

  void run() {
    std::vector<Job> turn;
    for (;;) {
      turn.clear();
      {
        std::unique_lock lock(mutex);
        ready.wait(lock, [this] { return stopping || !jobs.empty(); });
        if (jobs.empty()) break;
        do {
          turn.push_back(std::move(jobs.front()));
          jobs.pop_front();
        } while (turn.back().record && !jobs.empty() && jobs.front().record && turn.size() < RECORDS_AT_ONCE);
      }
      for (auto& job: turn) job.work();
      if (turn.front().record) group.settle();
    }
    partners.reset();
  }

  std::mutex mutex;
  std::condition_variable ready;
  std::deque<Job> jobs;
  bool stopping = false;
  std::condition_variable dirty;
  std::vector<kj::String> covered;
  std::map<std::string, std::string> replacements;  // By path, the last one of each.
  std::condition_variable ended;
  uint64_t rounds = 0, finishedRounds = 0;
  bool written = false, finished = false, roundFailed = false;
  std::thread behind, thread;
};

// Different objects can write concurrently. An object's cleanup and file jobs
// share one ordered lane, including cleanup queued by a cancelled recovery.
class DurableLog::RebuildFileWorkers {
public:
  explicit RebuildFileWorkers(size_t concurrency): concurrency(concurrency) {}

  std::pair<size_t, size_t> load() {
    std::lock_guard lock(mutex);
    return {activeObjects.size(), jobs.size()};
  }

  // In-flight page producers can be waiting for a reader on CONTROL.
  // Do not wait for that loop during shutdown.
  bool running() const { return !stopping.load(); }
  ~RebuildFileWorkers() {
    stop();
    for (auto& thread : threads) thread.join();
  }

  void stop() {
    std::list<Job> discarded;
    {
      std::lock_guard lock(mutex);
      stopping = true;
      discarded.swap(jobs);
    }
    ready.notify_all();
    // Release the discarded jobs' cross-thread fulfillers outside the lock.
  }

  // LOG still owns the sole caller for this name. A worker that has
  // already taken the job keeps it and its physical exclusion. Drop a
  // queued job before admitting a successor, and destroy its cross-thread
  // fulfiller after releasing the mutex, as in stop().
  void cancelQueued(const std::string& objectName) {
    std::list<Job> discarded;
    std::lock_guard lock(mutex);
    auto it = std::ranges::find(jobs, objectName, &Job::objectName);
    if (it != jobs.end()) discarded.splice(discarded.end(), jobs, it);
  }

  void enqueue(const std::string& objectName, kj::Function<void()> work) {
    {
      std::lock_guard lock(mutex);
      KJ_REQUIRE(!stopping, "recovery file workers have stopped");
      if (threads.size() < concurrency && threads.size() <= activeObjects.size() + jobs.size())
        threads.emplace_back([this] { run(); });
      jobs.push_back({objectName, kj::mv(work)});
    }
    ready.notify_one();
  }

  template <typename Function>
  auto submit(const std::string& objectName, Function work) {
    using Result = std::invoke_result_t<Function>;
    auto pair = kj::newPromiseAndCrossThreadFulfiller<Result>();
    enqueue(objectName, [work = std::move(work), fulfiller = kj::mv(pair.fulfiller)]() mutable {
      try {
        fulfiller->fulfill(work());
      } catch (kj::Exception& error) {
        fulfiller->reject(kj::mv(error));
      } catch (const std::exception& error) {
        fulfiller->reject(KJ_EXCEPTION(FAILED, "recovery file I/O job failed", error.what()));
      } catch (...) {
        fulfiller->reject(KJ_EXCEPTION(FAILED, "recovery file I/O job failed"));
      }
    });
    return kj::mv(pair.promise);
  }

private:
  struct Job {
    std::string objectName;
    kj::Function<void()> work;
  };

  void run() {
    for (;;) {
      std::unique_lock lock(mutex);
      const auto runnable = [this] {
        return std::find_if(jobs.begin(), jobs.end(), [this](const Job& job) {
          return !activeObjects.contains(job.objectName);
        });
      };
      auto next = jobs.end();
      ready.wait(lock, [&] { return stopping || (next = runnable()) != jobs.end(); });
      if (stopping) return;
      auto job = std::move(*next);
      jobs.erase(next);
      activeObjects.insert(job.objectName);
      lock.unlock();
      {
        auto work = kj::mv(job.work);
        work();
      }
      lock.lock();
      activeObjects.erase(job.objectName);
      lock.unlock();
      ready.notify_all();
    }
  }

  const size_t concurrency;
  std::mutex mutex;
  std::condition_variable ready;
  std::list<Job> jobs;
  std::set<std::string> activeObjects;
  std::atomic<bool> stopping = false;
  std::vector<std::thread> threads;
};

DurableLog::DurableLog(Settings settingsParam, const ObjectStoreConfig& storeConfig, kj::Network& networkParam,
    kj::Timer& timerParam, kj::LowLevelAsyncIoProvider& lowLevelParam, MemberTable membershipParam,
    Hooks hooksParam)
    : settings(std::move(settingsParam)),
      network(networkParam),
      timer(timerParam),
      lowLevel(lowLevelParam),
      growth(std::make_unique<data::GrowthAccount>(data::GrowthLimits{.objectBytes = settings.config.objectBytes})),
      hooks(std::move(hooksParam)) {
  settings.config.validate();
  (void)data::testUploadPolicy();
  (void)data::testUploadTipOnly();
  (void)data::testRecordCleanup();
  if (const auto* v = std::getenv("COWORKERD_HOLD_PEER_ACK_FOR_TEST"); v != nullptr) peerAckGateForTest = v;
  if (enabled(settings, storeConfig)) {
    store.emplace(storeConfig, network, timer);
    workerStoreConfig = storeConfig;
  }
  setMembers(std::move(membershipParam));
}

DurableLog::~DurableLog() noexcept(false) {
  stopped = true;
  if (rebuildFileWorkers) rebuildFileWorkers->stop();
}

void DurableLog::taskFailed(kj::Exception&& error) {
  log("task-failed", "\"error\":" + quote(std::string(error.getDescription().cStr())));
}

void DurableLog::recordConfirmations(uint64_t commits, double elapsedMs) {
  confirmations += commits;
  confirmMsTotal += elapsedMs * commits;
  auto samples = std::min<uint64_t>(commits, CONFIRM_SAMPLES - confirmSamples.size());
  confirmSamples.insert(confirmSamples.end(), samples, elapsedMs);
}

void DurableLog::log(const std::string& event, const std::string& fields) const {
  auto line = "[do-log] {\"event\":" + quote(event) + ",\"nodeId\":" + quote(settings.nodeId) + ",\"nodeEpoch\":\"" +
      std::to_string(nodeEpoch) + "\"" + (fields.empty() ? "" : "," + fields) + "}";
  if (hooks.line) hooks.line(std::move(line));
  else std::cout << line << std::endl;
}

kj::Promise<std::vector<std::filesystem::path>> DurableLog::objectDirectories(std::error_code& code) {
  StartupSlice budget;
  std::vector<std::filesystem::path> directories;
  for (std::filesystem::directory_iterator it(settings.stackDirectory / "do", code), end;
      !code && it != end; it.increment(code)) {
    if (budget.elapsed()) { co_await timer.afterDelay(0 * kj::MILLISECONDS); budget.reset(); }
    const auto status = it->symlink_status(code);
    if (code) break;
    if (std::filesystem::is_directory(status) &&
        isObjectStorageDirectory(it->path().filename().string()))
      directories.push_back(it->path());
  }
  std::sort(directories.begin(), directories.end());
  co_return directories;
}

kj::Promise<void> DurableLog::setNodeEpoch(uint64_t epoch) {
  registeredEpoch = epoch;
  while (epochChanging) co_await epochChange->addBranch();
  // A still newer one may have come while the last rotation ran: this one is then skipped.
  if (epoch == nodeEpoch || stopped || registeredEpoch != epoch) co_return;
  epochChanging = true;
  epochChange.emplace(rotateNodeEpoch(epoch).fork());
  // A caller disconnecting cannot cancel the previous epoch's drain.
  tasks.add(epochChange->addBranch());
  co_await epochChange->addBranch();
}

kj::Promise<void> DurableLog::rotateNodeEpoch(uint64_t epoch) {
  KJ_DEFER(epochChanging = false);
  // Old owner and partner jobs remain ordered even when their callers
  // have gone away. The new registration cannot overtake their writes.
  if (enabled() && epoch && !logWorker) logWorker = std::make_unique<FileWorker>();
  if (logWorker) co_await logWorker->submit([] { return true; });
  nodeEpoch = epoch;
  if (nodeEpochHook) nodeEpochHook(epoch);
  if (!enabled() || !epoch) co_return;
  compactionAllowed();
  if (peerCount() == 0) {
    log("no-peers", "\"warning\":\"this node has no peer to confirm its Durable Object writes: every write waits for "
                    "this machine's own disk, which costs tens of milliseconds\"");
  }
}

std::string DurableLog::bootId() const {
  // Linux names the boot of the running kernel; without a stable boot id,
  // cached databases are never reused. Tests can name their own boot.
  if (const char* given = std::getenv("COWORKERD_BOOT_ID_FOR_TEST"); given != nullptr && *given != '\0') return given;
  try {
    auto value = readFile("/proc/sys/kernel/random/boot_id");
    while (!value.empty() && (value.back() == '\n' || value.back() == '\r')) value.pop_back();
    return value;
  } catch (const kj::Exception&) {
    return {};
  }
}

bool DurableLog::readCacheMarker(std::string& previousBoot, std::string& reason) {
  const auto path = settings.stackDirectory / "do" / "cache.json";
  std::string bytes;
  try {
    bytes = readFile(path);
  } catch (const kj::Exception&) {
    reason = "no marker: this node has not kept Durable Object files here";
    return false;
  }
  try {
    capnp::MallocMessageBuilder message;
    auto value = message.initRoot<capnp::JsonValue>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), value);
    auto reader = value.asReader();
    previousBoot = json::text(reader, "bootId");
    const auto current = bootId();
    if (!current.empty() && current == previousBoot) {
      reason = "the same boot of this machine: only the daemon or a durable process restarted";
      return true;
    }
    reason = current.empty() ? "kernel boot identity unavailable" : "kernel boot changed";
    return false;
  } catch (const kj::Exception&) {
    reason = "the marker does not read as one";
    return false;
  }
}

bool DurableLog::writeCacheMarker(const std::string& boot) {
  const auto directory = settings.stackDirectory / "do";
  std::error_code code;
  std::filesystem::create_directories(directory, code);
  const auto path = directory / "cache.json";
  if (code) return false;
  std::string bytes = "{\"bootId\":" + quote(boot) + ",\"clean\":false" +
      ",\"nodeId\":" + quote(settings.nodeId) + ",\"atUnixMs\":" + std::to_string(realClockUnixMs()) + "}\n";
  return atomicLocalFile(path, bytes, true);
}

kj::Promise<void> DurableLog::start() {
  if (!enabled()) co_return;
  if (startupReady) co_return;
  KJ_REQUIRE(!startupInitializing, "overlapping journal startup");
  startupInitializing = true;
  KJ_DEFER(startupInitializing = false);
  std::error_code code;
  std::string previousBoot;
  diskTrusted = readCacheMarker(previousBoot, startupNote);
  // Keep the previous boot until untrusted database images are gone.
  // The owner and partner journals have their own recovery proofs.
  if (!writeCacheMarker(previousBoot)) {
    ++startupMarkerFailures;
    KJ_FAIL_REQUIRE("failed to persist the cache marker before touching object files");
  }
  if (!diskTrusted) {
    // The machine restarted and nothing says it was clean: with synchronous=OFF the files may hold pages the kernel
    // never wrote, so every object is rebuilt from its replicated history instead.
    uint64_t removed = 0;
    const auto directories = co_await objectDirectories(code);
    StartupSlice cleanup;
    for (const auto& directory : directories) {
      if (code) break;
      for (std::filesystem::directory_iterator entry(directory, code), end;
          !code && entry != end; entry.increment(code)) {
        if (cleanup.elapsed()) { co_await timer.afterDelay(0 * kj::MILLISECONDS); cleanup.reset(); }
        std::filesystem::remove_all(entry->path(), code);
        if (code) break;
        ++removed;
      }
    }
    if (code) {
      ++startupCleanupFailures;
      KJ_FAIL_REQUIRE("untrusted files remain, retaining the previous boot marker", code.message().c_str());
    }
    filesDropped += removed;
    log("cache-dropped", "\"reason\":" + quote(startupNote) + ",\"entries\":" + std::to_string(removed));
    if (!writeCacheMarker(bootId())) {
      ++startupMarkerFailures;
      KJ_FAIL_REQUIRE("failed to persist the cleaned cache's boot marker");
    }
  }
  diskLimitBytes = settings.config.diskBytes;
  if (!diskLimitBytes) {
    auto space = std::filesystem::space(settings.stackDirectory, code);
    diskLimitBytes = code ? (8ull << 30) : space.capacity / 2;
  }
  if (!logWorker) logWorker = std::make_unique<FileWorker>();
  try {
    co_await logWorker->submit([stack = settings.stackDirectory] {
      data::SettlementLinks::expire(stack, data::OwnerFiles::SUPERSEDED);
      return true;
    });
  } catch (const kj::Exception& error) {
    log("owner-archive-cleanup-failed", "\"directory\":" + quote(data::OwnerFiles::SUPERSEDED) +
        ",\"reason\":" + quote(error.getDescription().cStr()));
  }
  co_await sampleDiskUsage();
  try {
    co_await logWorker->submit([stack = settings.stackDirectory] {
      data::SettlementLinks::expire(stack, data::PartnerFiles::SUPERSEDED);
      return true;
    });
  } catch (...) {
    log("partner-archive-cleanup-failed", "\"level\":\"warning\",\"directory\":" +
        quote(data::PartnerFiles::SUPERSEDED));
  }
  startupPeakRssBytes = peakResidentBytes();
  startupReady = true;
  log("started", "\"trusted\":" + std::string(diskTrusted ? "true" : "false") + ",\"reason\":" + quote(startupNote) +
      ",\"diskBytes\":\"" + std::to_string(diskLimitBytes) + "\",\"peers\":" + std::to_string(settings.config.peers));
}

kj::Promise<void> DurableLog::stop() {
  stopped = true;
  compactionReminder = nullptr;
  if (rebuildFileWorkers) rebuildFileWorkers->stop();
  if (epochChanging) co_await epochChange->addBranch();
  // The files reach the disk behind this at the latest with the worker's end.
  if (logWorker) co_await logWorker->submit([] { return true; });
  log("stopped", "");
}

uint64_t DurableLog::recordLimitBytes(const DurableLogConfig& config) {
  // The local FD uses UInt32 lengths. The fragment cap and peer RPC reader
  // are tighter bounds.
  const auto rawLimit = std::min({uint64_t(capnp::ReaderOptions().traversalLimitInWords * sizeof(capnp::word)),
      uint64_t(RECORD_BYTES_LIMIT), config.peerBufferBytes, uint64_t(UINT32_MAX)});
  return rawLimit > RECORD_HEADROOM_BYTES ? rawLimit - RECORD_HEADROOM_BYTES : 0;
}

static bool olderOwner(const Member& member) {
  return member.durableProcesses && !(member.peerCapabilities & PEER_KEEPS_COVERED_FILES);
}

void DurableLog::setMembers(MemberTable members) {
  membership = std::move(members);
  if (!enabled()) return;
  // A clean restart can remove the last old heartbeat for one listing.
  // Remember sightings across local re-registration. Reading the state or
  // running another database's pass must never extend this interval.
  if (std::any_of(membership.members.begin(), membership.members.end(),
      [](const auto& entry) { return olderOwner(entry.second); })) {
    olderOwnerUntil = timer.now() + 600 * kj::SECONDS;
  }
  if (nodeEpoch) compactionAllowed();
}

DurableLog::CompactionWait DurableLog::compactionWait(double now) const {
  const auto& table = members();
  auto self = table.members.find(settings.nodeId);
  // A failed scan withdraws the timestamp immediately. Bound a stalled
  // refresh as well: one listing interval plus one TTL for the scan.
  const bool current = table.compactionListMs >= 0 && now >= table.compactionListMs &&
      now - table.compactionListMs < table.listIntervalMs + 1000.0 * table.grantedTtlSeconds &&
      nodeEpoch && registeredEpoch == nodeEpoch && self != table.members.end() &&
      self->second.epoch == std::to_string(nodeEpoch) && self->second.instance == settings.instance;
  std::string names;
  // Membership already applies store time, TTL, grace and the recovery
  // anchor. A draining owner still counts. Never scan recoveryMembers.
  for (const auto& [id, member]: table.members) {
    if (!olderOwner(member)) continue;
    if (!names.empty()) names += ", ";
    names += id;
  }
  const auto observed = timer.now();
  const bool recent = olderOwnerUntil && observed < *olderOwnerUntil;
  if (current && names.empty() && !recent) return {};
  std::string reason = "Merges and snapshots wait ";
  if (!names.empty()) {
    reason += "for " + names + " (older version)";
  } else if (recent) {
    // Only the displayed estimate uses wall time. The hold uses the monotonic timer.
    auto until = realClockUnixMs() + (*olderOwnerUntil - observed) / kj::MILLISECONDS;
    reason += "until " + std::to_string(until) + " (Unix ms) because an older owner left";
  }
  if (!current) {
    if (!names.empty() || recent) reason += " and ";
    reason += "for a current member list";
    if (!table.unreadableMembers.empty()) reason += " (unreadable records for " + table.unreadableMembers + ")";
  }
  return {reason + ". Small files keep growing and the limit of 65,536 per database still applies.",
      !names.empty() || recent};
}

bool DurableLog::compactionAllowed() {
  if (stopped) return false;
  auto wait = compactionWait(leaseClockMs());
  if (wait.reason.empty()) {
    if (compactionNotice != CompactionNotice::OPEN) {
      compactionReminder = nullptr;
      resumeCompaction();
    }
    return true;
  }
  // Delay only the diagnostic. An older owner appearing during the
  // grace period or after a list-only warning needs an immediate line.
  if (wait.older && compactionNotice != CompactionNotice::OLDER) {
    warnCompaction(wait);
  } else if (compactionNotice == CompactionNotice::OPEN) {
    compactionNotice = CompactionNotice::GRACE;
  } else {
    return false;
  }
  compactionReminder = repeatCompactionWarning().eagerlyEvaluate(nullptr);
  return false;
}

void DurableLog::resumeCompaction() {
  if (compactionNotice != CompactionNotice::GRACE) log("publication-compaction-resumed", "");
  compactionNotice = CompactionNotice::OPEN;
}

void DurableLog::warnCompaction(const CompactionWait& wait) {
  log("publication-compaction-paused", "\"warning\":" + quote(wait.reason));
  compactionNotice = wait.older ? CompactionNotice::OLDER : CompactionNotice::LIST;
}

// One timer per waiting node. Failed listings may never publish another
// table and an idle node may have no open database to call us again.
kj::Promise<void> DurableLog::repeatCompactionWarning() {
  for (;;) {
    co_await timer.afterDelay((compactionNotice == CompactionNotice::GRACE ? 60 : 600) * kj::SECONDS);
    auto wait = compactionWait(leaseClockMs());
    if (wait.reason.empty()) {
      // The ten minutes can end between listings, before the next pass.
      resumeCompaction();
      co_return;
    }
    warnCompaction(wait);
  }
}

uint32_t DurableLog::peerCount() const {
  uint32_t live = 0;
  for (const auto& [id, member] : membership.members) {
    if (id == settings.nodeId || member.state == "draining" || member.durableProcesses == 0) continue;
    ++live;
  }
  return std::min(settings.config.peers, live);
}

void DurableLog::leaseSettled() {
  if (stopped || !lease || !nodeEpoch || !registeredAt(nodeEpoch) || leaseLostEpoch == nodeEpoch) return;
  if (lease->judge(nodeEpoch).verdict != LeaseTracker::Verdict::EXPIRED) return;
  leaseLostEpoch = nodeEpoch;
  ++leaseLosses;
  if (leaseEnded) leaseEnded(nodeEpoch);
}

bool DurableLog::peerAckGateClosedForTest() const {
  if (peerAckGateForTest.empty()) return false;
  std::error_code error;
  return std::filesystem::exists(peerAckGateForTest, error);
}

kj::Promise<void> DurableLog::waitForPeerAckGateForTest() {
  if (!peerAckGateClosedForTest()) co_return;
  ++heldPeerAcksForTest;
  KJ_DEFER(--heldPeerAcksForTest);
  do {
    co_await timer.afterDelay(10 * kj::MILLISECONDS);
  } while (peerAckGateClosedForTest());
}

// Account for both journals and the database cache without delaying
// journal writes. A sample is never authority to discard a file.
kj::Promise<void> DurableLog::sampleDiskUsage() {
  auto inventory = [&] { return hooks.idleImages ? hooks.idleImages() : data::CacheInventory{}; };
  // Preview failures must never leave the FULL check with an old total.
  std::optional<data::CacheSample> preview;
  try {
    preview.emplace(inventory());
  } catch (...) {
    // No inventory for this pass. Still measure every file.
  }
  const bool inventoryReady = preview.has_value();
  auto sample = co_await backgroundValue([root = settings.stackDirectory, cache = std::move(preview)]() mutable {
    uint64_t total = 0;
    auto observe = [&](const auto& file, uint64_t size, bool regular) {
      if (!cache || cache->files.empty()) return;
      try {
        cache->observe(file.path().lexically_relative(root), size, regular);
      } catch (...) {
        cache.reset();  // Never report from a partial measurement.
      }
    };
    for (auto name: {"do", "owner-records", "partner-records"}) {
      const bool database = std::string_view(name) == "do";
      auto directory = root / name;
      if (!std::filesystem::is_directory(std::filesystem::symlink_status(directory))) continue;
      for (auto& file: std::filesystem::recursive_directory_iterator(directory)) {
        bool regular = std::filesystem::is_regular_file(file.symlink_status());
        if (!regular) {
          if (database) observe(file, 0, false);
          continue;
        }
        std::error_code code;
        auto size = file.file_size(code);
        if (code == std::errc::no_such_file_or_directory) continue;
        KJ_REQUIRE(!code, "could not measure a database file", code.message().c_str());
        total += size;
        if (database) observe(file, size, true);
      }
    }
    return std::pair(total, std::move(cache));
  });
  diskUsedBytes = sample.first;
  // Report once per outage, on the log loop and after accounting. A
  // broken log sink must not fail the sample or suppress the next retry.
  auto fault = [&](const char* stage) {
    if (previewFaultLogged) return;
    try {
      log("database-preview-failed", "\"stage\":" + quote(stage));
      previewFaultLogged = true;
    } catch (...) {
      // Retry the diagnostic on the next failed pass.
    }
  };
  if (!sample.second) {
    fault(inventoryReady ? "observe" : "inventory");
    co_return;
  }
  if (sample.second->files.empty()) {
    previewFaultLogged = false;
    co_return;
  }
  try {
    auto now = (timer.now() - kj::origin<kj::TimePoint>()) / kj::MILLISECONDS;
    sample.second->preview(inventory(), now, diskUsedBytes, diskLimitBytes, reportedImages,
        [&](const auto& path, const auto& image, uint64_t age, uint64_t bytes, const char* reason) {
      log("database-would-evict", "\"database\":" + quote(image.database) + ",\"path\":" + quote(path.string()) +
          ",\"term\":\"" + std::to_string(image.term) + "\",\"through\":\"" + std::to_string(image.through) +
          "\",\"idleMs\":" + std::to_string(age) + ",\"reason\":" + quote(reason) +
          ",\"usedBytes\":\"" + std::to_string(diskUsedBytes) + "\",\"diskBytes\":\"" +
          std::to_string(diskLimitBytes) + "\",\"estimatedBytes\":\"" + std::to_string(bytes) + "\"");
    });
    previewFaultLogged = false;
  } catch (...) {
    fault("report");
  }
}

kj::Promise<void> DurableLog::diskUsageLoop() {
  while (!stopped) {
    co_await timer.afterDelay(60 * kj::SECONDS);
    if (stopped) co_return;
    try {
      co_await sampleDiskUsage();
    } catch (const kj::Exception& error) {
      log("disk-usage-failed", "\"error\":" + quote(error.getDescription().cStr()));
    }
  }
}

kj::Promise<void> DurableLog::run() {
  if (!enabled()) co_await kj::Promise<void>(kj::NEVER_DONE);
  tasks.add(diskUsageLoop());
  tasks.add(usageLoop());
  co_await kj::Promise<void>(kj::NEVER_DONE);
}

template <typename Function>
auto DurableLog::runRebuildFileJob(const std::string& objectName, Function work) {
  KJ_REQUIRE(!stopped, "recovery file workers have stopped");
  if (!rebuildFileWorkers)
    rebuildFileWorkers = std::make_unique<RebuildFileWorkers>(settings.config.rebuildConcurrency);
  KJ_REQUIRE(pendingRebuildFiles.insert(objectName).second, "database file job already active");
  auto release = kj::defer([this, objectName] {
    rebuildFileWorkers->cancelQueued(objectName);
    pendingRebuildFiles.erase(objectName);
  });
  // Reject competing live callers. A process replacement can cancel
  // the caller while its file job is still running. Let the successor
  // queue behind that job: RebuildFileWorkers excludes the same name
  // until the old worker has released the file, even on failure.
  auto result = rebuildFileWorkers->submit(objectName, std::move(work)).fork();
  tasks.add(result.addBranch().ignoreResult().catch_([](kj::Exception&&) {}));
  return result.addBranch().attach(kj::mv(release));
}

data::PartnerQueue DurableLog::partnerQueue() {
  KJ_REQUIRE(!stopped && logWorker, "partner queue outside log lifetime");
  return logWorker->partnerQueue();
}

kj::Promise<std::shared_ptr<const data::OwnerInventory>> DurableLog::restoreJournals() {
  KJ_REQUIRE(!stopped && logWorker, "journal recovery before log startup");
  return logWorker->restoreJournals(settings.stackDirectory);
}

kj::Promise<std::shared_ptr<const data::OwnerInventory>> DurableLog::rescanOwners() {
  KJ_REQUIRE(!stopped && logWorker, "owner rescan outside log lifetime");
  return logWorker->rescanOwners(settings.stackDirectory);
}

// The same serialized file worker orders a stream's flushes, coverage
// and retries. Cancelling a mailbox question never cancels queued I/O.
kj::Promise<std::shared_ptr<const data::OwnerFileReply>> DurableLog::ownerFiles(
    std::shared_ptr<const data::OwnerFileJob> job) {
  KJ_REQUIRE(bool(job) && !job->registration.expired() && job->owner.nodeId == settings.nodeId &&
      job->owner.nodeEpoch == nodeEpoch && registeredAt(nodeEpoch) && lease && enabled() &&
      !stopped && logWorker, "unregistered owner file job");
  auto run = [job, lease = lease, root = settings.stackDirectory,
      late = logWorker->late("owner-records")](data::RecordGroup* together) mutable {
    late.together = together;
    // The refusal of a record stands for a broken disk (OwnerLog::append). A lease in doubt must not cause that.
    KJ_REQUIRE(job->appends() ? lease->mine(job->owner.nodeEpoch) :
        lease->judge(job->owner.nodeEpoch).verdict == LeaseTracker::Verdict::HELD, "lost owner before disk dispatch");
    return std::make_shared<const data::OwnerFileReply>(job->run(root, std::move(late)));
  };
  if (job->appends() && job->onlyCopy) {
    return logWorker->submitRecord([run = std::move(run)](data::RecordGroup& group) mutable { return run(&group); });
  }
  auto result = logWorker->submit([run = std::move(run)]() mutable { return run(nullptr); });
  auto cut = std::get_if<data::SelectedOwnerCut>(&job->action);
  if (!cut) return result;
  const auto& saved = cut->receipt();
  auto fields = "\"shard\":" + std::to_string(job->shard) + ",\"term\":" + std::to_string(job->term) +
      ",\"database\":" + quote(data::databasePrefix(job->db)) +
      ",\"first\":" + std::to_string(saved.published + 1) + ",\"last\":" + std::to_string(saved.settled) +
      ",\"proof\":\"line-without-original\"";
  // A caller may leave while the worker still owns the settlement.
  auto logged = result.then([this, fields](std::shared_ptr<const data::OwnerFileReply> reply)
      -> kj::Promise<std::shared_ptr<const data::OwnerFileReply>> {
    if (!reply->archived.empty()) log("owner-settled", fields + ",\"directory\":" + quote(reply->archived));
    return reply;
  }, [this, fields](kj::Exception&& error) -> kj::Promise<std::shared_ptr<const data::OwnerFileReply>> {
    log("owner-settlement-failed", fields + ",\"reason\":" + quote(error.getDescription().cStr()));
    return kj::mv(error);
  }).fork();
  tasks.add(logged.addBranch().ignoreResult().catch_([](kj::Exception&&) {}));
  return logged.addBranch();
}

kj::Promise<std::shared_ptr<const data::OwnerIndexReply>> DurableLog::ownerIndex(
    std::shared_ptr<const data::OwnerIndexJob> job) {
  KJ_REQUIRE(bool(job) && !job->registration.expired() && job->owner.nodeId == settings.nodeId &&
      job->owner.nodeEpoch == nodeEpoch && registeredAt(nodeEpoch) && lease && enabled() &&
      !stopped && logWorker, "unregistered owner inventory");
  return logWorker->submit([job = std::move(job), lease = lease, root = settings.stackDirectory,
                               &names = logWorker->receiptNames]() {
    KJ_REQUIRE(lease->judge(job->owner.nodeEpoch).verdict == LeaseTracker::Verdict::HELD,
        "lost owner before inventory dispatch");
    return std::make_shared<const data::OwnerIndexReply>(data::OwnerIndexReply::run(root, *job, names));
  });
}

kj::Promise<data::DepartureInventory> DurableLog::departureInventory(data::SessionStart start) {
  KJ_REQUIRE(start.current() && start.local.nodeId == settings.nodeId && start.local.nodeEpoch == nodeEpoch &&
      registeredAt(nodeEpoch) && lease && enabled() && !stopped && logWorker, "unregistered departure");
  // Queue behind every admitted owner job, including jobs whose original
  // caller was cancelled. Revisit the files on every attempt.
  return logWorker->submit([start = std::move(start), lease = lease, stack = settings.stackDirectory] {
    KJ_REQUIRE(start.current() && lease->judge(start.local.nodeEpoch).verdict == LeaseTracker::Verdict::HELD,
        "expired departure inventory");
    auto root = kj::newDiskDirectory(KJ_SYSCALL_FD(open(stack.c_str(), O_DIRECTORY | O_CLOEXEC | O_RDONLY)));
    data::DepartureInventory result;
    auto path = kj::Path({"owner-records"});
    if (root->exists(path)) {
      auto dir = root->openSubdir(path, kj::WriteMode::MODIFY);
      result.rosters = data::readDepartureRosters(*dir, start.expected.format);
      result.retained = data::OwnerInventory::departing(stack);
    }
    return result;
  });
}

kj::Promise<void> DurableLog::reclaimOwners(data::SessionStart start, std::string id, data::DeletionBasis basis,
    std::shared_ptr<data::NodeUploadBudget> uploads) {
  KJ_REQUIRE(start.current() && start.local.nodeId == settings.nodeId && start.local.nodeEpoch == nodeEpoch &&
      registeredAt(nodeEpoch) && lease && enabled() && !stopped && logWorker, "inactive departure");
  auto settled = co_await logWorker->submit([start, lease = lease, stack = settings.stackDirectory,
      id = std::move(id), basis, live = bool(uploads), &names = logWorker->receiptNames] {
    KJ_REQUIRE(start.current() && lease->judge(start.local.nodeEpoch).verdict == LeaseTracker::Verdict::HELD,
        "expired namespace reclamation");
    std::vector<data::OwnerEvidence> receipts;
    names.forget();
    data::OwnerInventory::reclaimNamespace(stack, id, basis, live ? &receipts : nullptr);
    return receipts;
  });
  KJ_REQUIRE(start.current() && holdsDataEpoch(start.local.nodeEpoch), "expired namespace settlement");
  if (uploads) for (auto& row: settled) uploads->reclaimed(row);
}

kj::Promise<std::shared_ptr<const data::ReplayReply>> DurableLog::stageDatabase(
    std::shared_ptr<const data::ReplayJob> job,
    std::shared_ptr<const data::WriterOpening> publisher) {
  KJ_REQUIRE(bool(job) && job->current() && job->owner.nodeId == settings.nodeId &&
      job->owner.nodeEpoch == nodeEpoch && registeredAt(nodeEpoch) && lease && enabled(),
      "expired or unrelated database recovery");
  // A term can be revoked within a still live registration. A read-only
  // merge replay must retain the exact opening.
  KJ_REQUIRE(!job->liveMerge || (job->prior && !job->input && !job->staging), "unrelated live merge replay");
  KJ_REQUIRE(job->liveMerge == bool(publisher) &&
      (!publisher || (publisher->db() == job->db && publisher->term() == job->term &&
          publisher->start.local == job->owner && publisher->owns())), "unrelated publication producer");
  auto name = data::databasePrefix(job->db);
  // This replay only reads the bucket. An opening does not wait for it.
  if (job->liveMerge) name = "merge-history:" + name;
  if (!rebuildFileWorkers)
    rebuildFileWorkers = std::make_unique<RebuildFileWorkers>(settings.config.rebuildConcurrency);
  return runRebuildFileJob(name, [job = std::move(job), lease = lease, pool = rebuildFileWorkers.get(),
      root = settings.stackDirectory, config = workerStoreConfig, publisher = std::move(publisher)]() mutable {
    return data::replayDatabase(*job, std::move(config), root, [&] {
      return pool->running() && (!publisher || publisher->owns()) &&
          lease->judge(job->owner.nodeEpoch).verdict == LeaseTracker::Verdict::HELD;
    });
  });
}

// Queue under the physical database name so a new generation cannot
// race an installation abandoned by CONTROL.
kj::Promise<void> DurableLog::prepareWriterImage(
    std::shared_ptr<const data::WriterOpening> opening, std::weak_ptr<const data::IdleClose> idle) {
  auto& owner = opening->start.local;
  KJ_REQUIRE(opening->owns() && owner.nodeId == settings.nodeId && owner.nodeEpoch == nodeEpoch &&
      registeredAt(nodeEpoch) && lease && enabled() && rebuildFileWorkers);
  // Two durable numbers can successively occupy the same process slot.
  // Protect the physical file even while a cancelled install finishes.
  auto name = data::databasePrefix(opening->db());
  if (opening->db().number) {
    auto route = opening->route();
    name = route.objectName + "/" + std::to_string(route.facet);
  }
  return runRebuildFileJob(name, [opening = std::move(opening), lease = lease,
      pool = rebuildFileWorkers.get(), root = settings.stackDirectory, idle] {
    opening->installImage(root, idle, [&] {
      return pool->running() && lease->judge(opening->start.local.nodeEpoch).verdict == LeaseTracker::Verdict::HELD;
    });
    return true;
  }).ignoreResult();
}

// Partner verification uses the same bounded worker pool as first
// open. Cancellation releases the wait but not the active worker slot.
kj::Promise<std::optional<data::PartnerImage>> data::LocalPartner::verifyChain(
    PartnerPosition pos, std::vector<PartnerListedFile> files) {
  return verifyRetained(std::move(pos), 0, std::move(files));
}

kj::Promise<std::optional<data::PartnerImage>> data::LocalPartner::verifyRetained(
    PartnerPosition pos, uint64_t held, std::vector<PartnerListedFile> files) {
  auto auth = active.at(pos.database.object.namespaceId).authority;
  KJ_REQUIRE(current(auth) && log.lease && validTerm(pos.term) &&
      pos.shard == shardOf(pos.database.object.objectId, auth.registration.shards));
  auto tag = "partner/" + databasePrefix(pos.database) + std::to_string(pos.term);
  if (!log.rebuildFileWorkers)
    log.rebuildFileWorkers = std::make_unique<DurableLog::RebuildFileWorkers>(log.settings.config.rebuildConcurrency);
  auto result = co_await log.runRebuildFileJob(tag, [auth, lease = log.lease, pool = log.rebuildFileWorkers.get(),
      pos = std::move(pos), held, files = std::move(files), config = log.workerStoreConfig,
      root = log.settings.stackDirectory]() mutable -> std::optional<PartnerImage> {
    auto live = [&] {
      KJ_REQUIRE(pool->running() && auth.start.current() &&
          lease->judge(auth.start.local.nodeEpoch).verdict == LeaseTracker::Verdict::HELD &&
          !auth.revocations->isNamespaceDeleted(auth.registration.namespaceId), "lost partner prefix authority");
    };
    return readPartnerPrefix(std::move(config), root, pos.database, pos.term, pos.through, files, live, held);
  });
  KJ_REQUIRE(current(auth), "stale partner verification");
  co_return result;
}

void DurableLog::objectFailed(const std::string& namespaceId, const std::string& objectId, uint64_t shardEpoch,
    const std::string& step, const std::string& reason) {
  ++objectFailures;
  log("object-operation-failed", "\"namespaceId\":" + quote(namespaceId) + ",\"objectId\":" + quote(objectId) +
      ",\"shardEpoch\":\"" + std::to_string(shardEpoch) + "\",\"step\":" + quote(step) + ",\"reason\":" + quote(reason));
}

// ---- Durable Object storage per tenant (the durableObjectBytes quota) ----
bool DurableLog::Catalog::active(const std::string& namespaceId) const {
  if (!namespaces) return true;
  const auto found = namespaces->find(namespaceId);
  return found != namespaces->end() && found->second.active();
}

void DurableLog::setCatalog(Catalog applied) {
  catalog = std::move(applied);
}

uint64_t DurableLog::Catalog::quotaBytes(const std::string& tenant) const {
  if (!storageQuotas) return 0;
  const auto found = storageQuotas->find(tenant);
  return found != storageQuotas->end() ? found->second : TenantQuotas{}.durableObjectBytes;
}

uint64_t DurableLog::tenantBytesHere(const std::string& tenant) const {
  return growth->localTenantBytes(tenant);
}

uint64_t DurableLog::tenantBytes(const std::string& tenant) const {
  uint64_t bytes = tenantBytesHere(tenant);
  for (const auto& [nodeId, tenants] : publishedBytes) {
    if (nodeId == settings.nodeId) continue;
    const auto found = tenants.find(tenant);
    if (found != tenants.end()) bytes += std::min(UINT64_MAX - bytes, found->second);
  }
  return bytes;
}

kj::Promise<void> DurableLog::usageLoop() {
  auto interval = std::max<uint32_t>(settings.config.usagePublishMs, 1000) * kj::MILLISECONDS;
  auto next = timer.now();
  bool afterRelease = false;
  for (;;) {
    bool periodic = timer.now() >= next;
    // Arm before taking the snapshot. A release during a PUT or peer GET
    // must wake the same publisher without racing the older snapshot.
    auto wake = kj::newPromiseAndFulfiller<void>();
    usageWake = kj::mv(wake.fulfiller);
    try {
      co_await publishUsage(afterRelease);
      co_await readUsage();
    } catch (const kj::Exception& error) {
      log("usage-failed", "\"error\":" + quote(std::string(error.getDescription().cStr())));
    }
    // An extra publication must not postpone the scheduled peer read.
    if (periodic) next = timer.now() + interval;
    afterRelease = co_await kj::mv(wake.promise).then([] { return true; })
        .exclusiveJoin(timer.atTime(next).then([] { return false; }));
  }
}

kj::Promise<void> DurableLog::publishUsage(bool afterRelease) {
  if (!enabled()) co_return;
  eventLoopTrace::Span build(eventLoopTrace::USAGE_BUILD);
  std::map<std::string, uint64_t> mine;
  for (const auto& [tenant, usage]: growth->tenantUsage()) {
    if (usage.localBytes) mine.emplace(tenant, usage.localBytes);
  }
  build.finish(mine.size());
  std::ostringstream out;
  out << "{\"nodeId\":" << quote(settings.nodeId) << ",\"publishedAtUnixMs\":" << realClockUnixMs() << ",\"tenants\":{";
  bool first = true;
  for (const auto& [tenant, bytes] : mine) {
    out << (first ? "" : ",") << quote(tenant) << ":\"" << bytes << "\"";
    first = false;
  }
  out << "}}\n";
  try {
    co_await store->put(nodeDurableUsageKey(settings.nodeId), out.str());
    ++usagePublishes;
    if (afterRelease) ++releasePublishes;
    lastUsagePublishMs = monotonicTimeMs();
    publishedBytes[settings.nodeId] = std::move(mine);
  } catch (const kj::Exception& error) {
    ++usagePublishFailures;
    log("usage-publish-failed", "\"error\":" + quote(std::string(error.getDescription().cStr())));
  }
}

kj::Promise<void> DurableLog::readUsage() {
  if (!enabled()) co_return;
  // A membership refresh swaps its map while a store read is suspended. Keep this pass's node ids alive.
  std::vector<std::string> nodeIds;
  nodeIds.reserve(membership.members.size());
  for (const auto& [nodeId, member] : membership.members) {
    if (nodeId != settings.nodeId) nodeIds.push_back(nodeId);
  }
  for (const auto& nodeId : nodeIds) {
    try {
      auto answer = co_await store->get(nodeDurableUsageKey(nodeId));
      if (answer.status != 200) continue;
      capnp::MallocMessageBuilder message;
      auto value = message.initRoot<capnp::JsonValue>();
      capnp::JsonCodec().decodeRaw(kj::arrayPtr(answer.bytes.data(), answer.bytes.size()), value);
      auto reader = value.asReader();
      std::map<std::string, uint64_t> theirs;
      if (auto tenants = json::field(reader, "tenants"); tenants.isObject()) {
        for (auto field : tenants.getObject()) {
          if (!field.getValue().isString()) continue;
          theirs[std::string(field.getName().cStr())] = decimal(std::string(field.getValue().getString().cStr()));
        }
      }
      publishedBytes[nodeId] = std::move(theirs);
      ++usageReads;
    } catch (const kj::Exception&) {
      continue;
    }
  }
  lastUsageReadMs = monotonicTimeMs();
}

bool DurableLog::ownerFenced(const std::string& namespaceId, uint32_t shard, uint64_t epoch) const {
  const auto found = ownerFenceThrough.find({namespaceId, shard});
  return epoch && found != ownerFenceThrough.end() && epoch <= found->second;
}

void DurableLog::guardRoot(ObjectResponse accepted, std::function<void()> changed) {
  if (!enabled()) return;
  rootGuard = kj::heap<DurableRootGuard>(*store, timer, std::move(accepted));
  rootGuard->onFence = [changed = std::move(changed)](std::string) { changed(); };
}

void DurableLog::fenceOwner(const std::string& namespaceId, uint32_t shard, uint64_t through,
    const std::string& reason, bool notifyShard) {
  if (!through) return;
  auto& boundary = ownerFenceThrough[{namespaceId, shard}];
  if (through > boundary) {
    boundary = through;
    ++ownerFenceEvents;
    log("owner-fenced", "\"namespaceId\":" + quote(namespaceId) + ",\"shard\":" + std::to_string(shard) +
        ",\"throughShardEpoch\":\"" + std::to_string(through) + "\",\"reason\":" + quote(reason));
  }
  if (notifyShard && ownerFenceHook) ownerFenceHook(namespaceId, shard, boundary);
}

void DurableLog::shardGone(const std::string& namespaceId, uint32_t shard, uint64_t shardEpoch,
    const std::string& reason, uint32_t droppedAlarms) {
  // DurableShards has given the shard up itself: the loss is not reported back to it.
  fenceOwner(namespaceId, shard, shardEpoch, reason, false);
  if (droppedAlarms)
    log("shard-gone", "\"namespaceId\":" + quote(namespaceId) + ",\"shard\":" + std::to_string(shard) +
        ",\"alarms\":" + std::to_string(droppedAlarms) +
            ",\"reason\":" + quote(reason));
}

void DurableLog::reportPartnerSettlement(const data::PartnerPosition& end, uint64_t first,
    const char* proof, bool conflict, const std::string& directory) {
  if (conflict) ++partnerSettlements.conflicts;
  else if (std::string_view(proof) == "original") ++partnerSettlements.original;
  else if (std::string_view(proof) == "cut") ++partnerSettlements.cut;
  else if (std::string_view(proof) == "snapshot") ++partnerSettlements.snapshot;
  else if (std::string_view(proof) == "merge") ++partnerSettlements.merge;
  log(conflict ? "partner-settlement-conflict" : "partner-settled",
      "\"shard\":" + std::to_string(end.shard) + ",\"term\":" + std::to_string(end.term) +
      ",\"database\":" + json::quote(databasePrefix(end.database)) +
      ",\"first\":" + std::to_string(first) + ",\"last\":" + std::to_string(end.through) +
      ",\"proof\":" + json::quote(proof) +
      (directory.empty() ? "" : ",\"directory\":" + json::quote(directory)));
}

std::string DurableLog::json(const std::string& alarms, uint64_t unconfirmed, uint64_t unconfirmedBytes) const {
  std::ostringstream out;
  const auto [activeFiles, queuedFiles] = rebuildFileWorkers ? rebuildFileWorkers->load() : std::pair<size_t, size_t>{};
  out << "{\"enabled\":" << (enabled() ? "true" : "false") << ",\"nodeEpoch\":\"" << nodeEpoch
      << "\",\"ownerFences\":" << ownerFenceEvents
      << ",\"partnerSettlements\":{\"original\":" << partnerSettlements.original
      << ",\"cut\":" << partnerSettlements.cut << ",\"snapshot\":" << partnerSettlements.snapshot << ",\"merge\":" << partnerSettlements.merge
      << ",\"conflicts\":" << partnerSettlements.conflicts << "}"
      << ",\"storeClient\":" << (store ? store->stats().json() : std::string("null"))
      << ",\"compactionWait\":" << quote(enabled() ? compactionWait(leaseClockMs()).reason : "")
      << ",\"storeProcess\":" << objectStoreProcessConnections().json()
      << ",\"localRecovery\":{\"startupReady\":" << ((!enabled() || startupReady) ? "true" : "false")
      << ",\"startupMarkerFailures\":" << startupMarkerFailures << ",\"startupCleanupFailures\":" << startupCleanupFailures << "}"
      << ",\"startup\":{\"peakRssBytes\":\"" << startupPeakRssBytes << "\"}"
      << ",\"peers\":{\"want\":" << peerCount() << ",\"configured\":" << settings.config.peers;
  if (!peerAckGateForTest.empty()) out << ",\"heldAcksForTest\":" << heldPeerAcksForTest;
  out << "},\"confirm\":{\"confirmations\":" << confirmations
      << ",\"failures\":" << confirmFailures
      << ",\"unconfirmed\":" << unconfirmed << ",\"unconfirmedBytes\":\"" << unconfirmedBytes
      << "\",\"meanMs\":" << (confirmations ? confirmMsTotal / double(confirmations) : 0) << ",\"p50Ms\":"
      << percentile(confirmSamples, 0.5) << ",\"p99Ms\":" << percentile(confirmSamples, 0.99)
      << ",\"leaseLosses\":" << leaseLosses
      << "},\"log\":{\"records\":" << recordsTaken << ",\"frames\":" << framesTaken << ",\"bytes\":\"" << bytesTaken
      << "\"},\"checkpoints\":{\"done\":" << checkpoints << "},\"threadedHomeIo\":{\"openSamples\":"
      << threadedHomeOpenSamples << ",\"maxOpenNs\":" << threadedHomeOpenMaxNs
      << ",\"checkpointSamples\":" << threadedHomeCheckpointSamples
      << ",\"maxCheckpointNs\":" << threadedHomeCheckpointMaxNs
      << ",\"maxCheckpointWalBytes\":" << threadedHomeCheckpointMaxWalBytes
      << "},\"objects\":{\"rootInstalls\":" << rootInstalls
      << ",\"activeFileJobs\":" << activeFiles << ",\"queuedFileJobs\":" << queuedFiles
      << "},\"disk\":{\"trusted\":"
      << (diskTrusted ? "true" : "false") << ",\"note\":" << quote(startupNote) << ",\"limitBytes\":\""
      << diskLimitBytes << "\",\"usedBytes\":\"" << diskUsedBytes << "\",\"filesDropped\":" << filesDropped
      << "},\"recovery\":{\"recordLimitRefusals\":" << recordLimitRefusals
      << ",\"objectFailures\":" << objectFailures << "},\"alarms\":" << alarms
      << ",\"storage\":{\"quotaRefusals\":" << quotaRefusals << ",\"publishes\":" << usagePublishes
      << ",\"releasePublishes\":" << releasePublishes
      << ",\"publishFailures\":" << usagePublishFailures << ",\"reads\":" << usageReads
      << ",\"tenants\":[";
  bool first = true;
  {
    auto usage = growth->tenantUsage();
    std::set<std::string> names;
    for (const auto& [tenant, row]: usage) names.insert(tenant);
    for (const auto& [nodeId, tenants] : publishedBytes) {
      for (const auto& [tenant, bytes] : tenants) names.insert(tenant);
    }
    for (const auto& tenant : names) {
      if (!first) out << ",";
      first = false;
      out << "{\"tenant\":" << quote(tenant) << ",\"bytesHere\":\"" << tenantBytesHere(tenant)
          << "\",\"bytes\":\"" << tenantBytes(tenant) << "\",\"quotaBytes\":\""
          << (usage.contains(tenant) ? usage.at(tenant).quotaBytes : catalog.quotaBytes(tenant)) << "\"}";
    }
  }
  out << "]},\"settings\":{\"confirmTimeoutMs\":" << settings.config.confirmTimeoutMs << ",\"recoverTimeoutMs\":"
      << settings.config.recoverTimeoutMs << ",\"recordLimitBytes\":\"" << recordLimitBytes(settings.config)
      << "\",\"objectBytes\":\"" << settings.config.objectBytes
      << "\",\"checkpointBytes\":\"" << settings.config.checkpointBytes << "\",\"rebuildConcurrency\":"
      << settings.config.rebuildConcurrency
      << ",\"residentObjects\":" << settings.config.residentObjects
      << ",\"usagePublishMs\":" << settings.config.usagePublishMs << "}}";
  return out.str();
}

std::string DurableLog::memoryJson(size_t reportedAlarms, size_t scheduledAlarms) const {
  MemoryContainers out;
  out.count("ownerFences", ownerFenceThrough.size());
  out.count("objectAlarms", reportedAlarms);  // Objects whose latest report was an alarm; removed when it is cleared.
  out.count("alarms", scheduledAlarms);  // Removed when cleared/fired or ownership is lost; one per scheduled facet.
  uint64_t tenants = 0;
  for (const auto& [node, values] : publishedBytes) tenants += values.size();
  out.count("publishedBytes", publishedBytes.size());  // One latest usage table per node seen; refreshed at usageReadMs, without a fixed node-id cap.
  out.count("publishedTenants", tenants);  // Latest tenant entries of publishedBytes (values are stored disk usage).
  out.count("confirmSamples", confirmSamples.size(), confirmSamples.capacity() * sizeof(double));  // Capped at 4096.
  return out.json();
}

}  // namespace coworkerd
