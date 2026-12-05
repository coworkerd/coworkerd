#include "peer-journal-worker.h"
#include "durable-transaction.h"

#include <algorithm>
#include <condition_variable>
#include <system_error>
#include <thread>
#include <variant>

namespace coworkerd {

class PeerJournalWorker::Impl {
public:
  explicit Impl(Settings settings): settings(std::move(settings)), manualClock(this->settings.initialClockForTest) {
    KJ_REQUIRE(this->settings.recordBytes && this->settings.rotationBytes && this->settings.diskBytes &&
        this->settings.queueBytes && this->settings.queueCalls && this->settings.flushInterval.count() > 0,
        "invalid peer journal worker limits");
    KJ_REQUIRE(this->settings.controlFileBytes < this->settings.diskBytes,
        "the peer journal must reserve space for both data and controls");
    syncThread = std::thread([this] { runSync(); });
    try {
      appendThread = std::thread([this] { runAppend(); });
      if (this->settings.controlFileBytes) controlThread = std::thread([this] { runControls(); });
    } catch (...) {
      if (!appendThread.joinable()) {
        std::lock_guard lock(mutex);
        appendDone = true;
      }
      stop();
      if (appendThread.joinable()) appendThread.join();
      syncThread.join();
      throw;
    }
  }

  ~Impl() {
    stop();
    appendThread.join();
    syncThread.join();
    if (controlThread.joinable()) controlThread.join();
    if (readThread.joinable()) readThread.join();
  }

  kj::Promise<Validation> validate(
      PeerJournalSource source, std::shared_ptr<const std::string> encoded, bool multipart) {
    std::lock_guard lock(mutex);
    auto refusal = checkCredit(clockNow());
    if (!refusal.empty()) return Validation{std::nullopt, std::move(refusal)};
    if (!hasQueueRoom(encoded->size())) return Validation{std::nullopt, "full: peer journal work queue"};
    auto pair = kj::newPromiseAndCrossThreadFulfiller<Validation>();
    queuedBytes += encoded->size();
    ++queuedCalls;
    jobs.emplace_back(ValidateJob{std::move(source), std::move(encoded), multipart, kj::mv(pair.fulfiller)});
    changed.notify_all();
    return kj::mv(pair.promise);
  }

  kj::Promise<Receipt> append(Validated record, Clock::time_point admittedAt) {
    std::lock_guard lock(mutex);
    const auto now = clockNow();
    auto refusal = checkCredit(now);
    if (!refusal.empty()) return Receipt{std::nullopt, std::move(refusal)};
    if (now - admittedAt >= settings.flushInterval) return Receipt{std::nullopt, "full: peer journal sync lag"};
    const auto bytes = record.bytes->size();
    if (bytes > settings.recordBytes) return Receipt{std::nullopt, "a record exceeds the peer journal limit"};
    if (!hasQueueRoom(bytes)) return Receipt{std::nullopt, "full: peer journal work queue"};
    const auto diskCharge = PeerJournalFile::entryBytes(record.source, bytes);
    if (diskCharge > settings.diskBytes - settings.controlFileBytes - reservedBytes) {
      return Receipt{std::nullopt, "full: peer journal disk budget"};
    }
    auto pair = kj::newPromiseAndCrossThreadFulfiller<Receipt>();
    reservedBytes += diskCharge;
    queuedBytes += bytes;
    ++queuedCalls;
    jobs.emplace_back(AppendJob{std::move(record), diskCharge, pendingAppends.insert(admittedAt), kj::mv(pair.fulfiller)});
    changed.notify_all();
    return kj::mv(pair.promise);
  }

  ControlAdmission appendControl(PeerJournalSource source, size_t positions,
      kj::FunctionParam<PeerJournalControl::Operation()> materialize) {
    const auto charge = PeerJournalControlFile::entryBytes(source, positions, settings.recordBytes);
    if (!charge) return {std::nullopt, "invalid or oversized peer journal control"};
    {
      std::lock_guard lock(mutex);
      if (!controlsEnabled()) return {std::nullopt, "peer journal controls are disabled"};
      // Exclusions must still be admissible when the data lane is full or behind on sync.
      if (!initialized || stopping || controlFailed) {
        return {std::nullopt, "full: peer journal control lane is unavailable"};
      }
      if (*charge > settings.controlFileBytes || *charge > settings.queueBytes) {
        return {std::nullopt, "peer journal control cannot fit in the configured file or queue"};
      }
      if (*charge > settings.controlFileBytes - controlReservedBytes - materializingControlBytes) {
        return {std::nullopt, "full: peer journal control file budget"};
      }
      if (controlQueuedCalls >= settings.queueCalls || *charge > settings.queueBytes - controlQueuedBytes) {
        return {std::nullopt, "full: peer journal control queue"};
      }
      // Tentative bytes count against admission without closing the data
      // credit gate until a validated control has been queued.
      materializingControlBytes += *charge;
      controlQueuedBytes += *charge;
      ++controlQueuedCalls;
    }
    bool queued = false;
    KJ_DEFER(if (!queued) {
      std::lock_guard lock(mutex);
      materializingControlBytes -= *charge;
      controlQueuedBytes -= *charge;
      --controlQueuedCalls;
    });
    auto control = std::make_shared<const PeerJournalControl>(PeerJournalControl{std::move(source), materialize()});
    if (PeerJournalControlFile::entryBytes(*control, settings.recordBytes) != charge) {
      return {std::nullopt, "invalid or oversized peer journal control"};
    }
    auto pair = kj::newPromiseAndCrossThreadFulfiller<Receipt>();
    {
      std::lock_guard lock(mutex);
      if (stopping || controlFailed) return {std::nullopt, "full: peer journal control lane is unavailable"};
      controls.push_back({control, *charge, kj::mv(pair.fulfiller)});
      materializingControlBytes -= *charge;
      controlReservedBytes += *charge;
      queued = true;
      changed.notify_all();
    }
    return {kj::mv(pair.promise), {}, std::move(control)};
  }

  bool controlsEnabled() const {
    const auto minimum = PeerJournalControlFile::minimumEntryBytes();
    return settings.controlFileBytes >= minimum && settings.queueBytes >= minimum;
  }

  uint64_t diskByteLimit() const { return settings.diskBytes; }

  Snapshot snapshot() const {
    std::lock_guard lock(mutex);
    const auto now = clockNow();
    const auto oldest = oldestUnsynced();
    return {reservedBytes + controlReservedBytes + materializingControlBytes,
        appendedBytes + controlSyncedBytes, syncedBytes + controlSyncedBytes,
        oldest ? std::chrono::duration_cast<std::chrono::milliseconds>(now - *oldest) : std::chrono::milliseconds(0),
        checkCredit(now), diskFailed || controlFailed || prepareFailed, failedSyncFile, syncedDataGeneration};
  }

  std::string creditRefusal() const {
    std::lock_guard lock(mutex);
    return checkCredit(clockNow());
  }

  kj::Promise<StagedRead> readSynced(
      PeerJournalDataLocation location, PeerJournalSource expected, uint64_t ownerSequence) {
    return enqueueRead<StagedRead>(location, std::move(expected), ownerSequence,
        [location](const PeerJournalFile::Reader& reader, const PeerJournalSource& source,
            uint64_t sequence, const std::shared_ptr<ReadLease>& lease) {
      auto entry = reader.read(location.frame);
      KJ_REQUIRE(entry.source == source && entry.nodeSequence == sequence,
          "peer journal frame identity differs from its receipt", location.generation, location.frame.offset, sequence);
      return StagedRead(lease, std::move(entry));
    });
  }

  kj::Promise<StagedTailRecord> readSyncedTailRecord(PeerJournalDataLocation location, PeerJournalSource expected,
      uint64_t ownerSequence, std::shared_ptr<void> page) {
    KJ_REQUIRE(page != nullptr, "a peer journal tail read needs a page reservation");
    return enqueueRead<StagedTailRecord>(location, std::move(expected), ownerSequence,
        [location, page = std::move(page)](const PeerJournalFile::Reader& reader, const PeerJournalSource& source,
            uint64_t sequence, const std::shared_ptr<ReadLease>& lease) {
      TransactionRecord decoded;
      const auto entry = reader.readRecord(location.frame, decoded);
      KJ_REQUIRE(entry.source == source && entry.nodeSequence == sequence,
          "peer journal frame identity differs from its receipt", location.generation, location.frame.offset, sequence);
      return StagedTailRecord(lease, page, std::move(decoded), entry.encoded.size());
    });
  }

  kj::Promise<bool> compareSyncedRetryChunk(PeerJournalDataLocation location, PeerJournalSource expected,
      uint64_t ownerSequence, uint32_t wireOffset, uint32_t expectedChecksum, std::string encodedChunk) {
    KJ_REQUIRE(!encodedChunk.empty() && encodedChunk.size() <= APPEND_CHUNK_BYTES,
        "peer journal retry piece exceeds the staging bounds");
    return enqueueRead<bool>(location, std::move(expected), ownerSequence,
        [location, wireOffset, expectedChecksum, chunk = std::move(encodedChunk)](
            const PeerJournalFile::Reader& reader, const PeerJournalSource& source, uint64_t sequence,
            const std::shared_ptr<ReadLease>&) {
      return reader.matchesRetryChunk(location.frame, source, sequence, wireOffset, expectedChecksum, chunk);
    });
  }

  Clock::time_point now() const {
    std::lock_guard lock(mutex);
    return clockNow();
  }

  void advanceClockForTest(std::chrono::milliseconds elapsed) {
    std::lock_guard lock(mutex);
    KJ_REQUIRE(manualClock.has_value() && elapsed.count() >= 0, "this journal needs a forward test clock");
    *manualClock += elapsed;
    changed.notify_all();
  }

private:
  template <typename Result, typename Read>
  kj::Promise<Result> enqueueRead(PeerJournalDataLocation location, PeerJournalSource expected,
      uint64_t ownerSequence, Read read) {
    std::lock_guard lock(mutex);
    KJ_REQUIRE(!stopping, "the peer journal is stopping");
    KJ_REQUIRE(location.generation != 0 && location.generation <= syncedDataGeneration,
        "peer journal generation is not covered by a completed sync", location.generation);
    if (!leasedRead.expired()) KJ_FAIL_REQUIRE("full: peer journal read staging is in use");
    auto pair = kj::newPromiseAndCrossThreadFulfiller<Result>();
    auto lease = std::make_shared<ReadLease>();
    if (!readThread.joinable()) {
      try {
        readThread = std::thread([this] { runReads(); });
      } catch (const std::system_error& error) {
        KJ_FAIL_REQUIRE("cannot start peer journal read worker", error.what());
      }
    }
    leasedRead = lease;
    pendingRead.emplace([this, location, expected = std::move(expected), ownerSequence, lease = std::move(lease),
        read = std::optional(std::move(read)), reply = kj::mv(pair.fulfiller)]() mutable {
      auto release = [&] {
        // Drop the incoming piece before admitting another read. A full-frame
        // result has its own reference to the same lease.
        read.reset();
        lease.reset();
      };
      if (!reply->isWaiting()) {
        release();
        return;
      }
      try {
        auto result = [&] {
          const PeerJournalFile::Reader reader(settings.directory / (std::to_string(location.generation) + ".data"),
              settings.recordBytes);
          return (*read)(reader, expected, ownerSequence, lease);
        }();
        release();
        reply->fulfill(std::move(result));
      } catch (kj::Exception& error) {
        release();
        reply->reject(kj::mv(error));
      } catch (const std::exception& error) {
        release();
        reply->reject(KJ_EXCEPTION(FAILED, "peer journal read failed", error.what()));
      } catch (...) {
        release();
        reply->reject(KJ_EXCEPTION(FAILED, "unknown peer journal read failure"));
      }
    });
    changed.notify_all();
    return kj::mv(pair.promise);
  }

  struct ValidateJob {
    PeerJournalSource source;
    std::shared_ptr<const std::string> encoded;
    bool multipart;
    kj::Own<kj::CrossThreadPromiseFulfiller<Validation>> reply;
  };
  struct AppendJob {
    Validated record;
    uint64_t diskCharge;
    std::multiset<Clock::time_point>::iterator admittedAt;
    kj::Own<kj::CrossThreadPromiseFulfiller<Receipt>> reply;
  };
  using Job = std::variant<ValidateJob, AppendJob>;
  struct ControlJob {
    std::shared_ptr<const PeerJournalControl> control;
    uint64_t charge;
    kj::Own<kj::CrossThreadPromiseFulfiller<Receipt>> reply;
  };
  void runReads() {
    std::unique_lock lock(mutex);
    for (;;) {
      changed.wait(lock, [this] { return stopping || pendingRead.has_value(); });
      if (!pendingRead) return;
      auto job = std::move(*pendingRead);
      pendingRead.reset();
      lock.unlock();
      job();
      lock.lock();
    }
  }

  struct DataFile {
    DataFile(const std::filesystem::path& directory, uint64_t generation, uint32_t recordLimit)
        : generation(generation), file(directory / (std::to_string(generation) + ".data"), recordLimit) {}
    const uint64_t generation;
    PeerJournalFile file;
  };
  struct Sealed {
    PeerJournalFile::Closed file;
    uint64_t generation;
    uint64_t through;
    Clock::time_point oldest;
    uint64_t failedCharge;
  };

  // These functions run under the state mutex. No filesystem I/O holds it.
  Clock::time_point clockNow() const { return manualClock ? *manualClock : Clock::now(); }

  std::optional<Clock::time_point> oldestUnsynced() const {
    auto oldest = activeOldest;
    const auto consider = [&](Clock::time_point age) { if (!oldest || age < *oldest) oldest = age; };
    if (sealed) consider(sealed->oldest);
    if (syncingOldest) consider(*syncingOldest);
    if (!pendingAppends.empty()) consider(*pendingAppends.begin());
    return oldest;
  }

  std::string checkCredit(Clock::time_point now) const {
    if (stopping) return "full: peer journal is stopping";
    if (diskFailed) return "full: peer journal disk failure";
    if (controlFailed) return "full: peer journal control failure";
    if (controlsEnabled() && settings.controlFileBytes - controlReservedBytes < PeerJournalControlFile::minimumEntryBytes()) {
      return "full: peer journal control file budget";
    }
    if (prepareFailed) return "full: peer journal file preparation failed";
    if (!initialized) return "full: peer journal is preparing its files";
    if (appendFault || repairPending) return "full: peer journal repair required";
    const auto oldest = oldestUnsynced();
    if (oldest && now - *oldest >= settings.flushInterval) return "full: peer journal sync lag";
    return {};
  }

  bool hasQueueRoom(size_t bytes) const {
    return queuedCalls < settings.queueCalls && bytes <= settings.queueBytes - queuedBytes;
  }

  void stop() {
    {
      std::lock_guard lock(mutex);
      stopping = true;
    }
    changed.notify_all();
  }

  void takePrepared() {
    active = std::move(prepared);
    changed.notify_all();
  }

  void sealActive(bool replace) {
    // Only this lane has ever appended to active. Closing for append transfers
    // the descriptor without a syscall. The next write uses the prepared file.
    auto prior = std::move(active);
    if (replace) takePrepared();
    sealed.emplace(Sealed{std::move(prior->file).closeForAppend(), prior->generation, appendedBytes,
        *activeOldest, failedCharge});
    activeOldest.reset();
    activeBytes = failedCharge = 0;
    changed.notify_all();
  }

  void runAppend() {
    std::unique_lock lock(mutex);
    for (;;) {
      if (!active && prepared && !stopping) takePrepared();
      if (activeOldest && !sealed && !diskFailed) {
        if (appendFault || prepareFailed || (stopping && jobs.empty())) {
          sealActive(false);
        } else if (prepared && clockNow() >= *activeOldest + settings.flushInterval / 2) {
          sealActive(true);
        }
      }
      if (!jobs.empty()) {
        auto job = std::move(jobs.front());
        jobs.pop_front();
        lock.unlock();
        std::visit([this](auto& item) { run(item); }, job);
        lock.lock();
        continue;
      }
      if (stopping && (!activeOldest || diskFailed)) break;
      if (!manualClock && activeOldest && prepared && !sealed && !diskFailed) {
        changed.wait_until(lock, *activeOldest + settings.flushInterval / 2);
      } else {
        changed.wait(lock);
      }
    }
    appendDone = true;
    auto unused = std::move(active);
    changed.notify_all();
    // Descriptor teardown is also off the node loop and outside the state lock.
    lock.unlock();
  }

  void run(ValidateJob& job) {
    Validation result{std::nullopt, "invalid record for this persistent peer stream"};
    TransactionRecord metadata;
    try {
      if (PeerJournalFile::validateRecord(job.source, *job.encoded, settings.recordBytes, job.multipart, metadata) &&
          metadata.record.nodeSeq) {
        std::vector<uint32_t> checksums;
        if (job.encoded->size() > APPEND_CHUNK_BYTES - 4) checksums = peerAppendChunkChecksums(*job.encoded);
        result = {Validated(std::move(job.source), job.encoded, std::move(metadata.record), metadata.part,
            std::move(checksums)), {}};
      }
    } catch (...) {
      result.refusal = "full: peer journal validation failed";
    }
    {
      std::lock_guard lock(mutex);
      queuedBytes -= job.encoded->size();
      --queuedCalls;
    }
    job.reply->fulfill(std::move(result));
  }

  void run(AppendJob& job) {
    Receipt receipt{std::nullopt, {}};
    {
      std::lock_guard lock(mutex);
      receipt.refusal = checkCredit(clockNow());
      if (receipt.refusal.empty() && activeBytes &&
          job.diskCharge > settings.rotationBytes - std::min(settings.rotationBytes, activeBytes)) {
        if (prepared && !sealed) sealActive(true);
        else receipt.refusal = "full: peer journal has no prepared file";
      }
      if (receipt.refusal.empty() && !active) receipt.refusal = "full: peer journal is preparing its first file";
    }
    const bool writeAttempted = receipt.refusal.empty();
    if (writeAttempted) {
      try {
        receipt.position = active->file.appendValidated(job.record.source, *job.record.bytes);
        receipt.dataGeneration = active->generation;
        receipt.retryChunkChecksums = std::move(job.record.retryChunkChecksums);
      } catch (...) {
        receipt.refusal = "full: peer journal append failed";
      }
    }
    {
      std::lock_guard lock(mutex);
      if (writeAttempted) {
        if (!activeOldest || *job.admittedAt < *activeOldest) activeOldest = *job.admittedAt;
        if (receipt.position) {
          activeBytes += job.diskCharge;
          appendedBytes += job.diskCharge;
        } else {
          appendFault = true;
          failedCharge = job.diskCharge;
        }
      } else {
        reservedBytes -= job.diskCharge;
      }
      pendingAppends.erase(job.admittedAt);
      queuedBytes -= job.record.bytes->size();
      --queuedCalls;
      changed.notify_all();
    }
    job.reply->fulfill(std::move(receipt));
  }

  void runSync() {
    try {
      KJ_REQUIRE(std::filesystem::is_empty(settings.directory), "peer journal requires startup recovery",
          settings.directory.c_str());
      for (uint64_t number = 1;;) {
        std::unique_lock lock(mutex);
        const auto shouldPrepare = [this] { return !prepared && !stopping && !prepareFailed; };
        changed.wait(lock, [&] { return appendDone || sealed || shouldPrepare(); });
        if (shouldPrepare()) {
          lock.unlock();
          std::unique_ptr<DataFile> file;
          try {
            KJ_REQUIRE(number != UINT64_MAX, "peer journal file generations exhausted");
            file = std::make_unique<DataFile>(settings.directory, number++, settings.recordBytes);
          } catch (const kj::Exception& error) {
            KJ_LOG(ERROR, "peer journal file preparation failed; restart required",
                settings.directory.c_str(), error.getDescription());
            lock.lock();
            prepareFailed = true;
            changed.notify_all();
            continue;
          }
          lock.lock();
          prepared = std::move(file);
          initialized = initialized || active != nullptr;
          changed.notify_all();
          continue;
        }
        if (!sealed) break;
        auto batch = std::move(*sealed);
        syncingOldest = batch.oldest;
        sealed.reset();
        changed.notify_all();
        lock.unlock();
        if (!sync(batch)) break;
      }
    } catch (const kj::Exception& error) {
      failDisk(error.getDescription().cStr());
    } catch (const std::exception& error) {
      failDisk(error.what());
    } catch (...) {
      failDisk("unknown peer journal sync worker error");
    }
    // This also closes an unused prepared descriptor off the node loop.
    std::unique_ptr<DataFile> unused;
    std::optional<Sealed> unsynced;
    {
      std::lock_guard lock(mutex);
      unused = std::move(prepared);
      if (sealed) unsynced.emplace(std::move(*sealed));
      sealed.reset();
    }
  }

  bool sync(Sealed& batch) {
    for (;;) {
      try {
        batch.file.sync();
      } catch (const kj::Exception& error) {
        if (batch.file.hasSyncFailure()) {
          failDisk(error.getDescription().cStr(), batch.file.filename());
          return false;
        }
        KJ_LOG(ERROR, "peer journal pre-sync repair failed", error.getDescription());
        std::unique_lock lock(mutex);
        repairPending = true;
        if (changed.wait_for(lock, std::chrono::milliseconds(100), [this] { return stopping; })) {
          lock.unlock();
          failDisk("stopped with an unrepaired peer journal file");
          return false;
        }
        continue;
      }
      std::lock_guard lock(mutex);
      syncedBytes = batch.through;
      syncedDataGeneration = batch.generation;
      syncingOldest.reset();
      repairPending = false;
      if (batch.failedCharge) {
        // Sync has also persisted the removal of an empty failed file.
        reservedBytes -= batch.failedCharge;
        appendFault = false;
      }
      changed.notify_all();
      return true;
    }
  }

  void runControls() {
    std::unique_ptr<PeerJournalControlFile> file;
    std::unique_lock lock(mutex);
    for (;;) {
      changed.wait(lock, [this] { return stopping || !controls.empty(); });
      if (controls.empty()) return;
      auto job = std::move(controls.front());
      controls.pop_front();
      const bool attempt = !controlFailed;
      lock.unlock();
      Receipt receipt{std::nullopt, "full: peer journal control failure"};
      if (attempt) {
        try {
          if (!file) file = std::make_unique<PeerJournalControlFile>(settings.directory / "1.control",
              settings.recordBytes, settings.controlFileBytes);
          receipt = {file->appendAndSync(*job.control), {}};
        } catch (...) {
          KJ_LOG(ERROR, "peer journal control write or sync failed; restart required", settings.directory.c_str());
        }
      }
      lock.lock();
      if (receipt.position) controlSyncedBytes += job.charge;
      else if (attempt) controlFailed = true;  // This frame may occupy disk after failure.
      else controlReservedBytes -= job.charge; // No write was attempted for this frame.
      controlQueuedBytes -= job.charge;
      --controlQueuedCalls;
      lock.unlock();
      job.reply->fulfill(std::move(receipt));
      lock.lock();
    }
  }

  void failDisk(const char* reason, const std::string& failedFile = {}) {
    {
      std::lock_guard lock(mutex);
      if (!failedFile.empty()) failedSyncFile = failedFile;
      diskFailed = true;
      changed.notify_all();
    }
    if (failedFile.empty()) {
      KJ_LOG(ERROR, "peer journal worker disk failure; restart required", settings.directory.c_str(), reason);
    } else {
      KJ_LOG(ERROR, "peer journal restart required after sealing a failed sync file",
          settings.directory.c_str(), failedFile.c_str(), reason);
    }
  }

  const Settings settings;
  std::optional<Clock::time_point> manualClock;
  mutable std::mutex mutex;
  std::condition_variable changed;
  std::deque<Job> jobs;
  std::deque<ControlJob> controls;
  std::optional<kj::Function<void()>> pendingRead;
  std::weak_ptr<ReadLease> leasedRead;
  std::multiset<Clock::time_point> pendingAppends;
  std::unique_ptr<DataFile> active, prepared;
  std::optional<Sealed> sealed;
  std::optional<Clock::time_point> activeOldest, syncingOldest;
  uint64_t activeBytes = 0, reservedBytes = 0, appendedBytes = 0, syncedBytes = 0, queuedBytes = 0, failedCharge = 0;
  // The sync lane completes sealed data files in generation order.
  uint64_t syncedDataGeneration = 0;
  size_t queuedCalls = 0;
  uint64_t controlReservedBytes = 0, materializingControlBytes = 0, controlQueuedBytes = 0, controlSyncedBytes = 0;
  size_t controlQueuedCalls = 0;
  bool initialized = false, stopping = false, appendDone = false;
  bool diskFailed = false, prepareFailed = false, appendFault = false, repairPending = false;
  bool controlFailed = false;
  std::string failedSyncFile;
  std::thread syncThread, appendThread, controlThread, readThread;
};

PeerJournalWorker::PeerJournalWorker(Settings settings): impl(std::make_unique<Impl>(std::move(settings))) {}
PeerJournalWorker::~PeerJournalWorker() = default;

kj::Promise<PeerJournalWorker::Validation> PeerJournalWorker::validate(
    PeerJournalSource source, std::shared_ptr<const std::string> encoded, bool multipart) {
  return impl->validate(std::move(source), std::move(encoded), multipart);
}

kj::Promise<PeerJournalWorker::Receipt> PeerJournalWorker::append(Validated record, Clock::time_point admittedAt) {
  return impl->append(std::move(record), admittedAt);
}

kj::Promise<PeerJournalWorker::StagedRead> PeerJournalWorker::readSynced(
    PeerJournalDataLocation location, PeerJournalSource expected, uint64_t ownerSequence) {
  return impl->readSynced(location, std::move(expected), ownerSequence);
}

kj::Promise<PeerJournalWorker::StagedTailRecord> PeerJournalWorker::readSyncedTailRecord(
    PeerJournalDataLocation location, PeerJournalSource expected, uint64_t ownerSequence, std::shared_ptr<void> page) {
  return impl->readSyncedTailRecord(location, std::move(expected), ownerSequence, std::move(page));
}

kj::Promise<bool> PeerJournalWorker::compareSyncedRetryChunk(PeerJournalDataLocation location, PeerJournalSource expected,
    uint64_t ownerSequence, uint32_t wireOffset, uint32_t expectedChecksum, std::string encodedChunk) {
  return impl->compareSyncedRetryChunk(
      location, std::move(expected), ownerSequence, wireOffset, expectedChecksum, std::move(encodedChunk));
}

PeerJournalWorker::ControlAdmission PeerJournalWorker::appendControl(PeerJournalSource source, size_t positions,
    kj::FunctionParam<PeerJournalControl::Operation()> materialize) {
  return impl->appendControl(std::move(source), positions, [&] { return materialize(); });
}

bool PeerJournalWorker::controlsEnabled() const { return impl->controlsEnabled(); }
uint64_t PeerJournalWorker::diskByteLimit() const { return impl->diskByteLimit(); }

PeerJournalWorker::Snapshot PeerJournalWorker::snapshot() const { return impl->snapshot(); }
std::string PeerJournalWorker::creditRefusal() const { return impl->creditRefusal(); }
PeerJournalWorker::Clock::time_point PeerJournalWorker::now() const { return impl->now(); }
void PeerJournalWorker::advanceClockForTest(std::chrono::milliseconds elapsed) { impl->advanceClockForTest(elapsed); }

}  // namespace coworkerd
