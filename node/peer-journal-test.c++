#include "peer-journal.h"
#include "durable-log.h"
#include "peer-journal-worker.h"

#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <sys/resource.h>
#include <sys/uio.h>
#include <sys/wait.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <cerrno>
#include <future>
#include <iterator>
#include <set>
#include <thread>

#ifdef __linux__
namespace {
std::atomic<bool> failNextDataSync = false;
std::atomic<unsigned> dataSyncCalls = 0;
std::atomic<bool> failNextClose = false;
struct IoGate {
  kj::CrossThreadPromiseFulfiller<void>& entered;
  std::shared_future<void> release;
  std::thread::id loop;
  bool offLoop = false;
};
std::atomic<IoGate*> nextWriteGate = nullptr;
std::atomic<IoGate*> nextSyncGate = nullptr;
std::atomic<unsigned> shortWriteSteps = 0;

void enterGate(std::atomic<IoGate*>& next) {
  if (auto* gate = next.exchange(nullptr)) {
    gate->offLoop = std::this_thread::get_id() != gate->loop;
    const bool blocked = gate->offLoop;
    const auto released = gate->release;
    gate->entered.fulfill();
    if (blocked) released.wait();
  }
}
}
extern "C" int __real_fdatasync(int fd);
extern "C" int __wrap_fdatasync(int fd) {
  enterGate(nextSyncGate);
  ++dataSyncCalls;
  if (failNextDataSync.exchange(false)) {
    errno = EIO;
    return -1;
  }
  return __real_fdatasync(fd);
}
extern "C" ssize_t __real_writev(int fd, const struct iovec* iov, int count);
extern "C" ssize_t __wrap_writev(int fd, const struct iovec* iov, int count) {
  enterGate(nextWriteGate);
  if (shortWriteSteps == 2) {
    --shortWriteSteps;
    const iovec shortHeader{iov[0].iov_base, 7};
    return __real_writev(fd, &shortHeader, 1);
  }
  if (shortWriteSteps == 1) {
    --shortWriteSteps;
    errno = EIO;
    return -1;
  }
  return __real_writev(fd, iov, count);
}
extern "C" int __real_close(int fd);
extern "C" int __wrap_close(int fd) {
  const int result = __real_close(fd);
  if (result == 0 && failNextClose.exchange(false)) {
    errno = EIO;
    return -1;
  }
  return result;
}
#endif

namespace coworkerd {
namespace {

constexpr uint32_t RECORD_LIMIT = 1 << 20;
const PeerJournalSource SOURCE{"source-a", 2, "first-process", 3};

std::string encodedRecord(uint64_t ownerEpoch, uint64_t sequence) {
  LogRecord record;
  record.kind = LogRecordKind::RESET;
  record.nodeEpoch = ownerEpoch;
  record.nodeSeq = sequence;
  record.shardEpoch = 1;
  record.objectName = std::string(64, 'a') + "/" + std::string(64, 'b');
  return encodeLogRecord(record);
}

void rejectsInvalidRecords(const std::filesystem::path& path) {
  PeerJournalFile writer(path, RECORD_LIMIT);
  const auto first = writer.append(SOURCE, encodedRecord(SOURCE.nodeEpoch, 1));
  auto corrupt = encodedRecord(SOURCE.nodeEpoch, 2);
  corrupt.back() ^= 1;
  LogRecord seal;
  seal.kind = LogRecordKind::SEAL;
  seal.nodeEpoch = SOURCE.nodeEpoch;
  seal.nodeSeq = 2;
  for (const auto& invalid : {corrupt, encodeLogRecord(seal), encodedRecord(SOURCE.nodeEpoch + 1, 2)}) {
    KJ_REQUIRE(kj::runCatchingExceptions([&] { writer.append(SOURCE, invalid); }) != nullptr);
    KJ_REQUIRE(std::filesystem::file_size(path) == first.end);
  }
  const auto second = writer.append(SOURCE, encodedRecord(SOURCE.nodeEpoch, 2));
  KJ_REQUIRE(second.offset == first.end);
  unsigned entries = 0;
  const auto scan = PeerJournalFile::scan(path, RECORD_LIMIT, [&](PeerJournalFile::Entry&&) { ++entries; });
  KJ_REQUIRE(entries == 2 && scan.through == second.end && scan.end == PeerJournalFile::Scan::End::COMPLETE);
}

void serializesWriters(const std::filesystem::path& path) {
  PeerJournalFile writer(path, RECORD_LIMIT);
  std::array<PeerJournalFile::Position, 16> positions{};
  auto append = [&](unsigned start) {
    for (unsigned i = start; i < start + 8; ++i) positions[i - 1] = writer.append(SOURCE, encodedRecord(SOURCE.nodeEpoch, i));
  };
  auto first = std::async(std::launch::async, append, 1);
  auto second = std::async(std::launch::async, append, 9);
  first.get();
  second.get();
  std::set<uint64_t> sequences;
  const auto scan = PeerJournalFile::scan(path, RECORD_LIMIT, [&](PeerJournalFile::Entry&& entry) {
    const auto sequence = decodeLogRecord(entry.encoded)->nodeSeq;
    KJ_REQUIRE(sequence > 0 && sequence <= positions.size() && sequences.insert(sequence).second);
    const auto& receipt = positions[sequence - 1];
    KJ_REQUIRE(receipt.offset == entry.position.offset && receipt.end == entry.position.end);
  });
  KJ_REQUIRE(sequences.size() == 16 && scan.end == PeerJournalFile::Scan::End::COMPLETE);
}

void survivesProcessKill(const std::filesystem::path& path) {
  int pipe[2];
  KJ_SYSCALL(::pipe(pipe));
  const kj::AutoCloseFd readEnd(pipe[0]);
  kj::AutoCloseFd writeEnd(pipe[1]);
  const auto record = encodedRecord(SOURCE.nodeEpoch, 1);
  pid_t child;
  KJ_SYSCALL(child = ::fork());
  if (child == 0) {
    ::close(readEnd.get());
    try {
      PeerJournalFile writer(path, RECORD_LIMIT);
      writer.append(SOURCE, record);
      // Use a real IPC receipt, then keep the unsynchronized descriptor open
      // until the parent kills this process. No graceful close is involved.
      KJ_SYSCALL(::write(writeEnd.get(), "a", 1));
      ::pause();
    } catch (...) {
      _exit(1);
    }
    _exit(2);
  }
  bool reaped = false;
  KJ_DEFER(if (!reaped) { ::kill(child, SIGKILL); ::waitpid(child, nullptr, 0); });
  writeEnd = nullptr;
  struct pollfd ready{readEnd.get(), POLLIN, 0};
  int result;
  KJ_SYSCALL(result = ::poll(&ready, 1, 5000));
  KJ_REQUIRE(result == 1, "the child never signaled append completion");
  char receipt;
  KJ_REQUIRE(::read(readEnd.get(), &receipt, 1) == 1 && receipt == 'a');
  KJ_SYSCALL(::kill(child, SIGKILL));
  int status;
  KJ_SYSCALL(::waitpid(child, &status, 0));
  reaped = true;
  KJ_REQUIRE(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL);

  unsigned entries = 0;
  const auto scan = PeerJournalFile::scan(path, RECORD_LIMIT, [&](PeerJournalFile::Entry&& entry) {
    KJ_REQUIRE(++entries == 1 && entry.encoded == record && entry.position.offset == 0);
    KJ_REQUIRE(entry.source.nodeId == SOURCE.nodeId && entry.source.nodeEpoch == SOURCE.nodeEpoch &&
        entry.source.instance == SOURCE.instance && entry.source.receiverEpoch == SOURCE.receiverEpoch);
  });
  KJ_REQUIRE(entries == 1 && scan.end == PeerJournalFile::Scan::End::COMPLETE);
}

void checksIncompleteAndCorruptFiles(const std::filesystem::path& directory) {
  const auto firstPath = directory / "first";
  const auto nextPath = directory / "next";
  PeerJournalFile first(firstPath, RECORD_LIMIT);
  PeerJournalFile next(nextPath, RECORD_LIMIT);
  const auto record = encodedRecord(SOURCE.nodeEpoch, 1);
  const auto firstEntry = first.append(SOURCE, record);
  const auto closedEntry = first.append(SOURCE, encodedRecord(SOURCE.nodeEpoch, 2));
  auto closed = std::move(first).closeForAppend();
  KJ_REQUIRE(closedEntry.offset == firstEntry.end);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { first.append(SOURCE, record); }) != nullptr,
      "a file handed to the sync worker no longer accepts appends");
  closed.sync();
  const PeerJournalSource replacement{"source-b", 4, "other-process", 3};
  LogRecord continuation;
  continuation.nodeEpoch = replacement.nodeEpoch;
  continuation.nodeSeq = 1;
  continuation.shardEpoch = 1;
  continuation.pageSize = 512;
  continuation.firstFrame = 1;
  continuation.frames = 1;
  continuation.frameBytes.resize(24 + continuation.pageSize);
  // The journal preserves an individual record even when it leaves the
  // SQLite commit boundary to a later record, as required by #71.
  const auto continued = encodeLogRecord(continuation);
  const auto nextEntry = next.append(replacement, continued);
  KJ_REQUIRE(nextEntry.offset == 0);
  unsigned nextCount = 0;
  const auto nextScan = PeerJournalFile::scan(nextPath, RECORD_LIMIT, [&](PeerJournalFile::Entry&& entry) {
    KJ_REQUIRE(++nextCount == 1 && entry.encoded == continued);
    KJ_REQUIRE(entry.source.nodeId == replacement.nodeId && entry.source.nodeEpoch == replacement.nodeEpoch);
  });
  KJ_REQUIRE(nextCount == 1 && nextScan.through == nextEntry.end &&
      nextScan.end == PeerJournalFile::Scan::End::COMPLETE);

  const auto truncated = directory / "truncated";
  std::filesystem::copy_file(firstPath, truncated);
  std::filesystem::resize_file(truncated, closedEntry.end - 1);
  unsigned visible = 0;
  auto visit = [&](PeerJournalFile::Entry&& entry) {
    KJ_REQUIRE(entry.encoded == record);
    ++visible;
  };
  const auto torn = PeerJournalFile::scan(truncated, RECORD_LIMIT, visit);
  KJ_REQUIRE(torn.end == PeerJournalFile::Scan::End::TORN && torn.through == firstEntry.end && visible == 1);

  auto checkCorruption = [&](const char* name, uint64_t offset) {
    const auto corrupt = directory / name;
    std::filesystem::copy_file(firstPath, corrupt);
    int raw;
    KJ_SYSCALL(raw = ::open(corrupt.c_str(), O_RDWR | O_CLOEXEC));
    const kj::AutoCloseFd fd(raw);
    char byte;
    KJ_REQUIRE(::pread(fd.get(), &byte, 1, offset) == 1);
    byte ^= 1;
    KJ_REQUIRE(::pwrite(fd.get(), &byte, 1, offset) == 1);
    visible = 0;
    const auto bad = PeerJournalFile::scan(corrupt, RECORD_LIMIT, visit);
    KJ_REQUIRE(bad.end == PeerJournalFile::Scan::End::CORRUPT && bad.through == firstEntry.end && visible == 1);
  };
  checkCorruption("length-crc", closedEntry.offset + 5);  // Longer than the file, still within the read limit.
  checkCorruption("identity-crc", closedEntry.offset + 32 + SOURCE.nodeId.size());  // An opaque instance byte.
  checkCorruption("payload-crc", closedEntry.end - 5);  // Last payload byte before its CRC.

  visible = 0;
  const auto oversized = PeerJournalFile::scan(firstPath, record.size() - 1, visit);
  KJ_REQUIRE(oversized.end == PeerJournalFile::Scan::End::RECORD_LIMIT && oversized.through == 0 && visible == 0);
}

void shortWritePreservesCreditedPrefix(const std::filesystem::path& path) {
  const auto firstRecord = encodedRecord(SOURCE.nodeEpoch, 1);
  const auto nextRecord = encodedRecord(SOURCE.nodeEpoch, 2);
  pid_t child;
  KJ_SYSCALL(child = ::fork());
  if (child == 0) {
    try {
      PeerJournalFile writer(path, RECORD_LIMIT);
      const auto first = writer.append(SOURCE, firstRecord);
      struct rlimit original;
      KJ_SYSCALL(::getrlimit(RLIMIT_FSIZE, &original));
      struct rlimit shortLimit{first.end + 64, original.rlim_max};
      KJ_REQUIRE(::signal(SIGXFSZ, SIG_IGN) != SIG_ERR);
      KJ_SYSCALL(::setrlimit(RLIMIT_FSIZE, &shortLimit));
      KJ_REQUIRE(kj::runCatchingExceptions([&] { writer.append(SOURCE, nextRecord); }) != nullptr,
          "a short filesystem write cannot complete the append");
      KJ_SYSCALL(::setrlimit(RLIMIT_FSIZE, &original));
      KJ_REQUIRE(kj::runCatchingExceptions([&] { writer.append(SOURCE, nextRecord); }) != nullptr,
          "a later append cannot follow a torn entry");
      unsigned entries = 0;
      const auto torn = PeerJournalFile::scan(path, RECORD_LIMIT, [&](PeerJournalFile::Entry&& entry) {
        KJ_REQUIRE(++entries == 1 && entry.encoded == firstRecord);
      });
      KJ_REQUIRE(entries == 1 && torn.end == PeerJournalFile::Scan::End::TORN && torn.through == first.end);
      KJ_REQUIRE(std::filesystem::file_size(path) == first.end + 64);

      auto closed = std::move(writer).closeForAppend();
      closed.sync();
    } catch (const kj::Exception& error) {
      KJ_LOG(ERROR, error);
      _exit(1);
    } catch (...) {
      _exit(1);
    }
    _exit(0);
  }
  int status;
  KJ_SYSCALL(::waitpid(child, &status, 0));
  KJ_REQUIRE(WIFEXITED(status) && WEXITSTATUS(status) == 0);
  unsigned entries = 0;
  const auto scan = PeerJournalFile::scan(path, RECORD_LIMIT, [&](PeerJournalFile::Entry&& entry) {
    KJ_REQUIRE(++entries == 1 && entry.encoded == firstRecord);
  });
  KJ_REQUIRE(entries == 1 && scan.end == PeerJournalFile::Scan::End::COMPLETE);
  KJ_REQUIRE(std::filesystem::file_size(path) == scan.through);
}

#ifdef __linux__
void failedSyncIsPermanent(const std::filesystem::path& path) {
  PeerJournalFile writer(path, RECORD_LIMIT);
  const auto record = encodedRecord(SOURCE.nodeEpoch, 1);
  writer.append(SOURCE, record);
  auto closed = std::move(writer).closeForAppend();
  const auto before = dataSyncCalls.load();
  failNextDataSync = true;
  KJ_REQUIRE(kj::runCatchingExceptions([&] { closed.sync(); }) != nullptr && closed.hasSyncFailure());
  KJ_REQUIRE(!failNextDataSync.load() && dataSyncCalls.load() == before + 1);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { closed.sync(); }) != nullptr && closed.hasSyncFailure());
  KJ_REQUIRE(dataSyncCalls.load() == before + 1, "a second kernel sync could mask the writeback failure");
  unsigned entries = 0;
  const auto scan = PeerJournalFile::scan(path, RECORD_LIMIT, [&](PeerJournalFile::Entry&& entry) {
    KJ_REQUIRE(++entries == 1 && entry.encoded == record);
  });
  KJ_REQUIRE(entries == 1 && scan.end == PeerJournalFile::Scan::End::COMPLETE);
}

void closeFailurePreservesSync(const std::filesystem::path& path) {
  const auto record = encodedRecord(SOURCE.nodeEpoch, 1);
  PeerJournalFile writer(path, RECORD_LIMIT);
  const auto receipt = writer.append(SOURCE, record);
  {
    auto closed = std::move(writer).closeForAppend();
    failNextClose = true;  // Directory close after the completed syncs.
    closed.sync();
    KJ_REQUIRE(!failNextClose.load() && !closed.hasSyncFailure());
    failNextClose = true;  // Journal descriptor destruction.
  }
  KJ_REQUIRE(!failNextClose.load());
  unsigned entries = 0;
  const auto scan = PeerJournalFile::scan(path, RECORD_LIMIT, [&](PeerJournalFile::Entry&& entry) {
    KJ_REQUIRE(++entries == 1 && entry.encoded == record);
  });
  KJ_REQUIRE(entries == 1 && scan.through == receipt.end && scan.end == PeerJournalFile::Scan::End::COMPLETE);
}
#endif

}  // namespace

void runPeerJournalTests() {
  auto temp = (std::filesystem::temp_directory_path() / "peer-journal-XXXXXX").string();
  KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
  KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
  const std::filesystem::path directory(temp);
  rejectsInvalidRecords(directory / "invalid");
  serializesWriters(directory / "concurrent");
  survivesProcessKill(directory / "crash");
  checksIncompleteAndCorruptFiles(directory);
  shortWritePreservesCreditedPrefix(directory / "short-write");
#ifdef __linux__
  failedSyncIsPermanent(directory / "sync-error");
  closeFailurePreservesSync(directory / "close-error");
#endif
}

#ifdef __linux__
void runPeerJournalWorkerTests() {
  auto temp = (std::filesystem::temp_directory_path() / "peer-journal-worker-XXXXXX").string();
  KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
  KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
  const std::filesystem::path directory(temp);
  const auto entrySize = PeerJournalFile(directory / "probe", RECORD_LIMIT)
      .append(SOURCE, encodedRecord(SOURCE.nodeEpoch, 1)).end;
  const auto live = directory / "live";
  std::filesystem::create_directory(live);
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  auto until = [&](auto condition) {
    for (unsigned tries = 0; !condition(); ++tries) {
      KJ_REQUIRE(tries < 1000, "peer journal worker did not reach the expected state");
      timer.afterDelay(2 * kj::MILLISECONDS).wait(io.waitScope);
    }
  };
  auto data = [](uint64_t sequence) {
    return std::make_shared<const std::string>(encodedRecord(SOURCE.nodeEpoch, sequence));
  };
  using Clock = PeerJournalWorker::Clock;
  PeerJournalWorker worker({live, RECORD_LIMIT, entrySize, 4 * entrySize, RECORD_LIMIT, 1,
      std::chrono::milliseconds(400)});
  until([&] { return worker.creditRefusal().empty(); });
  auto validate = [&](PeerJournalWorker& target, uint64_t sequence) {
    auto result = target.validate(SOURCE, data(sequence)).wait(io.waitScope);
    KJ_REQUIRE(result.record.has_value() && result.refusal.empty());
    return std::move(*result.record);
  };

  auto writeEntered = kj::newPromiseAndCrossThreadFulfiller<void>();
  std::promise<void> releaseWrite;
  IoGate write{*writeEntered.fulfiller, releaseWrite.get_future().share(), std::this_thread::get_id()};
  KJ_DEFER({ nextWriteGate = nullptr; if (write.release.wait_for(std::chrono::seconds(0)) != std::future_status::ready) releaseWrite.set_value(); });
  auto firstRecord = validate(worker, 1);
  nextWriteGate = &write;
  auto first = worker.append(std::move(firstRecord), Clock::now());
  timer.timeoutAfter(2 * kj::SECONDS, kj::mv(writeEntered.promise)).wait(io.waitScope);
  const auto refusal = worker.validate(SOURCE, data(2)).wait(io.waitScope);
  KJ_REQUIRE(write.offLoop && !first.poll(io.waitScope) && refusal.refusal == "full: peer journal work queue");
  KJ_REQUIRE(worker.snapshot().appendedBytes == 0 && worker.snapshot().reservedBytes == entrySize);
  releaseWrite.set_value();
  KJ_REQUIRE(first.wait(io.waitScope).position.has_value());

  auto syncEntered = kj::newPromiseAndCrossThreadFulfiller<void>();
  std::promise<void> releaseSync;
  IoGate sync{*syncEntered.fulfiller, releaseSync.get_future().share(), std::this_thread::get_id()};
  KJ_DEFER({ nextSyncGate = nullptr; if (sync.release.wait_for(std::chrono::seconds(0)) != std::future_status::ready) releaseSync.set_value(); });
  nextSyncGate = &sync;
  auto second = worker.append(validate(worker, 2), Clock::now());
  timer.timeoutAfter(2 * kj::SECONDS, kj::mv(syncEntered.promise)).wait(io.waitScope);
  KJ_REQUIRE(sync.offLoop && second.wait(io.waitScope).position.has_value());
  auto third = worker.append(validate(worker, 3), Clock::now()).wait(io.waitScope);
  KJ_REQUIRE(third.position.has_value(), third.refusal.c_str());
  auto blocked = worker.append(validate(worker, 4), Clock::now()).wait(io.waitScope);
  KJ_REQUIRE(!blocked.position && blocked.refusal == "full: peer journal has no prepared file");
  KJ_REQUIRE(worker.snapshot().appendedBytes == 3 * entrySize && worker.snapshot().syncedBytes == 0);
  KJ_REQUIRE(worker.snapshot().reservedBytes == 3 * entrySize);

  until([&] { return worker.creditRefusal() == "full: peer journal sync lag"; });
  const auto behind = worker.validate(SOURCE, data(4)).wait(io.waitScope);
  KJ_REQUIRE(behind.refusal == "full: peer journal sync lag" && worker.snapshot().syncedBytes == 0);
  releaseSync.set_value();
  until([&] { return worker.snapshot().syncedBytes == 3 * entrySize; });
  KJ_REQUIRE(worker.creditRefusal().empty());
  KJ_REQUIRE(worker.append(validate(worker, 4), Clock::now()).wait(io.waitScope).position.has_value());
  const auto diskFull = worker.append(validate(worker, 5), Clock::now()).wait(io.waitScope);
  KJ_REQUIRE(!diskFull.position && diskFull.refusal == "full: peer journal disk budget");

  until([&] { return worker.snapshot().syncedBytes == 4 * entrySize; });
  for (unsigned sequence = 1; sequence <= 4; ++sequence) {
    unsigned records = 0;
    const auto scanned = PeerJournalFile::scan(live / (std::to_string(sequence) + ".data"), RECORD_LIMIT,
        [&](PeerJournalFile::Entry&& entry) { KJ_REQUIRE(++records == 1 && entry.encoded == *data(sequence)); });
    KJ_REQUIRE(scanned.end == PeerJournalFile::Scan::End::COMPLETE && records == 1);
  }

  const auto repair = directory / "short-write";
  std::filesystem::create_directory(repair);
  PeerJournalWorker repaired({repair, RECORD_LIMIT, 4 * entrySize, 4 * entrySize, RECORD_LIMIT, 1,
      std::chrono::milliseconds(1000)});
  until([&] { return repaired.creditRefusal().empty(); });
  KJ_REQUIRE(repaired.append(validate(repaired, 1), Clock::now()).wait(io.waitScope).position.has_value());
  auto repairEntered = kj::newPromiseAndCrossThreadFulfiller<void>();
  std::promise<void> releaseRepair;
  IoGate repairGate{*repairEntered.fulfiller, releaseRepair.get_future().share(), std::this_thread::get_id()};
  KJ_DEFER({
    nextSyncGate = nullptr;
    shortWriteSteps = 0;
    if (repairGate.release.wait_for(std::chrono::seconds(0)) != std::future_status::ready) releaseRepair.set_value();
  });
  nextSyncGate = &repairGate;
  shortWriteSteps = 2;
  const auto failedWrite = repaired.append(validate(repaired, 2), Clock::now()).wait(io.waitScope);
  timer.timeoutAfter(2 * kj::SECONDS, kj::mv(repairEntered.promise)).wait(io.waitScope);
  KJ_REQUIRE(!failedWrite.position && failedWrite.refusal == "full: peer journal append failed" && shortWriteSteps == 0);
  KJ_REQUIRE(repaired.creditRefusal() == "full: peer journal repair required");
  KJ_REQUIRE(repaired.snapshot().syncedBytes == 0 && std::filesystem::file_size(repair / "1.data") == entrySize);
  releaseRepair.set_value();
  until([&] { return repaired.snapshot().syncedBytes == entrySize && repaired.creditRefusal().empty(); });
  KJ_REQUIRE(repaired.snapshot().reservedBytes == entrySize);
  const auto successor = repaired.append(validate(repaired, 3), Clock::now()).wait(io.waitScope);
  KJ_REQUIRE(successor.position.has_value() && successor.position->offset == 0);
  until([&] { return repaired.snapshot().syncedBytes == 2 * entrySize; });

  const auto emptyRepairs = directory / "empty-repairs";
  std::filesystem::create_directory(emptyRepairs);
  PeerJournalWorker emptyFiles({emptyRepairs, RECORD_LIMIT, entrySize, entrySize, RECORD_LIMIT, 1,
      std::chrono::milliseconds(150)});
  until([&] { return emptyFiles.creditRefusal().empty(); });
  for (unsigned attempt = 1; attempt <= 24; ++attempt) {
    auto record = validate(emptyFiles, 1);
    shortWriteSteps = 2;
    const auto failed = emptyFiles.append(std::move(record), Clock::now()).wait(io.waitScope);
    KJ_REQUIRE(!failed.position && failed.refusal == "full: peer journal append failed" && shortWriteSteps == 0);
    until([&] { return emptyFiles.creditRefusal().empty(); });
    const auto snapshot = emptyFiles.snapshot();
    KJ_REQUIRE(snapshot.reservedBytes == 0 && snapshot.appendedBytes == 0 && snapshot.syncedBytes == 0);
    const auto entries = std::distance(std::filesystem::directory_iterator(emptyRepairs),
        std::filesystem::directory_iterator());
    KJ_REQUIRE(entries <= 2, "only the active and prepared files may remain", attempt, entries);
    KJ_REQUIRE(!std::filesystem::exists(emptyRepairs / (std::to_string(attempt) + ".data")),
        "a repaired first-write failure left its empty file behind", attempt);
  }
  const auto afterFaults = emptyFiles.append(validate(emptyFiles, 1), Clock::now()).wait(io.waitScope);
  KJ_REQUIRE(afterFaults.position.has_value() && afterFaults.position->offset == 0);
  until([&] { return emptyFiles.snapshot().syncedBytes == entrySize; });

  const auto emptySyncFailure = directory / "empty-sync-failure";
  std::filesystem::create_directory(emptySyncFailure);
  PeerJournalWorker emptyBadDisk({emptySyncFailure, RECORD_LIMIT, entrySize, entrySize, RECORD_LIMIT, 1,
      std::chrono::milliseconds(150)});
  until([&] { return emptyBadDisk.creditRefusal().empty(); });
  auto badFirst = validate(emptyBadDisk, 1);
  failNextDataSync = true;
  shortWriteSteps = 2;
  const auto rejectedFirst = emptyBadDisk.append(std::move(badFirst), Clock::now()).wait(io.waitScope);
  KJ_REQUIRE(!rejectedFirst.position && shortWriteSteps == 0);
  until([&] { return emptyBadDisk.creditRefusal() == "full: peer journal disk failure"; });
  const auto failedCleanup = emptyBadDisk.snapshot();
  KJ_REQUIRE(failedCleanup.reservedBytes == entrySize && failedCleanup.syncedBytes == 0 && !failNextDataSync.load());
  KJ_REQUIRE(std::filesystem::is_regular_file(emptySyncFailure / "1.data"));

  const auto changedEntry = directory / "changed-entry";
  std::filesystem::create_directory(changedEntry);
  PeerJournalWorker replacedFile({changedEntry, RECORD_LIMIT, entrySize, entrySize, RECORD_LIMIT, 1,
      std::chrono::milliseconds(150)});
  until([&] { return replacedFile.creditRefusal().empty(); });
  auto removeEntered = kj::newPromiseAndCrossThreadFulfiller<void>();
  std::promise<void> releaseRemove;
  IoGate removeGate{*removeEntered.fulfiller, releaseRemove.get_future().share(), std::this_thread::get_id()};
  KJ_DEFER({
    nextSyncGate = nullptr;
    if (removeGate.release.wait_for(std::chrono::seconds(0)) != std::future_status::ready) releaseRemove.set_value();
  });
  auto replacedFirst = validate(replacedFile, 1);
  nextSyncGate = &removeGate;
  shortWriteSteps = 2;
  KJ_REQUIRE(!replacedFile.append(std::move(replacedFirst), Clock::now()).wait(io.waitScope).position);
  timer.timeoutAfter(2 * kj::SECONDS, kj::mv(removeEntered.promise)).wait(io.waitScope);
  const auto filename = changedEntry / "1.data";
  std::filesystem::rename(filename, changedEntry / "original");
  PeerJournalFile(filename, RECORD_LIMIT).append(SOURCE, *data(2));
  releaseRemove.set_value();
  until([&] { return replacedFile.creditRefusal() == "full: peer journal disk failure"; });
  KJ_REQUIRE(replacedFile.snapshot().reservedBytes == entrySize);
  unsigned replacementRecords = 0;
  const auto replacement = PeerJournalFile::scan(filename, RECORD_LIMIT,
      [&](PeerJournalFile::Entry&& entry) { KJ_REQUIRE(++replacementRecords == 1 && entry.encoded == *data(2)); });
  KJ_REQUIRE(replacementRecords == 1 && replacement.end == PeerJournalFile::Scan::End::COMPLETE);

  const auto failing = directory / "sync-failure";
  std::filesystem::create_directory(failing);
  PeerJournalWorker badDisk({failing, RECORD_LIMIT, entrySize, 4 * entrySize, RECORD_LIMIT, 1,
      std::chrono::milliseconds(50)});
  until([&] { return badDisk.creditRefusal().empty(); });
  failNextDataSync = true;
  KJ_REQUIRE(badDisk.append(validate(badDisk, 1), Clock::now()).wait(io.waitScope).position.has_value());
  until([&] { return badDisk.creditRefusal() == "full: peer journal disk failure"; });
  KJ_REQUIRE(badDisk.snapshot().syncedBytes == 0 && !failNextDataSync.load());
  unsigned retained = 0;
  const auto scanned = PeerJournalFile::scan(failing / "1.data", RECORD_LIMIT,
      [&](PeerJournalFile::Entry&& entry) { KJ_REQUIRE(++retained == 1 && entry.encoded == *data(1)); });
  KJ_REQUIRE(retained == 1 && scanned.end == PeerJournalFile::Scan::End::COMPLETE);
}
#endif

}  // namespace coworkerd
