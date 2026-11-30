#include "peer-journal.h"
#include "durable-log.h"

#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <cerrno>
#include <future>
#include <set>

#ifdef __linux__
namespace {
std::atomic<bool> failNextDataSync = false;
std::atomic<unsigned> dataSyncCalls = 0;
std::atomic<bool> failNextClose = false;
}
extern "C" int __real_fdatasync(int fd);
extern "C" int __wrap_fdatasync(int fd) {
  ++dataSyncCalls;
  if (failNextDataSync.exchange(false)) {
    errno = EIO;
    return -1;
  }
  return __real_fdatasync(fd);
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

}  // namespace coworkerd
