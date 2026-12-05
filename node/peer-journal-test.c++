#include "peer-journal.h"
#include "durable-log.h"
#include "durable-tail-rpc.h"
#include "durable-transaction.h"
#include "peer-journal-worker.h"
#include "peer-liveness.h"
#include "durable-shards.h"
#include "rpc-clock.h"
#include "support.h"

#include <kj/timer.h>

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
#include <initializer_list>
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
  std::atomic<bool> offLoop = false;
};
std::atomic<IoGate*> nextWriteGate = nullptr;
std::atomic<IoGate*> nextSyncGate = nullptr;
std::atomic<IoGate*> nextReadGate = nullptr;
std::atomic<unsigned> shortWriteSteps = 0;
thread_local size_t* observedReadBytes = nullptr;

void enterGate(std::atomic<IoGate*>& next) {
  if (auto* gate = next.exchange(nullptr)) {
    gate->offLoop = std::this_thread::get_id() != gate->loop;
    const bool blocked = gate->offLoop.load();
    const auto released = gate->release;
    gate->entered.fulfill();
    if (blocked) released.wait();
  }
}

struct PausedIo {
  explicit PausedIo(std::atomic<IoGate*>& slot): slot(slot) { slot = &gate; }
  ~PausedIo() {
    auto* armed = &gate;
    slot.compare_exchange_strong(armed, nullptr);
    resume();
  }
  void resume() {
    if (released) return;
    released = true;
    permission.set_value();
  }
  void wait(kj::Timer& timer, kj::WaitScope& scope) {
    timer.timeoutAfter(30 * kj::SECONDS, kj::mv(entered.promise)).wait(scope);
    KJ_REQUIRE(gate.offLoop.load());
  }
  std::atomic<IoGate*>& slot;
  kj::PromiseCrossThreadFulfillerPair<void> entered = kj::newPromiseAndCrossThreadFulfiller<void>();
  std::promise<void> permission;
  IoGate gate{*entered.fulfiller, permission.get_future().share(), std::this_thread::get_id()};
  bool released = false;
};
}
extern "C" ssize_t __real_pread(int fd, void* buffer, size_t count, off_t offset);
extern "C" ssize_t __wrap_pread(int fd, void* buffer, size_t count, off_t offset) {
  enterGate(nextReadGate);
  const auto read = __real_pread(fd, buffer, count, offset);
  if (observedReadBytes && read > 0) *observedReadBytes += size_t(read);
  return read;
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

#ifdef __linux__
class HeldTailRpcFixture final: public v1::rpc::PeerServer::Server {
public:
  HeldTailRpcFixture(DurableLog& log, MembershipView& member, PeerReceiveLiveness* liveness = nullptr)
      : log(log), member(member), liveness(liveness) {}

  kj::Promise<void> fetchDurableTail(FetchDurableTailContext context) override {
    return serveDurableTail(log, kj::mv(context),
        [this](const std::string& destination) { return member.heldEpochs.contains(destination); });
  }

  kj::Promise<void> keepAlive(KeepAliveContext) override {
    if (liveness != nullptr) liveness->receivedPing();
    return kj::READY_NOW;
  }

private:
  DurableLog& log;
  MembershipView& member;
  PeerReceiveLiveness* liveness;
};

class PauseTailReply final: public kj::AsyncIoStream {
public:
  explicit PauseTailReply(kj::AsyncIoStream& stream): stream(stream) {}

  void arm(size_t minimum) { minBytes = minimum; }
  kj::Promise<void> whenPaused() { return kj::mv(entered.promise); }
  void resume() { released.fulfiller->fulfill(); }
  size_t pausedBytes() const { return bytes; }

  kj::Promise<size_t> tryRead(void* buffer, size_t minimum, size_t maximum) override {
    return stream.tryRead(buffer, minimum, maximum);
  }
  kj::Promise<void> write(kj::ArrayPtr<const kj::byte> data) override {
    co_await pause(data.size());
    co_await stream.write(data);
  }
  kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>> pieces) override {
    size_t total = 0;
    for (const auto piece : pieces) total += piece.size();
    co_await pause(total);
    co_await stream.write(pieces);
  }
  kj::Promise<void> whenWriteDisconnected() override { return stream.whenWriteDisconnected(); }
  void shutdownWrite() override { stream.shutdownWrite(); }
  void abortRead() override { stream.abortRead(); }

private:
  kj::Promise<void> pause(size_t size) {
    if (bytes != 0 || size < minBytes) return kj::READY_NOW;
    bytes = size;
    entered.fulfiller->fulfill();
    return kj::mv(released.promise);
  }

  kj::AsyncIoStream& stream;
  size_t minBytes = kj::maxValue;
  size_t bytes = 0;
  kj::PromiseFulfillerPair<void> entered = kj::newPromiseAndFulfiller<void>();
  kj::PromiseFulfillerPair<void> released = kj::newPromiseAndFulfiller<void>();
};
#endif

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

void killAfterReceipt(kj::FunctionParam<void(int)> write) {
  int pipe[2];
  KJ_SYSCALL(::pipe(pipe));
  const kj::AutoCloseFd readEnd(pipe[0]);
  kj::AutoCloseFd writeEnd(pipe[1]);
  pid_t child;
  KJ_SYSCALL(child = ::fork());
  if (child == 0) {
    ::close(readEnd.get());
    try {
      write(writeEnd.get());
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
  KJ_REQUIRE(result == 1, "the child never signaled journal completion");
  char receipt;
  KJ_REQUIRE(::read(readEnd.get(), &receipt, 1) == 1 && receipt == 'a');
  KJ_SYSCALL(::kill(child, SIGKILL));
  int status;
  KJ_SYSCALL(::waitpid(child, &status, 0));
  reaped = true;
  KJ_REQUIRE(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL);
}

void survivesProcessKill(const std::filesystem::path& path) {
  const auto record = encodedRecord(SOURCE.nodeEpoch, 1);
  killAfterReceipt([&](int receipt) {
    PeerJournalFile writer(path, RECORD_LIMIT);
    writer.append(SOURCE, record);
    // Keep the unsynchronized descriptor open until the parent kills this process.
    KJ_SYSCALL(::write(receipt, "a", 1));
    ::pause();
  });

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

void readsPinnedJournalFrame(const std::filesystem::path& directory) {
  const auto path = directory / "indexed.data";
  const auto firstRecord = encodedRecord(SOURCE.nodeEpoch, 1);
  const auto secondRecord = encodedRecord(SOURCE.nodeEpoch, 2);
  PeerJournalFile::Position first, second;
  auto laterSource = SOURCE;
  ++laterSource.receiverEpoch;
  {
    PeerJournalFile writer(path, RECORD_LIMIT);
    first = writer.append(SOURCE, firstRecord);
    second = writer.append(laterSource, secondRecord);
  }
  const PeerJournalFile::Reader pinned(path, RECORD_LIMIT);
  const auto read = pinned.read(second);
  KJ_REQUIRE(second.offset != 0 && read.position.offset == second.offset && read.position.end == second.end);
  KJ_REQUIRE(read.source.nodeId == SOURCE.nodeId && read.source.nodeEpoch == SOURCE.nodeEpoch &&
      read.source.instance == SOURCE.instance && read.source.receiverEpoch == laterSource.receiverEpoch);
  KJ_REQUIRE(read.encoded == secondRecord && pinned.read(first).encoded == firstRecord);
  for (const PeerJournalFile::Position invalid : {
         PeerJournalFile::Position{first.offset + 1, first.end},
         PeerJournalFile::Position{first.offset, first.end - 1},
         PeerJournalFile::Position{first.offset, first.end + 1},
         PeerJournalFile::Position{second.offset, second.end + 1}}) {
    KJ_REQUIRE(kj::runCatchingExceptions([&] { pinned.read(invalid); }) != nullptr);
  }
  const PeerJournalFile::Reader small(path, firstRecord.size() - 1);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { small.read(first); }) != nullptr);

  const auto retired = directory / "indexed-retired.data";
  std::filesystem::rename(path, retired);
  const auto replacementRecord = encodedRecord(SOURCE.nodeEpoch, 3);
  {
    PeerJournalFile writer(path, RECORD_LIMIT);
    writer.append(SOURCE, replacementRecord);
  }
  KJ_REQUIRE(PeerJournalFile::Reader(path, RECORD_LIMIT).read(first).encoded == replacementRecord);
  KJ_REQUIRE(pinned.read(first).encoded == firstRecord && pinned.read(second).encoded == secondRecord);
  const auto flipByte = [&](uint64_t offset) {
    int raw;
    KJ_SYSCALL(raw = ::open(retired.c_str(), O_RDWR | O_CLOEXEC));
    const kj::AutoCloseFd fd(raw);
    char byte;
    KJ_REQUIRE(::pread(fd.get(), &byte, 1, offset) == 1);
    byte ^= 1;
    KJ_REQUIRE(::pwrite(fd.get(), &byte, 1, offset) == 1);
  };
  flipByte(first.end - 1);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { pinned.read(first); }) != nullptr);
  KJ_REQUIRE(pinned.read(second).encoded == secondRecord);
  flipByte(first.end - 1);
  flipByte(second.end - 1);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { pinned.read(second); }) != nullptr);
  KJ_REQUIRE(pinned.read(first).encoded == firstRecord);
  std::filesystem::resize_file(retired, first.end - 1);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { pinned.read(first); }) != nullptr);
}

std::string encodedRetryRecord(uint64_t sequence) {
  LogRecord record;
  record.kind = LogRecordKind::FRAMES;
  record.nodeEpoch = SOURCE.nodeEpoch;
  record.nodeSeq = sequence;
  record.objectName = "objects/fragmented-record";
  record.firstFrame = 1;
  record.frames = 1024;
  record.pageSize = 8192;
  record.frameBytes.resize(record.frames * (24 + record.pageSize), 'w');
  return encodeLogRecord(record);
}

void comparesBoundedRetryChunks(const std::filesystem::path& path) {
  constexpr uint32_t limit = 3 * APPEND_CHUNK_BYTES;
  constexpr uint64_t sequence = 12;
  const auto encoded = encodedRetryRecord(sequence);
  constexpr size_t lengthBytes = 4;
  KJ_REQUIRE(encoded.size() + lengthBytes > 2 * APPEND_CHUNK_BYTES && encoded.size() < limit);
  PeerJournalFile::Position position;
  {
    PeerJournalFile writer(path, limit);
    writer.append(SOURCE, encodedRecord(SOURCE.nodeEpoch, 1));
    position = writer.append(SOURCE, encoded);
  }
  const auto piece = [&](uint32_t wireOffset) {
    const auto prefix = wireOffset == 0 ? lengthBytes : 0;
    return std::string_view(encoded).substr(wireOffset + prefix - lengthBytes, APPEND_CHUNK_BYTES - prefix);
  };
  const PeerJournalFile::Reader reader(path, limit);
  const auto matches = [&](uint32_t wireOffset) {
    const auto chunk = piece(wireOffset);
#ifdef __linux__
    size_t bytesRead = 0;
    observedReadBytes = &bytesRead;
    KJ_DEFER(observedReadBytes = nullptr);
#endif
    const bool exact = reader.matchesRetryChunk(position, SOURCE, sequence, wireOffset, crc32c(chunk), chunk);
#ifdef __linux__
    KJ_REQUIRE(bytesRead >= chunk.size() && bytesRead <= chunk.size() + 256,
        "read one selected chunk and its small identity prefix", bytesRead, chunk.size());
#endif
    return exact;
  };
  const uint32_t middle = APPEND_CHUNK_BYTES;
  const uint32_t final = 2 * APPEND_CHUNK_BYTES;
  KJ_REQUIRE(matches(0) && matches(middle) && matches(final));
  const auto tail = piece(final);
  auto changed = std::string(tail);
  changed.back() ^= 1;
  auto otherReceiver = SOURCE;
  ++otherReceiver.receiverEpoch;
  KJ_REQUIRE(!reader.matchesRetryChunk(position, SOURCE, sequence, final, crc32c(tail), changed));
  KJ_REQUIRE(!reader.matchesRetryChunk(position, SOURCE, sequence, final, crc32c(tail), tail.substr(1)));
  KJ_REQUIRE(!reader.matchesRetryChunk(position, SOURCE, sequence, final + 1, crc32c(tail), tail));
  KJ_REQUIRE(kj::runCatchingExceptions([&] {
    reader.matchesRetryChunk(position, otherReceiver, sequence, final, crc32c(tail), tail);
  }) != nullptr);
  KJ_REQUIRE(kj::runCatchingExceptions([&] {
    reader.matchesRetryChunk(position, SOURCE, sequence + 1, final, crc32c(tail), tail);
  }) != nullptr);
  KJ_REQUIRE(kj::runCatchingExceptions([&] {
    reader.matchesRetryChunk({position.offset, position.end - 1}, SOURCE, sequence, final, crc32c(tail), tail);
  }) != nullptr);
  int raw;
  KJ_SYSCALL(raw = ::open(path.c_str(), O_RDWR | O_CLOEXEC));
  const kj::AutoCloseFd fd(raw);
  const auto byte = changed.back();
  KJ_REQUIRE(::pwrite(fd.get(), &byte, 1, position.end - 1) == 1);
  KJ_REQUIRE(matches(middle));
  KJ_REQUIRE(kj::runCatchingExceptions([&] { matches(final); }) != nullptr);
  std::filesystem::resize_file(path, position.end - 1);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { matches(final); }) != nullptr);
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

using Trim = PeerJournalControl::Trim;
using Drop = PeerJournalControl::Drop;
using DropGroup = PeerJournalControl::DropGroup;
using JournalEnd = PeerJournalFile::Scan::End;

void checksJournalIdentity(const std::filesystem::path& directory) {
  using Identity = PeerJournalIdentity;
  const std::string stackId(64, 'a');
  const auto bind = [&](const std::filesystem::path& path) { return Identity::load(path, SOURCE.nodeId, stackId); };
  const auto create = [&](const std::filesystem::path& path) { return Identity::create(path, SOURCE.nodeId, stackId); };
  const auto live = directory / "bound-journal";
  KJ_REQUIRE(!bind(live).has_value());
  const auto id = create(live);
  KJ_REQUIRE(id.size() == 32 && std::filesystem::is_empty(live / "files"));
  {
    PeerJournalFile file(live / "files/1.data", RECORD_LIMIT);
    file.append(SOURCE, encodedRecord(SOURCE.nodeEpoch, 1));
  }
  KJ_REQUIRE(bind(live) == id);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { create(live); }) != nullptr);
  KJ_REQUIRE(bind(live) == id && std::filesystem::file_size(live / "files/1.data") > 0);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { Identity::load(live, "source-b", stackId); }) != nullptr);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { Identity::load(live, SOURCE.nodeId, std::string(64, 'b')); }) != nullptr);

  const auto replacement = directory / "new-journal";
  const auto replacementId = create(replacement);
  KJ_REQUIRE(replacementId != id && bind(replacement) == replacementId);
  const auto swapped = directory / "journal-symlink";
  std::filesystem::create_directory_symlink(live, swapped);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { bind(swapped); }) != nullptr);

  const auto marker = replacement / "identity";
  {
    int raw;
    KJ_SYSCALL(raw = ::open(marker.c_str(), O_RDWR | O_CLOEXEC));
    const kj::AutoCloseFd fd(raw);
    // Replace one valid hex digit immediately before the checksum.
    const auto offset = std::filesystem::file_size(marker) - 5;
    char digit;
    KJ_REQUIRE(::pread(fd.get(), &digit, 1, offset) == 1);
    digit = digit == 'a' ? 'b' : 'a';
    KJ_REQUIRE(::pwrite(fd.get(), &digit, 1, offset) == 1);
  }
  KJ_REQUIRE(kj::runCatchingExceptions([&] { bind(replacement); }) != nullptr);
  KJ_REQUIRE(std::filesystem::remove(marker));
  KJ_REQUIRE(kj::runCatchingExceptions([&] { bind(replacement); }) != nullptr);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { create(replacement); }) != nullptr);
  std::filesystem::create_symlink(live / "identity", marker);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { bind(replacement); }) != nullptr);

#ifdef __linux__
  const auto interrupted = directory / "sync-failed-journal";
  failNextDataSync = true;
  KJ_REQUIRE(kj::runCatchingExceptions([&] { create(interrupted); }) != nullptr);
  KJ_REQUIRE(!failNextDataSync.load() && !std::filesystem::exists(interrupted / "identity"));
  KJ_REQUIRE(kj::runCatchingExceptions([&] { bind(interrupted); }) != nullptr);
#endif
}

void checksBoundStartupLayout(const std::filesystem::path& directory) {
  using Recovery = PeerJournalRecovery;
  using Kind = Recovery::Kind;
  using Status = Recovery::StartupScan::Status;
  const std::string stackId(64, 'a');
  const auto files = directory / "files";
  std::vector<std::pair<Kind, uint64_t>> visited;
  const auto scan = [&](const std::filesystem::path& path, std::string_view binding) {
    visited.clear();
    return Recovery::scanStartup(path, SOURCE.nodeId, binding, {RECORD_LIMIT, RECORD_LIMIT, 4},
        [&](uint64_t generation, PeerJournalControl&& control) {
      KJ_REQUIRE(std::get<Trim>(control.operation).through == 4);
      visited.emplace_back(Kind::CONTROL, generation);
    }, [&](uint64_t generation, PeerJournalFile::Entry&& entry) {
      KJ_REQUIRE(entry.encoded == encodedRecord(SOURCE.nodeEpoch, generation + 4));
      visited.emplace_back(Kind::DATA, generation);
    });
  };
  const auto absent = scan(directory, stackId);
  KJ_REQUIRE(absent.status == Status::ABSENT && !std::filesystem::exists(directory) && visited.empty());
  const auto identity = PeerJournalIdentity::create(directory, SOURCE.nodeId, stackId);
  const auto controlPath = files / "1.control";
  uint64_t validControlBytes;
  {
    PeerJournalControlFile writer(controlPath, RECORD_LIMIT, RECORD_LIMIT);
    validControlBytes = writer.appendAndSync({SOURCE, Trim{4}}).end;
    writer.appendAndSync({SOURCE, Trim{5}});
  }
  std::filesystem::resize_file(controlPath, validControlBytes + 1);
  for (uint64_t generation : {1, 2}) {
    PeerJournalFile writer(files / (std::to_string(generation) + ".data"), RECORD_LIMIT);
    writer.append(SOURCE, encodedRecord(SOURCE.nodeEpoch, generation + 4));
  }
  const auto checked = scan(directory, stackId);
  const std::vector<std::pair<Kind, uint64_t>> expected{{Kind::CONTROL, 1}, {Kind::DATA, 1}, {Kind::DATA, 2}};
  KJ_REQUIRE(checked.status == Status::SCANNED && checked.journalId == identity && visited == expected);
  KJ_REQUIRE(checked.files.has_value() && checked.files->end == Recovery::End::REPAIRABLE_TAIL);
  const auto& control = checked.files->extents.front();
  KJ_REQUIRE(control.checked.has_value() && control.checked->through == validControlBytes &&
      control.checked->end == JournalEnd::TORN);
  KJ_REQUIRE(std::filesystem::file_size(controlPath) == validControlBytes + 1);

  std::filesystem::rename(files / "2.data", files / "3.data");
  const auto gap = scan(directory, stackId);
  KJ_REQUIRE(gap.status == Status::INCOMPLETE && gap.journalId == identity && visited.empty());
  KJ_REQUIRE(gap.files.has_value() && gap.files->firstMissing.has_value());
  KJ_REQUIRE(gap.files->firstMissing->kind == Kind::DATA && gap.files->firstMissing->generation == 2);
  KJ_REQUIRE(std::filesystem::exists(files / "3.data"));
  std::filesystem::rename(files / "3.data", files / "2.data");

  const auto rewrite = directory / "rewrite";
  KJ_REQUIRE(std::filesystem::create_directory(rewrite));
  std::filesystem::copy_file(files / "2.data", rewrite / "2.data");
  const auto interrupted = scan(directory, stackId);
  KJ_REQUIRE(interrupted.status == Status::INCOMPLETE && interrupted.journalId == identity && visited.empty());
  KJ_REQUIRE(!interrupted.files.has_value() && interrupted.refusal.find("rewrite publication") != std::string::npos);
  KJ_REQUIRE(std::filesystem::exists(rewrite / "2.data"));
  std::filesystem::remove_all(rewrite);

  const auto unknown = files / "unknown";
  std::filesystem::copy_file(files / "1.data", unknown);
  const auto rejected = scan(directory, stackId);
  KJ_REQUIRE(rejected.status == Status::INCOMPLETE && rejected.journalId == identity && visited.empty());
  KJ_REQUIRE(!rejected.files.has_value() && rejected.refusal.find("unknown peer journal file type") != std::string::npos);
  const auto wrongStack = scan(directory, std::string(64, 'b'));
  KJ_REQUIRE(wrongStack.status == Status::INCOMPLETE && !wrongStack.journalId.has_value() && visited.empty());

  // An init interrupted before publishing identity can be removed by an operator
  // after verification. Contents from a started journal always block that advice.
  const auto unpublished = directory.parent_path() / "unpublished";
  KJ_REQUIRE(std::filesystem::create_directories(unpublished / "files"));
  std::filesystem::copy_file(directory / "identity", unpublished / "identity.pending");
  const auto initInterrupted = scan(unpublished, stackId);
  const auto cleanupAdvice = "remove the empty journal directory";
  KJ_REQUIRE(initInterrupted.status == Status::INCOMPLETE && !initInterrupted.journalId.has_value() && visited.empty());
  KJ_REQUIRE(initInterrupted.refusal.find(cleanupAdvice) != std::string::npos &&
      initInterrupted.refusal.find(unpublished.string()) != std::string::npos);
  KJ_REQUIRE(std::filesystem::exists(unpublished / "identity.pending"));
  for (const char* lane : {"files", "rewrite"}) {
    const auto lanePath = unpublished / lane;
    std::filesystem::create_directories(lanePath);
    std::filesystem::copy_file(files / "1.data", lanePath / "1.data");
    const auto retained = scan(unpublished, stackId);
    KJ_REQUIRE(retained.status == Status::INCOMPLETE && !retained.journalId.has_value() && visited.empty());
    KJ_REQUIRE(retained.refusal.find(cleanupAdvice) == std::string::npos &&
        std::filesystem::exists(lanePath / "1.data"));
    KJ_REQUIRE(std::filesystem::remove(lanePath / "1.data"));
  }
}

void scansJournalDirectory(const std::filesystem::path& directory) {
  using Recovery = PeerJournalRecovery;
  using End = Recovery::End;
  using Kind = Recovery::Kind;
  KJ_REQUIRE(std::filesystem::create_directory(directory));
  std::vector<std::pair<Kind, uint64_t>> visited;
  const auto scan = [&](Recovery::Limits limits) {
    visited.clear();
    return Recovery::scan(directory, limits,
        [&](uint64_t generation, PeerJournalControl&& control) {
      KJ_REQUIRE(control.source.receiverEpoch == SOURCE.receiverEpoch);
      KJ_REQUIRE(std::get<Trim>(control.operation).through == generation);
      visited.emplace_back(Kind::CONTROL, generation);
    }, [&](uint64_t generation, PeerJournalFile::Entry&& entry) {
      KJ_REQUIRE(entry.source.receiverEpoch == SOURCE.receiverEpoch + 1);
      KJ_REQUIRE(entry.encoded == encodedRecord(SOURCE.nodeEpoch, generation));
      visited.emplace_back(Kind::DATA, generation);
    });
  };
  const Recovery::Limits limits{RECORD_LIMIT, RECORD_LIMIT, 5};
  const auto empty = scan(limits);
  KJ_REQUIRE(empty.end == End::CLEAN && empty.extents.empty() && empty.diskBytes == 0 && visited.empty());

  // The filesystem enumeration and lexical filename order need not match the
  // replay order. A failed empty file can have left a gap in generations.
  for (const uint64_t generation : {10, 2}) {
    PeerJournalControlFile file(directory / (std::to_string(generation) + ".control"), RECORD_LIMIT, RECORD_LIMIT);
    file.appendAndSync({SOURCE, Trim{generation}});
  }
  auto source = SOURCE;
  ++source.receiverEpoch;
  const auto latePath = directory / "10.data";
  uint64_t lastValidBytes;
  {
    PeerJournalFile file(latePath, RECORD_LIMIT);
    lastValidBytes = file.append(source, encodedRecord(source.nodeEpoch, 10)).end;
    file.append(source, encodedRecord(source.nodeEpoch, 11));
  }
  {
    PeerJournalFile file(directory / "2.data", RECORD_LIMIT);
    file.append(source, encodedRecord(source.nodeEpoch, 2));
  }
  const auto preparedPath = directory / "11.data";
  { PeerJournalFile prepared(preparedPath, RECORD_LIMIT); }
  std::filesystem::resize_file(latePath, lastValidBytes + 1);
  const auto repairable = scan(limits);
  const std::vector<std::pair<Kind, uint64_t>> inOrder{
    {Kind::CONTROL, 2}, {Kind::CONTROL, 10}, {Kind::DATA, 2}, {Kind::DATA, 10}};
  KJ_REQUIRE(repairable.end == End::REPAIRABLE_TAIL && visited == inOrder);
  KJ_REQUIRE(repairable.extents.size() == 5);
  const auto& torn = repairable.extents[3];
  KJ_REQUIRE(torn.kind == Kind::DATA && torn.generation == 10 && torn.bytes == lastValidBytes + 1);
  KJ_REQUIRE(torn.checked.has_value() && torn.checked->end == JournalEnd::TORN &&
      torn.checked->through == lastValidBytes);
  KJ_REQUIRE(repairable.extents[4].checked.has_value() &&
      repairable.extents[4].checked->end == JournalEnd::COMPLETE);
  KJ_REQUIRE(std::filesystem::file_size(latePath) == lastValidBytes + 1, "startup scan must not modify files");

  for (const Recovery::Limits bound : {
         Recovery::Limits{RECORD_LIMIT, repairable.diskBytes - 1, limits.files},
         Recovery::Limits{RECORD_LIMIT, limits.diskBytes, limits.files - 1}}) {
    KJ_REQUIRE(kj::runCatchingExceptions([&] { scan(bound); }) != nullptr && visited.empty());
  }
  const auto alias = directory / "03.data";
  std::filesystem::copy_file(latePath, alias);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { scan({RECORD_LIMIT, RECORD_LIMIT, 6}); }) != nullptr && visited.empty());
  KJ_REQUIRE(std::filesystem::remove(alias));
  std::filesystem::create_symlink(latePath, directory / "3.data");
  KJ_REQUIRE(kj::runCatchingExceptions([&] { scan({RECORD_LIMIT, RECORD_LIMIT, 6}); }) != nullptr && visited.empty());
  KJ_REQUIRE(std::filesystem::remove(directory / "3.data"));

  KJ_REQUIRE(std::filesystem::remove(preparedPath));
  {
    PeerJournalFile file(preparedPath, RECORD_LIMIT);
    file.append(source, encodedRecord(source.nodeEpoch, 11));
  }
  const auto incomplete = scan(limits);
  KJ_REQUIRE(incomplete.end == End::INCOMPLETE && visited == inOrder &&
      !incomplete.extents[4].checked.has_value());

  std::filesystem::resize_file(latePath, lastValidBytes);
  auto allEntries = inOrder;
  allEntries.emplace_back(Kind::DATA, 11);
  KJ_REQUIRE(scan(limits).end == End::CLEAN && visited == allEntries);

  // A torn control before a newer control prevents data replay even when all
  // data files are readable. A too-small reader also leaves coverage unknown.
  const auto earlyControl = directory / "2.control";
  std::filesystem::resize_file(earlyControl, std::filesystem::file_size(earlyControl) - 1);
  const auto invalidControl = scan(limits);
  KJ_REQUIRE(invalidControl.end == End::INCOMPLETE && visited.empty() &&
      invalidControl.extents.front().checked.has_value() &&
      invalidControl.extents.front().checked->end == JournalEnd::TORN);
  KJ_REQUIRE(std::filesystem::remove(earlyControl));
  const auto overflow = scan({32, RECORD_LIMIT, 5});
  KJ_REQUIRE(overflow.end == End::INCOMPLETE && visited.empty() &&
      overflow.extents.front().checked.has_value() &&
      overflow.extents.front().checked->end == JournalEnd::RECORD_LIMIT);
}

void controlsSurviveProcessKill(const std::filesystem::path& path) {
  const PeerJournalSource newerReceiver{SOURCE.nodeId, SOURCE.nodeEpoch, SOURCE.instance, SOURCE.receiverEpoch + 1};
  const PeerJournalSource otherInstance{SOURCE.nodeId, SOURCE.nodeEpoch, "other-process", SOURCE.receiverEpoch};
  killAfterReceipt([&](int receipt) {
    PeerJournalControlFile writer(path, RECORD_LIMIT, RECORD_LIMIT);
    const auto trim = writer.appendAndSync({SOURCE, Trim{4}});
    const auto drop = writer.appendAndSync({newerReceiver, Drop{{5, 7, UINT64_MAX}}});
    const auto other = writer.appendAndSync({otherInstance, Drop{{5}}});
    KJ_REQUIRE(trim.offset == 0 && trim.end == drop.offset && drop.end == other.offset &&
        other.end == std::filesystem::file_size(path));
    KJ_SYSCALL(::write(receipt, "a", 1));
    ::pause();
  });

  std::vector<PeerJournalControl> restored;
  const auto scan = PeerJournalControlFile::scan(path, RECORD_LIMIT,
      [&](PeerJournalControl&& control) { restored.push_back(std::move(control)); });
  KJ_REQUIRE(scan.end == JournalEnd::COMPLETE && scan.through == std::filesystem::file_size(path) &&
      restored.size() == 3);
  const PeerJournalSource expected[] = {SOURCE, newerReceiver, otherInstance};
  for (size_t i = 0; i < restored.size(); ++i) {
    const auto& source = restored[i].source;
    KJ_REQUIRE(source.nodeId == expected[i].nodeId && source.nodeEpoch == expected[i].nodeEpoch &&
        source.instance == expected[i].instance && source.receiverEpoch == expected[i].receiverEpoch);
  }
  KJ_REQUIRE(std::get<Trim>(restored[0].operation).through == 4);
  const std::vector<uint64_t> expectedDrop{5, 7, UINT64_MAX};
  KJ_REQUIRE(std::get<Drop>(restored[1].operation).sequences == expectedDrop);
  KJ_REQUIRE(std::get<Drop>(restored[2].operation).sequences == std::vector<uint64_t>{5});
  KJ_REQUIRE(kj::runCatchingExceptions([&] { PeerJournalControlFile duplicate(path, RECORD_LIMIT, RECORD_LIMIT); }) !=
      nullptr, "a restart must never replace a retained control file");
}

void rejectsInvalidOrOversizeControls(const std::filesystem::path& directory) {
  const auto probe = directory / "probe";
  const auto trim = PeerJournalControlFile(probe, RECORD_LIMIT, RECORD_LIMIT).appendAndSync({SOURCE, Trim{4}});
  const auto path = directory / "bounded";
  PeerJournalControlFile writer(path, RECORD_LIMIT, 2 * trim.end);
  const auto first = writer.appendAndSync({SOURCE, Trim{4}});
  const PeerJournalSource unbound{SOURCE.nodeId, SOURCE.nodeEpoch, SOURCE.instance, 0};
  for (const PeerJournalControl& invalid : std::initializer_list<PeerJournalControl>{
      {unbound, Trim{4}}, {SOURCE, Trim{0}}, {SOURCE, Drop{{}}}, {SOURCE, Drop{{0, 4}}},
      {SOURCE, Drop{{5, 4}}}, {SOURCE, Drop{{4, 4}}}, {SOURCE, Drop{{5, 7}}}}) {
    KJ_REQUIRE(kj::runCatchingExceptions([&] { writer.appendAndSync(invalid); }) != nullptr);
    KJ_REQUIRE(std::filesystem::file_size(path) == first.end);
  }
  const auto second = writer.appendAndSync({SOURCE, Drop{{5}}});
  KJ_REQUIRE(second.offset == first.end && second.end == 2 * trim.end);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { writer.appendAndSync({SOURCE, Trim{7}}); }) != nullptr &&
      std::filesystem::file_size(path) == second.end);

  constexpr uint32_t smallLimit = 32;
  const auto small = directory / "record-limit";
  PeerJournalControlFile smallWriter(small, smallLimit, RECORD_LIMIT);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { smallWriter.appendAndSync({SOURCE, Trim{4}}); }) != nullptr &&
      std::filesystem::file_size(small) == 0);
  const auto scanned = PeerJournalControlFile::scan(path, smallLimit,
      [](PeerJournalControl&&) { KJ_FAIL_REQUIRE("visited an oversized control"); });
  KJ_REQUIRE(scanned.end == JournalEnd::RECORD_LIMIT && scanned.through == 0);
}

void rejectsBackwardTrim(const std::filesystem::path& path) {
  const PeerJournalSource newerReceiver{SOURCE.nodeId, SOURCE.nodeEpoch, SOURCE.instance, SOURCE.receiverEpoch + 1};
  uint64_t end;
  {
    PeerJournalControlFile writer(path, RECORD_LIMIT, RECORD_LIMIT);
    auto reject = [&](const PeerJournalSource& source, uint64_t watermark) {
      const auto before = std::filesystem::file_size(path);
      KJ_REQUIRE(kj::runCatchingExceptions([&] { writer.appendAndSync({source, Trim{watermark}}); }) != nullptr);
      KJ_REQUIRE(std::filesystem::file_size(path) == before);
    };
    writer.appendAndSync({SOURCE, Trim{9}});
    reject(SOURCE, 4);
    reject(newerReceiver, 5);
    const PeerJournalSource independentSources[] = {
      {"source-b", SOURCE.nodeEpoch, SOURCE.instance, SOURCE.receiverEpoch},
      {SOURCE.nodeId, SOURCE.nodeEpoch + 1, SOURCE.instance, SOURCE.receiverEpoch},
      {SOURCE.nodeId, SOURCE.nodeEpoch, "other-process", SOURCE.receiverEpoch},
    };
    for (const auto& source : independentSources) writer.appendAndSync({source, Trim{4}});
    writer.appendAndSync({newerReceiver, Trim{9}});
    end = writer.appendAndSync({newerReceiver, Trim{12}}).end;
    reject(SOURCE, 10);
  }
  std::vector<uint64_t> seen;
  const auto scan = PeerJournalControlFile::scan(path, RECORD_LIMIT, [&](PeerJournalControl&& control) {
    seen.push_back(std::get<Trim>(control.operation).through);
  });
  const std::vector<uint64_t> expected{9, 4, 4, 4, 9, 12};
  KJ_REQUIRE(scan.end == JournalEnd::COMPLETE && scan.through == end && seen == expected);
}

void checksControlSuffixes(const std::filesystem::path& directory) {
  const auto path = directory / "complete";
  PeerJournalFile::Position first, second, third;
  {
    PeerJournalControlFile writer(path, RECORD_LIMIT, RECORD_LIMIT);
    first = writer.appendAndSync({SOURCE, Trim{4}});
    second = writer.appendAndSync({SOURCE, Drop{{5, 7}}});
    third = writer.appendAndSync({SOURCE, Trim{9}});
  }
  unsigned complete = 0;
  const auto original = PeerJournalControlFile::scan(path, RECORD_LIMIT, [&](PeerJournalControl&&) { ++complete; });
  KJ_REQUIRE(original.end == JournalEnd::COMPLETE && original.through == third.end && complete == 3);

  auto scanPrefix = [&](const std::filesystem::path& file, JournalEnd expected) {
    unsigned controls = 0;
    const auto scan = PeerJournalControlFile::scan(file, RECORD_LIMIT, [&](PeerJournalControl&& control) {
      KJ_REQUIRE(++controls == 1 && std::get<Trim>(control.operation).through == 4);
    });
    KJ_REQUIRE(scan.end == expected && scan.through == first.end && controls == 1);
  };
  const auto torn = directory / "torn-drop";
  std::filesystem::copy_file(path, torn);
  std::filesystem::resize_file(torn, second.end - 5);
  scanPrefix(torn, JournalEnd::TORN);

  auto checkCorruption = [&](const char* name, uint64_t offset) {
    const auto bad = directory / name;
    std::filesystem::copy_file(path, bad);
    int rawFd;
    KJ_SYSCALL(rawFd = ::open(bad.c_str(), O_RDWR | O_CLOEXEC));
    const kj::AutoCloseFd fd(rawFd);
    char byte;
    KJ_REQUIRE(::pread(fd.get(), &byte, 1, offset) == 1);
    byte ^= 1;
    KJ_REQUIRE(::pwrite(fd.get(), &byte, 1, offset) == 1);
    KJ_REQUIRE(std::filesystem::file_size(bad) == third.end);
    scanPrefix(bad, JournalEnd::CORRUPT);
  };
  checkCorruption("bad-control-length", second.offset + 5);
  checkCorruption("bad-control-payload", second.end - 5);

  const auto unknown = directory / "unknown-control-kind";
  std::filesystem::copy_file(path, unknown);
  int rawFd;
  KJ_SYSCALL(rawFd = ::open(unknown.c_str(), O_RDWR | O_CLOEXEC));
  const kj::AutoCloseFd fd(rawFd);
  constexpr size_t headerBytes = 12;
  constexpr size_t crcBytes = 4;
  const auto bodyOffset = second.offset + headerBytes;
  std::string body(second.end - bodyOffset - crcBytes, '\0');
  KJ_REQUIRE(::pread(fd.get(), body.data(), body.size(), bodyOffset) == ssize_t(body.size()));
  body[0] = char(0xff);
  const auto checksum = crc32c(body);
  for (size_t i = 0; i < crcBytes; ++i) body.push_back(char(checksum >> (8 * i)));
  KJ_REQUIRE(::pwrite(fd.get(), body.data(), body.size(), bodyOffset) == ssize_t(body.size()));
  scanPrefix(unknown, JournalEnd::CORRUPT);
}

void groupsAreSingleControlFrames(const std::filesystem::path& directory) {
  const auto path = directory / "group-drop";
  const PeerJournalSource holder{SOURCE.nodeId, SOURCE.nodeEpoch, SOURCE.instance, SOURCE.receiverEpoch + 1};
  const DropGroup group{"objects/example", 12, 16, 17, 5, 3, {{5, 6}, {8, 8}}};
  LogRecord late;
  late.objectName = group.objectName;
  late.dataEpoch = group.dataEpoch;
  late.shardEpoch = group.shardEpoch;
  late.txn = group.txn;
  late.facetId = group.facet;
  late.nodeSeq = 10;
  KJ_REQUIRE(group.matches(late, {5, 3, true}) && !group.namesPosition(late.nodeSeq),
      "a late part can be excluded independently of its sequence");
  ++late.txn;
  KJ_REQUIRE(!group.matches(late, {5, 3, true}), "a different transaction cannot reuse the group's identity");
  PeerJournalFile::Position prefix, groupFrame;
  {
    PeerJournalControlFile writer(path, RECORD_LIMIT, RECORD_LIMIT);
    prefix = writer.appendAndSync({SOURCE, Trim{4}});
    auto reject = [&](const DropGroup& invalid) {
      KJ_REQUIRE(kj::runCatchingExceptions([&] { writer.appendAndSync({holder, invalid}); }) != nullptr);
      KJ_REQUIRE(std::filesystem::file_size(path) == prefix.end);
    };
    auto invalid = group;
    invalid.objectName += "/12";
    reject(invalid);
    invalid = group;
    invalid.firstSequence = 6;
    reject(invalid);
    invalid = group;
    invalid.txn = 0;
    reject(invalid);
    invalid = group;
    invalid.ranges = {{5, 6}, {6, 8}};
    reject(invalid);
    invalid.ranges = {{5, 6}, {7, 8}};
    reject(invalid);
    invalid.ranges = {{5, 5 + MAX_TRANSACTION_PARTS}};
    reject(invalid);
    groupFrame = writer.appendAndSync({holder, group});
    KJ_REQUIRE(groupFrame.offset == prefix.end);
  }

  auto scan = [&](const auto& file, JournalEnd expected) {
    const bool complete = expected == JournalEnd::COMPLETE;
    unsigned visited = 0;
    const auto result = PeerJournalControlFile::scan(file, RECORD_LIMIT, [&](PeerJournalControl&& control) {
      if (++visited == 1) {
        KJ_REQUIRE(std::get<Trim>(control.operation).through == 4);
        return;
      }
      KJ_REQUIRE(complete && visited == 2, "an incomplete group may not expose any positions");
      const auto& actual = std::get<DropGroup>(control.operation);
      KJ_REQUIRE(control.source.nodeId == holder.nodeId && control.source.nodeEpoch == holder.nodeEpoch &&
          control.source.instance == holder.instance && control.source.receiverEpoch == holder.receiverEpoch);
      KJ_REQUIRE(actual.objectName == group.objectName && actual.dataEpoch == group.dataEpoch &&
          actual.shardEpoch == group.shardEpoch && actual.txn == group.txn &&
          actual.firstSequence == group.firstSequence && actual.facet == group.facet &&
          actual.ranges == group.ranges);
      KJ_REQUIRE(actual.namesPosition(5) && actual.namesPosition(6) && actual.namesPosition(8) &&
          !actual.namesPosition(4) && !actual.namesPosition(7) && !actual.namesPosition(9),
          "sequence 7 belongs to an interleaved record");
    });
    KJ_REQUIRE(result.end == expected && result.through == (complete ? groupFrame.end : prefix.end) &&
        visited == (complete ? 2 : 1));
  };

  scan(path, JournalEnd::COMPLETE);
  const auto torn = directory / "torn-group-drop";
  std::filesystem::copy_file(path, torn);
  std::filesystem::resize_file(torn, groupFrame.end - 12);
  scan(torn, JournalEnd::TORN);
  std::filesystem::resize_file(torn, groupFrame.offset + 1);
  scan(torn, JournalEnd::TORN);

  const auto corrupt = directory / "corrupt-group-drop";
  std::filesystem::copy_file(path, corrupt);
  int rawFd;
  KJ_SYSCALL(rawFd = ::open(corrupt.c_str(), O_RDWR | O_CLOEXEC));
  const kj::AutoCloseFd fd(rawFd);
  char positionByte;
  const auto offset = groupFrame.end - 5;
  KJ_REQUIRE(::pread(fd.get(), &positionByte, 1, offset) == 1);
  positionByte ^= 1;
  KJ_REQUIRE(::pwrite(fd.get(), &positionByte, 1, offset) == 1);
  scan(corrupt, JournalEnd::CORRUPT);
}

#ifdef __linux__
void controlWriteAndSyncFailuresSeal(const std::filesystem::path& directory) {
  const auto torn = directory / "short-control-write";
  const auto unsynced = directory / "control-sync-error";
  for (const auto& path : {torn, unsynced}) {
    const bool failWrite = path == torn;
    PeerJournalFile::Position first;
    {
      PeerJournalControlFile writer(path, RECORD_LIMIT, RECORD_LIMIT);
      const auto before = dataSyncCalls.load();
      first = writer.appendAndSync({SOURCE, Trim{4}});
      KJ_REQUIRE(dataSyncCalls.load() == before + 1);
      shortWriteSteps = failWrite ? 2 : 0;
      failNextDataSync = !failWrite;
      KJ_REQUIRE(kj::runCatchingExceptions([&] { writer.appendAndSync({SOURCE, Trim{7}}); }) != nullptr);
      const auto sizeAfterFailure = std::filesystem::file_size(path);
      KJ_REQUIRE(shortWriteSteps == 0 && !failNextDataSync.load());
      const auto syncsAfterFailure = dataSyncCalls.load();
      KJ_REQUIRE(syncsAfterFailure == before + (failWrite ? 1 : 2));
      KJ_REQUIRE(kj::runCatchingExceptions([&] { writer.appendAndSync({SOURCE, Trim{9}}); }) != nullptr);
      KJ_REQUIRE(std::filesystem::file_size(path) == sizeAfterFailure && dataSyncCalls.load() == syncsAfterFailure);
    }
    unsigned controls = 0;
    const auto scan = PeerJournalControlFile::scan(path, RECORD_LIMIT, [&](PeerJournalControl&& control) {
      if (++controls == 1) {
        KJ_REQUIRE(std::get<Trim>(control.operation).through == 4);
      } else {
        KJ_REQUIRE(controls == 2 && !failWrite && std::get<Trim>(control.operation).through == 7);
      }
    });
    if (failWrite) {
      KJ_REQUIRE(scan.end == JournalEnd::TORN && scan.through == first.end && controls == 1);
    } else {
      // A complete control that missed its receipt may still survive on disk.
      KJ_REQUIRE(scan.end == JournalEnd::COMPLETE && scan.through > first.end && controls == 2);
    }
  }
}
#endif

void replaysCheckedSourceControls(const std::filesystem::path& directory) {
  using Replay = PeerJournalControlReplay;
  using Disposition = Replay::Disposition;
  auto later = SOURCE;
  ++later.receiverEpoch;
  const DropGroup group{"objects/example", 12, 16, 17, 15, 3, {{15, 16}, {18, 18}}};
  const auto oldFile = directory / "replay-old.control";
  const auto newFile = directory / "replay-new.control";
  {
    PeerJournalControlFile writer(oldFile, RECORD_LIMIT, RECORD_LIMIT);
    writer.appendAndSync({SOURCE, Trim{10}});
    writer.appendAndSync({SOURCE, Drop{{9, 12, 14}}});
    writer.appendAndSync({SOURCE, group});
  }
  {
    PeerJournalControlFile writer(newFile, RECORD_LIMIT, RECORD_LIMIT);
    writer.appendAndSync({later, Trim{7}});
    writer.appendAndSync({later, group});
  }
  std::array<std::byte, 4096> storage;
  std::pmr::monotonic_buffer_resource memory(storage.data(), storage.size(), std::pmr::null_memory_resource());
  Replay replay(later, memory);
  for (const auto& path : {oldFile, newFile}) {
    const auto scanned = PeerJournalControlFile::scan(path, RECORD_LIMIT,
        [&](PeerJournalControl&& checked) { replay.apply(checked); });
    KJ_REQUIRE(scanned.end == JournalEnd::COMPLETE);
  }
  KJ_REQUIRE(replay.trimmedThrough() == 10);
  LogRecord record;
  record.nodeEpoch = SOURCE.nodeEpoch;
  record.nodeSeq = 9;
  KJ_REQUIRE(replay.classify(SOURCE, record, nullptr) == Disposition::RETIRED);
  record.nodeSeq = 12;
  KJ_REQUIRE(replay.classify(later, record, nullptr) == Disposition::EXCLUDED);
  record.nodeSeq = 17;
  KJ_REQUIRE(replay.classify(later, record, nullptr) == Disposition::KEEP);
  auto differentSource = later;
  differentSource.instance = "other-owner-instance";
  KJ_REQUIRE(replay.classify(differentSource, record, nullptr) == Disposition::CONFLICT);

  record.objectName = group.objectName;
  record.dataEpoch = group.dataEpoch;
  record.shardEpoch = group.shardEpoch;
  record.txn = group.txn;
  record.facetId = group.facet;
  const TransactionPart part{group.firstSequence, 2, true};
  record.nodeSeq = 18;
  KJ_REQUIRE(replay.classify(SOURCE, record, &part) == Disposition::EXCLUDED);
  record.nodeSeq = 19;
  KJ_REQUIRE(replay.classify(later, record, &part) == Disposition::EXCLUDED);
  ++record.txn;
  KJ_REQUIRE(replay.classify(later, record, &part) == Disposition::KEEP);
  record.nodeSeq = 18;
  KJ_REQUIRE(replay.classify(later, record, &part) == Disposition::CONFLICT);
  KJ_REQUIRE(replay.classify(later, record, nullptr) == Disposition::CONFLICT);

  // Two checked frames may repeat the same exclusion. A position claimed by
  // different groups is incomplete evidence for the source.
  auto conflict = group;
  ++conflict.txn;
  KJ_REQUIRE(kj::runCatchingExceptions([&] { replay.apply({later, conflict}); }) != nullptr);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { replay.trimmedThrough(); }) != nullptr);
  record.nodeSeq = 12;
  KJ_REQUIRE(replay.classify(later, record, nullptr) == Disposition::CONFLICT);

  std::array<std::byte, 256> tightStorage;
  std::pmr::monotonic_buffer_resource tight(tightStorage.data(), tightStorage.size(), std::pmr::null_memory_resource());
  Replay bounded(SOURCE, tight);
  Drop many;
  for (uint64_t sequence = 1; sequence <= 128; ++sequence) many.sequences.push_back(sequence);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { bounded.apply({SOURCE, std::move(many)}); }) != nullptr);
  KJ_REQUIRE(bounded.classify(SOURCE, record, nullptr) == Disposition::CONFLICT);
}

void rejectsMalformedReplayControls() {
  const std::array<PeerJournalControl::Operation, 3> malformed{
    Drop{{12, 7}},
    Drop{{12, 12}},
    DropGroup{"objects/example", 12, 16, 17, 15, 3, {{15, 16}, {16, 18}}},
  };
  std::array<std::byte, 4096> storage;
  std::pmr::monotonic_buffer_resource memory(storage.data(), storage.size(), std::pmr::null_memory_resource());
  LogRecord record;
  record.nodeEpoch = SOURCE.nodeEpoch;
  record.nodeSeq = 12;
  for (const auto& operation : malformed) {
    PeerJournalControlReplay replay(SOURCE, memory);
    replay.apply({SOURCE, Trim{10}});
    KJ_REQUIRE(kj::runCatchingExceptions([&] { replay.apply({SOURCE, operation}); }) != nullptr);
    KJ_REQUIRE(kj::runCatchingExceptions([&] { replay.trimmedThrough(); }) != nullptr);
    KJ_REQUIRE(replay.classify(SOURCE, record, nullptr) == PeerJournalControlReplay::Disposition::CONFLICT);
  }
}

void replaysStartupControls(const std::filesystem::path& directory) {
  using Recovery = PeerJournalRecovery;
  using Status = Recovery::StartupScan::Status;
  const std::string stackId(64, 'a');
  const auto identity = PeerJournalIdentity::create(directory, "holder", stackId);
  const auto files = directory / "files";
  PeerJournalSource later = SOURCE;
  ++later.receiverEpoch;
  const PeerJournalSource otherNode{"source-b", SOURCE.nodeEpoch, SOURCE.instance, SOURCE.receiverEpoch};
  const PeerJournalSource otherInstance{SOURCE.nodeId, SOURCE.nodeEpoch, "new-process", SOURCE.receiverEpoch};
  const DropGroup group{"objects/example", 12, 16, 17, 9, 3, {{9, 10}}};
  {
    PeerJournalControlFile writer(files / "1.control", RECORD_LIMIT, RECORD_LIMIT);
    writer.appendAndSync({SOURCE, Trim{5}});
    writer.appendAndSync({otherNode, Drop{{5}}});
  }
  {
    PeerJournalControlFile writer(files / "2.control", RECORD_LIMIT, RECORD_LIMIT);
    writer.appendAndSync({later, Trim{3}});
    writer.appendAndSync({later, Drop{{6}}});
    writer.appendAndSync({later, group});
  }
  const auto partBytes = [&](uint64_t sequence, uint64_t txn, TransactionPart part) {
    LogRecord record;
    record.kind = LogRecordKind::FRAMES;
    record.nodeSeq = sequence;
    record.nodeEpoch = later.nodeEpoch;
    record.objectName = group.objectName;
    record.dataEpoch = group.dataEpoch;
    record.shardEpoch = group.shardEpoch;
    record.facetId = group.facet;
    record.txn = txn;
    record.firstFrame = part.number + 1;
    record.frames = 1;
    record.commits = uint32_t(part.final);
    record.pageSize = 512;
    record.frameBytes.assign(24 + record.pageSize, '\0');
    record.frameBytes[3] = 1;  // SQLite page number.
    record.frameBytes[7] = char(part.final);  // Database size at commit.
    return encodeTransactionPart(record, part);
  };
  PeerJournalFile::Position keptPart;
  {
    PeerJournalFile writer(files / "1.data", RECORD_LIMIT);
    for (const auto& source : {SOURCE, later, otherNode, otherInstance}) {
      for (uint64_t sequence : {5, 6}) writer.append(source, encodedRecord(source.nodeEpoch, sequence));
    }
    writer.append(later, encodedRecord(later.nodeEpoch, 7));
    writer.append(SOURCE, partBytes(9, group.txn, {9, 0, false}), true);
    writer.append(later, partBytes(11, group.txn, {9, 1, true}), true);  // Late part beyond the range.
    keptPart = writer.append(later, partBytes(12, group.txn + 1, {12, 0, true}), true);
  }
  std::vector<std::pair<PeerJournalSource, uint64_t>> staged;
  const auto replay = [&](std::pmr::memory_resource& memory) {
    staged.clear();
    return Recovery::replayStartup(directory, "holder", stackId, {RECORD_LIMIT, RECORD_LIMIT, 4}, memory,
        [&](PeerJournalDataLocation location, PeerJournalSource&& source, TransactionRecord&& metadata) {
      const auto sequence = metadata.record.nodeSeq;
      KJ_REQUIRE(location.generation == 1 && metadata.record.header.empty() && metadata.record.frameBytes.empty());
      if (sequence == 12) {
        KJ_REQUIRE(metadata.part.has_value() && metadata.part->firstSequence == 12 && metadata.part->final);
        KJ_REQUIRE(location.frame.offset == keptPart.offset && location.frame.end == keptPart.end);
      } else {
        KJ_REQUIRE(!metadata.part.has_value());
      }
      staged.emplace_back(std::move(source), sequence);
    });
  };
  const std::vector<std::pair<PeerJournalSource, uint64_t>> expected{
    {otherNode, 6}, {otherInstance, 5}, {otherInstance, 6}, {later, 7}, {later, 12},
  };
  std::array<std::byte, 4096> storage;
  std::pmr::monotonic_buffer_resource memory(storage.data(), storage.size(), std::pmr::null_memory_resource());
  {
    const auto restored = replay(memory);
    KJ_REQUIRE(restored.scan.status == Status::SCANNED && restored.scan.journalId == identity);
    KJ_REQUIRE(restored.controls.has_value() && staged == expected);
    const auto* controls = restored.controls->find(later);
    KJ_REQUIRE(controls != nullptr && controls == restored.controls->find(SOURCE) && controls->trimmedThrough() == 5);
    KJ_REQUIRE(restored.controls->find(otherInstance) == nullptr);
  }
  const auto exhausted = replay(*std::pmr::null_memory_resource());
  KJ_REQUIRE(exhausted.scan.status == Status::INCOMPLETE && exhausted.scan.journalId == identity);
  KJ_REQUIRE(!exhausted.controls.has_value() && staged.empty());
  KJ_REQUIRE(exhausted.scan.refusal == "peer journal startup memory allocation failed");

  // A later conflicting or damaged frame invalidates the staged controls
  // even after the earlier file reached the provisional visitor.
  const auto corrupt = files / "2.data";
  {
    PeerJournalFile writer(corrupt, RECORD_LIMIT);
    writer.append(later, encodedRecord(later.nodeEpoch, 10));  // Claims a position in the excluded group.
  }
  memory.release();
  const auto conflict = replay(memory);
  KJ_REQUIRE(conflict.scan.status == Status::INCOMPLETE && conflict.scan.journalId == identity);
  KJ_REQUIRE(!conflict.controls.has_value() && staged == expected);
  KJ_REQUIRE(conflict.scan.refusal.find("startup data conflicts with replayed controls") != std::string::npos);
  int rawFd;
  KJ_SYSCALL(rawFd = ::open(corrupt.c_str(), O_RDWR | O_CLOEXEC));
  const kj::AutoCloseFd fd(rawFd);
  const auto offset = std::filesystem::file_size(corrupt) - 1;
  char byte;
  KJ_REQUIRE(::pread(fd.get(), &byte, 1, offset) == 1);
  byte ^= 1;
  KJ_REQUIRE(::pwrite(fd.get(), &byte, 1, offset) == 1);
  memory.release();
  const auto incomplete = replay(memory);
  KJ_REQUIRE(incomplete.scan.status == Status::INCOMPLETE && incomplete.scan.journalId == identity);
  KJ_REQUIRE(!incomplete.controls.has_value() && staged == expected);
}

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
  readsPinnedJournalFrame(directory);
  comparesBoundedRetryChunks(directory / "retry-chunks.data");
  checksJournalIdentity(directory);
  checksBoundStartupLayout(directory / "bound-startup");
  scansJournalDirectory(directory / "startup");
#ifdef __linux__
  failedSyncIsPermanent(directory / "sync-error");
  closeFailurePreservesSync(directory / "close-error");
#endif
}

void runPeerJournalControlTests() {
  auto temp = (std::filesystem::temp_directory_path() / "peer-journal-controls-XXXXXX").string();
  KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
  KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
  const std::filesystem::path directory(temp);
  controlsSurviveProcessKill(directory / "control-crash");
  rejectsInvalidOrOversizeControls(directory);
  rejectsBackwardTrim(directory / "backward-trim");
  checksControlSuffixes(directory);
  groupsAreSingleControlFrames(directory);
  replaysCheckedSourceControls(directory);
  rejectsMalformedReplayControls();
  replaysStartupControls(directory / "startup-controls");
#ifdef __linux__
  controlWriteAndSyncFailuresSeal(directory);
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
    const auto deadline = timer.now() + 30 * kj::SECONDS;
    while (!condition()) {
      KJ_REQUIRE(timer.now() < deadline, "peer journal worker did not reach the expected state");
      timer.afterDelay(2 * kj::MILLISECONDS).wait(io.waitScope);
    }
  };
  auto data = [](uint64_t sequence) {
    return std::make_shared<const std::string>(encodedRecord(SOURCE.nodeEpoch, sequence));
  };
  using Clock = PeerJournalWorker::Clock;
  PeerJournalWorker worker({live, RECORD_LIMIT, entrySize, 4 * entrySize, RECORD_LIMIT, 1,
      std::chrono::milliseconds(400), Clock::time_point{}});
  until([&] { return worker.creditRefusal().empty(); });
  auto validate = [&](PeerJournalWorker& target, uint64_t sequence) {
    auto result = target.validate(SOURCE, data(sequence)).wait(io.waitScope);
    KJ_REQUIRE(result.record.has_value() && result.refusal.empty());
    return std::move(*result.record);
  };
  auto read = [&](PeerJournalWorker& target, const PeerJournalWorker::Receipt& receipt,
                  PeerJournalSource expected, uint64_t sequence) {
    KJ_REQUIRE(receipt.position.has_value());
    return target.readSynced({receipt.dataGeneration, *receipt.position}, std::move(expected), sequence);
  };
  auto refusedRead = [&](PeerJournalWorker& target, const PeerJournalWorker::Receipt& receipt,
                         const PeerJournalSource& expected, uint64_t sequence, std::string_view reason) {
    auto fault = kj::runCatchingExceptions([&] { read(target, receipt, expected, sequence).wait(io.waitScope); });
    KJ_IF_SOME(error, fault) {
      KJ_REQUIRE(std::string_view(error.getDescription().cStr()).find(reason) != std::string::npos);
    } else {
      KJ_FAIL_REQUIRE("unexpected successful peer journal read");
    }
  };
  const auto firstEncoded = data(1);
  const auto firstChecksum = crc32c(*firstEncoded);
  const auto compare = [&](const PeerJournalWorker::Receipt& receipt, uint32_t checksum, std::string bytes) {
    KJ_REQUIRE(receipt.position.has_value());
    return worker.compareSyncedRetryChunk({receipt.dataGeneration, *receipt.position}, SOURCE, 1, 0, checksum,
        std::move(bytes));
  };
  const auto refusesCompareNow = [&](const PeerJournalWorker::Receipt& receipt, std::string_view reason) {
    auto fault = kj::runCatchingExceptions([&] { compare(receipt, firstChecksum, *firstEncoded); });
    KJ_IF_SOME(error, fault) {
      KJ_REQUIRE(std::string_view(error.getDescription().cStr()).find(reason) != std::string::npos);
    } else {
      KJ_FAIL_REQUIRE("peer journal comparison should refuse synchronously");
    }
  };

  auto writeEntered = kj::newPromiseAndCrossThreadFulfiller<void>();
  std::promise<void> releaseWrite;
  IoGate write{*writeEntered.fulfiller, releaseWrite.get_future().share(), std::this_thread::get_id()};
  KJ_DEFER({ nextWriteGate = nullptr; if (write.release.wait_for(std::chrono::seconds(0)) != std::future_status::ready) releaseWrite.set_value(); });
  auto firstRecord = validate(worker, 1);
  nextWriteGate = &write;
  auto first = worker.append(std::move(firstRecord), worker.now());
  timer.timeoutAfter(30 * kj::SECONDS, kj::mv(writeEntered.promise)).wait(io.waitScope);
  const auto refusal = worker.validate(SOURCE, data(2)).wait(io.waitScope);
  KJ_REQUIRE(write.offLoop.load() && !first.poll(io.waitScope) && refusal.refusal == "full: peer journal work queue");
  KJ_REQUIRE(worker.snapshot().appendedBytes == 0 && worker.snapshot().reservedBytes == entrySize);
  releaseWrite.set_value();
  const auto firstReceipt = first.wait(io.waitScope);
  KJ_REQUIRE(firstReceipt.position.has_value() && firstReceipt.dataGeneration == 1);
  KJ_REQUIRE(worker.snapshot().syncedDataGeneration == 0);
  refusedRead(worker, firstReceipt, SOURCE, 1, "not covered by a completed sync");
  refusesCompareNow(firstReceipt, "not covered by a completed sync");

  auto syncEntered = kj::newPromiseAndCrossThreadFulfiller<void>();
  std::promise<void> releaseSync;
  IoGate sync{*syncEntered.fulfiller, releaseSync.get_future().share(), std::this_thread::get_id()};
  KJ_DEFER({ nextSyncGate = nullptr; if (sync.release.wait_for(std::chrono::seconds(0)) != std::future_status::ready) releaseSync.set_value(); });
  nextSyncGate = &sync;
  auto second = worker.append(validate(worker, 2), worker.now());
  timer.timeoutAfter(30 * kj::SECONDS, kj::mv(syncEntered.promise)).wait(io.waitScope);
  const auto secondReceipt = second.wait(io.waitScope);
  KJ_REQUIRE(sync.offLoop.load() && secondReceipt.position.has_value() && secondReceipt.dataGeneration == 2);
  refusedRead(worker, firstReceipt, SOURCE, 1, "not covered by a completed sync");
  auto third = worker.append(validate(worker, 3), worker.now()).wait(io.waitScope);
  KJ_REQUIRE(third.position.has_value() && third.dataGeneration == 3, third.refusal.c_str());
  auto blocked = worker.append(validate(worker, 4), worker.now()).wait(io.waitScope);
  KJ_REQUIRE(!blocked.position && !blocked.dataGeneration && blocked.refusal == "full: peer journal has no prepared file");
  KJ_REQUIRE(worker.snapshot().appendedBytes == 3 * entrySize && worker.snapshot().syncedBytes == 0);
  KJ_REQUIRE(worker.snapshot().reservedBytes == 3 * entrySize && worker.snapshot().syncedDataGeneration == 0);

  worker.advanceClockForTest(std::chrono::milliseconds(400));
  KJ_REQUIRE(worker.creditRefusal() == "full: peer journal sync lag");
  const auto behind = worker.validate(SOURCE, data(4)).wait(io.waitScope);
  KJ_REQUIRE(behind.refusal == "full: peer journal sync lag" && worker.snapshot().syncedBytes == 0);
  releaseSync.set_value();
  until([&] { return worker.snapshot().syncedBytes == 3 * entrySize; });
  KJ_REQUIRE(worker.snapshot().syncedDataGeneration == third.dataGeneration);
  KJ_REQUIRE(worker.creditRefusal().empty());
  constexpr auto BUSY_READ = "peer journal read staging is in use";
  PeerJournalWorker::Receipt fourth;
  {
    PausedIo diskRead(nextReadGate);
    auto pending = read(worker, firstReceipt, SOURCE, 1);
    diskRead.wait(timer, io.waitScope);
    KJ_REQUIRE(!pending.poll(io.waitScope));
    refusedRead(worker, firstReceipt, SOURCE, 1, BUSY_READ);
    fourth = worker.append(validate(worker, 4), worker.now()).wait(io.waitScope);
    KJ_REQUIRE(fourth.position.has_value() && fourth.dataGeneration == 4);
    KJ_REQUIRE(worker.snapshot().syncedDataGeneration == third.dataGeneration);
    diskRead.resume();
    const auto recovered = pending.wait(io.waitScope);
    KJ_REQUIRE(recovered.entry().nodeSequence == 1 && recovered.entry().encoded == *data(1));
    refusedRead(worker, firstReceipt, SOURCE, 1, BUSY_READ);
    refusesCompareNow(firstReceipt, BUSY_READ);
  }
  {
    PausedIo diskRead(nextReadGate);
    auto pending = compare(firstReceipt, firstChecksum, *firstEncoded);
    diskRead.wait(timer, io.waitScope);
    KJ_REQUIRE(!pending.poll(io.waitScope));
    auto fault = kj::runCatchingExceptions([&] { read(worker, firstReceipt, SOURCE, 1); });
    KJ_IF_SOME(error, fault) {
      KJ_REQUIRE(std::string_view(error.getDescription().cStr()).find(BUSY_READ) != std::string::npos);
    } else {
      KJ_FAIL_REQUIRE("a pending comparison should hold the read slot");
    }
    diskRead.resume();
    KJ_REQUIRE(pending.wait(io.waitScope));
  }
  {
    PausedIo diskRead(nextReadGate);
    {
      auto cancelled = compare(firstReceipt, firstChecksum, *firstEncoded);
      diskRead.wait(timer, io.waitScope);
    }
    refusesCompareNow(firstReceipt, BUSY_READ);
    diskRead.resume();
    until([&] {
      auto fault = kj::runCatchingExceptions([&] { KJ_REQUIRE(compare(firstReceipt, firstChecksum, *firstEncoded)
          .wait(io.waitScope)); });
      KJ_IF_SOME(error, fault) {
        KJ_REQUIRE(std::string_view(error.getDescription().cStr()).find(BUSY_READ) != std::string::npos);
        return false;
      }
      return true;
    });
  }
  auto conflicting = *firstEncoded;
  conflicting.back() ^= 1;
  KJ_REQUIRE(!compare(firstReceipt, firstChecksum, std::move(conflicting)).wait(io.waitScope));
  auto mismatchedChecksum = compare(firstReceipt, firstChecksum ^ 1, *firstEncoded);
  KJ_IF_SOME(error, kj::runCatchingExceptions([&] { mismatchedChecksum.wait(io.waitScope); })) {
    KJ_REQUIRE(std::string_view(error.getDescription().cStr()).find("checksum differs from its receipt") !=
        std::string::npos);
  } else {
    KJ_FAIL_REQUIRE("invalid disk evidence should reject the comparison promise");
  }
  {
    PausedIo diskRead(nextReadGate);
    {
      auto cancelled = read(worker, firstReceipt, SOURCE, 1);
      diskRead.wait(timer, io.waitScope);
    }
    refusedRead(worker, firstReceipt, SOURCE, 1, BUSY_READ);
    diskRead.resume();
    until([&] {
      auto fault = kj::runCatchingExceptions([&] {
        const auto recovered = read(worker, firstReceipt, SOURCE, 1).wait(io.waitScope);
        KJ_REQUIRE(recovered.entry().nodeSequence == 1 && recovered.entry().encoded == *data(1));
      });
      KJ_IF_SOME(error, fault) {
        KJ_REQUIRE(std::string_view(error.getDescription().cStr()).find(BUSY_READ) != std::string::npos);
        return false;
      }
      return true;
    });
  }
  auto otherReceiver = SOURCE;
  ++otherReceiver.receiverEpoch;
  refusedRead(worker, firstReceipt, otherReceiver, 1, "identity differs from its receipt");
  refusedRead(worker, firstReceipt, SOURCE, 2, "identity differs from its receipt");
  const auto diskFull = worker.append(validate(worker, 5), worker.now()).wait(io.waitScope);
  KJ_REQUIRE(!diskFull.position && !diskFull.dataGeneration && diskFull.refusal == "full: peer journal disk budget");

  worker.advanceClockForTest(std::chrono::milliseconds(200));
  until([&] { return worker.snapshot().syncedBytes == 4 * entrySize; });
  KJ_REQUIRE(worker.snapshot().syncedDataGeneration == fourth.dataGeneration);
  const std::array receipts{firstReceipt, secondReceipt, third, fourth};
  for (size_t i = 0; i < receipts.size(); ++i) {
    const auto& receipt = receipts[i];
    unsigned records = 0;
    const auto scanned = PeerJournalFile::scan(live / (std::to_string(receipt.dataGeneration) + ".data"), RECORD_LIMIT,
        [&](PeerJournalFile::Entry&& entry) {
      KJ_REQUIRE(++records == 1 && entry.encoded == *data(i + 1));
      KJ_REQUIRE(entry.position.offset == receipt.position->offset && entry.position.end == receipt.position->end);
    });
    KJ_REQUIRE(scanned.end == PeerJournalFile::Scan::End::COMPLETE && records == 1);
  }

  const auto repair = directory / "short-write";
  std::filesystem::create_directory(repair);
  PeerJournalWorker repaired({repair, RECORD_LIMIT, 4 * entrySize, 4 * entrySize, RECORD_LIMIT, 1,
      std::chrono::milliseconds(1000), Clock::time_point{}});
  until([&] { return repaired.creditRefusal().empty(); });
  const auto prefix = repaired.append(validate(repaired, 1), repaired.now()).wait(io.waitScope);
  KJ_REQUIRE(prefix.position.has_value());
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
  const auto failedWrite = repaired.append(validate(repaired, 2), repaired.now()).wait(io.waitScope);
  timer.timeoutAfter(30 * kj::SECONDS, kj::mv(repairEntered.promise)).wait(io.waitScope);
  KJ_REQUIRE(!failedWrite.position && !failedWrite.dataGeneration &&
      failedWrite.refusal == "full: peer journal append failed" && shortWriteSteps == 0);
  KJ_REQUIRE(repaired.creditRefusal() == "full: peer journal repair required");
  KJ_REQUIRE(repaired.snapshot().syncedBytes == 0 && std::filesystem::file_size(repair / "1.data") == entrySize);
  releaseRepair.set_value();
  until([&] { return repaired.snapshot().syncedBytes == entrySize && repaired.creditRefusal().empty(); });
  KJ_REQUIRE(repaired.snapshot().reservedBytes == entrySize && repaired.snapshot().syncedDataGeneration == prefix.dataGeneration);
  const auto successor = repaired.append(validate(repaired, 3), repaired.now()).wait(io.waitScope);
  KJ_REQUIRE(successor.position.has_value() && successor.position->offset == 0);
  repaired.advanceClockForTest(std::chrono::milliseconds(500));
  until([&] { return repaired.snapshot().syncedBytes == 2 * entrySize; });

  const auto emptyRepairs = directory / "empty-repairs";
  std::filesystem::create_directory(emptyRepairs);
  PeerJournalWorker emptyFiles({emptyRepairs, RECORD_LIMIT, entrySize, entrySize, RECORD_LIMIT, 1,
      std::chrono::milliseconds(150), Clock::time_point{}});
  until([&] { return emptyFiles.creditRefusal().empty(); });
  for (unsigned attempt = 1; attempt <= 24; ++attempt) {
    auto record = validate(emptyFiles, 1);
    shortWriteSteps = 2;
    const auto failed = emptyFiles.append(std::move(record), emptyFiles.now()).wait(io.waitScope);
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
  const auto afterFaults = emptyFiles.append(validate(emptyFiles, 1), emptyFiles.now()).wait(io.waitScope);
  KJ_REQUIRE(afterFaults.position.has_value() && afterFaults.position->offset == 0);
  emptyFiles.advanceClockForTest(std::chrono::milliseconds(75));
  until([&] { return emptyFiles.snapshot().syncedBytes == entrySize; });

  const auto emptySyncFailure = directory / "empty-sync-failure";
  std::filesystem::create_directory(emptySyncFailure);
  PeerJournalWorker emptyBadDisk({emptySyncFailure, RECORD_LIMIT, entrySize, entrySize, RECORD_LIMIT, 1,
      std::chrono::milliseconds(150), Clock::time_point{}});
  until([&] { return emptyBadDisk.creditRefusal().empty(); });
  auto badFirst = validate(emptyBadDisk, 1);
  failNextDataSync = true;
  shortWriteSteps = 2;
  const auto rejectedFirst = emptyBadDisk.append(std::move(badFirst), emptyBadDisk.now()).wait(io.waitScope);
  KJ_REQUIRE(!rejectedFirst.position && shortWriteSteps == 0);
  until([&] { return emptyBadDisk.creditRefusal() == "full: peer journal disk failure"; });
  const auto failedCleanup = emptyBadDisk.snapshot();
  KJ_REQUIRE(failedCleanup.reservedBytes == entrySize && failedCleanup.syncedBytes == 0 && !failNextDataSync.load());
  KJ_REQUIRE(failedCleanup.failedSyncFile == "1.data");
  KJ_REQUIRE(std::filesystem::is_regular_file(emptySyncFailure / "1.data"));

  const auto changedEntry = directory / "changed-entry";
  std::filesystem::create_directory(changedEntry);
  PeerJournalWorker replacedFile({changedEntry, RECORD_LIMIT, entrySize, entrySize, RECORD_LIMIT, 1,
      std::chrono::milliseconds(150), Clock::time_point{}});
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
  KJ_REQUIRE(!replacedFile.append(std::move(replacedFirst), replacedFile.now()).wait(io.waitScope).position);
  timer.timeoutAfter(30 * kj::SECONDS, kj::mv(removeEntered.promise)).wait(io.waitScope);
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
      std::chrono::milliseconds(50), Clock::time_point{}});
  until([&] { return badDisk.creditRefusal().empty(); });
  const auto covered = badDisk.append(validate(badDisk, 1), badDisk.now()).wait(io.waitScope);
  KJ_REQUIRE(covered.position.has_value() && covered.dataGeneration == 1);
  badDisk.advanceClockForTest(std::chrono::milliseconds(25));
  until([&] { return badDisk.snapshot().syncedDataGeneration == covered.dataGeneration; });
  failNextDataSync = true;
  const auto failedSyncReceipt = badDisk.append(validate(badDisk, 2), badDisk.now()).wait(io.waitScope);
  KJ_REQUIRE(failedSyncReceipt.position.has_value() && failedSyncReceipt.dataGeneration == 2);
  badDisk.advanceClockForTest(std::chrono::milliseconds(25));
  until([&] { return badDisk.creditRefusal() == "full: peer journal disk failure"; });
  const auto failedState = badDisk.snapshot();
  KJ_REQUIRE(failedState.syncedDataGeneration == covered.dataGeneration && failedState.syncedBytes == entrySize);
  KJ_REQUIRE(failedState.restartRequired && failedState.failedSyncFile == "2.data" && !failNextDataSync.load());
  KJ_REQUIRE(read(badDisk, covered, SOURCE, 1).wait(io.waitScope).entry().encoded == *data(1));
  refusedRead(badDisk, failedSyncReceipt, SOURCE, 2, "not covered by a completed sync");
  unsigned retained = 0;
  const auto scanned = PeerJournalFile::scan(failing / "2.data", RECORD_LIMIT,
      [&](PeerJournalFile::Entry&& entry) { KJ_REQUIRE(++retained == 1 && entry.encoded == *data(2)); });
  KJ_REQUIRE(retained == 1 && scanned.end == PeerJournalFile::Scan::End::COMPLETE);
}

void runPeerJournalCreditTests() {
  auto temp = (std::filesystem::temp_directory_path() / "peer-journal-credit-XXXXXX").string();
  KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
  KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
  const std::filesystem::path directory(temp);
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  constexpr auto interval = std::chrono::milliseconds(100);
  const auto lag = "full: peer journal sync lag";
  const auto failed = "full: peer journal disk failure";
  auto until = [&](auto condition) {
    const auto deadline = timer.now() + 30 * kj::SECONDS;
    while (!condition()) {
      KJ_REQUIRE(timer.now() < deadline, "peer journal credit test did not reach the expected state");
      timer.afterDelay(2 * kj::MILLISECONDS).wait(io.waitScope);
    }
  };
  auto makeWorker = [&](const char* name, uint32_t limit = RECORD_LIMIT) {
    auto path = directory / name;
    std::filesystem::create_directory(path);
    auto worker = std::make_shared<PeerJournalWorker>(PeerJournalWorker::Settings{
        path, limit, limit, limit, limit, 4, interval,
        PeerJournalWorker::Clock::time_point{}});
    until([&] { return worker->creditRefusal().empty(); });
    return worker;
  };
  auto encoded = [](uint64_t sequence) { return encodedRecord(SOURCE.nodeEpoch, sequence); };
  auto frame = [&](uint64_t sequence) { return frameRecords({encoded(sequence)}); };
  auto validate = [&](PeerJournalWorker& worker, uint64_t sequence) {
    return worker.validate(SOURCE, std::make_shared<const std::string>(encoded(sequence))).wait(io.waitScope);
  };

  {
    const auto journal = directory / "index-budget-journal";
    const auto stack = directory / "index-budget-holder";
    std::filesystem::create_directory(journal);
    std::filesystem::create_directory(stack);
    auto budgetWorker = std::make_shared<PeerJournalWorker>(PeerJournalWorker::Settings{
        journal, RECORD_LIMIT, RECORD_LIMIT, 2 * RECORD_LIMIT, RECORD_LIMIT, 4, interval,
        PeerJournalWorker::Clock::time_point{}, 4096});
    until([&] { return budgetWorker->creditRefusal().empty(); });
    const PeerJournalSource other{"other", SOURCE.nodeEpoch, "other-instance", SOURCE.receiverEpoch};
    MembershipView membership;
    membership.heldEpochs.insert(std::to_string(SOURCE.receiverEpoch));
    for (const auto& source : {SOURCE, other}) {
      membership.members.emplace(source.nodeId, Member{.id = source.nodeId, .epoch = std::to_string(source.nodeEpoch),
          .instance = source.instance});
    }
    ObjectStoreConfig store;
    store.backend = "directory";
    store.directory = temp;
    store.endpoint = "unused";
    enum class ReceiptFault { NONE, MISSING_GENERATION, SHORT_EXTENT };
    ReceiptFault fault = ReceiptFault::NONE;
    DurableLog::Hooks hooks;
    hooks.peerJournal = budgetWorker;
    hooks.evictSyncedPeerPayloads = true;
    hooks.peerJournalReceiptForTest = [&](uint64_t& generation, PeerJournalFile::Position& position) {
      if (fault == ReceiptFault::MISSING_GENERATION) generation = 0;
      if (fault == ReceiptFault::SHORT_EXTENT) position.end = position.offset;
    };
    DurableLog holder({"receiver", "instance", stack, {}}, store, io.provider->getNetwork(), timer,
        *io.lowLevelProvider, membership, std::move(hooks));
    holder.setNodeEpoch(SOURCE.receiverEpoch).wait(io.waitScope);
    const auto open = [&](const PeerJournalSource& source) {
      uint64_t stream = 0;
      KJ_REQUIRE(holder.openIncoming(source.nodeId, source.nodeEpoch, source.instance,
          std::to_string(source.receiverEpoch), 1, stream, true).empty());
      return stream;
    };
    const auto submit = [&](uint64_t stream, uint64_t sequence) {
      return holder.appendPersistentIncoming(stream, frame(sequence), false, 0);
    };
    auto primary = open(SOURCE);
    const auto secondary = open(other);
    {
      PausedIo writing(nextWriteGate);
      auto pending = submit(primary, 1);
      writing.wait(timer, io.waitScope);
      KJ_REQUIRE(holder.peerJournalIndexBytes >= 256 && holder.incoming.at(primary).held.empty());
      shortWriteSteps = 2;
      writing.resume();
      const auto failed = pending.wait(io.waitScope);
      KJ_REQUIRE(failed.accepted == 0 && failed.refusal == "full: peer journal append failed");
      KJ_REQUIRE(holder.peerJournalIndexBytes == 0 && shortWriteSteps == 0);
    }
    until([&] { return budgetWorker->creditRefusal().empty(); });
    KJ_REQUIRE(submit(primary, 1).wait(io.waitScope).accepted == 1);
    const auto charge = holder.peerJournalIndexBytes;
    KJ_REQUIRE(charge >= 256 && charge == holder.incoming.at(primary).positions.at(1).indexCharge);
    KJ_REQUIRE(holder.json().find("\"recordIndexBytes\":\"" + std::to_string(charge) + "\"") != std::string::npos);
    KJ_REQUIRE(holder.peerJournalIndexLimit() == 2 * RECORD_LIMIT);
    holder.settings.config.peerBufferBytes = 4 * charge;
    KJ_REQUIRE(holder.peerJournalIndexLimit() == charge && holder.incomingRoom(frame(2).size()));
    const auto before = budgetWorker->snapshot();
    const auto refused = submit(secondary, 2).wait(io.waitScope);
    KJ_REQUIRE(refused.accepted == 0 && refused.refusal == "full: peer journal record index budget");
    KJ_REQUIRE(holder.incoming.at(secondary).refusedRecords == 1);
    holder.closeIncoming(primary);
    primary = open(SOURCE);
    const auto duplicate = submit(primary, 1).wait(io.waitScope);
    KJ_REQUIRE(duplicate.accepted == 1 && duplicate.refusal.empty() && holder.peerJournalIndexBytes == charge);
    const auto after = budgetWorker->snapshot();
    KJ_REQUIRE(after.appendedBytes == before.appendedBytes && after.reservedBytes == before.reservedBytes);
    holder.trimPersistentIncoming(primary, 1).wait(io.waitScope);
    KJ_REQUIRE(holder.peerJournalIndexBytes == 0);
    KJ_REQUIRE(submit(secondary, 2).wait(io.waitScope).accepted == 2);
    KJ_REQUIRE(holder.peerJournalIndexBytes == charge);
    holder.dropPersistentIncoming(secondary, 1, [](size_t) { return uint64_t(2); }).wait(io.waitScope);
    KJ_REQUIRE(holder.peerJournalIndexBytes == 0);

    for (const auto sequence : {3u, 4u}) {
      PausedIo writing(nextWriteGate);
      auto pending = submit(primary, sequence);
      writing.wait(timer, io.waitScope);
      KJ_REQUIRE(holder.peerJournalIndexBytes == charge && holder.incomingBytes == 0);
      if (sequence == 3) {
        holder.trimPersistentIncoming(primary, sequence).wait(io.waitScope);
      } else {
        holder.dropPersistentIncoming(primary, 1, [&](size_t) { return uint64_t(sequence); }).wait(io.waitScope);
      }
      KJ_REQUIRE(holder.peerJournalIndexBytes == charge && !holder.incoming.at(primary).positions.contains(sequence));
      writing.resume();
      const auto retired = pending.wait(io.waitScope);
      KJ_REQUIRE(retired.accepted == 0 && retired.refusal == "the persistent record was retired");
      KJ_REQUIRE(holder.peerJournalIndexBytes == 0 && holder.incomingBytes == 0 &&
          holder.pendingPeerAppendBytes == 0 && !holder.incoming.at(primary).positions.contains(sequence));
    }
    {
      PausedIo writing(nextWriteGate);
      auto pending = submit(primary, 5);
      writing.wait(timer, io.waitScope);
      KJ_REQUIRE(holder.peerJournalIndexBytes == charge);
      holder.closeIncoming(primary);
      primary = open(SOURCE);
      writing.resume();
      const auto retired = pending.wait(io.waitScope);
      auto& restored = holder.incoming.at(primary);
      KJ_REQUIRE(retired.accepted == 0 && retired.refusal == "this persistent stream was retired");
      KJ_REQUIRE(restored.positions.at(5).indexCharge == charge && restored.uncredited.contains(5));
      KJ_REQUIRE(holder.peerJournalIndexBytes == charge && holder.incomingBytes == encoded(5).size());
      KJ_REQUIRE(submit(primary, 5).wait(io.waitScope).accepted == 5 && !restored.uncredited.contains(5));
      KJ_REQUIRE(holder.peerJournalIndexBytes == charge);
      holder.trimPersistentIncoming(primary, 5).wait(io.waitScope);
      KJ_REQUIRE(holder.peerJournalIndexBytes == 0 && holder.incomingBytes == 0);
    }
    for (const auto invalid : {ReceiptFault::MISSING_GENERATION, ReceiptFault::SHORT_EXTENT}) {
      fault = invalid;
      const auto bytes = budgetWorker->snapshot().appendedBytes;
      const auto sequence = invalid == ReceiptFault::MISSING_GENERATION ? 6u : 7u;
      PausedIo writing(nextWriteGate);
      auto pending = submit(primary, sequence);
      writing.wait(timer, io.waitScope);
      KJ_REQUIRE(holder.peerJournalIndexBytes == charge);
      writing.resume();
      const auto refused = pending.wait(io.waitScope);
      KJ_REQUIRE(refused.accepted == 0 && refused.refusal == "the peer journal could not append");
      KJ_REQUIRE(budgetWorker->snapshot().appendedBytes > bytes && holder.peerJournalIndexBytes == 0 &&
          holder.incomingBytes == 0 && holder.pendingPeerAppendBytes == 0 &&
          !holder.incoming.at(primary).positions.contains(sequence));
    }
    fault = ReceiptFault::NONE;
    KJ_REQUIRE(submit(primary, 8).wait(io.waitScope).accepted == 8 && holder.peerJournalIndexBytes == charge);
    holder.settings.config.peerBufferBytes = 4 * RECORD_LIMIT;
    for (uint64_t sequence = 9; sequence <= 73; ++sequence)
      KJ_REQUIRE(submit(primary, sequence).wait(io.waitScope).accepted == sequence);
    budgetWorker->advanceClockForTest(interval / 2);
    until([&] { return budgetWorker->snapshot().syncedDataGeneration >=
        holder.incoming.at(primary).positions.at(73).journalLocation->generation; });
    KJ_REQUIRE(holder.peerJournalIndexBytes == 66 * charge && holder.peerEvictions.size() == 66);
    KJ_REQUIRE(holder.evictSyncedPeerPayloadBatch());
    KJ_REQUIRE(holder.peerJournalIndexBytes == 66 * charge && holder.peerEvictions.size() == 2 &&
        holder.incomingBytes == 2 * encoded(8).size());
    holder.dropPersistentIncoming(primary, 1, [](size_t) { return uint64_t(72); }).wait(io.waitScope);
    KJ_REQUIRE(holder.peerEvictions.size() == 1 && holder.peerJournalIndexBytes == 65 * charge);
    KJ_REQUIRE(!holder.evictSyncedPeerPayloadBatch() && holder.peerEvictions.empty() && holder.incomingBytes == 0 &&
        holder.peerJournalIndexBytes == 65 * charge);
  }

  {
    const auto journal = directory / "held-tail-journal";
    const auto stack = directory / "held-tail-holder";
    std::filesystem::create_directory(journal);
    std::filesystem::create_directory(stack);
    const auto frameBytes = PeerJournalFile(directory / "tail-entry-probe", RECORD_LIMIT)
        .append(SOURCE, encoded(1)).end;
    auto tailWorker = std::make_shared<PeerJournalWorker>(PeerJournalWorker::Settings{
        journal, RECORD_LIMIT, 2 * frameBytes, RECORD_LIMIT, RECORD_LIMIT, 4, interval,
        PeerJournalWorker::Clock::time_point{}});
    until([&] { return tailWorker->creditRefusal().empty(); });
    MembershipView member;
    member.heldEpochs.insert(std::to_string(SOURCE.receiverEpoch));
    ObjectStoreConfig store;
    store.backend = "directory";
    store.directory = temp;
    store.endpoint = "unused";
    DurableLog::Hooks tailHooks;
    tailHooks.peerJournal = tailWorker;
    tailHooks.evictSyncedPeerPayloads = true;
    kj::TimerImpl clock(timer.now());
    DurableLog::Settings tailSettings{"receiver", "instance", stack, {}, true, 0, 1000};
    tailSettings.config.recoverParallelism = 1;
    DurableLog holder(std::move(tailSettings), store, io.provider->getNetwork(), clock,
        *io.lowLevelProvider, member, std::move(tailHooks));
    holder.setNodeEpoch(SOURCE.receiverEpoch).wait(io.waitScope);
    uint64_t id = 0;
    KJ_REQUIRE(holder.openIncoming(SOURCE.nodeId, SOURCE.nodeEpoch, SOURCE.instance,
        std::to_string(SOURCE.receiverEpoch), 1, id, true).empty());
    for (uint64_t seq = 1; seq <= 4; ++seq) {
      const auto reply = holder.appendPersistentIncoming(id, frame(seq), false, 0).wait(io.waitScope);
      KJ_REQUIRE(reply.accepted == seq && reply.refusal.empty());
    }
    tailWorker->advanceClockForTest(interval / 2);
    until([&] { return tailWorker->snapshot().syncedBytes == 4 * frameBytes; });
    auto& held = holder.incoming.at(id);
    KJ_REQUIRE(held.positions.at(1).journalLocation->generation != held.positions.at(3).journalLocation->generation);
    DurableTailAsk ask{std::string(64, 'a'), SOURCE.nodeId, 0, 1, SOURCE.nodeEpoch, 0, std::string(64, 'b')};
    const auto pageBytes = encoded(1).size();
    const auto refused = [](const DurableTailAnswer& page, std::string_view reason) {
      KJ_REQUIRE(page.refusal == reason && page.records.empty() && !page.count && !page.more && !page.lastSeq);
    };
    {
      const auto second = frame(2);
      const auto split = second.size() / 2;
      const auto prefix = holder.appendPersistentIncoming(id, std::string_view(second).substr(0, split), true, 0)
          .wait(io.waitScope);
      KJ_REQUIRE(prefix.refusal.empty());
      const auto indexBytes = holder.peerJournalIndexBytes;
      KJ_REQUIRE(!holder.evictSyncedPeerPayloadBatch());
      KJ_REQUIRE(held.held.at(1).empty() && held.held.at(3).empty() && held.held.at(4).empty() && !held.held.at(2).empty());
      PausedIo reading(nextReadGate);
      auto pending = holder.readRemoteTail(ask);
      reading.wait(timer, io.waitScope);
      const auto last = holder.appendPersistentIncoming(id, std::string_view(second).substr(split), false, split)
          .wait(io.waitScope);
      KJ_REQUIRE(last.accepted == 2 && last.refusal.empty());
      KJ_REQUIRE(!holder.evictSyncedPeerPayloadBatch() && holder.peerEvictions.empty());
      KJ_REQUIRE(held.held.at(2).empty() && holder.incomingBytes == 0 && holder.peerJournalIndexBytes == indexBytes);
      reading.resume();
      refused(pending.wait(io.waitScope), "the peer tail changed while reading the journal");
      KJ_REQUIRE(holder.peerRecoveryStaging.expired());
      const auto retried = holder.readRemoteTail(ask).wait(io.waitScope);
      KJ_REQUIRE(retried.refusal.empty() && retried.count == 4 && !retried.more);
      for (size_t n = 0; n < retried.records.size(); ++n)
        KJ_REQUIRE(encodeLogRecord(retried.records[n].record) == encoded(n + 1));
    }
    {
      const auto byteFrame = frame(5);
      const auto split = byteFrame.size() / 2;
      const auto tail = std::string_view(byteFrame);
      KJ_REQUIRE(holder.appendPersistentIncoming(id, tail, false, 0).wait(io.waitScope).accepted == 5);
      const auto position = *held.positions.at(5).journalLocation;
      KJ_REQUIRE(holder.appendPersistentIncoming(id, tail.substr(0, split), true, 0).wait(io.waitScope).refusal.empty());
      tailWorker->advanceClockForTest(interval / 2);
      until([&] { return tailWorker->snapshot().syncedDataGeneration >= position.generation; });
      KJ_REQUIRE(!holder.evictSyncedPeerPayloadBatch() && !held.held.at(5).empty());
      clock.advanceTo(clock.now() + 1000 * kj::MILLISECONDS);
      KJ_REQUIRE(!holder.evictSyncedPeerPayloadBatch() && held.held.at(5).empty());
      const auto orphaned = holder.appendPersistentIncoming(id, tail.substr(split), false, split).wait(io.waitScope);
      KJ_REQUIRE(orphaned.accepted == 0 && orphaned.refusal == "full: retry the persistent record from its first piece");
      KJ_REQUIRE(holder.appendPersistentIncoming(id, tail, false, 0).wait(io.waitScope).accepted == 5);
      holder.dropIncoming(id, {5});
    }
    {
      const auto first = holder.readRemoteTailPage(ask, pageBytes).wait(io.waitScope);
      KJ_REQUIRE(first.count == 1 && first.firstSeq == 1 && first.lastSeq == 1 && first.more && first.refusal.empty());
      KJ_REQUIRE(encodeLogRecord(first.records.front().record) == encoded(1));
      KJ_REQUIRE(!holder.peerRecoveryStaging.expired());
      constexpr auto busy = "full: peer journal recovery staging is in use";
      refused(holder.readRemoteTailPage(ask, pageBytes).wait(io.waitScope), busy);
      const auto retry = holder.appendPersistentIncoming(id, frame(1), false, 0).wait(io.waitScope);
      KJ_REQUIRE(retry.accepted == 0 && retry.refusal == busy);
    }
    KJ_REQUIRE(holder.peerRecoveryStaging.expired());
    {
      const auto lease = tailWorker->readSynced(*held.positions.at(1).journalLocation, SOURCE, 1).wait(io.waitScope);
      refused(holder.readRemoteTailPage(ask, pageBytes).wait(io.waitScope), "full: peer journal read staging is in use");
    }
    KJ_REQUIRE(holder.peerRecoveryStaging.expired());
    {
      const auto start = PeerJournalWorker::Clock::now();
      auto next = ask;
      uint64_t records = 0, pages = 0, bytes = 0;
      do {
        const auto page = holder.readTailPage(next, false, pageBytes).wait(io.waitScope);
        KJ_REQUIRE(page.refusal.empty() && page.count == 1 && page.firstSeq == records + 1 && page.lastSeq == page.firstSeq);
        const auto wire = encodeLogRecord(page.records.front().record);
        KJ_REQUIRE(wire == encoded(page.firstSeq));
        bytes += wire.size();
        ++pages;
        records += page.count;
        next.afterSeq = page.lastSeq;
        if (!page.more) break;
      } while (true);
      KJ_REQUIRE(records == 4 && pages == 4 && bytes == 4 * pageBytes && holder.peerRecoveryStaging.expired());
      const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
          PeerJournalWorker::Clock::now() - start).count();
      KJ_LOG(INFO, "held tail drained through the page service", records, pages, bytes, elapsed);
    }
    {
      const auto wholePage = frameRecords({encoded(1), encoded(2), encoded(3), encoded(4)});
      const auto nextPage = frameRecords({encoded(3), encoded(4)});
      const auto destination = std::to_string(SOURCE.receiverEpoch);
      auto request = [&](v1::rpc::PeerServer::Client& peer, uint64_t after, const std::string& epoch) {
        auto call = peer.fetchDurableTailRequest();
        auto fields = call.initRequest();
        fields.setNamespaceId(ask.namespaceId.c_str());
        fields.setShard(ask.shard);
        fields.setShardEpoch(ask.shardEpoch);
        fields.setOwnerNodeId(ask.ownerNodeId.c_str());
        fields.setOwnerNodeEpoch(ask.ownerNodeEpoch);
        fields.setObjectId(ask.objectId.c_str());
        fields.setAfterSeq(after);
        fields.setDestinationEpoch(epoch.c_str());
        return call.send().dropPipeline();
      };
      auto check = [](auto& response, uint64_t firstSeq, uint32_t count, const std::string& expected) {
        auto result = response.getResult();
        const auto data = result.getRecords();
        KJ_REQUIRE(result.getRefused().size() == 0 && result.getCount() == count && !result.getMore());
        KJ_REQUIRE(result.getFirstSeq() == firstSeq && result.getLastSeq() == 4 && result.getDroppedTo() == 0);
        KJ_REQUIRE(std::string_view(reinterpret_cast<const char*>(data.begin()), data.size()) == expected);
      };
      auto refuse = [](auto& response, kj::StringPtr why) {
        auto result = response.getResult();
        KJ_REQUIRE(result.getRefused() == why && result.getRecords().size() == 0);
        KJ_REQUIRE(!result.getCount() && !result.getLastSeq() && !result.getMore());
      };
      enum class Completion { WRITE, DISCONNECT, DEADLINE };
      for (const auto completion : {Completion::WRITE, Completion::DISCONNECT, Completion::DEADLINE}) {
        const bool queued = completion != Completion::WRITE;
        auto slow = io.provider->newTwoWayPipe();
        auto healthy = io.provider->newTwoWayPipe();
        const auto start = kj::origin<kj::TimePoint>();
        kj::TimerImpl watchdogTimer(start);
        PeerLivenessClock watchdogClock(watchdogTimer);
        PeerReceiveLiveness watchdog(watchdogClock);
        auto advance = [&](kj::Duration elapsed) {
          const auto until = start + elapsed;
          while (watchdogTimer.now() < until) {
            watchdogTimer.advanceTo(kj::min(until, watchdogTimer.now() + 250 * kj::MILLISECONDS));
            io.waitScope.poll();
          }
        };
        PauseTailReply outbound(*slow.ends[0]);
        CoarseTwoPartyServer slowServer(
            v1::rpc::PeerServer::Client(kj::heap<HeldTailRpcFixture>(holder, member, &watchdog)));
        CoarseTwoPartyServer healthyServer(v1::rpc::PeerServer::Client(kj::heap<HeldTailRpcFixture>(holder, member)));
        auto session = slowServer.accept(outbound).exclusiveJoin(watchdog.whenExpired());
        auto healthySession = healthyServer.accept(*healthy.ends[0]);
        CoarseTwoPartyClient slowClient(*slow.ends[1]), healthyClient(*healthy.ends[1]);
        auto slowPeer = slowClient.bootstrap().castAs<v1::rpc::PeerServer>();
        auto healthyPeer = healthyClient.bootstrap().castAs<v1::rpc::PeerServer>();
        timer.timeoutAfter(30 * kj::SECONDS, slowPeer.keepAliveRequest().send().ignoreResult()).wait(io.waitScope);
        timer.timeoutAfter(30 * kj::SECONDS, healthyPeer.keepAliveRequest().send().ignoreResult()).wait(io.waitScope);
        // A blocked keepalive reply also keeps the tail queued behind it.
        size_t sentPings = 0;
        kj::Promise<void> ping = kj::READY_NOW;
        if (queued) {
          outbound.arm(1);
          if (completion == Completion::DEADLINE) {
            ping = runPeerKeepalive(watchdogClock, [&] {
              ++sentPings;
              return slowPeer.keepAliveRequest().send().ignoreResult();
            }).then([] {
              KJ_FAIL_REQUIRE("the stalled peer's keepalive unexpectedly completed");
            }, [](kj::Exception&& error) {
              KJ_REQUIRE(error.getType() == kj::Exception::Type::DISCONNECTED);
            }).eagerlyEvaluate(nullptr);
            advance(PEER_KEEPALIVE_INTERVAL);
          } else {
            ping = slowPeer.keepAliveRequest().send().ignoreResult();
          }
          timer.timeoutAfter(30 * kj::SECONDS, outbound.whenPaused()).wait(io.waitScope);
          KJ_REQUIRE(outbound.pausedBytes() < wholePage.size());
        } else {
          outbound.arm(wholePage.size());
        }
        auto first = request(slowPeer, 0, destination);
        if (!queued) timer.timeoutAfter(30 * kj::SECONDS, outbound.whenPaused()).wait(io.waitScope);
        until([&] { return !holder.peerTailReply.expired() && holder.peerRecoveryStaging.expired(); });
        KJ_REQUIRE(!first.poll(io.waitScope));

        auto busy = timer.timeoutAfter(30 * kj::SECONDS, request(healthyPeer, 2, destination)).wait(io.waitScope);
        refuse(busy, "full: a disk-backed peer tail reply is still in the transport");
        KJ_REQUIRE(!first.poll(io.waitScope) && !holder.peerTailReply.expired());
        KJ_REQUIRE(holder.peerRecoveryStaging.expired());

        if (completion == Completion::DEADLINE) {
          advance(PEER_KEEPALIVE_TIMEOUT - kj::MILLISECONDS);
          KJ_REQUIRE(sentPings == 1 && !ping.poll(io.waitScope));
          advance(PEER_KEEPALIVE_TIMEOUT);
          KJ_REQUIRE(ping.poll(io.waitScope) && sentPings == 1);
          ping.wait(io.waitScope);

          // Keep the stream open after the sender's timeout to exercise the
          // receiver's independent deadline, as on an accepted CONNECT.
          const auto receiverDeadline = PEER_KEEPALIVE_INTERVAL + PEER_KEEPALIVE_TIMEOUT;
          advance(receiverDeadline - kj::MILLISECONDS);
          KJ_REQUIRE(!session.poll(io.waitScope) && !holder.peerTailReply.expired());
          advance(receiverDeadline);
          timer.timeoutAfter(30 * kj::SECONDS, kj::mv(session)).wait(io.waitScope);
          first = nullptr;
        } else if (completion == Completion::DISCONNECT) {
          session = nullptr;
          first = nullptr;
          ping = nullptr;
        } else {
          outbound.resume();
          auto firstReply = timer.timeoutAfter(30 * kj::SECONDS, kj::mv(first)).wait(io.waitScope);
          check(firstReply, 1, 4, wholePage);
        }
        until([&] { return holder.peerTailReply.expired(); });
        auto next = timer.timeoutAfter(30 * kj::SECONDS, request(healthyPeer, 2, destination)).wait(io.waitScope);
        check(next, 3, 2, nextPage);
        auto stale = timer.timeoutAfter(30 * kj::SECONDS, request(healthyPeer, 0, "99")).wait(io.waitScope);
        refuse(stale, "this node does not hold the epoch the request is for");
        until([&] { return holder.peerTailReply.expired() && holder.peerRecoveryStaging.expired(); });
      }
    }
    {
      PausedIo reading(nextReadGate);
      {
        auto cancelled = holder.readRemoteTailPage(ask, pageBytes);
        reading.wait(timer, io.waitScope);
      }
      KJ_REQUIRE(!holder.peerRecoveryStaging.expired());
      refused(holder.readRemoteTailPage(ask, pageBytes).wait(io.waitScope),
          "full: peer journal recovery staging is in use");
      reading.resume();
      until([&] { return holder.peerRecoveryStaging.expired(); });
    }
    {
      const auto ns = ask.namespaceId;
      const auto name = durableHostName(ns, ask.objectId, 2);
      const DurableLog::ObjectIdentity identity{ns, ask.objectId, "", 2, 2, ask.shard};
      auto& object = holder.objects[name];
      object.namespaceId = ns;
      object.objectId = ask.objectId;
      object.objectName = name;
      object.dataEpoch = 2;
      object.shardEpoch = 2;
      object.shard = ask.shard;
      object.state = DurableLog::ObjectState::REBUILDING;
      KJ_REQUIRE(holder.store->put(shardEpochKey(ns, ask.shard, 1),
          shardEpochJson({ns, SOURCE.nodeId, "first", SOURCE.instance, "nonce", "", ask.shard, 1,
                          SOURCE.nodeEpoch, 1, 1})).wait(io.waitScope).status == 200);
      KJ_REQUIRE(holder.store->put(shardEpochKey(ns, ask.shard, 2),
          shardEpochJson({ns, "receiver", "takeover", "instance", "nonce", SOURCE.nodeId, ask.shard, 2,
                          SOURCE.receiverEpoch, 2, 1, 1, SOURCE.nodeEpoch})).wait(io.waitScope).status == 200);
      // Supply the result of a completed membership listing. The directory
      // store supplies epoch objects, while fetchTails selects the local holder.
      auto discovery = std::make_shared<DurableLog::TailDiscovery>();
      discovery->complete = true;
      holder.recoveryDiscovery.emplace(
          kj::Promise<std::shared_ptr<const DurableLog::TailDiscovery>>(std::move(discovery)).fork());
      holder.recoveryDiscovering = true;
      const std::optional<ObjectManifest> noManifest;
      auto collect = [&](DurableLog::RebuildRun& run) {
        object.recoveryTails.clear();
        return holder.fetchTails(identity, noManifest, monotonicTimeMs(), run).eagerlyEvaluate(nullptr);
      };
      auto drive = [&](auto ready) {
        until([&] {
          clock.advanceTo(clock.now() + kj::MILLISECONDS);
          io.waitScope.poll();
          return ready();
        });
      };
      const auto budgetTick = [&](auto duration) {
        clock.advanceTo(clock.now() + duration);
        io.waitScope.poll();
      };
      {
        DurableLog::RebuildRun run;
        auto busy = std::optional(tailWorker->readSynced(*held.positions.at(1).journalLocation, SOURCE, 1).wait(io.waitScope));
        const auto before = holder.tailAnswers;
        auto pending = collect(run);
        drive([&] { return holder.tailAnswers >= before + 2; });
        KJ_REQUIRE(!pending.poll(io.waitScope));
        busy.reset();
        budgetTick(DurableLog::RECOVERY_WAKE_INTERVAL);
        drive([&] { return pending.poll(io.waitScope); });
        const auto result = pending.wait(io.waitScope);
        KJ_REQUIRE(result.cut && result.ownerSilent && object.recoveryTails.size() == 4);
        holder.rebuildMetadataBytes -= run.metadataBytes;
      }
      {
        DurableLog::RebuildRun run;
        const auto busy = tailWorker->readSynced(*held.positions.at(1).journalLocation, SOURCE, 1).wait(io.waitScope);
        const auto before = holder.tailAnswers;
        const auto bounded = holder.tailRecoveryBounded;
        auto pending = collect(run);
        drive([&] { return holder.tailAnswers >= before + 2; });
        budgetTick(DurableLog::RECOVERY_WAKE_INTERVAL);
        drive([&] { return holder.tailAnswers >= before + 3; });
        KJ_REQUIRE(!pending.poll(io.waitScope));
        budgetTick(10 * kj::SECONDS);
        drive([&] { return pending.poll(io.waitScope); });
        const auto result = pending.wait(io.waitScope);
        KJ_REQUIRE(result.cut && !result.ownerSilent && object.recoveryTails.empty() &&
            holder.tailRecoveryBounded == bounded + 1);
        holder.rebuildMetadataBytes -= run.metadataBytes;
      }
      {
        DurableLog::RebuildRun run;
        PausedIo reading(nextReadGate);
        const auto bounded = holder.tailRecoveryBounded;
        auto pending = collect(run);
        drive([&] { return reading.entered.promise.poll(io.waitScope); });
        reading.wait(timer, io.waitScope);
        budgetTick(1 * kj::SECONDS);
        KJ_REQUIRE(!pending.poll(io.waitScope));
        budgetTick(10 * kj::SECONDS);
        drive([&] { return pending.poll(io.waitScope); });
        const auto result = pending.wait(io.waitScope);
        KJ_REQUIRE(result.cut && !result.ownerSilent && object.recoveryTails.empty() &&
            holder.tailRecoveryBounded == bounded + 1 && !holder.peerRecoveryStaging.expired());
        reading.resume();
        until([&] { return holder.peerRecoveryStaging.expired(); });
        holder.rebuildMetadataBytes -= run.metadataBytes;
      }
    }
    {
      const auto at = *held.positions.at(3).journalLocation;
      int raw;
      KJ_SYSCALL(raw = ::open((journal / (std::to_string(at.generation) + ".data")).c_str(), O_RDWR | O_CLOEXEC));
      const kj::AutoCloseFd file(raw);
      const char original = encoded(3).back();
      const char bad = original ^ 1;
      KJ_REQUIRE(::pwrite(file.get(), &bad, 1, at.frame.end - 1) == 1);
      // A later bad record invalidates the whole selected page.
      refused(holder.readRemoteTail(ask).wait(io.waitScope), "the peer journal could not read the held tail");
      KJ_REQUIRE(::pwrite(file.get(), &original, 1, at.frame.end - 1) == 1);
    }
    {
      const auto at = *held.positions.at(3).journalLocation;
      const auto file = journal / (std::to_string(at.generation) + ".data");
      const auto saved = journal / "retained.data";
      std::filesystem::rename(file, saved);
      KJ_DEFER({
        std::error_code ignored;
        std::filesystem::rename(saved, file, ignored);
      });

      // The first generation still supplies an earlier record. A missing
      // later generation must refuse the whole page, without a cursor.
      refused(holder.readRemoteTail(ask).wait(io.waitScope), "the peer journal could not read the held tail");
      KJ_REQUIRE(holder.peerRecoveryStaging.expired());
      const auto before = tailWorker->snapshot();
      const auto retry = holder.appendPersistentIncoming(id, frame(3), false, 0).wait(io.waitScope);
      KJ_REQUIRE(retry.accepted == 0 && retry.refusal == "full: the peer journal could not verify a persistent retry");
      const auto after = tailWorker->snapshot();
      KJ_REQUIRE(after.appendedBytes == before.appendedBytes && after.reservedBytes == before.reservedBytes &&
          after.syncedBytes == before.syncedBytes && held.positions.at(3).journalLocation == at &&
          held.held.at(3).empty() && holder.peerRecoveryStaging.expired());

      std::filesystem::rename(saved, file);
      const auto restored = holder.readRemoteTail(ask).wait(io.waitScope);
      KJ_REQUIRE(restored.refusal.empty() && restored.count == 4 && restored.firstSeq == 1 && restored.lastSeq == 4 &&
          !restored.more);
    }
    {
      PausedIo reading(nextReadGate);
      auto pending = holder.readRemoteTail(ask);
      reading.wait(timer, io.waitScope);
      holder.trimIncoming(id, 1);
      reading.resume();
      refused(pending.wait(io.waitScope), "the peer tail changed while reading the journal");
    }
    KJ_REQUIRE(holder.peerRecoveryStaging.expired());
    {
      const auto trimmed = holder.readRemoteTail(ask).wait(io.waitScope);
      KJ_REQUIRE(trimmed.refusal.empty() && trimmed.count == 3 && trimmed.firstSeq == 2 && trimmed.droppedTo == 1);
    }
    const auto staleRead = [&](auto change) {
      PausedIo reading(nextReadGate);
      auto pending = holder.readRemoteTail(ask);
      reading.wait(timer, io.waitScope);
      change();
      reading.resume();
      refused(pending.wait(io.waitScope), "the peer tail changed while reading the journal");
      KJ_REQUIRE(holder.peerRecoveryStaging.expired());
    };
    staleRead([&] { holder.closeIncoming(id); });
    staleRead([&] { holder.setNodeEpoch(SOURCE.receiverEpoch + 1).wait(io.waitScope); });
    staleRead([&] { holder.fenceOwner(ask.namespaceId, ask.shard, ask.shardEpoch, "fixture raised the floor", false); });
    refused(holder.readRemoteTail(ask).wait(io.waitScope), "the requesting shard epoch has been fenced");
  }

  {
    auto worker = makeWorker("queued");
    auto first = validate(*worker, 1);
    auto second = validate(*worker, 2);
    auto third = validate(*worker, 3);
    KJ_REQUIRE(first.record.has_value() && second.record.has_value() && third.record.has_value());
    PausedIo writing(nextWriteGate);
    auto writingFirst = worker->append(std::move(*first.record), worker->now());
    writing.wait(timer, io.waitScope);
    auto queuedSecond = worker->append(std::move(*second.record), worker->now());
    KJ_REQUIRE(!queuedSecond.poll(io.waitScope));
    worker->advanceClockForTest(interval);
    auto validation = worker->validate(SOURCE, std::make_shared<const std::string>(encoded(4)));
    KJ_REQUIRE(validation.poll(io.waitScope), "behind validation must refuse while the write lane is blocked");
    const auto validationRefusal = validation.wait(io.waitScope);
    KJ_REQUIRE(!validationRefusal.record && validationRefusal.refusal == lag);
    auto late = worker->append(std::move(*third.record), worker->now());
    KJ_REQUIRE(late.poll(io.waitScope), "behind admission must refuse while the write lane is blocked");
    KJ_REQUIRE(late.wait(io.waitScope).refusal == lag);
    writing.resume();
    const auto firstReceipt = writingFirst.wait(io.waitScope);
    const auto secondReceipt = queuedSecond.wait(io.waitScope);
    KJ_REQUIRE(firstReceipt.position.has_value() && !secondReceipt.position && secondReceipt.refusal == lag);
    KJ_REQUIRE(worker->snapshot().appendedBytes == firstReceipt.position->end);
  }

  auto worker = makeWorker("receiver");
  MembershipView membership;
  membership.heldEpochs.insert(std::to_string(SOURCE.receiverEpoch));
  ObjectStoreConfig store;
  store.backend = "directory";
  store.directory = temp;
  store.endpoint = "unused";
  DurableLog::Hooks hooks;
  hooks.peerJournal = worker;
  DurableLog log({"receiver", "instance", directory, {}}, store, io.provider->getNetwork(), timer,
      *io.lowLevelProvider, membership, std::move(hooks));
  log.setNodeEpoch(SOURCE.receiverEpoch).wait(io.waitScope);
  auto open = [&] {
    uint64_t stream = 0;
    KJ_REQUIRE(log.openIncoming(SOURCE.nodeId, SOURCE.nodeEpoch, SOURCE.instance,
        std::to_string(SOURCE.receiverEpoch), 1, stream, true).empty());
    return stream;
  };
  auto stream = open();
  auto submit = [&](uint64_t sequence) {
    return log.appendPersistentIncoming(stream, frame(sequence), false, 0);
  };
  const auto journalFile = directory / "receiver" / "1.data";
  PausedIo writing(nextWriteGate);
  PausedIo syncing(nextSyncGate);
  auto reply = submit(1);
  writing.wait(timer, io.waitScope);
  const auto withheldCharge = log.peerJournalIndexBytes;
  worker->advanceClockForTest(interval);
  writing.resume();
  syncing.wait(timer, io.waitScope);
  const auto behindAfterWrite = reply.wait(io.waitScope);
  KJ_REQUIRE(behindAfterWrite.accepted == 0 && behindAfterWrite.refusal == lag);
  const auto appended = worker->snapshot();
  KJ_REQUIRE(appended.appendedBytes > 0 && appended.syncedBytes == 0 && appended.reservedBytes == appended.appendedBytes);
  KJ_REQUIRE(appended.failedSyncFile.empty());
  KJ_REQUIRE(withheldCharge != 0 && log.incoming.at(stream).uncredited.contains(1) &&
      log.peerJournalIndexBytes == withheldCharge && log.incoming.at(stream).positions.at(1).indexCharge == withheldCharge);
  KJ_REQUIRE(log.json().find("\"restartRequired\":false,\"failedSyncFile\":null") != std::string::npos);
  KJ_REQUIRE(std::filesystem::file_size(journalFile) == appended.appendedBytes);
  DurableTailAsk ask;
  ask.ownerNodeId = SOURCE.nodeId;
  ask.ownerNodeEpoch = SOURCE.nodeEpoch;
  KJ_REQUIRE(log.tailFor(ask).records.empty(), "withheld appends aren't in the live recovery tail");
  const auto behindAtAdmission = submit(2).wait(io.waitScope);
  KJ_REQUIRE(behindAtAdmission.accepted == 0 && behindAtAdmission.refusal == lag);

  syncing.resume();
  until([&] { return worker->snapshot().syncedBytes == appended.appendedBytes; });
  const auto retired = stream;
  log.closeIncoming(retired);
  KJ_REQUIRE(log.appendPersistentIncoming(retired, frame(1), false, 0).wait(io.waitScope).accepted == 0);
  stream = open();
  auto conflict = *decodeLogRecord(encoded(1));
  ++conflict.txn;
  const auto conflictReply = log.appendPersistentIncoming(stream, frameRecords({encodeLogRecord(conflict)}), false, 0)
      .wait(io.waitScope);
  KJ_REQUIRE(conflictReply.accepted == 0 && conflictReply.refusal.starts_with("conflicting"));
  const auto retryBytes = frame(1);
  const auto splitAt = retryBytes.size() / 2;
  const auto prefix = log.appendPersistentIncoming(stream, std::string_view(retryBytes).substr(0, splitAt), true, 0)
      .wait(io.waitScope);
  KJ_REQUIRE(prefix.accepted == 0 && prefix.refusal.empty());
  const auto retry = log.appendPersistentIncoming(stream, std::string_view(retryBytes).substr(splitAt), false, splitAt)
      .wait(io.waitScope);
  KJ_REQUIRE(retry.accepted == 1 && retry.refusal.empty() && log.tailFor(ask).records.size() == 1);
  KJ_REQUIRE(log.peerJournalIndexBytes == withheldCharge && !log.incoming.at(stream).uncredited.contains(1));
  KJ_REQUIRE(worker->snapshot().appendedBytes == appended.appendedBytes &&
      worker->snapshot().reservedBytes == appended.reservedBytes);
  KJ_REQUIRE(std::filesystem::file_size(journalFile) == appended.appendedBytes);

  KJ_REQUIRE(submit(2).wait(io.waitScope).accepted == 2);
  {
    auto& buffer = log.incoming.at(stream);
    const auto location = buffer.positions.at(1).journalLocation;
    KJ_REQUIRE(location.has_value());
    // Exercise the normal append entry point with a synced disk-only
    // receipt. The node's payload eviction is wired separately.
    const auto payload = std::exchange(buffer.held.at(1), {});
    buffer.bytes -= payload.size();
    log.incomingBytes -= payload.size();
    const auto limit = log.settings.config.peerBufferBytes;
    log.settings.config.peerBufferBytes = log.incomingBytes;  // Record 2 fills the ordinary payload budget.
    KJ_REQUIRE(!log.incomingRoom(1));
    const auto diskBefore = worker->snapshot();
    constexpr auto unreadable = "full: the peer journal could not verify a persistent retry";
    {
      // A live worker result makes readSynced throw before returning a
      // promise. The protocol reports a refusal and releases its reservation.
      const auto staged = worker->readSynced(*location, SOURCE, 1).wait(io.waitScope);
      KJ_REQUIRE(staged.entry().encoded == payload);
      const auto refused = submit(1).wait(io.waitScope);
      KJ_REQUIRE(refused.accepted == 0 && refused.refusal == unreadable);
    }
    const auto diskExact = submit(1).wait(io.waitScope);
    KJ_REQUIRE(diskExact.accepted == 1 && diskExact.refusal.empty());
    const auto diskConflict = log.appendPersistentIncoming(stream, frameRecords({encodeLogRecord(conflict)}), false, 0)
        .wait(io.waitScope);
    KJ_REQUIRE(diskConflict.accepted == 0 && diskConflict.refusal.starts_with("conflicting"));
    const auto diskPrefix = log.appendPersistentIncoming(stream, std::string_view(retryBytes).substr(0, splitAt), true, 0)
        .wait(io.waitScope);
    KJ_REQUIRE(diskPrefix.accepted == 0 && diskPrefix.refusal.starts_with("full:"));
    const auto diskContinuation =
        log.appendPersistentIncoming(stream, std::string_view(retryBytes).substr(splitAt), false, splitAt)
        .wait(io.waitScope);
    KJ_REQUIRE(diskContinuation.accepted == 0 && diskContinuation.refusal.starts_with("full:"));
    {
      PausedIo reading(nextReadGate);
      auto pending = submit(1);
      reading.wait(timer, io.waitScope);
      auto busy = submit(1);
      KJ_REQUIRE(!pending.poll(io.waitScope) && !busy.poll(io.waitScope));
      reading.resume();
      KJ_REQUIRE(pending.wait(io.waitScope).accepted == 1);
      const auto refused = busy.wait(io.waitScope);
      KJ_REQUIRE(refused.accepted == 0 && refused.refusal == "full: peer journal recovery staging is in use");
    }
    {
      PausedIo reading(nextReadGate);
      auto pending = submit(1);
      reading.wait(timer, io.waitScope);
      stream = open();
      reading.resume();
      const auto stale = pending.wait(io.waitScope);
      KJ_REQUIRE(stale.accepted == 0 && stale.refusal == "this persistent stream was retired");
      const auto afterReconnect = submit(1).wait(io.waitScope);
      KJ_REQUIRE(afterReconnect.accepted == 1 && afterReconnect.refusal.empty());
    }
    KJ_REQUIRE(worker->snapshot().appendedBytes == diskBefore.appendedBytes &&
        worker->snapshot().reservedBytes == diskBefore.reservedBytes && log.pendingPeerAppendBytes == 0);
    KJ_REQUIRE(log.peerRecoveryStaging.expired() && log.incoming.at(stream).held.at(1).empty());
    auto& current = log.incoming.at(stream);
    current.held.at(1) = payload;
    current.bytes += payload.size();
    log.incomingBytes += payload.size();
    log.settings.config.peerBufferBytes = limit;
  }
  const auto beforeFailedSync = worker->snapshot();
  failNextDataSync = true;
  worker->advanceClockForTest(interval / 2);
  until([&] { return worker->creditRefusal() == failed; });
  const auto duplicateAfterFailure = submit(1).wait(io.waitScope);
  const auto newAfterFailure = submit(3).wait(io.waitScope);
  KJ_REQUIRE(duplicateAfterFailure.accepted == 0 && duplicateAfterFailure.refusal == failed);
  KJ_REQUIRE(newAfterFailure.accepted == 0 && newAfterFailure.refusal == failed);
  const auto afterFailedSync = worker->snapshot();
  KJ_REQUIRE(afterFailedSync.syncedBytes == beforeFailedSync.syncedBytes &&
      afterFailedSync.reservedBytes == beforeFailedSync.reservedBytes &&
      afterFailedSync.appendedBytes == beforeFailedSync.appendedBytes && !failNextDataSync.load());
  KJ_REQUIRE(afterFailedSync.failedSyncFile == "2.data");
  KJ_REQUIRE(log.json().find("\"restartRequired\":true,\"failedSyncFile\":\"2.data\"") != std::string::npos);

  {
    constexpr uint32_t limit = 3 * APPEND_CHUNK_BYTES;
    constexpr uint64_t sequence = 12;
    auto fragmentWorker = makeWorker("fragmented-receipts", limit);
    const auto stack = directory / "fragmented-holder";
    std::filesystem::create_directory(stack);
    DurableLog::Hooks fragmentHooks;
    fragmentHooks.peerJournal = fragmentWorker;
    fragmentHooks.evictSyncedPeerPayloads = true;
    DurableLog holder({"receiver", "instance", stack, {}}, store, io.provider->getNetwork(), timer,
        *io.lowLevelProvider, membership, std::move(fragmentHooks));
    holder.setNodeEpoch(SOURCE.receiverEpoch).wait(io.waitScope);
    const auto openStream = [&] {
      uint64_t id = 0;
      KJ_REQUIRE(holder.openIncoming(SOURCE.nodeId, SOURCE.nodeEpoch, SOURCE.instance,
          std::to_string(SOURCE.receiverEpoch), 1, id, true).empty());
      return id;
    };
    auto id = openStream();
    const auto single = holder.appendPersistentIncoming(id, frame(1), false, 0).wait(io.waitScope);
    KJ_REQUIRE(single.accepted == 1 && single.refusal.empty());
    KJ_REQUIRE(holder.incoming.at(id).positions.at(1).retryChunkChecksums.empty());

    const auto framed = frameRecords({encodedRetryRecord(sequence)});
    KJ_REQUIRE(framed.size() > 2 * APPEND_CHUNK_BYTES && framed.size() < limit);
    std::vector<uint32_t> expected;
    for (size_t at = 0; at < framed.size(); at += APPEND_CHUNK_BYTES) {
      const auto chunk = std::string_view(framed).substr(at, APPEND_CHUNK_BYTES);
      const bool partial = at + chunk.size() < framed.size();
      const auto reply = holder.appendPersistentIncoming(id, chunk, partial, uint32_t(at)).wait(io.waitScope);
      KJ_REQUIRE(reply.accepted == (partial ? 1 : sequence) && reply.refusal.empty());
      expected.push_back(crc32c(chunk.substr(at == 0 ? 4 : 0)));
    }
    const auto& held = holder.incoming.at(id).positions.at(sequence);
    KJ_REQUIRE(held.journalLocation.has_value() && held.retryChunkChecksums == expected);
    const auto location = *held.journalLocation;
    const auto residentPiece = [&](size_t at) {
      const auto offset = at * APPEND_CHUNK_BYTES;
      return holder.appendPersistentIncoming(id, std::string_view(framed).substr(offset, APPEND_CHUNK_BYTES),
          at < 2, uint32_t(offset)).wait(io.waitScope);
    };
    KJ_REQUIRE(residentPiece(0).refusal.empty());
    KJ_REQUIRE(fragmentWorker->snapshot().syncedDataGeneration < location.generation);
    KJ_REQUIRE(!holder.evictSyncedPeerPayloadBatch() && !holder.incoming.at(id).held.at(sequence).empty());
    fragmentWorker->advanceClockForTest(interval / 2);
    until([&] {
      const auto status = fragmentWorker->snapshot();
      return status.syncedBytes == status.appendedBytes;
    });
    const auto retainedIndexBytes = holder.peerJournalIndexBytes;
    KJ_REQUIRE(!holder.evictSyncedPeerPayloadBatch() && !holder.incoming.at(id).held.at(sequence).empty());
    KJ_REQUIRE(residentPiece(1).refusal.empty());
    const auto residentRetry = residentPiece(2);
    KJ_REQUIRE(residentRetry.refusal.empty() && residentRetry.accepted == sequence);
    KJ_REQUIRE(!holder.evictSyncedPeerPayloadBatch() && holder.incoming.at(id).held.at(sequence).empty());
    KJ_REQUIRE(holder.incomingBytes == 0 && holder.peerJournalIndexBytes == retainedIndexBytes);
    id = openStream();
    const auto& restored = holder.incoming.at(id).positions.at(sequence);
    KJ_REQUIRE(restored.receiverEpoch == SOURCE.receiverEpoch && restored.journalLocation == location &&
        restored.retryChunkChecksums == expected);
    const auto path = directory / "fragmented-receipts" / (std::to_string(location.generation) + ".data");
    const PeerJournalFile::Reader reader(path, limit);
    for (size_t i = 0; i < expected.size(); ++i) {
      const auto at = i * APPEND_CHUNK_BYTES;
      const auto chunk = std::string_view(framed).substr(at, APPEND_CHUNK_BYTES).substr(at == 0 ? 4 : 0);
      KJ_REQUIRE(reader.matchesRetryChunk(location.frame, SOURCE, sequence, uint32_t(at),
          restored.retryChunkChecksums[i], chunk));
    }

    // Reuse the actually evicted receipt in the withheld-credit fixture.
    auto& buffer = holder.incoming.at(id);
    buffer.acceptedSeq = 1;
    buffer.uncredited.insert(sequence);
    holder.settings.config.peerBufferBytes = holder.incomingBytes;
    KJ_REQUIRE(!holder.incomingRoom(1));
    const auto before = fragmentWorker->snapshot();
    const auto piece = [&](size_t index) {
      return std::string_view(framed).substr(index * APPEND_CHUNK_BYTES, APPEND_CHUNK_BYTES);
    };
    const auto send = [&](size_t index, std::string_view bytes) {
      return holder.appendPersistentIncoming(id, bytes, index < 2, uint32_t(index * APPEND_CHUNK_BYTES));
    };
    const auto verifyPartial = [&](DurableLog::AppendResult reply) {
      KJ_REQUIRE(reply.accepted == 1 && reply.refusal.empty() && buffer.uncredited.contains(sequence));
    };

    auto wrongLength = std::string(piece(0));
    wrongLength.front() ^= 1;
    const auto wrongPrefix = send(0, wrongLength).wait(io.waitScope);
    KJ_REQUIRE(wrongPrefix.accepted == 0 && wrongPrefix.refusal.starts_with("conflicting"));
    KJ_REQUIRE(holder.peerRecoveryStaging.expired());

    verifyPartial(send(0, piece(0)).wait(io.waitScope));
    // A partial record may sit idle without keeping the global staging slot.
    KJ_REQUIRE(holder.peerRecoveryStaging.expired());
    {
      PausedIo reading(nextReadGate);
      auto conflicting = std::string(piece(1));
      conflicting.back() ^= 1;
      auto middle = send(1, conflicting);
      auto last = send(2, piece(2));
      reading.wait(timer, io.waitScope);
      KJ_REQUIRE(!middle.poll(io.waitScope) && !last.poll(io.waitScope));
      reading.resume();
      const auto mismatch = middle.wait(io.waitScope);
      const auto skipped = last.wait(io.waitScope);
      KJ_REQUIRE(mismatch.accepted == 0 && mismatch.refusal.starts_with("conflicting"));
      KJ_REQUIRE(skipped.accepted == 0 && skipped.refusal.starts_with("full:"));
      KJ_REQUIRE(buffer.uncredited.contains(sequence) && holder.peerRecoveryStaging.expired());
    }
    {
      PausedIo reading(nextReadGate);
      auto first = send(0, piece(0));
      auto second = send(1, piece(1));
      reading.wait(timer, io.waitScope);
      KJ_REQUIRE(!first.poll(io.waitScope) && !second.poll(io.waitScope));
      {
        const auto staging = holder.peerRecoveryStaging.lock();
        KJ_REQUIRE(staging != nullptr && staging->retryBytes == 2 * APPEND_CHUNK_BYTES);
      }
      reading.resume();
      verifyPartial(first.wait(io.waitScope));
      // This is the sender's normal window: the first reply makes room for
      // the last piece even if the second comparison is still pending.
      auto last = send(2, piece(2));
      const auto secondReply = second.wait(io.waitScope);
      KJ_REQUIRE(secondReply.accepted == 1 && secondReply.refusal.empty());
      const auto confirmed = last.wait(io.waitScope);
      KJ_REQUIRE(confirmed.accepted == sequence && confirmed.refusal.empty() && !buffer.uncredited.contains(sequence));
    }
    const auto after = fragmentWorker->snapshot();
    KJ_REQUIRE(after.appendedBytes == before.appendedBytes && after.reservedBytes == before.reservedBytes &&
        buffer.held.at(sequence).empty() && holder.pendingPeerAppendBytes == 0 && holder.peerRecoveryStaging.expired());

    // An exclusion or retirement during the final read must win over the
    // completed comparison. Exercise the same removal as a protected TRIM.
    buffer.acceptedSeq = 1;
    buffer.uncredited.insert(sequence);
    verifyPartial(send(0, piece(0)).wait(io.waitScope));
    verifyPartial(send(1, piece(1)).wait(io.waitScope));
    {
      PausedIo reading(nextReadGate);
      auto pending = send(2, piece(2));
      reading.wait(timer, io.waitScope);
      holder.trimIncoming(id, sequence);
      reading.resume();
      const auto stale = pending.wait(io.waitScope);
      KJ_REQUIRE(stale.accepted == 0 && stale.refusal == "the persistent record was retired");
    }
    KJ_REQUIRE(!buffer.held.contains(sequence) && holder.peerRecoveryStaging.expired());
  }
}

void runPeerJournalReceiverEpochTests() {
  auto temp = (std::filesystem::temp_directory_path() / "peer-journal-receiver-epoch-XXXXXX").string();
  KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
  KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
  const auto path = std::filesystem::path(temp) / "peer-log";
  std::filesystem::create_directory(path);
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  constexpr auto interval = std::chrono::milliseconds(100);
  auto worker = std::make_shared<PeerJournalWorker>(PeerJournalWorker::Settings{
      path, RECORD_LIMIT, RECORD_LIMIT, RECORD_LIMIT, RECORD_LIMIT, 4, interval,
      PeerJournalWorker::Clock::time_point{}});
  auto until = [&](auto condition) {
    const auto deadline = timer.now() + 30 * kj::SECONDS;
    while (!condition()) {
      KJ_REQUIRE(timer.now() < deadline, "peer journal epoch test did not reach the expected state");
      timer.afterDelay(2 * kj::MILLISECONDS).wait(io.waitScope);
    }
  };
  until([&] { return worker->creditRefusal().empty(); });
  ObjectStoreConfig store;
  store.backend = "directory";
  store.directory = temp;
  store.endpoint = "unused";
  MembershipView membership;
  DurableLog::Hooks hooks;
  hooks.peerJournal = worker;
  DurableLog log({"receiver", "instance", temp, {}}, store, io.provider->getNetwork(), timer,
      *io.lowLevelProvider, membership, std::move(hooks));
  auto enterEpoch = [&](uint64_t epoch) {
    membership.epoch = std::to_string(epoch);
    membership.heldEpochs = {membership.epoch};
    log.setNodeEpoch(epoch).wait(io.waitScope);
    uint64_t stream = 0;
    KJ_REQUIRE(log.openIncoming(SOURCE.nodeId, SOURCE.nodeEpoch, SOURCE.instance, membership.epoch,
        1, stream, true).empty());
    return stream;
  };
  auto frame = [](uint64_t sequence) { return frameRecords({encodedRecord(SOURCE.nodeEpoch, sequence)}); };
  const auto oldStream = enterEpoch(SOURCE.receiverEpoch);
  KJ_REQUIRE(log.appendPersistentIncoming(oldStream, frame(1), false, 0).wait(io.waitScope).accepted == 1);
  const auto charge = log.peerJournalIndexBytes;
  KJ_REQUIRE(charge > 0);
  const auto first = worker->snapshot();
  PausedIo writing(nextWriteGate);
  auto oldReply = log.appendPersistentIncoming(oldStream, frame(2), false, 0);
  writing.wait(timer, io.waitScope);
  KJ_REQUIRE(log.peerJournalIndexBytes == 2 * charge && log.incomingBytes == frame(1).size() - 4);

  const auto newEpoch = SOURCE.receiverEpoch + 1;
  const auto currentStream = enterEpoch(newEpoch);
  KJ_REQUIRE(currentStream != oldStream);
  KJ_REQUIRE(log.peerJournalIndexBytes == 2 * charge);
  const auto staleStream = log.appendPersistentIncoming(oldStream, frame(1), false, 0).wait(io.waitScope);
  KJ_REQUIRE(staleStream.accepted == 0 && !staleStream.refusal.empty());
  auto queuedRetry = log.appendPersistentIncoming(currentStream, frame(2), false, 0);
  KJ_REQUIRE(!queuedRetry.poll(io.waitScope), "the new stream must wait for the prior append to settle");
  writing.resume();
  const auto retired = oldReply.wait(io.waitScope);
  KJ_REQUIRE(retired.accepted == 0 && !retired.refusal.empty());
  const auto refusedRetry = queuedRetry.wait(io.waitScope);
  KJ_REQUIRE(refusedRetry.accepted == 0 && refusedRetry.refusal.find("receiver epoch") != std::string::npos,
      refusedRetry.accepted, refusedRetry.refusal.c_str());
  const auto& retained = log.incoming.at(currentStream);
  KJ_REQUIRE(log.peerJournalIndexBytes == 2 * charge && retained.positions.at(2).indexCharge == charge &&
      retained.positions.at(2).receiverEpoch == SOURCE.receiverEpoch && retained.uncredited.contains(2));
  const auto previouslyCredited = log.appendPersistentIncoming(currentStream, frame(1), false, 0).wait(io.waitScope);
  KJ_REQUIRE(previouslyCredited.accepted == 0 && previouslyCredited.refusal.find("receiver epoch") != std::string::npos);

  const auto prior = worker->snapshot();
  KJ_REQUIRE(prior.reservedBytes == 2 * first.reservedBytes && prior.appendedBytes == 2 * first.appendedBytes);
  auto changed = *decodeLogRecord(encodedRecord(SOURCE.nodeEpoch, 2));
  ++changed.txn;
  const auto conflict = log.appendPersistentIncoming(currentStream, frameRecords({encodeLogRecord(changed)}), false, 0)
      .wait(io.waitScope);
  KJ_REQUIRE(conflict.accepted == 0 && conflict.refusal.starts_with("conflicting"));
  const auto freshFrame = frame(3);
  const auto split = freshFrame.size() / 2;
  const auto prefix = log.appendPersistentIncoming(currentStream, std::string_view(freshFrame).substr(0, split), true, 0)
      .wait(io.waitScope);
  KJ_REQUIRE(prefix.accepted == 0 && prefix.refusal.empty(), "the new epoch must start with its own credit watermark");
  const auto fresh = log.appendPersistentIncoming(currentStream, std::string_view(freshFrame).substr(split), false, split)
      .wait(io.waitScope);
  KJ_REQUIRE(fresh.accepted == 3 && fresh.refusal.empty());
  KJ_REQUIRE(log.peerJournalIndexBytes == 3 * charge);

  worker->advanceClockForTest(interval / 2);
  until([&] { return worker->snapshot().syncedBytes == 3 * first.appendedBytes; });
  std::vector<std::pair<uint64_t, uint64_t>> records;
  auto scan = PeerJournalFile::scan(path / "1.data", RECORD_LIMIT, [&](PeerJournalFile::Entry&& entry) {
    records.emplace_back(decodeLogRecord(entry.encoded)->nodeSeq, entry.source.receiverEpoch);
  });
  const std::vector<std::pair<uint64_t, uint64_t>> expected{
      {1, SOURCE.receiverEpoch}, {2, SOURCE.receiverEpoch}, {3, newEpoch}};
  KJ_REQUIRE(scan.end == PeerJournalFile::Scan::End::COMPLETE && records == expected);
  DurableTailAsk ask;
  ask.ownerNodeId = SOURCE.nodeId;
  ask.ownerNodeEpoch = SOURCE.nodeEpoch;
  const auto tail = log.tailFor(ask);
  KJ_REQUIRE(tail.records.size() == 2 && tail.records.front().record.nodeSeq == 1 && tail.records.back().record.nodeSeq == 3);
}

void runProtectedPeerControlTests() {
  auto temp = (std::filesystem::temp_directory_path() / "protected-peer-controls-XXXXXX").string();
  KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
  KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  constexpr auto interval = std::chrono::milliseconds(100);
  constexpr uint64_t controlFileBudget = 2048;
  const PeerJournalSource other{"source-b", SOURCE.nodeEpoch, "second-process", SOURCE.receiverEpoch};
  DurableTailAsk ask;
  ask.ownerNodeId = SOURCE.nodeId;
  ask.ownerNodeEpoch = SOURCE.nodeEpoch;

  auto withReceiver = [&](const char* name, auto run) {
    const auto stack = std::filesystem::path(temp) / name;
    const auto path = stack / "peer-log";
    std::filesystem::create_directories(path);
    auto worker = std::make_shared<PeerJournalWorker>(PeerJournalWorker::Settings{
        path, RECORD_LIMIT, RECORD_LIMIT, 2 * RECORD_LIMIT, RECORD_LIMIT, 2, interval,
        PeerJournalWorker::Clock::time_point{}, controlFileBudget});
    const auto deadline = timer.now() + 30 * kj::SECONDS;
    while (!worker->creditRefusal().empty()) {
      KJ_REQUIRE(timer.now() < deadline, "peer journal did not become ready");
      timer.afterDelay(2 * kj::MILLISECONDS).wait(io.waitScope);
    }
    MembershipView membership;
    membership.heldEpochs.insert(std::to_string(SOURCE.receiverEpoch));
    for (const auto& source : {SOURCE, other}) {
      membership.members.emplace(source.nodeId, Member{.id = source.nodeId, .epoch = std::to_string(source.nodeEpoch),
          .instance = source.instance});
    }
    ObjectStoreConfig store;
    store.backend = "directory";
    store.directory = temp;
    store.endpoint = "unused";
    DurableLog::Hooks hooks;
    hooks.peerJournal = worker;
    hooks.knownShardEpoch = [](const std::string&, uint32_t shard) -> uint64_t { return shard == 1 ? 2 : 1; };
    DurableLog log({"receiver", "instance", stack, {}}, store, io.provider->getNetwork(), timer,
        *io.lowLevelProvider, membership, std::move(hooks));
    log.setNodeEpoch(SOURCE.receiverEpoch).wait(io.waitScope);
    run(log, *worker, membership);
    return path;
  };

  auto open = [&](DurableLog& log, const PeerJournalSource& source, uint64_t firstSeq = 1) {
    uint64_t stream = 0;
    KJ_REQUIRE(log.openIncoming(source.nodeId, source.nodeEpoch, source.instance,
        std::to_string(source.receiverEpoch), firstSeq, stream, true).empty());
    return stream;
  };
  auto append = [&](DurableLog& log, uint64_t stream, uint64_t sequence, bool fenced = false) {
    auto record = *decodeLogRecord(encodedRecord(SOURCE.nodeEpoch, sequence));
    if (fenced) record.shard = 1;
    return log.appendPersistentIncoming(stream, frameRecords({encodeLogRecord(record)}), false, 0);
  };
  auto rejected = [&](auto request, const char* reason) {
    const auto error = kj::runCatchingExceptions([&] { request().wait(io.waitScope); });
    KJ_IF_SOME(exception, error) {
      KJ_REQUIRE(std::string_view(exception.getDescription().cStr()).find(reason) != std::string_view::npos);
    } else {
      KJ_FAIL_REQUIRE("the protected control should have been refused", reason);
    }
  };
  auto requestDrop = [](DurableLog& log, uint64_t stream, std::initializer_list<uint64_t> positions) {
    return log.dropPersistentIncoming(stream, positions.size(), [&](size_t index) { return positions.begin()[index]; });
  };

  const auto concurrentPath = withReceiver("concurrent", [&](DurableLog& log, PeerJournalWorker& worker,
                                       MembershipView& membership) {
    auto stream = open(log, SOURCE, 50);
    const auto otherStream = open(log, other);
    KJ_REQUIRE(log.tailFor(ask).droppedTo == 0, "an append start does not prove a durable trim");
    unsigned positionReads = 0;
    auto countedDrop = [&](uint64_t sink) {
      return log.dropPersistentIncoming(sink, 64, [&](size_t index) {
        ++positionReads;
        return uint64_t(index) + 1;
      });
    };
    auto& owner = membership.members.at(SOURCE.nodeId);
    owner.instance = "replacement";
    rejected([&] { return countedDrop(stream); }, "current source stream");
    KJ_REQUIRE(positionReads == 0, "a mismatched source must not materialize the DROP list");
    owner.instance = SOURCE.instance;
    KJ_REQUIRE(append(log, stream, 1).wait(io.waitScope).accepted == 1);
    const auto fenced = append(log, stream, 2, true).wait(io.waitScope);
    KJ_REQUIRE(fenced.accepted == 1 && fenced.refusal.starts_with("fenced:"));

    {
      PausedIo syncing(nextSyncGate);
      auto trim = log.trimPersistentIncoming(stream, 2);
      syncing.wait(timer, io.waitScope);
      KJ_REQUIRE(!trim.poll(io.waitScope) && !log.tailFor(ask).refusal.empty());
      const auto held = append(log, stream, 3).wait(io.waitScope);
      KJ_REQUIRE(held.accepted == 0 && held.refusal == "full: peer journal control is not durable");
      KJ_REQUIRE(append(log, otherStream, 1).wait(io.waitScope).accepted == 1,
          "a control sync cannot block data credit for a different source");
      syncing.resume();
      trim.wait(io.waitScope);
      const auto beforeRetry = worker.snapshot().reservedBytes;
      KJ_REQUIRE(append(log, stream, 3).wait(io.waitScope).accepted == 3 &&
          worker.snapshot().reservedBytes == beforeRetry, "durability releases the fence and reuses the append");
      KJ_REQUIRE(log.tailFor(ask).droppedTo == 2);
      rejected([&] { return log.trimPersistentIncoming(stream, 1); }, "goes backwards");
    }

    PausedIo writing(nextWriteGate);
    auto late = append(log, stream, 4);
    writing.wait(timer, io.waitScope);
    PausedIo syncing(nextSyncGate);
    auto drop = requestDrop(log, stream, {4});
    syncing.wait(timer, io.waitScope);
    auto queued = requestDrop(log, stream, {6});
    DurableTailAsk otherAsk = ask;
    otherAsk.ownerNodeId = other.nodeId;
    auto earlierTail = log.tailFor(otherAsk);
    KJ_REQUIRE(earlierTail.refusal.empty() && earlierTail.records.size() == 1 && earlierTail.records[0].record.nodeSeq == 1);
    // Both jobs belong to the first source. This other source has no admitted
    // control of its own to keep its already credited record out of recovery.
    rejected([&] { return countedDrop(otherStream); }, "control queue");
    KJ_REQUIRE(positionReads == 0, "a full queue must not materialize the DROP list");
    KJ_REQUIRE(log.tailFor(otherAsk).refusal == "peer journal control durability is unresolved");
    const auto retiredStream = stream;
    log.closeIncoming(retiredStream);
    stream = open(log, SOURCE);
    rejected([&] { return countedDrop(retiredStream); }, "current source stream");
    KJ_REQUIRE(positionReads == 0, "a retired stream must not materialize the DROP list");
    KJ_REQUIRE(!drop.poll(io.waitScope) && !queued.poll(io.waitScope) && !log.tailFor(ask).refusal.empty());
    syncing.resume();
    rejected([&] { return kj::mv(drop); }, "stream was retired");
    rejected([&] { return kj::mv(queued); }, "stream was retired");
    writing.resume();  // Both exclusions are durable before the late data write can finish.
    KJ_REQUIRE(late.wait(io.waitScope).accepted == 0);
    KJ_REQUIRE(append(log, stream, 4).wait(io.waitScope).refusal == "the persistent record was retired");
    KJ_REQUIRE(append(log, stream, 5).wait(io.waitScope).accepted == 5);
    const auto tail = log.tailFor(ask);
    KJ_REQUIRE(tail.refusal.empty() && tail.droppedTo == 2 && tail.records.size() == 2 &&
        tail.records.front().record.nodeSeq == 3 && tail.records.back().record.nodeSeq == 5);
    // The queue is empty and can issue receipts again. Exclusion of seq 1
    // remains unresolved for the refusing source, including on reconnect.
    const auto beforeRefusedAppend = worker.snapshot().reservedBytes;
    const auto refused = append(log, otherStream, 65).wait(io.waitScope);
    KJ_REQUIRE(refused.accepted == 0 && refused.refusal == "full: peer journal control durability is unresolved");
    KJ_REQUIRE(worker.snapshot().reservedBytes == beforeRefusedAppend);
    log.closeIncoming(otherStream);
    const auto reconnected = open(log, other);
    KJ_REQUIRE(append(log, reconnected, 65).wait(io.waitScope).accepted == 0);
    const auto unresolved = log.tailFor(otherAsk);
    KJ_REQUIRE(unresolved.refusal == "peer journal control durability is unresolved" && unresolved.records.empty());
  });

  // Reopen both files after worker shutdown. Apply the source controls before
  // examining data, including sequence 4 which physically arrived after DROP.
  auto replay = [&](const std::filesystem::path& path, JournalEnd expectedEnd) {
    uint64_t trim = 0;
    std::set<uint64_t> dropped;
    const auto controls = PeerJournalControlFile::scan(path / "1.control", RECORD_LIMIT,
        [&](PeerJournalControl&& control) {
      const auto& source = control.source;
      KJ_REQUIRE(source.nodeId == SOURCE.nodeId && source.nodeEpoch == SOURCE.nodeEpoch &&
          source.instance == SOURCE.instance && source.receiverEpoch == SOURCE.receiverEpoch);
      if (const auto* watermark = std::get_if<Trim>(&control.operation)) trim = std::max(trim, watermark->through);
      else {
        const auto& positions = std::get<Drop>(control.operation).sequences;
        dropped.insert(positions.begin(), positions.end());
      }
    });
    KJ_REQUIRE(controls.end == expectedEnd && controls.through != 0);
    std::vector<uint64_t> raw, retained;
    const auto data = PeerJournalFile::scan(path / "1.data", RECORD_LIMIT, [&](PeerJournalFile::Entry&& entry) {
      if (entry.source.nodeId != SOURCE.nodeId) return;
      const auto sequence = decodeLogRecord(entry.encoded)->nodeSeq;
      raw.push_back(sequence);
      if (sequence > trim && !dropped.contains(sequence)) retained.push_back(sequence);
    });
    KJ_REQUIRE(data.end == JournalEnd::COMPLETE);
    return std::make_pair(std::move(raw), std::move(retained));
  };
  const auto [raw, retained] = replay(concurrentPath, JournalEnd::COMPLETE);
  const std::vector<uint64_t> expectedRaw{1, 3, 4, 5}, expectedRetained{3, 5};
  KJ_REQUIRE(raw == expectedRaw && retained == expectedRetained);

  withReceiver("file-budget", [&](DurableLog& log, PeerJournalWorker& worker, MembershipView&) {
    const auto stream = open(log, SOURCE);
    const auto otherStream = open(log, other);
    log.dropPersistentIncoming(stream, 230, [](size_t index) { return uint64_t(index) + 10; }).wait(io.waitScope);
    const auto used = worker.snapshot().reservedBytes;
    const auto remaining = controlFileBudget - used;
    KJ_REQUIRE(remaining > 0 && remaining <= 256);
    size_t reads = 0;
    rejected([&] {
      return log.dropPersistentIncoming(stream, remaining / sizeof(uint64_t), [&](size_t index) {
        ++reads;
        return uint64_t(index) + 250;
      });
    }, "control file budget");
    KJ_REQUIRE(reads == 0 && worker.snapshot().reservedBytes == used,
        "capacity checks include the source and frame overhead before reading a position");
    requestDrop(log, otherStream, {2}).wait(io.waitScope);
    KJ_REQUIRE(append(log, otherStream, 1).wait(io.waitScope).accepted == 1);
    KJ_REQUIRE(append(log, stream, 1).wait(io.waitScope).accepted == 0 && !log.tailFor(ask).refusal.empty());
  });

  withReceiver("reservation-rollback", [&](DurableLog& log, PeerJournalWorker& worker, MembershipView& membership) {
    const auto stream = open(log, SOURCE);
    const auto otherStream = open(log, other);
    const auto beforeInvalid = worker.snapshot().reservedBytes;
    rejected([&] { return requestDrop(log, stream, {2, 1}); }, "invalid or oversized");
    KJ_REQUIRE(worker.snapshot().reservedBytes == beforeInvalid);
    rejected([&] {
      return log.dropPersistentIncoming(otherStream, 1, [&](size_t) -> uint64_t {
        KJ_REQUIRE(worker.snapshot().reservedBytes > beforeInvalid, "reserve the frame before touching the reader");
        KJ_FAIL_REQUIRE("DROP reader failed");
      });
    }, "DROP reader failed");
    KJ_REQUIRE(worker.snapshot().reservedBytes == beforeInvalid, "a reader exception releases the reserve");
    auto successor = SOURCE;
    ++successor.nodeEpoch;
    membership.members.at(SOURCE.nodeId).epoch = std::to_string(successor.nodeEpoch);
    const auto usable = open(log, successor);
    PausedIo syncing(nextSyncGate);
    auto first = log.trimPersistentIncoming(usable, 1);
    syncing.wait(timer, io.waitScope);
    auto second = log.trimPersistentIncoming(usable, 2);
    syncing.resume();
    first.wait(io.waitScope);
    second.wait(io.waitScope);
    const auto controls = worker.snapshot();
    KJ_REQUIRE(controls.syncedBytes > 0 && controls.syncedDataGeneration == 0);
    KJ_REQUIRE(log.json().find("\"syncedDataGeneration\":\"0\"") != std::string::npos);
  });

  withReceiver("trim-race", [&](DurableLog& log, PeerJournalWorker&, MembershipView& membership) {
    const auto stream = open(log, SOURCE);
    KJ_REQUIRE(append(log, stream, 1).wait(io.waitScope).accepted == 1);
    PausedIo writing(nextWriteGate);
    auto late = append(log, stream, 2);
    writing.wait(timer, io.waitScope);
    PausedIo syncing(nextSyncGate);
    auto trim = log.trimPersistentIncoming(stream, 2);
    syncing.wait(timer, io.waitScope);
    KJ_REQUIRE(!trim.poll(io.waitScope) && !log.tailFor(ask).refusal.empty());
    membership.members.at(SOURCE.nodeId).instance = "replacement";
    syncing.resume();
    rejected([&] { return kj::mv(trim); }, "stream was retired");
    writing.resume();
    const auto refused = late.wait(io.waitScope);
    KJ_REQUIRE(refused.accepted == 0 && refused.refusal == "the persistent record was retired");
    const auto tail = log.tailFor(ask);
    KJ_REQUIRE(tail.refusal.empty() && tail.droppedTo == 2 && tail.records.empty());
  });

  const auto canceledPath = withReceiver("cancel", [&](DurableLog& log, PeerJournalWorker&, MembershipView&) {
    const auto stream = open(log, SOURCE);
    KJ_REQUIRE(append(log, stream, 1).wait(io.waitScope).accepted == 1);
    PausedIo syncing(nextSyncGate);
    {
      auto canceled = requestDrop(log, stream, {1});
      syncing.wait(timer, io.waitScope);
      KJ_REQUIRE(!canceled.poll(io.waitScope) && !log.tailFor(ask).refusal.empty());
    }
    syncing.resume();
    const auto deadline = timer.now() + 30 * kj::SECONDS;
    while (!log.tailFor(ask).refusal.empty()) {
      KJ_REQUIRE(timer.now() < deadline, "a canceled DROP must still settle the durability barrier");
      timer.afterDelay(2 * kj::MILLISECONDS).wait(io.waitScope);
    }
    KJ_REQUIRE(log.tailFor(ask).records.empty() && append(log, stream, 2).wait(io.waitScope).accepted == 2);
  });
  const auto [canceledRaw, canceledRetained] = replay(canceledPath, JournalEnd::COMPLETE);
  const std::vector<uint64_t> expectedCanceledRaw{1, 2};
  KJ_REQUIRE(canceledRaw == expectedCanceledRaw && canceledRetained == std::vector<uint64_t>{2});

  for (const bool failWrite : {true, false}) {
    const auto failedPath = withReceiver(failWrite ? "short-write" : "sync-failure",
        [&](DurableLog& log, PeerJournalWorker& worker, MembershipView&) {
      auto stream = open(log, SOURCE);
      KJ_REQUIRE(append(log, stream, 1).wait(io.waitScope).accepted == 1);
      log.trimPersistentIncoming(stream, 1).wait(io.waitScope);
      KJ_REQUIRE(append(log, stream, 2).wait(io.waitScope).accepted == 2);
      shortWriteSteps = failWrite ? 2 : 0;
      failNextDataSync = !failWrite;
      rejected([&] { return requestDrop(log, stream, {2}); }, "control failure");
      KJ_REQUIRE(shortWriteSteps == 0 && !failNextDataSync.load());
      KJ_REQUIRE(!log.tailFor(ask).refusal.empty() && worker.creditRefusal() == "full: peer journal control failure");
      KJ_REQUIRE(log.json().find("\"restartRequired\":true,\"failedSyncFile\":null") != std::string::npos);
      log.closeIncoming(stream);
      stream = open(log, SOURCE);
      const auto refused = append(log, stream, 3).wait(io.waitScope);
      KJ_REQUIRE(refused.accepted == 0 && refused.refusal.starts_with("full:") && !log.tailFor(ask).refusal.empty());
    });
    const auto [failedRaw, failedRetained] = replay(failedPath, failWrite ? JournalEnd::TORN : JournalEnd::COMPLETE);
    const std::vector<uint64_t> expectedFailedRaw{1, 2};
    KJ_REQUIRE(failedRaw == expectedFailedRaw);
    if (failWrite) {
      KJ_REQUIRE(failedRetained == std::vector<uint64_t>{2}, "a torn DROP does not become a recovery exclusion");
    } else {
      KJ_REQUIRE(failedRetained.empty(), "a complete authorized DROP can be found without a live receipt");
    }
  }
}
#endif

}  // namespace coworkerd
