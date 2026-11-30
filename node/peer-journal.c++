#include "peer-journal.h"

#include "durable-log.h"
#include "support.h"

#include <kj/debug.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <unistd.h>

#include <cerrno>
#include <utility>

namespace coworkerd {
namespace {

// The fixed CRC validates lengths before they can classify a torn suffix.
// The identity CRC protects the source strings. The record keeps its own CRC.
constexpr std::string_view MAGIC = "CWP2";
constexpr size_t HEADER_FIELDS_BYTES = 28;
constexpr size_t CRC_BYTES = 4;
constexpr size_t FIXED_HEADER_BYTES = HEADER_FIELDS_BYTES + CRC_BYTES;

void put(std::string& out, uint64_t value, size_t bytes) {
  for (size_t i = 0; i < bytes; ++i) out.push_back(char(value >> (8 * i)));
}

uint64_t get(std::string_view in, size_t offset, size_t bytes) {
  uint64_t value = 0;
  for (size_t i = 0; i < bytes; ++i) value |= uint64_t(uint8_t(in[offset + i])) << (8 * i);
  return value;
}

kj::AutoCloseFd openFile(const std::filesystem::path& path, int flags) {
  int fd;
  KJ_SYSCALL(fd = ::open(path.c_str(), flags | O_CLOEXEC | O_NOFOLLOW, 0600), path.c_str());
  return kj::AutoCloseFd(fd);
}

void readExactly(int fd, std::string& out) {
  size_t read = 0;
  while (read < out.size()) {
    ssize_t count;
    KJ_SYSCALL(count = ::read(fd, out.data() + read, out.size() - read));
    KJ_REQUIRE(count > 0, "peer journal file ended before its recorded size");
    read += size_t(count);
  }
}

bool validSource(const PeerJournalSource& source) {
  return source.nodeEpoch != 0 && source.receiverEpoch != 0 && nodeIdName(source.nodeId) &&
      source.nodeId.size() <= UINT16_MAX && !source.instance.empty() && source.instance.size() <= UINT16_MAX;
}

void closeJournalFd(kj::AutoCloseFd& fd, const std::filesystem::path& path) noexcept {
  if (fd.get() >= 0 && ::close(fd.release()) < 0) {
    const int error = errno;
    KJ_LOG(ERROR, "peer journal descriptor close failed", path.c_str(), error);
  }
}

}  // namespace

PeerJournalFile::PeerJournalFile(std::filesystem::path path, uint32_t recordLimit)
    : path(std::move(path)), fd(openFile(this->path, O_WRONLY | O_CREAT | O_EXCL)), recordLimit(recordLimit) {}

PeerJournalFile::~PeerJournalFile() noexcept { closeJournalFd(fd, path); }

bool PeerJournalFile::validateRecord(const PeerJournalSource& source, std::string_view encoded,
    uint32_t recordLimit, LogRecord& metadata) {
  if (!validSource(source) || encoded.size() > recordLimit) return false;
  auto record = decodeLogRecordMetadata(encoded);
  if (!record || record->kind == LogRecordKind::SEAL || record->nodeEpoch != source.nodeEpoch) return false;
  metadata = std::move(*record);
  return true;
}

uint64_t PeerJournalFile::entryBytes(const PeerJournalSource& source, size_t encodedBytes) {
  return FIXED_HEADER_BYTES + source.nodeId.size() + source.instance.size() + CRC_BYTES + encodedBytes;
}

PeerJournalFile::Position PeerJournalFile::append(const PeerJournalSource& source, std::string_view encoded) {
  LogRecord metadata;
  KJ_REQUIRE(validateRecord(source, encoded, recordLimit, metadata), "invalid peer journal entry");
  return appendValidated(source, encoded);
}

PeerJournalFile::Position PeerJournalFile::appendValidated(const PeerJournalSource& source, std::string_view encoded) {
  std::string header(MAGIC);
  put(header, encoded.size(), 4);
  put(header, source.nodeEpoch, 8);
  put(header, source.receiverEpoch, 8);
  put(header, source.nodeId.size(), 2);
  put(header, source.instance.size(), 2);
  put(header, crc32c(header), CRC_BYTES);
  const auto identityOffset = header.size();
  header += source.nodeId;
  header += source.instance;
  put(header, crc32c(std::string_view(header).substr(identityOffset)), CRC_BYTES);

  std::lock_guard lock(appendMutex);
  KJ_REQUIRE(fd.get() >= 0 && !failed, "the peer journal file is not accepting appends");
  const Position position{through, through + header.size() + encoded.size()};
  iovec parts[] = {{header.data(), header.size()}, {const_cast<char*>(encoded.data()), encoded.size()}};
  // A failed write may leave a prefix of this entry. Refuse later appends so
  // the sync worker can remove that prefix without discarding any receipt.
  failed = true;
  size_t part = 0;
  while (part < 2) {
    const auto written = ::writev(fd.get(), parts + part, 2 - part);
    if (written < 0 && errno == EINTR) continue;
    if (written < 0) KJ_FAIL_SYSCALL("writev(peer journal)", errno, path.c_str());
    KJ_REQUIRE(written > 0, "no progress appending the peer journal", path.c_str());
    auto left = size_t(written);
    while (part < 2 && left >= parts[part].iov_len) left -= parts[part++].iov_len;
    if (part < 2) {
      parts[part].iov_base = static_cast<char*>(parts[part].iov_base) + left;
      parts[part].iov_len -= left;
    }
  }
  through = position.end;
  failed = false;
  return position;
}

PeerJournalFile::Closed PeerJournalFile::closeForAppend() && {
  std::lock_guard lock(appendMutex);
  KJ_REQUIRE(fd.get() >= 0, "the peer journal file is already closed for append");
  return Closed(std::move(path), kj::mv(fd), failed ? std::optional<uint64_t>{through} : std::nullopt);
}

PeerJournalFile::Closed::Closed(std::filesystem::path path, kj::AutoCloseFd fd,
    std::optional<uint64_t> truncateTo)
    : path(std::move(path)), fd(kj::mv(fd)), truncateTo(truncateTo) {}

PeerJournalFile::Closed::~Closed() noexcept { closeJournalFd(fd, path); }

void PeerJournalFile::Closed::sync() {
  KJ_REQUIRE(!syncFailed, "the peer journal file has a permanent sync failure", path.c_str());
  const bool discardEmpty = truncateTo && *truncateTo == 0;
  struct stat status{};
  if (truncateTo) {
    KJ_SYSCALL(::fstat(fd.get(), &status), path.c_str());
    KJ_REQUIRE(status.st_size >= 0 && uint64_t(status.st_size) >= *truncateTo,
        "the peer journal is shorter than its last complete append", path.c_str());
    if (uint64_t(status.st_size) > *truncateTo) {
      KJ_SYSCALL(::ftruncate(fd.get(), static_cast<off_t>(*truncateTo)), path.c_str());
    }
  }
  const auto parent = path.has_parent_path() ? path.parent_path() : std::filesystem::path(".");
  auto directory = openFile(parent, O_RDONLY | O_DIRECTORY);
  KJ_DEFER(closeJournalFd(directory, parent));
  const auto filename = discardEmpty ? path.filename() : std::filesystem::path();
  // The kernel can report a writeback error only once. A subsequent successful
  // syscall would not establish durability for the data involved in that error.
  syncFailed = true;
#ifdef __APPLE__
  KJ_SYSCALL(::fsync(fd.get()), path.c_str());
#else
  KJ_SYSCALL(::fdatasync(fd.get()), path.c_str());
#endif
  if (discardEmpty) {
    // The file issued no receipt. Persist its removal in the same directory
    // sync that completes repair before the caller returns the disk charge.
    struct stat entry;
    KJ_SYSCALL(::fstatat(directory.get(), filename.c_str(), &entry, AT_SYMLINK_NOFOLLOW), path.c_str());
    KJ_REQUIRE(S_ISREG(entry.st_mode) && entry.st_dev == status.st_dev && entry.st_ino == status.st_ino &&
        entry.st_size == 0, "the empty peer journal entry changed before retirement", path.c_str());
    KJ_SYSCALL(::unlinkat(directory.get(), filename.c_str(), 0), path.c_str());
  }
  KJ_SYSCALL(::fsync(directory.get()), parent.c_str());
  syncFailed = false;
  truncateTo.reset();
}

PeerJournalFile::Scan PeerJournalFile::scan(const std::filesystem::path& path, uint32_t recordLimit,
    kj::FunctionParam<void(Entry&&)> visit) {
  const auto fd = openFile(path, O_RDONLY | O_NONBLOCK);
  struct stat stat;
  KJ_SYSCALL(::fstat(fd.get(), &stat), path.c_str());
  KJ_REQUIRE(S_ISREG(stat.st_mode) && stat.st_size >= 0, "invalid peer journal file", path.c_str());
  const uint64_t size = stat.st_size;
  uint64_t offset = 0;
  while (offset < size) {
    if (size - offset < FIXED_HEADER_BYTES) return {offset, Scan::End::TORN};
    std::string header(FIXED_HEADER_BYTES, '\0');
    readExactly(fd.get(), header);
    if (!header.starts_with(MAGIC) || get(header, HEADER_FIELDS_BYTES, CRC_BYTES) !=
        crc32c(std::string_view(header).substr(0, HEADER_FIELDS_BYTES))) return {offset, Scan::End::CORRUPT};
    const auto recordBytes = get(header, 4, 4);
    const auto nodeIdBytes = get(header, 24, 2);
    const auto instanceBytes = get(header, 26, 2);
    const auto identityBytes = nodeIdBytes + instanceBytes;
    if (recordBytes == 0 || nodeIdBytes == 0 || instanceBytes == 0) return {offset, Scan::End::CORRUPT};
    const auto headerBytes = FIXED_HEADER_BYTES + identityBytes + CRC_BYTES;
    if (size - offset < headerBytes) return {offset, Scan::End::TORN};
    std::string identity(identityBytes + CRC_BYTES, '\0');
    readExactly(fd.get(), identity);
    if (get(identity, identityBytes, CRC_BYTES) != crc32c(std::string_view(identity).substr(0, identityBytes))) {
      return {offset, Scan::End::CORRUPT};
    }

    PeerJournalSource source{identity.substr(0, nodeIdBytes), get(header, 8, 8),
        identity.substr(nodeIdBytes, instanceBytes), get(header, 16, 8)};
    if (!validSource(source)) return {offset, Scan::End::CORRUPT};
    const auto entryBytes = PeerJournalFile::entryBytes(source, recordBytes);
    if (size - offset < entryBytes) return {offset, Scan::End::TORN};
    if (recordBytes > recordLimit) return {offset, Scan::End::RECORD_LIMIT};
    std::string encoded(recordBytes, '\0');
    readExactly(fd.get(), encoded);
    LogRecord metadata;
    if (!validateRecord(source, encoded, recordLimit, metadata)) return {offset, Scan::End::CORRUPT};
    visit({std::move(source), {offset, offset + entryBytes}, std::move(encoded)});
    offset += entryBytes;
  }
  KJ_SYSCALL(::fstat(fd.get(), &stat), path.c_str());
  KJ_REQUIRE(stat.st_size >= 0 && uint64_t(stat.st_size) == size,
      "peer journal file changed during scan", path.c_str());
  return {offset, Scan::End::COMPLETE};
}

}  // namespace coworkerd
