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

// Header fields are little endian. The header checksum protects the source and
// framing. The unchanged LogRecord CRC protects the encoded payload.
constexpr std::string_view MAGIC = "CWP1";
constexpr size_t FIXED_HEADER_BYTES = 28;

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

}  // namespace

PeerJournalFile::PeerJournalFile(std::filesystem::path path, uint32_t recordLimit)
    : path(std::move(path)), fd(openFile(this->path, O_WRONLY | O_CREAT | O_EXCL)), recordLimit(recordLimit) {}

PeerJournalFile::Position PeerJournalFile::append(const PeerJournalSource& source, std::string_view encoded) {
  KJ_REQUIRE(fd.get() >= 0 && !failed, "the peer journal file is not accepting appends");
  KJ_REQUIRE(validSource(source) && !encoded.empty() && encoded.size() <= recordLimit,
      "invalid peer journal entry");
  std::string header(MAGIC);
  put(header, encoded.size(), 4);
  put(header, source.nodeEpoch, 8);
  put(header, source.receiverEpoch, 8);
  put(header, source.nodeId.size(), 2);
  put(header, source.instance.size(), 2);
  header += source.nodeId;
  header += source.instance;
  put(header, crc32c(header), 4);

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
  KJ_REQUIRE(fd.get() >= 0, "the peer journal file is already closed for append");
  return Closed(std::move(path), kj::mv(fd), failed ? std::optional<uint64_t>{through} : std::nullopt);
}

PeerJournalFile::Closed::Closed(std::filesystem::path path, kj::AutoCloseFd fd,
    std::optional<uint64_t> truncateTo)
    : path(std::move(path)), fd(kj::mv(fd)), truncateTo(truncateTo) {}

void PeerJournalFile::Closed::sync() {
  if (truncateTo) {
    struct stat status;
    KJ_SYSCALL(::fstat(fd.get(), &status), path.c_str());
    KJ_REQUIRE(status.st_size >= 0 && uint64_t(status.st_size) >= *truncateTo,
        "the peer journal is shorter than its last complete append", path.c_str());
    if (uint64_t(status.st_size) > *truncateTo) {
      KJ_SYSCALL(::ftruncate(fd.get(), static_cast<off_t>(*truncateTo)), path.c_str());
    }
  }
#ifdef __APPLE__
  KJ_SYSCALL(::fsync(fd.get()), path.c_str());
#else
  KJ_SYSCALL(::fdatasync(fd.get()), path.c_str());
#endif
  const auto parent = path.has_parent_path() ? path.parent_path() : std::filesystem::path(".");
  const auto directory = openFile(parent, O_RDONLY | O_DIRECTORY);
  KJ_SYSCALL(::fsync(directory.get()), parent.c_str());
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
    const auto recordBytes = get(header, 4, 4);
    const auto nodeIdBytes = get(header, 24, 2);
    const auto instanceBytes = get(header, 26, 2);
    const auto identityBytes = nodeIdBytes + instanceBytes;
    if (!header.starts_with(MAGIC) || recordBytes == 0 || recordBytes > recordLimit ||
        nodeIdBytes == 0 || instanceBytes == 0) return {offset, Scan::End::CORRUPT};
    const auto headerBytes = FIXED_HEADER_BYTES + identityBytes + 4;
    if (size - offset < headerBytes) return {offset, Scan::End::TORN};
    std::string identity(identityBytes + 4, '\0');
    readExactly(fd.get(), identity);
    header.append(identity.data(), identityBytes);
    if (get(identity, identityBytes, 4) != crc32c(header)) return {offset, Scan::End::CORRUPT};

    PeerJournalSource source{identity.substr(0, nodeIdBytes), get(header, 8, 8),
        identity.substr(nodeIdBytes, instanceBytes), get(header, 16, 8)};
    if (!validSource(source)) return {offset, Scan::End::CORRUPT};
    const auto entryBytes = headerBytes + recordBytes;
    if (size - offset < entryBytes) return {offset, Scan::End::TORN};
    std::string encoded(recordBytes, '\0');
    readExactly(fd.get(), encoded);
    const auto record = decodeLogRecord(encoded);
    if (!record || record->kind == LogRecordKind::SEAL || record->nodeEpoch != source.nodeEpoch)
      return {offset, Scan::End::CORRUPT};
    visit({std::move(source), {offset, offset + entryBytes}, std::move(encoded)});
    offset += entryBytes;
  }
  KJ_SYSCALL(::fstat(fd.get(), &stat), path.c_str());
  KJ_REQUIRE(stat.st_size >= 0 && uint64_t(stat.st_size) == size,
      "peer journal file changed during scan", path.c_str());
  return {offset, Scan::End::COMPLETE};
}

}  // namespace coworkerd
