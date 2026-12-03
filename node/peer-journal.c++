#include "peer-journal.h"

#include "durable-log.h"
#include "durable-transaction.h"
#include "support.h"

#include <kj/debug.h>
#include <kj/encoding.h>
#include <openssl/rand.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <functional>
#include <utility>

namespace coworkerd {
namespace {

// The fixed CRC validates lengths before they can classify a torn suffix.
// The identity CRC protects the source strings. The record keeps its own CRC.
constexpr std::string_view MAGIC = "CWP2";
constexpr size_t HEADER_FIELDS_BYTES = 28;
constexpr size_t CRC_BYTES = 4;
constexpr size_t FIXED_HEADER_BYTES = HEADER_FIELDS_BYTES + CRC_BYTES;

constexpr std::string_view CONTROL_MAGIC = "CWC1";
constexpr size_t CONTROL_HEADER_FIELDS_BYTES = 8;
constexpr size_t CONTROL_HEADER_BYTES = CONTROL_HEADER_FIELDS_BYTES + CRC_BYTES;
constexpr size_t CONTROL_IDENTITY_FIELDS_BYTES = 21;
constexpr size_t SEQUENCE_BYTES = 8;
constexpr size_t MIN_CONTROL_BODY_BYTES = CONTROL_IDENTITY_FIELDS_BYTES + 2 + SEQUENCE_BYTES;
constexpr size_t GROUP_FIELDS_BYTES = 38;  // object length, four UInt64 identities and facet
constexpr size_t SEQUENCE_RANGE_BYTES = 16;
enum class ControlType : uint8_t { TRIM = 1, DROP = 2, DROP_GROUP = 3 };

constexpr std::string_view IDENTITY_MAGIC = "CWI1";
constexpr size_t STACK_ID_DIGITS = 64;
constexpr size_t JOURNAL_ID_BYTES = 16;
constexpr char IDENTITY_FILE[] = "identity";
constexpr char PENDING_IDENTITY_FILE[] = "identity.pending";
constexpr char JOURNAL_FILES[] = "files";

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

kj::AutoCloseFd openFileAt(int directory, const char* name, int flags, const std::filesystem::path& path) {
  int fd;
  KJ_SYSCALL(fd = ::openat(directory, name, flags | O_CLOEXEC | O_NOFOLLOW, 0600), path.c_str());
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

void readExactlyAt(int fd, std::string& out, uint64_t offset) {
  size_t read = 0;
  while (read < out.size()) {
    ssize_t count;
    KJ_SYSCALL(count = ::pread(fd, out.data() + read, out.size() - read, static_cast<off_t>(offset + read)));
    KJ_REQUIRE(count > 0, "peer journal file ended before its recorded extent", offset);
    read += size_t(count);
  }
}

uint64_t dataFileSize(int fd, const std::filesystem::path& path) {
  struct stat status;
  KJ_SYSCALL(::fstat(fd, &status), path.c_str());
  KJ_REQUIRE(S_ISREG(status.st_mode) && status.st_size >= 0, "invalid peer journal file", path.c_str());
  return status.st_size;
}

bool validSource(const PeerJournalSource& source) {
  return source.nodeEpoch != 0 && source.receiverEpoch != 0 && nodeIdName(source.nodeId) &&
      source.nodeId.size() <= UINT16_MAX && !source.instance.empty() && source.instance.size() <= UINT16_MAX;
}

std::optional<uint64_t> controlEntryBytes(const PeerJournalSource& source, uint64_t payloadBytes, uint32_t recordLimit) {
  if (!validSource(source)) return std::nullopt;
  const uint64_t bodyBytes = CONTROL_IDENTITY_FIELDS_BYTES + source.nodeId.size() + source.instance.size() + payloadBytes;
  if (bodyBytes > recordLimit) return std::nullopt;
  return CONTROL_HEADER_BYTES + bodyBytes + CRC_BYTES;
}

void closeJournalFd(kj::AutoCloseFd& fd, const std::filesystem::path& path) noexcept {
  if (fd.get() >= 0 && ::close(fd.release()) < 0) {
    const int error = errno;
    KJ_LOG(ERROR, "peer journal descriptor close failed", path.c_str(), error);
  }
}

void writeEntry(int fd, const std::filesystem::path& path, std::string_view header, std::string_view body) {
  iovec parts[] = {{const_cast<char*>(header.data()), header.size()}, {const_cast<char*>(body.data()), body.size()}};
  size_t part = 0;
  while (part < 2) {
    const auto written = ::writev(fd, parts + part, 2 - part);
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
}

void syncFile(int fd, const std::filesystem::path& path) {
#ifdef __APPLE__
  KJ_SYSCALL(::fsync(fd), path.c_str());
#else
  KJ_SYSCALL(::fdatasync(fd), path.c_str());
#endif
}

bool isLowerHex(std::string_view value) {
  return std::all_of(value.begin(), value.end(), [](char digit) {
    return (digit >= '0' && digit <= '9') || (digit >= 'a' && digit <= 'f');
  });
}

std::string journalIdentityPrefix(const std::string& nodeId, std::string_view stackId) {
  KJ_REQUIRE(nodeIdName(nodeId) && stackId.size() == STACK_ID_DIGITS && isLowerHex(stackId),
      "invalid peer journal binding");
  std::string prefix(IDENTITY_MAGIC);
  put(prefix, nodeId.size(), 2);
  prefix += nodeId;
  prefix += stackId;
  return prefix;
}

bool isUnpublishedEmptyJournal(const std::filesystem::path& directory) {
  if (!std::filesystem::is_directory(std::filesystem::symlink_status(directory)) ||
      std::filesystem::exists(std::filesystem::symlink_status(directory / IDENTITY_FILE))) return false;
  for (const auto& entry : std::filesystem::directory_iterator(directory)) {
    const auto name = entry.path().filename();
    const auto status = entry.symlink_status();
    if (name == PENDING_IDENTITY_FILE && std::filesystem::is_regular_file(status)) continue;
    if (name == JOURNAL_FILES && std::filesystem::is_directory(status) &&
        std::filesystem::is_empty(entry.path())) continue;
    return false;
  }
  return true;
}

bool validControl(const PeerJournalControl& control) {
  if (!validSource(control.source)) return false;
  if (const auto* trim = std::get_if<PeerJournalControl::Trim>(&control.operation)) return trim->through != 0;
  if (const auto* group = std::get_if<PeerJournalControl::DropGroup>(&control.operation)) {
    if (!group->payloadBytes(group->objectName.size(), group->ranges.size())) return false;
    const auto ref = parseDurableHostName(group->objectName + "/" + std::to_string(group->dataEpoch));
    return ref.has_value() &&
        ref->namespaceId + "/" + ref->objectId == group->objectName &&
        group->shardEpoch && group->txn && validTransactionRanges(group->firstSequence, group->ranges);
  }
  const auto& sequences = std::get<PeerJournalControl::Drop>(control.operation).sequences;
  return !sequences.empty() && sequences.front() != 0 &&
      std::adjacent_find(sequences.begin(), sequences.end(), std::greater_equal<>()) == sequences.end();
}

std::optional<PeerJournalControl> decodeControl(std::string_view body) {
  const auto type = ControlType(body[0]);
  const auto nodeIdBytes = get(body, 17, 2);
  const auto instanceBytes = get(body, 19, 2);
  const auto operationOffset = CONTROL_IDENTITY_FIELDS_BYTES + nodeIdBytes + instanceBytes;
  if (operationOffset >= body.size()) return std::nullopt;
  const auto count = (body.size() - operationOffset) / SEQUENCE_BYTES;
  PeerJournalControl control{{std::string(body.substr(CONTROL_IDENTITY_FIELDS_BYTES, nodeIdBytes)), get(body, 1, 8),
      std::string(body.substr(CONTROL_IDENTITY_FIELDS_BYTES + nodeIdBytes, instanceBytes)), get(body, 9, 8)},
      PeerJournalControl::Trim{0}};
  if (type == ControlType::DROP_GROUP) {
    const auto groupBytes = body.substr(operationOffset);
    if (groupBytes.size() < GROUP_FIELDS_BYTES) return std::nullopt;
    const auto objectBytes = get(groupBytes, 0, 2);
    if (groupBytes.size() - GROUP_FIELDS_BYTES < objectBytes) return std::nullopt;
    const auto ranges = groupBytes.substr(GROUP_FIELDS_BYTES + objectBytes);
    if (ranges.size() % SEQUENCE_RANGE_BYTES || ranges.size() / SEQUENCE_RANGE_BYTES > MAX_TRANSACTION_PARTS)
      return std::nullopt;
    PeerJournalControl::DropGroup group{std::string(groupBytes.substr(GROUP_FIELDS_BYTES, objectBytes)),
        get(groupBytes, 2, 8), get(groupBytes, 10, 8), get(groupBytes, 18, 8), get(groupBytes, 26, 8),
        uint32_t(get(groupBytes, 34, 4)), {}};
    group.ranges.reserve(ranges.size() / SEQUENCE_RANGE_BYTES);
    for (size_t at = 0; at < ranges.size(); at += SEQUENCE_RANGE_BYTES)
      group.ranges.emplace_back(get(ranges, at, 8), get(ranges, at + 8, 8));
    control.operation = std::move(group);
  } else if ((body.size() - operationOffset) % SEQUENCE_BYTES != 0) {
    return std::nullopt;
  } else if (type == ControlType::TRIM && count == 1) {
    control.operation = PeerJournalControl::Trim{get(body, operationOffset, SEQUENCE_BYTES)};
  } else if (type == ControlType::DROP) {
    std::vector<uint64_t> sequences;
    sequences.reserve(count);
    for (auto offset = operationOffset; offset < body.size(); offset += SEQUENCE_BYTES) {
      sequences.push_back(get(body, offset, SEQUENCE_BYTES));
    }
    control.operation = PeerJournalControl::Drop{std::move(sequences)};
  } else {
    return std::nullopt;
  }
  if (!validControl(control)) return std::nullopt;
  return control;
}

}  // namespace

PeerJournalFile::PeerJournalFile(std::filesystem::path path, uint32_t recordLimit)
    : path(std::move(path)), fd(openFile(this->path, O_WRONLY | O_CREAT | O_EXCL)), recordLimit(recordLimit) {}

PeerJournalFile::~PeerJournalFile() noexcept { closeJournalFd(fd, path); }

bool PeerJournalFile::validateRecord(const PeerJournalSource& source, std::string_view encoded,
    uint32_t recordLimit, bool multipart, TransactionRecord& metadata, bool includePayload) {
  if (!validSource(source) || encoded.size() > recordLimit || (!multipart && isTransactionPart(encoded))) return false;
  auto record = includePayload ? decodeTransactionRecord(encoded) : decodeTransactionMetadata(encoded);
  if (!record || record->record.kind == LogRecordKind::SEAL || record->record.nodeEpoch != source.nodeEpoch) {
    return false;
  }
  metadata = std::move(*record);
  return true;
}

uint64_t PeerJournalFile::entryBytes(const PeerJournalSource& source, size_t encodedBytes) {
  return FIXED_HEADER_BYTES + source.nodeId.size() + source.instance.size() + CRC_BYTES + encodedBytes;
}

PeerJournalFile::Position PeerJournalFile::append(
    const PeerJournalSource& source, std::string_view encoded, bool multipart) {
  TransactionRecord metadata;
  KJ_REQUIRE(validateRecord(source, encoded, recordLimit, multipart, metadata), "invalid peer journal entry");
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
  // A failed write may leave a prefix of this entry. Refuse later appends so
  // the sync worker can remove that prefix without discarding any receipt.
  failed = true;
  writeEntry(fd.get(), path, header, encoded);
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
  syncFile(fd.get(), path);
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

PeerJournalFile::Reader::Reader(std::filesystem::path path, uint32_t recordLimit)
    : path(std::move(path)), fd(openFile(this->path, O_RDONLY | O_NONBLOCK)),
      recordLimit(recordLimit), bytes(dataFileSize(fd.get(), this->path)) {}

PeerJournalFile::Reader::~Reader() noexcept { closeJournalFd(fd, path); }

std::vector<uint32_t> peerAppendChunkChecksums(std::string_view encoded) {
  constexpr size_t LENGTH_BYTES = 4;
  const auto framedBytes = uint64_t(encoded.size()) + LENGTH_BYTES;
  std::vector<uint32_t> checksums;
  checksums.reserve((framedBytes - 1) / APPEND_CHUNK_BYTES + 1);
  for (uint64_t offset = 0; offset < framedBytes; offset += APPEND_CHUNK_BYTES) {
    const auto begin = std::max<uint64_t>(offset, LENGTH_BYTES) - LENGTH_BYTES;
    const auto end = std::min(offset + APPEND_CHUNK_BYTES, framedBytes) - LENGTH_BYTES;
    checksums.push_back(crc32c(encoded.substr(begin, end - begin)));
  }
  return checksums;
}

void PeerJournalFile::Reader::checkPosition(Position position) const {
  KJ_REQUIRE(position.offset < position.end && position.end <= bytes, "invalid peer journal read extent",
      path.c_str(), position.offset, position.end);
}

PeerJournalFile::Entry PeerJournalFile::Reader::read(Position position) const {
  return readFrame(position, nullptr);
}

PeerJournalFile::Entry PeerJournalFile::Reader::readRecord(Position position, TransactionRecord& decoded) const {
  return readFrame(position, &decoded);
}

PeerJournalFile::Entry PeerJournalFile::Reader::readFrame(Position position, TransactionRecord* decoded) const {
  checkPosition(position);
  std::optional<Entry> entry;
  std::optional<TransactionRecord> record;
  auto keep = [&](Entry&& frame, TransactionRecord&& checked) {
    entry.emplace(std::move(frame));
    if (decoded) record.emplace(std::move(checked));
  };
  CheckedVisitor visit(keep);
  const auto result = scanFrame(fd.get(), position.offset, position.end, recordLimit, visit, decoded != nullptr);
  KJ_REQUIRE(result.end == Scan::End::COMPLETE && result.through == position.end,
      "peer journal frame differs from its recorded extent or failed verification",
      path.c_str(), position.offset, position.end, static_cast<unsigned>(result.end));
  if (decoded) *decoded = std::move(*record);
  return std::move(*entry);
}

bool PeerJournalFile::Reader::matchesRetryChunk(Position position, const PeerJournalSource& expected,
    uint64_t ownerSequence, uint32_t wireOffset, uint32_t expectedChecksum, std::string_view encodedChunk) const {
  checkPosition(position);
  std::optional<CheckedHeader> checked;
  const auto scan = scanHeader(fd.get(), position.offset, position.end, recordLimit, checked);
  KJ_REQUIRE(checked.has_value() && scan.through == position.end && checked->source == expected,
      "peer journal retry extent or source differs from its receipt", position.offset, position.end);

  constexpr size_t LENGTH_BYTES = 4;
  constexpr size_t SEQUENCE_BYTES = 8;
  constexpr size_t PREFIX_BYTES = 1 + SEQUENCE_BYTES;  // Record kind and owner sequence.
  KJ_REQUIRE(checked->recordBytes >= PREFIX_BYTES && ownerSequence != 0, "invalid peer journal retry record");
  const auto framedBytes = uint64_t(checked->recordBytes) + LENGTH_BYTES;
  if (wireOffset >= framedBytes || wireOffset % APPEND_CHUNK_BYTES != 0) return false;
  const size_t firstLength = wireOffset == 0 ? LENGTH_BYTES : 0;
  const auto chunkBytes = std::min<uint64_t>(APPEND_CHUNK_BYTES, framedBytes - wireOffset) - firstLength;
  if (encodedChunk.size() != chunkBytes) return false;
  const auto payloadStart = uint64_t(wireOffset) + firstLength - LENGTH_BYTES;
  std::string chunk(chunkBytes, '\0');
  readExactlyAt(fd.get(), chunk, checked->payloadOffset + payloadStart);
  KJ_REQUIRE(crc32c(chunk) == expectedChecksum, "peer journal retry chunk checksum differs from its receipt",
      position.offset, wireOffset);

  // A continuation's bytes need not include the sequence. Read only its
  // fixed prefix to check the indexed owner sequence.
  std::string prefix;
  std::string_view recordPrefix = chunk;
  if (wireOffset != 0) {
    prefix.resize(PREFIX_BYTES);
    readExactlyAt(fd.get(), prefix, checked->payloadOffset);
    recordPrefix = prefix;
  }
  KJ_REQUIRE(get(recordPrefix, 1, SEQUENCE_BYTES) == ownerSequence,
      "peer journal retry sequence differs from its receipt", position.offset, ownerSequence);
  return chunk == encodedChunk;
}

PeerJournalFile::Scan PeerJournalFile::scanHeader(int fd, uint64_t offset, uint64_t bound, uint32_t recordLimit,
    std::optional<CheckedHeader>& checked) {
  if (bound - offset < FIXED_HEADER_BYTES) return {offset, Scan::End::TORN};
  std::string header(FIXED_HEADER_BYTES, '\0');
  readExactlyAt(fd, header, offset);
  if (!header.starts_with(MAGIC) || get(header, HEADER_FIELDS_BYTES, CRC_BYTES) !=
      crc32c(std::string_view(header).substr(0, HEADER_FIELDS_BYTES))) return {offset, Scan::End::CORRUPT};
  const auto recordBytes = get(header, 4, 4);
  const auto nodeIdBytes = get(header, 24, 2);
  const auto instanceBytes = get(header, 26, 2);
  const auto identityBytes = nodeIdBytes + instanceBytes;
  if (recordBytes == 0 || nodeIdBytes == 0 || instanceBytes == 0) return {offset, Scan::End::CORRUPT};
  const auto headerBytes = FIXED_HEADER_BYTES + identityBytes + CRC_BYTES;
  if (bound - offset < headerBytes) return {offset, Scan::End::TORN};
  std::string identity(identityBytes + CRC_BYTES, '\0');
  readExactlyAt(fd, identity, offset + FIXED_HEADER_BYTES);
  if (get(identity, identityBytes, CRC_BYTES) != crc32c(std::string_view(identity).substr(0, identityBytes))) {
    return {offset, Scan::End::CORRUPT};
  }

  PeerJournalSource source{identity.substr(0, nodeIdBytes), get(header, 8, 8),
      identity.substr(nodeIdBytes, instanceBytes), get(header, 16, 8)};
  if (!validSource(source)) return {offset, Scan::End::CORRUPT};
  const auto entryBytes = PeerJournalFile::entryBytes(source, recordBytes);
  if (bound - offset < entryBytes) return {offset, Scan::End::TORN};
  if (recordBytes > recordLimit) return {offset, Scan::End::RECORD_LIMIT};
  checked.emplace(CheckedHeader{std::move(source), offset + headerBytes, static_cast<uint32_t>(recordBytes)});
  return {offset + entryBytes, Scan::End::COMPLETE};
}

PeerJournalFile::Scan PeerJournalFile::scanFrame(int fd, uint64_t offset, uint64_t bound, uint32_t recordLimit,
    CheckedVisitor& visit, bool includePayload) {
  std::optional<CheckedHeader> header;
  const auto scan = scanHeader(fd, offset, bound, recordLimit, header);
  if (!header) return scan;
  std::string encoded(header->recordBytes, '\0');
  readExactlyAt(fd, encoded, header->payloadOffset);
  TransactionRecord metadata;
  if (!validateRecord(header->source, encoded, recordLimit, true, metadata, includePayload))
    return {offset, Scan::End::CORRUPT};
  visit({std::move(header->source), {offset, scan.through}, std::move(encoded), metadata.record.nodeSeq},
      std::move(metadata));
  return scan;
}

PeerJournalFile::Scan PeerJournalFile::scan(const std::filesystem::path& path, uint32_t recordLimit,
    kj::FunctionParam<void(Entry&&)> visit) {
  return scanChecked(path, recordLimit, [&](Entry&& entry, TransactionRecord&&) { visit(std::move(entry)); });
}

PeerJournalFile::Scan PeerJournalFile::scanChecked(const std::filesystem::path& path, uint32_t recordLimit,
    CheckedVisitor visit) {
  const auto fd = openFile(path, O_RDONLY | O_NONBLOCK);
  const auto size = dataFileSize(fd.get(), path);
  uint64_t offset = 0;
  while (offset < size) {
    const auto result = scanFrame(fd.get(), offset, size, recordLimit, visit);
    if (result.end != Scan::End::COMPLETE) return result;
    offset = result.through;
  }
  KJ_REQUIRE(dataFileSize(fd.get(), path) == size, "peer journal file changed during scan", path.c_str());
  return {offset, Scan::End::COMPLETE};
}

std::optional<uint64_t> PeerJournalControl::DropGroup::payloadBytes(size_t objectBytes, size_t rangeCount) {
  if (!objectBytes || objectBytes > UINT16_MAX || !rangeCount || rangeCount > MAX_TRANSACTION_PARTS) return std::nullopt;
  return GROUP_FIELDS_BYTES + objectBytes + rangeCount * SEQUENCE_RANGE_BYTES;
}

bool PeerJournalControl::DropGroup::namesPosition(uint64_t sequence) const {
  const auto range = std::lower_bound(ranges.begin(), ranges.end(), sequence,
      [](const auto& range, uint64_t sequence) { return range.second < sequence; });
  return range != ranges.end() && range->first <= sequence;
}

bool PeerJournalControl::DropGroup::matches(const LogRecord& record, const TransactionPart& part) const {
  return identity() == identityOf(record, part);
}

PeerJournalControl::DropGroup::Identity PeerJournalControl::DropGroup::identity() const {
  return {objectName, dataEpoch, shardEpoch, txn, firstSequence, facet};
}

PeerJournalControl::DropGroup::Identity PeerJournalControl::DropGroup::identityOf(
    const LogRecord& record, const TransactionPart& part) {
  return {record.objectName, record.dataEpoch, record.shardEpoch, record.txn, part.firstSequence, record.facetId};
}

PeerJournalControlReplay::PeerJournalControlReplay(const PeerJournalSource& source,
    std::pmr::memory_resource& indexMemory)
    : indexMemory(indexMemory), nodeId(source.nodeId, &indexMemory), instance(source.instance, &indexMemory),
      nodeEpoch(source.nodeEpoch), dropped(&indexMemory), groups(&indexMemory), ranges(&indexMemory) {
  KJ_REQUIRE(validSource(source), "invalid peer journal replay source");
}

bool PeerJournalControlReplay::matches(const PeerJournalSource& source) const {
  return std::string_view(nodeId) == source.nodeId && nodeEpoch == source.nodeEpoch &&
      std::string_view(instance) == source.instance && source.receiverEpoch != 0;
}

uint64_t PeerJournalControlReplay::trimmedThrough() const {
  KJ_REQUIRE(!failed, "peer journal control replay already failed");
  return trimmed;
}

void PeerJournalControlReplay::apply(const PeerJournalControl& checked) {
  KJ_REQUIRE(!failed, "peer journal control replay already failed");
  failed = true;
  KJ_REQUIRE(validControl(checked), "invalid peer journal replay control");
  KJ_REQUIRE(matches(checked.source), "peer journal control belongs to a different source");
  if (const auto* trim = std::get_if<PeerJournalControl::Trim>(&checked.operation)) {
    trimmed = std::max(trimmed, trim->through);
    dropped.erase(dropped.begin(), dropped.upper_bound(trimmed));
  } else if (const auto* drop = std::get_if<PeerJournalControl::Drop>(&checked.operation)) {
    dropped.insert(std::upper_bound(drop->sequences.begin(), drop->sequences.end(), trimmed), drop->sequences.end());
  } else {
    applyGroup(std::get<PeerJournalControl::DropGroup>(checked.operation));
  }
  failed = false;
}

void PeerJournalControlReplay::applyGroup(const PeerJournalControl::DropGroup& operation) {
  auto group = groups.find(operation.identity());
  if (group == groups.end()) {
    group = groups.emplace(Group{std::pmr::string(operation.objectName, &indexMemory), operation.dataEpoch,
        operation.shardEpoch, operation.txn, operation.firstSequence, operation.facet}).first;
  }
  for (auto [first, last] : operation.ranges) {
    auto next = ranges.lower_bound(first);
    if (next != ranges.begin() && std::prev(next)->second.end >= first) --next;
    if (next != ranges.end() && next->first <= first && next->second.end >= last) {
      KJ_REQUIRE(next->second.group == &*group, "peer journal group exclusions claim the same position");
      continue;
    }
    while (next != ranges.end() && next->first <= last) {
      KJ_REQUIRE(next->second.group == &*group, "peer journal group exclusions claim the same position");
      first = std::min(first, next->first);
      last = std::max(last, next->second.end);
      next = ranges.erase(next);
    }
    ranges.emplace_hint(next, first, Range{last, &*group});
  }
}

PeerJournalControlReplay::Disposition PeerJournalControlReplay::classify(
    const PeerJournalSource& source, const LogRecord& record, const TransactionPart* part) const {
  using DropGroup = PeerJournalControl::DropGroup;
  if (failed || !matches(source) || record.nodeEpoch != nodeEpoch || !record.nodeSeq) return Disposition::CONFLICT;
  if (record.nodeSeq <= trimmed) return Disposition::RETIRED;
  const auto position = ranges.upper_bound(record.nodeSeq);
  if (position != ranges.begin()) {
    const auto& range = std::prev(position)->second;
    if (record.nodeSeq <= range.end) {
      return part && range.group->view() == DropGroup::identityOf(record, *part) ?
          Disposition::EXCLUDED : Disposition::CONFLICT;
    }
  }
  if (dropped.contains(record.nodeSeq) || (part && groups.contains(DropGroup::identityOf(record, *part)))) {
    return Disposition::EXCLUDED;
  }
  return Disposition::KEEP;
}

PeerJournalControlFile::PeerJournalControlFile(std::filesystem::path path, uint32_t recordLimit, uint64_t fileLimit)
    : path(std::move(path)), fd(openFile(this->path, O_WRONLY | O_CREAT | O_EXCL)),
      recordLimit(recordLimit), fileLimit(fileLimit) {}

PeerJournalControlFile::~PeerJournalControlFile() noexcept { closeJournalFd(fd, path); }

uint64_t PeerJournalControlFile::minimumEntryBytes() {
  return CONTROL_HEADER_BYTES + MIN_CONTROL_BODY_BYTES + CRC_BYTES;
}

std::optional<uint64_t> PeerJournalControlFile::entryBytes(
    const PeerJournalSource& source, size_t positions, uint32_t recordLimit) {
  if (!positions || positions > recordLimit / SEQUENCE_BYTES) return std::nullopt;
  return controlEntryBytes(source, uint64_t(positions) * SEQUENCE_BYTES, recordLimit);
}

std::optional<uint64_t> PeerJournalControlFile::entryBytes(const PeerJournalControl& control, uint32_t recordLimit) {
  if (const auto* group = std::get_if<PeerJournalControl::DropGroup>(&control.operation)) {
    const auto payload = group->payloadBytes(group->objectName.size(), group->ranges.size());
    if (!payload) return std::nullopt;
    const auto bytes = controlEntryBytes(control.source, *payload, recordLimit);
    return bytes && validControl(control) ? bytes : std::nullopt;
  }
  const auto* drop = std::get_if<PeerJournalControl::Drop>(&control.operation);
  const auto bytes = entryBytes(control.source, drop ? drop->sequences.size() : 1, recordLimit);
  return bytes && validControl(control) ? bytes : std::nullopt;
}

PeerJournalFile::Position PeerJournalControlFile::appendAndSync(const PeerJournalControl& control) {
  const auto entryBytes = PeerJournalControlFile::entryBytes(control, recordLimit);
  KJ_REQUIRE(entryBytes.has_value(), "invalid or oversized peer journal control");
  const auto bodyBytes = *entryBytes - CONTROL_HEADER_BYTES - CRC_BYTES;
  const auto* trim = std::get_if<PeerJournalControl::Trim>(&control.operation);
  const auto* drop = std::get_if<PeerJournalControl::Drop>(&control.operation);
  const auto* group = std::get_if<PeerJournalControl::DropGroup>(&control.operation);
  const auto& source = control.source;
  std::lock_guard lock(appendMutex);
  KJ_REQUIRE(!failed, "the peer journal control file is sealed after an I/O failure", path.c_str());
  KJ_REQUIRE(*entryBytes <= fileLimit - through, "peer journal control file is full", path.c_str());
  auto trimEntry = trimWatermarks.end();
  // Reserve the entry before I/O, and discard a new entry if the append fails.
  KJ_DEFER(if (trimEntry != trimWatermarks.end() && trimEntry->second == 0) trimWatermarks.erase(trimEntry));
  if (trim) {
    trimEntry = trimWatermarks.try_emplace(TrimSource{source.nodeId, source.nodeEpoch, source.instance}, 0).first;
    KJ_REQUIRE(trim->through >= trimEntry->second, "peer journal trim goes backwards", path.c_str());
  }
  std::string header(CONTROL_MAGIC);
  put(header, bodyBytes, 4);
  put(header, crc32c(header), CRC_BYTES);
  std::string body;
  body.reserve(bodyBytes + CRC_BYTES);
  put(body, uint8_t(group ? ControlType::DROP_GROUP : drop ? ControlType::DROP : ControlType::TRIM), 1);
  put(body, source.nodeEpoch, 8);
  put(body, source.receiverEpoch, 8);
  put(body, source.nodeId.size(), 2);
  put(body, source.instance.size(), 2);
  body += source.nodeId;
  body += source.instance;
  if (group) {
    put(body, group->objectName.size(), 2);
    put(body, group->dataEpoch, 8);
    put(body, group->shardEpoch, 8);
    put(body, group->txn, 8);
    put(body, group->firstSequence, 8);
    put(body, group->facet, 4);
    body += group->objectName;
    for (const auto& [first, last] : group->ranges) {
      put(body, first, 8);
      put(body, last, 8);
    }
  } else if (drop) {
    for (auto sequence : drop->sequences) put(body, sequence, SEQUENCE_BYTES);
  } else {
    put(body, trim->through, SEQUENCE_BYTES);
  }
  put(body, crc32c(body), CRC_BYTES);

  const auto parent = path.has_parent_path() ? path.parent_path() : std::filesystem::path(".");
  auto directory = openFile(parent, O_RDONLY | O_DIRECTORY);
  KJ_DEFER(closeJournalFd(directory, parent));
  failed = true;
  writeEntry(fd.get(), path, header, body);
  syncFile(fd.get(), path);
  KJ_SYSCALL(::fsync(directory.get()), parent.c_str());
  const PeerJournalFile::Position position{through, through + *entryBytes};
  if (trim) trimEntry->second = trim->through;
  through = position.end;
  failed = false;
  return position;
}

PeerJournalFile::Scan PeerJournalControlFile::scan(const std::filesystem::path& path, uint32_t recordLimit,
    kj::FunctionParam<void(PeerJournalControl&&)> visit) {
  using End = PeerJournalFile::Scan::End;
  const auto fd = openFile(path, O_RDONLY | O_NONBLOCK);
  struct stat status;
  KJ_SYSCALL(::fstat(fd.get(), &status), path.c_str());
  KJ_REQUIRE(S_ISREG(status.st_mode) && status.st_size >= 0, "invalid peer journal control file", path.c_str());
  const uint64_t size = status.st_size;
  uint64_t offset = 0;
  while (offset < size) {
    if (size - offset < CONTROL_HEADER_BYTES) return {offset, End::TORN};
    std::string header(CONTROL_HEADER_BYTES, '\0');
    readExactly(fd.get(), header);
    if (!header.starts_with(CONTROL_MAGIC) || get(header, CONTROL_HEADER_FIELDS_BYTES, CRC_BYTES) !=
        crc32c(std::string_view(header).substr(0, CONTROL_HEADER_FIELDS_BYTES))) return {offset, End::CORRUPT};
    const auto bodyBytes = get(header, 4, 4);
    if (bodyBytes < MIN_CONTROL_BODY_BYTES) return {offset, End::CORRUPT};
    const auto entryBytes = CONTROL_HEADER_BYTES + bodyBytes + CRC_BYTES;
    if (size - offset < entryBytes) return {offset, End::TORN};
    if (bodyBytes > recordLimit) return {offset, End::RECORD_LIMIT};
    std::string body(bodyBytes + CRC_BYTES, '\0');
    readExactly(fd.get(), body);
    const auto fields = std::string_view(body).substr(0, bodyBytes);
    if (get(body, bodyBytes, CRC_BYTES) != crc32c(fields)) return {offset, End::CORRUPT};
    auto control = decodeControl(fields);
    if (!control) return {offset, End::CORRUPT};
    visit(std::move(*control));
    offset += entryBytes;
  }
  KJ_SYSCALL(::fstat(fd.get(), &status), path.c_str());
  KJ_REQUIRE(status.st_size >= 0 && uint64_t(status.st_size) == size,
      "peer journal control file changed during scan", path.c_str());
  return {offset, End::COMPLETE};
}

std::string PeerJournalIdentity::create(const std::filesystem::path& directory, const std::string& nodeId,
    std::string_view stackId) {
  auto marker = journalIdentityPrefix(nodeId, stackId);
  unsigned char random[JOURNAL_ID_BYTES];
  KJ_REQUIRE(RAND_bytes(random, sizeof(random)) == 1, "cannot name the peer journal");
  const auto hex = kj::encodeHex(kj::arrayPtr(random, sizeof(random)));
  const std::string journalId(hex.begin(), hex.size());
  marker += journalId;
  std::string crc;
  put(crc, crc32c(marker), CRC_BYTES);

  const auto parentPath = directory.has_parent_path() ? directory.parent_path() : std::filesystem::path(".");
  const auto name = directory.filename();
  KJ_REQUIRE(!name.empty() && name != "." && name != "..", "invalid peer journal directory", directory.c_str());
  auto parent = openFile(parentPath, O_RDONLY | O_DIRECTORY);
  KJ_DEFER(closeJournalFd(parent, parentPath));
  KJ_SYSCALL(::mkdirat(parent.get(), name.c_str(), 0700), directory.c_str());
  auto root = openFileAt(parent.get(), name.c_str(), O_RDONLY | O_DIRECTORY, directory);
  KJ_DEFER(closeJournalFd(root, directory));
  KJ_SYSCALL(::mkdirat(root.get(), JOURNAL_FILES, 0700), directory.c_str());

  const auto pendingPath = directory / PENDING_IDENTITY_FILE;
  auto pending = openFileAt(root.get(), PENDING_IDENTITY_FILE, O_WRONLY | O_CREAT | O_EXCL, pendingPath);
  KJ_DEFER(closeJournalFd(pending, pendingPath));
  writeEntry(pending.get(), pendingPath, marker, crc);
  syncFile(pending.get(), pendingPath);
  // The ready name appears only after the contents have synced. Keep a
  // failure before publication distinguishable from an initialized journal.
  KJ_SYSCALL(::linkat(root.get(), PENDING_IDENTITY_FILE, root.get(), IDENTITY_FILE, 0), directory.c_str());
  KJ_SYSCALL(::unlinkat(root.get(), PENDING_IDENTITY_FILE, 0), directory.c_str());
  KJ_SYSCALL(::fsync(root.get()), directory.c_str());
  KJ_SYSCALL(::fsync(parent.get()), parentPath.c_str());
  return journalId;
}

std::optional<std::string> PeerJournalIdentity::load(const std::filesystem::path& directory,
    const std::string& nodeId, std::string_view stackId) {
  const auto prefix = journalIdentityPrefix(nodeId, stackId);
  const auto parentPath = directory.has_parent_path() ? directory.parent_path() : std::filesystem::path(".");
  const auto name = directory.filename();
  KJ_REQUIRE(!name.empty() && name != "." && name != "..", "invalid peer journal directory", directory.c_str());
  auto parent = openFile(parentPath, O_RDONLY | O_DIRECTORY);
  KJ_DEFER(closeJournalFd(parent, parentPath));
  int rootFd;
  do {
    rootFd = ::openat(parent.get(), name.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
  } while (rootFd < 0 && errno == EINTR);
  if (rootFd < 0 && errno == ENOENT) return std::nullopt;
  if (rootFd < 0) KJ_FAIL_SYSCALL("openat(peer journal directory)", errno, directory.c_str());
  kj::AutoCloseFd root(rootFd);
  KJ_DEFER(closeJournalFd(root, directory));

  const auto filesPath = directory / JOURNAL_FILES;
  auto files = openFileAt(root.get(), JOURNAL_FILES, O_RDONLY | O_DIRECTORY, filesPath);
  KJ_DEFER(closeJournalFd(files, filesPath));
  const auto identityPath = directory / IDENTITY_FILE;
  auto identity = openFileAt(root.get(), IDENTITY_FILE, O_RDONLY | O_NONBLOCK, identityPath);
  KJ_DEFER(closeJournalFd(identity, identityPath));
  struct stat status;
  KJ_SYSCALL(::fstat(identity.get(), &status), identityPath.c_str());
  const size_t bodyBytes = prefix.size() + 2 * JOURNAL_ID_BYTES;
  KJ_REQUIRE(S_ISREG(status.st_mode) && status.st_size >= 0 && uint64_t(status.st_size) == bodyBytes + CRC_BYTES,
      "invalid peer journal identity file", identityPath.c_str());
  std::string marker(bodyBytes + CRC_BYTES, '\0');
  readExactly(identity.get(), marker);
  const auto body = std::string_view(marker).substr(0, bodyBytes);
  KJ_REQUIRE(body.starts_with(prefix) && get(marker, bodyBytes, CRC_BYTES) == crc32c(body),
      "peer journal identity is damaged or belongs to another node or stack", identityPath.c_str());
  const auto journalId = body.substr(prefix.size());
  KJ_REQUIRE(isLowerHex(journalId), "invalid peer journal identifier", identityPath.c_str());
  // A previous process may have stopped between publication and directory
  // sync. Do not return the identity until both names have durable entries.
  KJ_SYSCALL(::fsync(root.get()), directory.c_str());
  KJ_SYSCALL(::fsync(parent.get()), parentPath.c_str());
  return std::string(journalId);
}

PeerJournalRecovery::Scan PeerJournalRecovery::scan(const std::filesystem::path& directory, Limits limits,
    kj::FunctionParam<void(uint64_t, PeerJournalControl&&)> visitControl,
    kj::FunctionParam<void(uint64_t, PeerJournalFile::Entry&&)> visitData) {
  return scanFiles(directory, limits, false, kj::mv(visitControl),
      [&](uint64_t generation, PeerJournalFile::Entry&& entry, TransactionRecord&&) {
    visitData(generation, std::move(entry));
  });
}

PeerJournalRecovery::StartupScan PeerJournalRecovery::scanStartup(const std::filesystem::path& directory,
    const std::string& nodeId, std::string_view stackId, Limits limits,
    kj::FunctionParam<void(uint64_t, PeerJournalControl&&)> visitControl,
    kj::FunctionParam<void(uint64_t, PeerJournalFile::Entry&&)> visitData) {
  return scanStartupChecked(directory, nodeId, stackId, limits, kj::mv(visitControl),
      [&](uint64_t generation, PeerJournalFile::Entry&& entry, TransactionRecord&&) {
    visitData(generation, std::move(entry));
  });
}

PeerJournalRecovery::StartupScan PeerJournalRecovery::scanStartupChecked(const std::filesystem::path& directory,
    const std::string& nodeId, std::string_view stackId, Limits limits, ControlVisitor visitControl,
    CheckedDataVisitor visitData) {
  StartupScan result;
  try {
    if (isUnpublishedEmptyJournal(directory)) {
      result.refusal = "peer journal has no published identity or records. Verify it was never initialized, "
          "then remove the empty journal directory before retrying initialization: " + directory.string();
      return result;
    }
    result.journalId = PeerJournalIdentity::load(directory, nodeId, stackId);
    if (!result.journalId) {
      result.status = StartupScan::Status::ABSENT;
      return result;
    }
    if (std::filesystem::exists(std::filesystem::symlink_status(directory / "rewrite"))) {
      result.refusal = "peer journal rewrite publication is incomplete";
      return result;
    }
    result.files = scanFiles(directory / JOURNAL_FILES, limits, true, kj::mv(visitControl), kj::mv(visitData));
    if (const auto& missing = result.files->firstMissing) {
      const auto suffix = missing->kind == Kind::CONTROL ? ".control" : ".data";
      result.refusal = "peer journal generation is missing without retirement evidence: " +
          std::to_string(missing->generation) + suffix;
    } else if (result.files->end == End::INCOMPLETE) {
      result.refusal = "peer journal scan has incomplete coverage";
    } else {
      result.status = StartupScan::Status::SCANNED;
    }
  } catch (const kj::Exception& error) {
    result.refusal = error.getDescription().cStr();
  } catch (const std::filesystem::filesystem_error& error) {
    result.refusal = error.what();
  } catch (const std::bad_alloc&) {
    result.refusal = "peer journal startup memory allocation failed";
  }
  return result;
}

const PeerJournalControlReplay* PeerJournalRecovery::StartupControls::find(const PeerJournalSource& source) const {
  const auto found = sources.find(SourceView{source.nodeId, source.nodeEpoch, source.instance});
  return found == sources.end() ? nullptr : &found->second;
}

void PeerJournalRecovery::StartupControls::apply(const PeerJournalControl& control) {
  const auto& source = control.source;
  const SourceView key{source.nodeId, source.nodeEpoch, source.instance};
  auto found = sources.lower_bound(key);
  if (found == sources.end() || sources.key_comp()(key, found->first)) {
    auto& indexMemory = *sources.get_allocator().resource();
    found = sources.try_emplace(found,
        Source{std::pmr::string(source.nodeId, &indexMemory), source.nodeEpoch,
            std::pmr::string(source.instance, &indexMemory)},
        source, indexMemory);
  }
  found->second.apply(control);
}

PeerJournalRecovery::StartupReplay PeerJournalRecovery::replayStartup(const std::filesystem::path& directory,
    const std::string& nodeId, std::string_view stackId, Limits limits, std::pmr::memory_resource& indexMemory,
    kj::FunctionParam<void(PeerJournalDataLocation, PeerJournalSource&&, TransactionRecord&&)> stageData) {
  using Disposition = PeerJournalControlReplay::Disposition;
  StartupReplay result;
  auto& controls = result.controls.emplace(indexMemory);
  result.scan = scanStartupChecked(directory, nodeId, stackId, limits,
      [&](uint64_t, PeerJournalControl&& control) { controls.apply(control); },
      [&](uint64_t generation, PeerJournalFile::Entry&& entry, TransactionRecord&& metadata) {
    const auto& record = metadata.record;
    KJ_REQUIRE(record.nodeSeq != 0, "peer journal startup data has no owner sequence", generation, entry.position.offset);
    if (const auto* replay = controls.find(entry.source)) {
      const auto disposition = replay->classify(entry.source, record, metadata.part ? &*metadata.part : nullptr);
      KJ_REQUIRE(disposition != Disposition::CONFLICT, "peer journal startup data conflicts with replayed controls",
          generation, entry.position.offset, entry.source.nodeId.c_str(), record.nodeSeq);
      if (disposition != Disposition::KEEP) return;
    }
    stageData({generation, entry.position}, std::move(entry.source), std::move(metadata));
  });
  if (result.scan.status != StartupScan::Status::SCANNED) result.controls.reset();
  return result;
}

PeerJournalRecovery::Scan PeerJournalRecovery::scanFiles(const std::filesystem::path& directory, Limits limits,
    bool requireContiguousGenerations, ControlVisitor visitControl, CheckedDataVisitor visitData) {
  KJ_REQUIRE(std::filesystem::is_directory(std::filesystem::symlink_status(directory)),
      "invalid peer journal directory", directory.c_str());
  Scan result;
  for (const auto& entry : std::filesystem::directory_iterator(directory)) {
    const auto& path = entry.path();
    KJ_REQUIRE(result.extents.size() < limits.files, "peer journal exceeds startup file budget", path.c_str());
    KJ_REQUIRE(std::filesystem::is_regular_file(entry.symlink_status()),
        "invalid peer journal directory entry", path.c_str());
    const auto suffix = path.extension();
    KJ_REQUIRE(suffix == ".control" || suffix == ".data", "unknown peer journal file type", path.c_str());
    const auto number = path.stem().string();
    uint64_t generation = 0;
    const auto parsed = std::from_chars(number.data(), number.data() + number.size(), generation);
    KJ_REQUIRE(parsed.ec == std::errc() && parsed.ptr == number.data() + number.size() &&
        generation != 0 && generation != UINT64_MAX && number.front() != '0',
        "invalid peer journal file generation", path.c_str());
    const auto bytes = entry.file_size();
    KJ_REQUIRE(bytes <= limits.diskBytes - result.diskBytes,
        "peer journal exceeds startup disk budget", path.c_str());
    result.diskBytes += bytes;
    result.extents.push_back({suffix == ".control" ? Kind::CONTROL : Kind::DATA, generation, bytes, std::nullopt});
  }
  std::sort(result.extents.begin(), result.extents.end(), [](const Extent& a, const Extent& b) {
    return std::tie(a.kind, a.generation) < std::tie(b.kind, b.generation);
  });
  if (requireContiguousGenerations) {
    Kind lane = Kind::CONTROL;
    uint64_t expected = 1;
    for (const auto& extent : result.extents) {
      if (extent.kind != lane) {
        lane = extent.kind;
        expected = 1;
      }
      if (extent.generation != expected) {
        result.end = End::INCOMPLETE;
        result.firstMissing = MissingGeneration{lane, expected};
        return result;
      }
      ++expected;
    }
  }
  using FileEnd = PeerJournalFile::Scan::End;
  for (auto current = result.extents.begin(); current != result.extents.end(); ++current) {
    auto& extent = *current;
    if (extent.kind == Kind::CONTROL) {
      const auto path = directory / (std::to_string(extent.generation) + ".control");
      extent.checked = PeerJournalControlFile::scan(path, limits.recordBytes, [&](PeerJournalControl&& control) {
        visitControl(extent.generation, std::move(control));
      });
    } else {
      const auto path = directory / (std::to_string(extent.generation) + ".data");
      extent.checked = PeerJournalFile::scanChecked(path, limits.recordBytes,
          [&](PeerJournalFile::Entry&& entry, TransactionRecord&& metadata) {
        visitData(extent.generation, std::move(entry), std::move(metadata));
      });
    }
    const bool complete = extent.checked->end == FileEnd::COMPLETE;
    KJ_REQUIRE((complete ? extent.checked->through == extent.bytes : extent.checked->through < extent.bytes),
        "peer journal file changed since discovery", directory.c_str(), extent.generation);
    if (complete) continue;
    const auto hasLaterBytes = [&](const Extent& later) { return later.kind == extent.kind && later.bytes != 0; };
    if (extent.checked->end != FileEnd::TORN ||
        std::any_of(current + 1, result.extents.end(), hasLaterBytes)) {
      result.end = End::INCOMPLETE;
      break;
    }
    result.end = End::REPAIRABLE_TAIL;
  }
  return result;
}

}  // namespace coworkerd
