#include "durable-log.h"
#include "data/replay-job.h"
#include "data/writer-host.h"
#include "data/owner-files.h"
#include "data/owner-handover.h"
#include "data/partner-disk.h"
#include "data/local-partner.h"
#include "data/open-image.h"
#include "state/keys.h"
#include "durable-root-guard.h"
#include "durable-transaction.h"
#include "event-loop-trace.h"
#include "background-value.h"
#include "recovery-history.h"
#include "durable-shards.h"
#include "peer-journal-worker.h"

#include "memory-observation.h"
#include "memory-watermark.h"
#include "json.h"
#include "object-state.h"
#include "support.h"

#include <capnp/compat/json.h>
#include <capnp/message.h>
#include <fcntl.h>
#include <kj/debug.h>
#include <kj/io.h>
#include <openssl/evp.h>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/resource.h>
#include <sys/uio.h>
#include <unistd.h>
#include <time.h>

#include <algorithm>
#include <cmath>
#include <condition_variable>
#include <mutex>
#include <limits>
#include <array>
#include <cstring>
#include <iostream>
#include <iterator>
#include <random>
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

std::string wide(uint64_t value, size_t digits = REVISION_DIGITS) {
  auto text = std::to_string(value);
  return text.size() >= digits ? text : std::string(digits - text.size(), '0') + text;
}

// Little-endian reading and writing of the record and segment formats.
void putU8(std::string& out, uint8_t value) { out.push_back(char(value)); }
void putU32(std::string& out, uint32_t value) {
  for (int i = 0; i < 4; i++) out.push_back(char((value >> (8 * i)) & 0xff));
}
void putU64(std::string& out, uint64_t value) {
  for (int i = 0; i < 8; i++) out.push_back(char((value >> (8 * i)) & 0xff));
}
void putText(std::string& out, const std::string& value) {
  KJ_REQUIRE(value.size() <= 0xffff, "a text of a record is at most 65535 bytes");
  putU8(out, uint8_t(value.size() & 0xff));
  putU8(out, uint8_t(value.size() >> 8));
  out += value;
}
void putBytes(std::string& out, std::string_view value) {
  putU32(out, uint32_t(value.size()));
  out += value;
}

bool syncFile(int fd) {
#ifdef __APPLE__
  return ::fsync(fd) == 0;
#else
  return ::fdatasync(fd) == 0;
#endif
}
// A complete predecessor file can prove absence. A partial OS read ending on
// a record boundary must not be mistaken for a complete log. Startup is the
// only writer here, so the descriptor must name a stable regular file.
// Yield only while the initial startup gate is closed to all listeners (see
// main). A retry after serving started keeps its original synchronous slices.
class StartupSlice {
public:
  explicit StartupSlice(bool enabled): enabled(enabled) {}
  bool elapsed() {
    if (!enabled) return false;
    if (++items < 64 && monotonicTimeMs() < deadline) return false;
    return true;
  }
  void reset() { items = 0; deadline = monotonicTimeMs() + 0.75; }
private:
  bool enabled;
  unsigned items = 0;
  double deadline = monotonicTimeMs() + 0.75;
};

std::optional<std::string> readLocalHistory(const std::filesystem::path& path, struct stat* identity = nullptr) {
  const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NONBLOCK);
  if (fd < 0) return std::nullopt;
  const auto close = kj::defer([fd]() { ::close(fd); });
  struct stat before, after;
  if (::fstat(fd, &before) != 0 || !S_ISREG(before.st_mode) || before.st_size < 0) return std::nullopt;
  std::string bytes(size_t(before.st_size), '\0');
  size_t offset = 0;
  while (offset < bytes.size()) {
    const auto n = ::read(fd, bytes.data() + offset, std::min<size_t>(bytes.size() - offset, 1u << 20));
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) return std::nullopt;
    offset += size_t(n);
  }
  if (::fstat(fd, &after) != 0 || after.st_size != before.st_size) return std::nullopt;
  if (identity) *identity = before;
  return bytes;
}
// The same snapshot checks as readLocalHistory, without one large zero-fill
// followed by the read. Checkpoints are between reads; a single syscall still
// runs to completion, and a prefix from a changed file is never accepted.
kj::Promise<std::optional<std::string>> readStartupHistory(const std::filesystem::path& path,
    kj::Timer& timer, bool slice) {
  if (!slice) co_return readLocalHistory(path);
  const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NONBLOCK);
  if (fd < 0) co_return std::nullopt;
  const auto close = kj::defer([fd]() { ::close(fd); });
  struct stat before, after;
  if (::fstat(fd, &before) != 0 || !S_ISREG(before.st_mode) || before.st_size < 0) co_return std::nullopt;
  std::string bytes;
  bytes.reserve(size_t(before.st_size));
  auto chunk = kj::heapArray<char>(std::min<size_t>(size_t(before.st_size), 256u << 10));
  StartupSlice budget(true);
  while (bytes.size() < size_t(before.st_size)) {
    const auto n = ::read(fd, chunk.begin(), std::min(chunk.size(), size_t(before.st_size) - bytes.size()));
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) co_return std::nullopt;
    bytes.append(chunk.begin(), size_t(n));
    if (budget.elapsed()) { co_await timer.afterDelay(0 * kj::MILLISECONDS); budget.reset(); }
  }
  if (::fstat(fd, &after) != 0 || after.st_size != before.st_size) co_return std::nullopt;
  co_return bytes;
}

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

struct Reader {
  std::string_view bytes;
  size_t at = 0;
  bool ok = true;
  bool need(size_t count) {
    if (!ok || bytes.size() - at < count) { ok = false; return false; }
    return true;
  }
  uint8_t u8() { return need(1) ? uint8_t(bytes[at++]) : 0; }
  uint32_t u32() {
    if (!need(4)) return 0;
    uint32_t value = 0;
    for (int i = 0; i < 4; i++) value |= uint32_t(uint8_t(bytes[at + i])) << (8 * i);
    at += 4;
    return value;
  }
  uint64_t u64() {
    if (!need(8)) return 0;
    uint64_t value = 0;
    for (int i = 0; i < 8; i++) value |= uint64_t(uint8_t(bytes[at + i])) << (8 * i);
    at += 8;
    return value;
  }
  std::string text() {
    if (!need(2)) return {};
    size_t length = size_t(uint8_t(bytes[at])) | (size_t(uint8_t(bytes[at + 1])) << 8);
    at += 2;
    if (!need(length)) return {};
    std::string value(bytes.substr(at, length));
    at += length;
    return value;
  }
  std::string block(size_t length) {
    return std::string(blockView(length));
  }
  std::string_view blockView(size_t length) {
    if (!need(length)) return {};
    const auto value = bytes.substr(at, length);
    at += length;
    return value;
  }
  std::string sized() {
    uint32_t length = u32();
    return block(length);
  }
};

uint32_t beU32(const unsigned char* p) {
  return (uint32_t(p[0]) << 24) | (uint32_t(p[1]) << 16) | (uint32_t(p[2]) << 8) | uint32_t(p[3]);
}

// SQLite's walChecksumBytes(): pairs of 32-bit words, native byte order unless the WAL magic's low bit asks for
// big-endian words (the same rule the shipper applies, so a replay checks what the owner read).
void walChecksum(bool bigEndianWords, const unsigned char* data, size_t size, uint32_t& s1, uint32_t& s2) {
  uint32_t a = s1, b = s2;
  if (bigEndianWords) {
    for (size_t i = 0; i + 8 <= size; i += 8) {
      a += beU32(data + i) + b;
      b += beU32(data + i + 4) + a;
    }
  } else {
    for (size_t i = 0; i + 8 <= size; i += 8) {
      uint32_t w[2];
      std::memcpy(w, data + i, 8);
      a += w[0] + b;
      b += w[1] + a;
    }
  }
  s1 = a;
  s2 = b;
}

const std::array<uint32_t, 256>& crcTable() {
  static const auto table = []() {
    std::array<uint32_t, 256> values{};
    for (uint32_t i = 0; i < 256; i++) {
      uint32_t crc = i;
      for (int bit = 0; bit < 8; bit++) crc = (crc >> 1) ^ (0x82f63b78u & (~(crc & 1) + 1));
      values[i] = crc;
    }
    return values;
  }();
  return table;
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

constexpr const char* SEGMENT_MAGIC = "CWSEG001";
constexpr size_t SEGMENT_DIGEST = 32;

}  // namespace

uint32_t crc32c(std::string_view bytes) {
  const auto& table = crcTable();
  uint32_t crc = 0xffffffffu;
  for (unsigned char c : bytes) crc = table[(crc ^ c) & 0xff] ^ (crc >> 8);
  return crc ^ 0xffffffffu;
}

std::string nodeLogPrefix(const std::string& nodeId) { return "nodes/" + nodeId + "/wal/"; }
std::string nodeLogEpochPrefix(const std::string& nodeId, uint64_t nodeEpoch) {
  return nodeLogPrefix(nodeId) + wide(nodeEpoch) + "/";
}
std::string nodeSegmentKey(const std::string& nodeId, uint64_t nodeEpoch, uint64_t segment) {
  return nodeLogEpochPrefix(nodeId, nodeEpoch) + wide(segment);
}
std::string objectPrefix(const std::string& namespaceId, const std::string& objectId) {
  return "do/" + namespaceId + "/objects/" + objectId + "/";
}
std::string objectManifestPrefix(const std::string& namespaceId, const std::string& objectId) {
  return objectPrefix(namespaceId, objectId) + "manifest";
}
std::string objectManifestKey(const std::string& namespaceId, const std::string& objectId, uint64_t revision) {
  return revisionKey(objectManifestPrefix(namespaceId, objectId), revision);
}
std::string objectManifestHintKey(const std::string& namespaceId, const std::string& objectId) {
  return objectManifestPrefix(namespaceId, objectId) + "/current";
}
std::string objectSnapshotPrefix(const std::string& namespaceId, const std::string& objectId, uint64_t sequence) {
  return objectPrefix(namespaceId, objectId) + "snapshot/" + wide(sequence) + "/";
}
std::string objectSnapshotIndexKey(const std::string& namespaceId, const std::string& objectId, uint64_t sequence) {
  return objectSnapshotPrefix(namespaceId, objectId, sequence) + "index";
}
std::string objectSnapshotPartKey(const std::string& namespaceId, const std::string& objectId, uint64_t sequence,
    uint32_t facetId, uint64_t part) {
  return objectSnapshotPrefix(namespaceId, objectId, sequence) + wide(facetId) + "-" + wide(part);
}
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

constexpr uint8_t TRANSACTION_PART_KIND = 5;
constexpr uint64_t TRANSACTION_PART_BYTES = 13;  // UInt64 first sequence, UInt32 part number, UInt8 final flag

std::string encodeRecord(const LogRecord& record, std::optional<TransactionPart> part, bool includeFrames = true) {
  const auto frames = includeFrames ? std::string_view(record.frameBytes) : std::string_view();
  std::string out;
  out.reserve(encodedLogRecordSize(record) - record.frameBytes.size() + frames.size() +
      (part ? TRANSACTION_PART_BYTES : 0));
  putU8(out, part ? TRANSACTION_PART_KIND : uint8_t(record.kind));
  putU64(out, record.nodeSeq);
  putU64(out, record.nodeEpoch);
  putU64(out, record.shardEpoch);
  putU32(out, record.shard);
  putText(out, record.objectName);
  putText(out, record.storageId);
  putU32(out, record.facetId);
  putU32(out, record.parentFacetId);
  putText(out, record.facetName);
  putU64(out, record.txn);
  putU64(out, record.dataEpoch);
  putU64(out, record.sentAtMonotonicNs);
  putU64(out, record.generation);
  putU32(out, record.salt1);
  putU32(out, record.salt2);
  putU32(out, record.pageSize);
  putU32(out, record.firstFrame);
  putU32(out, record.frames);
  putU32(out, record.commits);
  putU64(out, record.segment);
  if (part) {
    putU64(out, part->firstSequence);
    putU32(out, part->number);
    putU8(out, part->final);
  }
  putU8(out, record.header.empty() ? 0 : 1);
  if (!record.header.empty()) {
    KJ_REQUIRE(record.header.size() == 32, "a WAL header is 32 bytes");
    out += record.header;
  }
  putBytes(out, frames);
  putU32(out, crc32c(out));
  return out;
}

// SQLite numbers frames from one. The position after the last uint32 frame is a 64-bit cursor.
bool validWalFrameRange(const LogRecord& record) {
  return record.firstFrame && record.frames && uint64_t(record.firstFrame) + record.frames - 1 <= UINT32_MAX;
}

const char* frameShapeError(const LogRecord& record, size_t frameBytes) {
  if (record.pageSize < 512 || record.pageSize > 65536 || !record.frames) return "frames";
  if (frameBytes != uint64_t(record.frames) * (24 + record.pageSize)) return "frame bytes";
  return nullptr;
}

const char* partMetadataError(const LogRecord& record, TransactionPart part, bool hasHeader) {
  if (record.kind != LogRecordKind::FRAMES || !record.nodeSeq || !record.txn)
    return "invalid transaction part identity";
  if (!part.firstSequence ||
      (part.number == 0 ? part.firstSequence != record.nodeSeq : part.firstSequence >= record.nodeSeq))
    return "invalid transaction first sequence";
  if (part.number != 0 && hasHeader) return "WAL header in a continuation part";
  if (!part.final && part.number == std::numeric_limits<uint32_t>::max()) return "transaction part number overflow";
  if (record.commits != uint32_t(part.final)) return "transaction part commit count";
  return nullptr;
}

bool sameTransactionWal(const LogRecord& first, const LogRecord& part) {
  return first.nodeEpoch == part.nodeEpoch && first.objectName == part.objectName &&
      first.dataEpoch == part.dataEpoch && first.facetId == part.facetId && first.storageId == part.storageId &&
      first.shard == part.shard && first.shardEpoch == part.shardEpoch && first.txn == part.txn &&
      first.generation == part.generation && first.salt1 == part.salt1 && first.salt2 == part.salt2 &&
      first.pageSize == part.pageSize;
}

bool walCommitBoundary(const LogRecord& record, std::string_view frames, bool endsAtCommit) {
  const size_t frameSize = 24 + size_t(record.pageSize);
  uint32_t commits = 0;
  bool committed = false;
  for (size_t offset = 0; offset < frames.size(); offset += frameSize) {
    const auto* frame = reinterpret_cast<const unsigned char*>(frames.data() + offset);
    committed = beU32(frame + 4) != 0;
    commits += committed;
  }
  return commits == record.commits && committed == endsAtCommit;
}

std::optional<LogRecord> decodeRecord(
    std::string_view bytes, std::optional<TransactionPart>* part, std::string* error, bool copyWal) {
  const auto fail = [&](const char* reason) -> std::optional<LogRecord> {
    if (error != nullptr) *error = reason;
    return std::nullopt;
  };
  if (bytes.size() < 5) return fail("too short");
  const auto body = bytes.substr(0, bytes.size() - 4);
  Reader tail{bytes.substr(bytes.size() - 4)};
  if (tail.u32() != crc32c(body)) return fail("checksum");
  Reader in{body};
  LogRecord record;
  const auto kind = in.u8();
  const bool multipart = kind == TRANSACTION_PART_KIND && part != nullptr;
  if (!multipart && (kind < 1 || kind > 4)) return fail("kind");
  record.kind = multipart ? LogRecordKind::FRAMES : LogRecordKind(kind);
  record.nodeSeq = in.u64();
  record.nodeEpoch = in.u64();
  record.shardEpoch = in.u64();
  record.shard = in.u32();
  record.objectName = in.text();
  record.storageId = in.text();
  record.facetId = in.u32();
  record.parentFacetId = in.u32();
  record.facetName = in.text();
  record.txn = in.u64();
  record.dataEpoch = in.u64();
  record.sentAtMonotonicNs = in.u64();
  record.generation = in.u64();
  record.salt1 = in.u32();
  record.salt2 = in.u32();
  record.pageSize = in.u32();
  record.firstFrame = in.u32();
  record.frames = in.u32();
  record.commits = in.u32();
  record.segment = in.u64();
  if (multipart) {
    const auto firstSequence = in.u64();
    const auto number = in.u32();
    const auto final = in.u8();
    if (final > 1) return fail("transaction part final flag");
    *part = TransactionPart{firstSequence, number, final != 0};
  }
  const auto header = in.u8() != 0 ? in.blockView(32) : std::string_view();
  const auto frames = in.blockView(in.u32());
  if (!in.ok || in.at != body.size()) return fail("length");
  if (record.kind == LogRecordKind::FRAMES) {
    if (auto reason = frameShapeError(record, frames.size())) return fail(reason);
  }
  if (multipart) {
    if (auto reason = partMetadataError(record, **part, !header.empty())) return fail(reason);
    if (!validWalFrameRange(record) ||
        !walCommitBoundary(record, frames, (**part).final)) {
      return fail("transaction part WAL commit boundary");
    }
  }
  if (copyWal) {
    record.header.assign(header);
    record.frameBytes.assign(frames);
  }
  return record;
}

}  // namespace

std::string encodeLogRecord(const LogRecord& record) {
  return encodeRecord(record, std::nullopt);
}

std::optional<LogRecord> decodeLogRecord(std::string_view bytes, std::string* error) {
  return decodeRecord(bytes, nullptr, error, true);
}

std::optional<LogRecord> decodeLogRecordMetadata(std::string_view bytes) {
  return decodeRecord(bytes, nullptr, nullptr, false);
}

std::string encodeTransactionPart(const LogRecord& record, TransactionPart part) {
  if (auto reason = partMetadataError(record, part, !record.header.empty())) KJ_FAIL_REQUIRE(reason);
  return encodeRecord(record, part);
}

uint64_t encodedTransactionPartSize(const LogRecord& record) {
  return encodedLogRecordSize(record) + TRANSACTION_PART_BYTES;
}

bool isTransactionPart(std::string_view bytes) {
  return !bytes.empty() && uint8_t(bytes.front()) == TRANSACTION_PART_KIND;
}

std::optional<TransactionRecord> decodeTransactionRecord(std::string_view bytes, std::string* error) {
  std::optional<TransactionPart> part;
  auto record = decodeRecord(bytes, &part, error, true);
  if (!record) return std::nullopt;
  return TransactionRecord{std::move(*record), part};
}

std::optional<TransactionRecord> decodeTransactionMetadata(std::string_view bytes, std::string* error) {
  std::optional<TransactionPart> part;
  auto record = decodeRecord(bytes, &part, error, false);
  if (!record) return std::nullopt;
  return TransactionRecord{std::move(*record), part};
}

std::string frameRecords(const std::vector<std::string>& encoded) {
  std::string out;
  size_t total = 0;
  for (const auto& record : encoded) total += record.size() + 4;
  out.reserve(total);
  for (const auto& record : encoded) putBytes(out, record);
  return out;
}

std::vector<std::string> splitRecords(std::string_view bytes, std::string* error) {
  std::vector<std::string> out;
  size_t at = 0;
  while (at + 4 <= bytes.size()) {
    uint32_t length = 0;
    for (int i = 0; i < 4; i++) length |= uint32_t(uint8_t(bytes[at + i])) << (8 * i);
    at += 4;
    if (bytes.size() - at < length) {
      if (error != nullptr) *error = "a record is cut short";
      return out;
    }
    out.emplace_back(bytes.substr(at, length));
    at += length;
  }
  if (at != bytes.size() && error != nullptr) *error = "trailing bytes";
  return out;
}

namespace {
// Read the same framed prefix as splitRecords. The backing startup snapshot
// stays alive, so a second copy of each payload is unnecessary.
kj::Promise<std::vector<std::string_view>> startupFrames(std::string_view bytes, std::string& error,
    kj::Timer& timer, bool slice) {
  std::vector<std::string_view> out;
  Reader reader{bytes};
  StartupSlice budget(slice);
  while (bytes.size() - reader.at >= 4) {
    const size_t length = reader.u32();
    if (!reader.need(length)) {
      error = "a record is cut short";
      co_return out;
    }
    out.emplace_back(bytes.substr(reader.at, length));
    reader.at += length;
    if (budget.elapsed()) { co_await timer.afterDelay(0 * kj::MILLISECONDS); budget.reset(); }
  }
  if (reader.at != bytes.size()) error = "trailing bytes";
  co_return out;
}
}  // namespace

template <typename Records>
static std::string encodeSegmentWithRecords(const SegmentHeader& header, const Records& records) {
  std::ostringstream index;
  index << "{\"nodeId\":" << quote(header.nodeId) << ",\"nodeEpoch\":\"" << header.nodeEpoch << "\",\"segment\":\""
        << header.segment << "\",\"firstSeq\":\"" << header.firstSeq << "\",\"lastSeq\":\"" << header.lastSeq
        << "\",\"records\":\"" << header.records << "\",\"bytes\":\"" << header.bytes << "\",\"sealedAtUnixMs\":"
        << header.sealedAtUnixMs << ",\"reason\":" << quote(header.reason) << ",\"objects\":[";
  bool first = true;
  for (const auto& entry : header.objects) {
    if (!first) index << ",";
    first = false;
    index << "{\"object\":" << quote(entry.objectName) << ",\"facet\":" << entry.facetId << ",\"records\":\""
          << entry.records << "\",\"firstTxn\":\"" << entry.firstTxn << "\",\"lastTxn\":\"" << entry.lastTxn << "\"}";
  }
  index << "]}";
  const auto text = index.str();
  std::string out = SEGMENT_MAGIC;
  putU32(out, uint32_t(text.size()));
  out += text;
  for (const auto& record : records) putBytes(out, record);
  out += sha256Bytes(out);
  return out;
}

std::string encodeSegment(const SegmentHeader& header, const std::vector<std::string>& records) {
  return encodeSegmentWithRecords(header, records);
}

namespace {
template <typename Segment, typename Decode>
std::optional<Segment> decodeSegmentRecords(const std::string& bytes, std::string* error, Decode decode) {
  const auto fail = [&](const char* reason) -> std::optional<Segment> {
    if (error != nullptr) *error = reason;
    return std::nullopt;
  };
  const size_t magic = std::strlen(SEGMENT_MAGIC);
  if (bytes.size() < magic + 4 + SEGMENT_DIGEST) return fail("too short");
  if (bytes.compare(0, magic, SEGMENT_MAGIC) != 0) return fail("magic");
  const auto body = std::string_view(bytes).substr(0, bytes.size() - SEGMENT_DIGEST);
  if (sha256Bytes(body) != std::string_view(bytes).substr(body.size())) return fail("digest");
  Reader in{body.substr(magic)};
  const auto headerText = in.blockView(in.u32());
  if (!in.ok) return fail("header length");
  Segment contents;
  try {
    capnp::MallocMessageBuilder message;
    auto value = message.initRoot<capnp::JsonValue>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(headerText.data(), headerText.size()), value);
    auto reader = value.asReader();
    contents.header.nodeId = json::text(reader, "nodeId");
    contents.header.nodeEpoch = decimal(json::text(reader, "nodeEpoch"));
    contents.header.segment = decimal(json::text(reader, "segment"));
    contents.header.firstSeq = decimal(json::text(reader, "firstSeq"));
    contents.header.lastSeq = decimal(json::text(reader, "lastSeq"));
    contents.header.records = decimal(json::text(reader, "records"));
    contents.header.reason = json::text(reader, "reason");
  } catch (const kj::Exception&) {
    return fail("header");
  }
  while (in.at < in.bytes.size()) {
    const auto encoded = in.blockView(in.u32());
    if (!in.ok) return fail("a record is cut short");
    auto record = decode(encoded, nullptr);
    if (!record) return fail("a record does not check out");
    contents.records.push_back(std::move(*record));
  }
  if (contents.records.size() != contents.header.records) return fail("record count");
  return contents;
}
}  // namespace

std::optional<SegmentContents> decodeSegment(const std::string& bytes, std::string* error) {
  return decodeSegmentRecords<SegmentContents>(bytes, error, decodeLogRecord);
}

std::optional<TransactionSegment> decodeTransactionSegment(const std::string& bytes, std::string* error) {
  return decodeSegmentRecords<TransactionSegment>(bytes, error, decodeTransactionRecord);
}

std::string objectManifestJson(const ObjectManifest& manifest) {
  std::ostringstream out;
  out << "{\"namespaceId\":" << quote(manifest.namespaceId) << ",\"objectId\":" << quote(manifest.objectId)
      << ",\"revision\":\"" << manifest.revision << "\",\"shard\":" << manifest.shard << ",\"shardEpoch\":\""
      << manifest.shardEpoch << "\",\"writer\":{\"nodeId\":" << quote(manifest.writerNodeId) << ",\"nodeEpoch\":\""
      << manifest.writerNodeEpoch << "\",\"instance\":" << quote(manifest.instance) << ",\"nonce\":"
      << quote(manifest.nonce) << "},\"writtenAtUnixMs\":" << manifest.writtenAtUnixMs << ",\"databaseBytes\":\""
      << manifest.databaseBytes << "\",\"snapshot\":";
  if (manifest.hasSnapshot) {
    out << "{\"sequence\":\"" << manifest.snapshotSequence << "\",\"parts\":\"" << manifest.snapshotParts
        << "\",\"bytes\":\"" << manifest.snapshotBytes << "\",\"atUnixMs\":" << manifest.snapshotAtUnixMs
        << ",\"nodeId\":" << quote(manifest.snapshotNodeId) << ",\"nodeEpoch\":\"" << manifest.snapshotNodeEpoch
        << "\",\"shardEpoch\":\"" << manifest.snapshotShardEpoch << "\",\"facets\":[";
    bool first = true;
    for (const auto& facet : manifest.facets) {
      if (!first) out << ",";
      first = false;
      out << "{\"facet\":" << facet.facetId << ",\"parent\":" << facet.parentFacetId << ",\"name\":"
          << quote(facet.name) << ",\"bytes\":\"" << facet.bytes << "\",\"parts\":\"" << facet.parts
          << "\",\"upToSeq\":\"" << facet.upToSeq << "\",\"sha256\":" << quote(facet.sha256) << "}";
    }
    out << "]}";
  } else {
    out << "null";
  }
  out << ",\"segments\":[";
  bool first = true;
  for (const auto& segment : manifest.segments) {
    if (!first) out << ",";
    first = false;
    out << "{\"nodeId\":" << quote(segment.nodeId) << ",\"nodeEpoch\":\"" << segment.nodeEpoch << "\",\"segment\":\""
        << segment.segment << "\",\"firstSeq\":\"" << segment.firstSeq << "\",\"lastSeq\":\"" << segment.lastSeq
        << "\",\"shardEpoch\":\"" << segment.shardEpoch << "\"}";
  }
  out << "],\"isolated\":[";
  first = true;
  for (const auto& [shardEpoch, sequence] : manifest.isolated) {
    if (!first) out << ",";
    first = false;
    out << "{\"shardEpoch\":\"" << shardEpoch << "\",\"nodeSeq\":\"" << sequence << "\"}";
  }
  out << "]}";
  return out.str();
}

std::optional<ObjectManifest> parseObjectManifest(const std::string& bytes) {
  try {
    capnp::MallocMessageBuilder message;
    auto value = message.initRoot<capnp::JsonValue>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), value);
    auto reader = value.asReader();
    ObjectManifest manifest;
    manifest.namespaceId = json::text(reader, "namespaceId");
    manifest.objectId = json::text(reader, "objectId");
    manifest.revision = decimal(json::text(reader, "revision"));
    if (auto shard = json::field(reader, "shard"); shard.isNumber()) manifest.shard = uint32_t(shard.getNumber());
    manifest.shardEpoch = decimal(json::text(reader, "shardEpoch"));
    if (auto writer = json::field(reader, "writer"); writer.isObject()) {
      manifest.writerNodeId = json::text(writer, "nodeId");
      manifest.writerNodeEpoch = decimal(json::text(writer, "nodeEpoch"));
      manifest.instance = json::text(writer, "instance");
      manifest.nonce = json::text(writer, "nonce");
    }
    if (auto at = json::field(reader, "writtenAtUnixMs"); at.isNumber()) manifest.writtenAtUnixMs = uint64_t(at.getNumber());
    manifest.databaseBytes = json::integer(reader, "databaseBytes");
    if (auto snapshot = json::field(reader, "snapshot"); snapshot.isObject()) {
      manifest.hasSnapshot = true;
      manifest.snapshotSequence = decimal(json::text(snapshot, "sequence"));
      manifest.snapshotParts = decimal(json::text(snapshot, "parts"));
      manifest.snapshotBytes = decimal(json::text(snapshot, "bytes"));
      if (auto at = json::field(snapshot, "atUnixMs"); at.isNumber()) manifest.snapshotAtUnixMs = uint64_t(at.getNumber());
      manifest.snapshotNodeId = json::text(snapshot, "nodeId");
      manifest.snapshotNodeEpoch = decimal(json::text(snapshot, "nodeEpoch"));
      manifest.snapshotShardEpoch = decimal(json::text(snapshot, "shardEpoch"));
      if (auto facets = json::field(snapshot, "facets"); facets.isArray()) {
        for (auto facet : facets.getArray()) {
          ManifestFacet entry;
          auto number = json::field(facet, "facet");
          entry.facetId = number.isNumber() ? uint32_t(number.getNumber()) : 0;
          auto parent = json::field(facet, "parent");
          entry.parentFacetId = parent.isNumber() ? uint32_t(parent.getNumber()) : 0;
          entry.name = json::text(facet, "name");
          entry.bytes = decimal(json::text(facet, "bytes"));
          entry.parts = decimal(json::text(facet, "parts"));
          entry.upToSeq = decimal(json::text(facet, "upToSeq"));
          entry.sha256 = json::text(facet, "sha256");
          manifest.facets.push_back(std::move(entry));
        }
      }
    }
    if (auto segments = json::field(reader, "segments"); segments.isArray()) {
      for (auto segment : segments.getArray()) {
        ManifestSegment entry;
        entry.nodeId = json::text(segment, "nodeId");
        entry.nodeEpoch = decimal(json::text(segment, "nodeEpoch"));
        entry.segment = decimal(json::text(segment, "segment"));
        entry.firstSeq = decimal(json::text(segment, "firstSeq"));
        entry.lastSeq = decimal(json::text(segment, "lastSeq"));
        entry.shardEpoch = decimal(json::text(segment, "shardEpoch"));
        manifest.segments.push_back(std::move(entry));
      }
    }
    if (auto isolated = json::field(reader, "isolated"); isolated.isArray()) {
      for (auto entry : isolated.getArray()) {
        manifest.isolated.emplace_back(decimal(json::text(entry, "shardEpoch")), decimal(json::text(entry, "nodeSeq")));
      }
    }
    if (manifest.namespaceId.empty() || manifest.objectId.empty() || !manifest.revision) return std::nullopt;
    return manifest;
  } catch (const kj::Exception&) {
    return std::nullopt;
  }
}

// ---- Replaying records into a database file ----

DatabaseReplay::DatabaseReplay(std::filesystem::path pathParam, bool fromEmpty, bool validateOnlyParam)
    : path(std::move(pathParam)), validateOnly(validateOnlyParam) {
  if (validateOnly) return;
  std::filesystem::create_directories(path.parent_path());
  if (fromEmpty) std::filesystem::remove(path);
  fd = ::open(path.c_str(), O_RDWR | O_CREAT, 0600);
  KJ_REQUIRE(fd >= 0, "cannot open a Durable Object database to rebuild", path.string().c_str());
}

DatabaseReplay::~DatabaseReplay() {
  if (fd >= 0) ::close(fd);
}

bool DatabaseReplay::generationHeader(std::string_view bytes, std::string* error) {
  const auto refuse = [&](const char* reason) {
    if (error != nullptr) *error = reason;
    return false;
  };
  if (bytes.size() != 32) return refuse("WAL header length");
  const auto* header = reinterpret_cast<const unsigned char*>(bytes.data());
  uint32_t m = beU32(header);
  if ((m & 0xFFFFFFFE) != 0x377f0682) return refuse("not a WAL header");
  if (beU32(header + 4) != 3007000) return refuse("WAL header version");
  const uint32_t size = beU32(header + 8);
  if (size < 512 || size > 65536 || (size & (size - 1)) != 0) return refuse("WAL header page size");
  uint32_t s1 = 0, s2 = 0;
  walChecksum(m & 1, header, 24, s1, s2);
  if (s1 != beU32(header + 24) || s2 != beU32(header + 28)) return refuse("WAL header checksum");
  // Reopening an object resends the existing WAL header with its next frames. The shipper's generation counter
  // is local to that instance; the complete validated header identifies the WAL generation across reopens.
  // A repeated header must preserve both the frame position and the checksum chain already applied.
  if (!haveHeader || walHeader != bytes) {
    magic = m;
    pageSize = size;
    salt1 = beU32(header + 16);
    salt2 = beU32(header + 20);
    cksum1 = s1;
    cksum2 = s2;
    nextFrame = 1;
    walHeader = bytes;
    haveHeader = true;
  }
  return true;
}

bool DatabaseReplay::resumeValidation(std::string_view header, uint32_t width, uint32_t frames,
    std::string_view end) {
  if (!validateOnly || haveHeader || records || !frames || end.size() != 16 || header.size() != 32 ||
      header.substr(16, 8) != end.substr(0, 8) ||
      beU32(reinterpret_cast<const unsigned char*>(header.data() + 8)) != width ||
      !generationHeader(header, nullptr)) return false;
  auto tail = reinterpret_cast<const unsigned char*>(end.data());
  cksum1 = beU32(tail + 8);
  cksum2 = beU32(tail + 12);
  nextFrame = uint64_t(frames) + 1;
  return true;
}

bool DatabaseReplay::apply(const LogRecord& record, std::string* error) {
  const auto refuse = [&](const char* reason) {
    if (error != nullptr) *error = reason;
    return false;
  };
  if (record.kind == LogRecordKind::RESET || record.kind == LogRecordKind::DELETED) {
    KJ_REQUIRE(validateOnly || ::ftruncate(fd, 0) == 0, "cannot empty a Durable Object database", path.string().c_str());
    haveHeader = false;
    walHeader.clear();
    ++records;
    return true;
  }
  if (record.kind != LogRecordKind::FRAMES) return true;
  if (!record.header.empty() && !generationHeader(record.header, error)) return false;
  if (!haveHeader) return refuse("frames without their generation's header");
  if (record.pageSize != pageSize || record.salt1 != salt1 || record.salt2 != salt2)
    return refuse("frames of another generation");
  if (!validWalFrameRange(record)) return refuse("invalid WAL frame range");
  if (record.firstFrame != nextFrame) return refuse("a gap in the frames");
  const size_t frameSize = 24 + size_t(pageSize);
  const auto* frames = reinterpret_cast<const unsigned char*>(record.frameBytes.data());
  uint32_t s1 = cksum1, s2 = cksum2;
  for (uint32_t i = 0; i < record.frames; i++) {
    const unsigned char* frame = frames + size_t(i) * frameSize;
    const uint32_t page = beU32(frame);
    if (!page) return refuse("a frame without a page number");
    if (beU32(frame + 8) != salt1 || beU32(frame + 12) != salt2) return refuse("a frame of another generation");
    walChecksum(magic & 1, frame, 8, s1, s2);
    walChecksum(magic & 1, frame + 24, pageSize, s1, s2);
    if (s1 != beU32(frame + 16) || s2 != beU32(frame + 20)) return refuse("a frame's checksum");
    const off_t offset = off_t(page - 1) * off_t(pageSize);
    size_t done = 0;
    while (!validateOnly && done < pageSize) {
      auto written = ::pwrite(fd, frame + 24 + done, pageSize - done, offset + off_t(done));
      if (written < 0 && errno == EINTR) continue;
      KJ_REQUIRE(written > 0, "cannot write a page of a Durable Object database", path.string().c_str());
      done += size_t(written);
    }
    const uint32_t committed = beU32(frame + 4);
    if (committed != 0 && !validateOnly) {
      // A commit frame says how many pages the database has: everything beyond it belongs to a transaction that was
      // not committed.
      KJ_REQUIRE(::ftruncate(fd, off_t(committed) * off_t(pageSize)) == 0,
          "cannot truncate a Durable Object database", path.string().c_str());
    }
    ++framesApplied;
  }
  cksum1 = s1;
  cksum2 = s2;
  nextFrame = uint64_t(record.firstFrame) + record.frames;
  ++records;
  return true;
}

bool DatabaseReplay::finish() {
  if (fd < 0) return true;
  const bool synced = ::fsync(fd) == 0;
  ::close(fd);
  fd = -1;
  return synced;
}

kj::Promise<bool> DatabaseReplay::finishAsync() {
  if (fd < 0) co_return true;
  const bool synced = co_await synchronizeRecoveryFile(fd);
  ::close(fd); fd = -1;
  co_return synced;
}

TransactionBoundaryValidator::Result TransactionBoundaryValidator::push(
    const LogRecord& record, std::optional<TransactionPart> part, std::string* error) {
  const auto refuse = [&](const char* reason) {
    failed = true;
    if (error != nullptr) *error = reason;
    return Result::INVALID;
  };
  if (failed) return refuse("transaction history already failed validation");
  if (record.kind == LogRecordKind::SEAL) return refuse("seal marker in facet history");
  if (haveFacet && (record.objectName != objectName || record.facetId != facetId))
    return refuse("record belongs to another facet");
  if (part) {
    if (auto reason = partMetadataError(record, *part, !record.header.empty())) return refuse(reason);
  }
  if (pending) {
    const auto& group = *pending;
    if (!part || part->number != group.nextPart) return refuse("missing or out-of-order transaction part");
    if (part->firstSequence != group.firstSequence || record.nodeSeq <= group.lastSequence ||
        record.nodeEpoch != group.nodeEpoch || record.shardEpoch != group.shardEpoch ||
        record.shard != group.shard || record.dataEpoch != group.dataEpoch || record.storageId != group.storageId ||
        record.txn != group.txn || record.generation != group.generation)
      return refuse("transaction part changed identity or WAL generation");
  } else if (part && part->number != 0) {
    return refuse("transaction starts without part zero");
  }

  if (record.kind == LogRecordKind::FRAMES) {
    if (auto reason = frameShapeError(record, record.frameBytes.size())) return refuse(reason);
    if (!validWalFrameRange(record))
      return refuse("invalid WAL frame range");
    if (!walCommitBoundary(record, record.frameBytes, !part || part->final))
      return refuse("WAL commit frames disagree with the record boundary");
  }
  if (!wal.apply(record, error)) {
    failed = true;
    return Result::INVALID;
  }
  if (!haveFacet) {
    haveFacet = true;
    objectName = record.objectName;
    facetId = record.facetId;
  }
  if (!part || part->final) {
    pending.reset();
    return Result::COMPLETE;
  }
  if (pending) {
    pending->nextPart = part->number + 1;
    pending->lastSequence = record.nodeSeq;
  } else {
    pending = Pending{record.nodeEpoch, record.shardEpoch, record.dataEpoch, record.txn, record.generation,
        part->firstSequence, record.nodeSeq, record.shard, part->number + 1, record.storageId};
  }
  return Result::INCOMPLETE;
}

// ---- The replicator ----

namespace {
// Messages from a durable process (coworkerd-wal-shipper.h in the workerd fork).
constexpr uint8_t FROM_HELLO = 1, FROM_FRAMES = 2, FROM_OPEN = 3, FROM_CHECKPOINT = 4, FROM_RESET = 5,
                  FROM_DELETED = 6, FROM_CLOSED = 7, FROM_GAVE_UP = 8, FROM_ALARM = 9,
                  FROM_ACTOR_RESET = 11;
// Messages to one.
constexpr uint8_t TO_ACK = 1, TO_SEALED = 2, TO_BREAK = 3, TO_CHECKPOINT = 4, TO_READY = 5, TO_CLOSE = 6,
                  TO_OPENED = 7, TO_CLOSE_FOR_CODE_UPDATE = 8;
constexpr uint32_t THREADED_WAL_REVISION = 1;
// An answer's status.
constexpr uint8_t ACK_OK = 0, ACK_UNAVAILABLE = 1, ACK_TOO_LARGE = 3, ACK_QUOTA = 4;

// The facet tree index workerd keeps beside an object's databases (src/workerd/server/facet-tree-index.h): an
// How many of this node's unsealed records one answer to another node's rebuild carries.
constexpr size_t TAIL_ANSWER_BYTES = 32u << 20;
// The largest record this node takes from another's replicator: a durable process cuts its messages at 8 MiB of
// frames (workerd's COWORKERD_DO_RECORD_BYTES), so anything far above that is not one of ours.
constexpr size_t RECORD_BYTES_LIMIT = 256u << 20;
// The production peer clients/servers use default ReaderOptions. Reserve space
// for the RPC/result structs, the record length and word alignment.
constexpr uint64_t TAIL_RPC_HEADROOM_BYTES = 4096;
// common/object-store.c++ reads at most 64 MiB. Count the whole envelope,
// including each record's length, the JSON index and the final digest.
constexpr uint64_t STORE_SEGMENT_BYTES = 64u << 20;
uint64_t segmentEnvelopeBudget(const std::string& nodeId, const std::string& reason) {
  return 1024 + quote(nodeId).size() + quote(reason).size();
}
uint64_t segmentEntryBudget(const LogRecord& record) {
  return 256 + quote(record.objectName).size();
}
uint64_t tailRecordBytes() {
  const auto rpcBytes = capnp::ReaderOptions().traversalLimitInWords * sizeof(capnp::word);
  return std::min<uint64_t>(rpcBytes, RECORD_BYTES_LIMIT) - TAIL_RPC_HEADROOM_BYTES;
}
// How much of one peer's stream may be in flight: without this the RPC system writes everything queued in one call,
// which an operating system refuses past a few tens of megabytes.
constexpr uint64_t APPEND_WINDOW_BYTES = 8u << 20;
// The confirmation latencies kept for the state endpoint's percentiles.
constexpr size_t CONFIRM_SAMPLES = 4096;
// How often a stream to a peer that cannot be reached is tried again.
constexpr uint32_t PEER_RETRY_MS = 1000;

// The object a record belongs to, as this node keeps it: the name its Host was made with.
std::string hostNameOf(const LogRecord& record) {
  return record.objectName + "/" + std::to_string(record.dataEpoch);
}

// A non-negative integer field written as a JSON number (the hints and the position file write small numbers that
// way; the large ones are strings of decimal digits, read with decimal(json::text(...))).
uint64_t numberField(const json::Json::Reader& object, const char* name) {
  auto value = json::field(object, name);
  if (!value.isNumber()) return 0;
  const auto number = value.getNumber();
  return number > 0 ? uint64_t(number) : 0;
}

// A value below `bound`, for the jitter of a retry.
uint64_t randomBelow(uint64_t bound) {
  if (bound == 0) return 0;
  static std::random_device device;
  static std::mt19937_64 engine(device());
  return engine() % bound;
}

std::string randomHex(size_t bytes) {
  static std::random_device device;
  static std::mt19937_64 engine(device());
  std::string out;
  out.reserve(bytes * 2);
  static const char* digits = "0123456789abcdef";
  for (size_t i = 0; i < bytes; i++) {
    const auto value = uint8_t(engine() & 0xff);
    out.push_back(digits[value >> 4]);
    out.push_back(digits[value & 0xf]);
  }
  return out;
}

double percentile(std::vector<double> values, double fraction) {
  if (values.empty()) return 0;
  std::sort(values.begin(), values.end());
  auto at = size_t(fraction * double(values.size() - 1) + 0.5);
  return values[std::min(at, values.size() - 1)];
}
}  // namespace

// Field by field what encodeLogRecord writes: 116 bytes of fixed fields, length prefixes and checksum, then the texts,
// the WAL header when there is one and the frames.
uint64_t encodedLogRecordSize(const LogRecord& record) {
  return 116 + record.objectName.size() + record.storageId.size() + record.facetName.size() +
      (record.header.empty() ? 0 : 32) + record.frameBytes.size();
}

TransactionSegmentBuilder::TransactionSegmentBuilder(SegmentHeader identity, uint64_t targetBytes)
    : header(std::move(identity)), targetBytes(targetBytes), wireBytes(segmentEnvelopeBudget(header.nodeId, header.reason)) {}

bool TransactionSegmentBuilder::add(const LogRecord& record, std::optional<TransactionPart> part) {
  const auto size = part ? encodedTransactionPartSize(record) : encodedLogRecordSize(record);
  return add(record, size, [&] {
    return std::make_shared<const std::string>(part ? encodeTransactionPart(record, *part) : encodeLogRecord(record));
  });
}

bool TransactionSegmentBuilder::addEncoded(const LogRecord& record, std::shared_ptr<const std::string> bytes) {
  const auto size = bytes->size();
  return add(record, size, [&] { return std::move(bytes); });
}

bool TransactionSegmentBuilder::canAdd(const LogRecord& record, uint64_t size) const {
  const auto extra = size + 4 + (index.contains({record.objectName, record.facetId}) ? 0 : segmentEntryBudget(record));
  if (!encoded.empty() && (header.bytes + size > targetBytes || wireBytes + extra > STORE_SEGMENT_BYTES)) return false;
  KJ_REQUIRE(wireBytes + extra <= STORE_SEGMENT_BYTES, "a record cannot fit a readable store segment");
  return true;
}

bool TransactionSegmentBuilder::add(const LogRecord& record, uint64_t size,
    kj::FunctionParam<std::shared_ptr<const std::string>()> retain) {
  const auto key = std::make_pair(record.objectName, record.facetId);
  const auto extra = size + 4 + (index.contains(key) ? 0 : segmentEntryBudget(record));
  if (!canAdd(record, size)) return false;
  auto bytes = retain();
  wireBytes += extra;
  if (encoded.empty()) header.firstSeq = record.nodeSeq;
  header.lastSeq = record.nodeSeq;
  header.bytes += size;
  ++header.records;
  encoded.push_back(std::move(bytes));
  auto& entry = index[key];
  entry.objectName = record.objectName;
  entry.facetId = record.facetId;
  if (!entry.records) entry.firstTxn = record.txn;
  entry.lastTxn = record.txn + (record.commits ? record.commits - 1 : 0);
  ++entry.records;
  return true;
}

std::string TransactionSegmentBuilder::finish() {
  header.objects.clear();
  for (const auto& [key, entry] : index) header.objects.push_back(entry);
  std::vector<std::string_view> records;
  records.reserve(encoded.size());
  for (const auto& bytes : encoded) records.emplace_back(*bytes);
  auto bytes = encodeSegmentWithRecords(header, records);
  KJ_REQUIRE(bytes.size() <= STORE_SEGMENT_BYTES, "the encoded segment exceeds the store's read ceiling");
  return bytes;
}

// Jobs run in order and own their inputs even if a caller stops waiting.
// The append queue also keeps its current descriptor on its worker.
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
  }

  void enqueue(kj::Function<void(int&)> work) {
    {
      std::lock_guard lock(mutex);
      jobs.push_back(kj::mv(work));
    }
    ready.notify_one();
  }

  template <typename Function>
  auto submit(Function work) {
    using Result = std::invoke_result_t<Function, int&>;
    auto pair = kj::newPromiseAndCrossThreadFulfiller<Result>();
    enqueue([work = std::move(work), fulfiller = kj::mv(pair.fulfiller)](int& fd) mutable {
      try {
        fulfiller->fulfill(work(fd));
      } catch (kj::Exception& error) {
        fulfiller->reject(kj::mv(error));
      } catch (...) {
        fulfiller->reject(KJ_EXCEPTION(FAILED, "durable file I/O job failed"));
      }
    });
    return kj::mv(pair.promise);
  }

  // Install both inventories before any peer can use this worker.
  // A cancelled caller cannot let a second scan overtake disk writes.
  auto restoreJournals(std::filesystem::path stack) {
    KJ_REQUIRE(!partnerView, "partner journal already requested");
    partnerView = std::make_shared<data::PartnerFileIndex>();
    return submit([this, stack = std::move(stack)](int&) {
      auto root = kj::newDiskDirectory(KJ_SYSCALL_FD(open(stack.c_str(), O_DIRECTORY | O_CLOEXEC | O_RDONLY)));
      auto directory = root->openSubdir(kj::Path({"partner-records"}),
          kj::WriteMode::CREATE | kj::WriteMode::MODIFY);
      root->sync();
      auto inventory = std::make_shared<const data::OwnerInventory>(data::OwnerInventory::load(stack));
      partners = std::make_unique<data::PartnerWorker>(kj::mv(directory), partnerView);
      return inventory;
    });
  }

  data::PartnerQueue partnerQueue() {
    KJ_REQUIRE(bool(partnerView), "partner journal before startup");
    (void)partnerView->admissionClosed();  // Require a complete, recovered view.
    return {partnerView, [this, ticket = std::weak_ptr(lifetime)](data::PartnerMutation mutation) {
      KJ_REQUIRE(!ticket.expired(), "partner file worker stopped");
      return submit([this, mutation = std::move(mutation)](int&) mutable {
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

  void run() {
    int fd = -1;
    for (;;) {
      kj::Function<void(int&)> job;
      {
        std::unique_lock lock(mutex);
        ready.wait(lock, [this] { return stopping || !jobs.empty(); });
        if (jobs.empty()) break;
        job = std::move(jobs.front());
        jobs.pop_front();
      }
      job(fd);
    }
    partners.reset();
    if (fd >= 0) ::close(fd);
  }

  std::mutex mutex;
  std::condition_variable ready;
  std::deque<kj::Function<void(int&)>> jobs;
  bool stopping = false;
  std::thread thread;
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
      membership(std::move(membershipParam)),
      growth(std::make_unique<data::GrowthAccount>(data::GrowthLimits{.objectBytes = settings.config.objectBytes})),
      hooks(std::move(hooksParam)) {
  settings.config.validate();
  if (const auto* v = std::getenv("COWORKERD_SLOW_FLUSH_FOR_TEST"); v != nullptr && *v != '\0') slowFlushForTest = v;
  if (const auto* v = std::getenv("COWORKERD_HOLD_PEER_ACK_FOR_TEST"); v != nullptr) peerAckGateForTest = v;
  if (const auto* v = std::getenv("COWORKERD_CUT_DURABLE_CHANNEL_FOR_TEST"); v != nullptr) cutChannelForTest = v;
  if (enabled(settings, storeConfig)) {
    store.emplace(storeConfig, network, timer);
    workerStoreConfig = storeConfig;
  }
}

DurableLog::~DurableLog() noexcept(false) {
  stopped = true;
  *present = nullptr;
  if (rebuildFileWorkers) rebuildFileWorkers->stop();
  if (recoveryFd >= 0) ::close(recoveryFd);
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

kj::Promise<std::vector<std::filesystem::path>> DurableLog::objectDirectories(std::error_code& code, bool slice) {
  StartupSlice budget(slice);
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

void DurableLog::locate(Object& object, const std::string& namespaceId, const std::string& objectId,
    uint64_t dataEpoch) {
  if (!object.storageId.empty()) {
    KJ_REQUIRE(object.namespaceId == namespaceId && object.objectId == objectId && object.dataEpoch == dataEpoch,
        "an object's storage identity cannot change");
    return;
  }
  static_cast<RootStorageRef&>(object) = makeRootStorageRef(namespaceId, objectId, dataEpoch);
}
std::filesystem::path DurableLog::logDirectory() const {
  return settings.stackDirectory / "do" / "log";
}
std::filesystem::path DurableLog::databasePath(const RootStorageRef& ref, uint32_t facetId,
    const char* suffix, const std::string& staging) const {
  return ref.databasePath(settings.stackDirectory, facetId, suffix, staging);
}

kj::Promise<void> DurableLog::setNodeEpoch(uint64_t epoch) {
  registeredEpoch = epoch;
  while (epochChanging) co_await epochChange->addBranch();
  // A still newer one may have come while the last rotation ran: this one is then skipped.
  if (epoch == nodeEpoch || stopped || registeredEpoch != epoch) co_return;
  epochChanging = true;
  epochChange.emplace(rotateNodeEpoch(epoch).fork());
  // A caller can disconnect while the old descriptor is draining or the new
  // one is opening. The rotation must still finish.
  tasks.add(epochChange->addBranch());
  co_await epochChange->addBranch();
}

kj::Promise<void> DurableLog::rotateNodeEpoch(uint64_t epoch) {
  KJ_DEFER(epochChanging = false);
  co_await waitForLogWrites();
  const auto directory = logDirectory();
  const auto path = enabled() && epoch ? directory / (wide(epoch) + ".log") : std::filesystem::path();
  struct OpenResult { int error = 0; bool directorySynced = false; };
  OpenResult opened;
  if (logWorker || !path.empty()) {
    if (!logWorker) logWorker = std::make_unique<FileWorker>();
    opened = co_await logWorker->submit([path, directory](int& fd) {
      if (fd >= 0) ::close(std::exchange(fd, -1));
      if (path.empty()) return OpenResult{};
      std::error_code code;
      std::filesystem::create_directories(directory, code);
      if (code) return OpenResult{code.value()};
      fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0600);
      if (fd < 0) return OpenResult{errno};
      return OpenResult{0, syncDirectory(directory)};
    });
  }
  // Sequence numbers will be reused. Fail pending requests under their old identity, but keep confirmed bytes
  // for the existing earlier-epoch uploader until its segment and manifests are durable.
  std::set<std::string> pending;
  for (const auto& [sequence, flight] : inFlight) pending.insert(flight.shipperKey);
  for (const auto& key : pending) {
    isolate(key, 0, "the node's log epoch changed before confirmation");
    auto* object = objectOf(key.substr(0, key.rfind('/')));
    if (object != nullptr) markRepair(*object, "the node's log epoch changed before confirmation");
  }
  for (const auto& [sequence, encoded] : records) {
    const auto position = std::make_pair(nodeEpoch, sequence);
    const auto disk = ownerWalParts.find(position);
    auto decoded = disk != ownerWalParts.end() ? std::optional(TransactionRecord{parsed.at(sequence), disk->second.part}) :
        decodeTransactionRecord(*encoded);
    KJ_REQUIRE(decoded.has_value(), "a local record cannot be decoded");
    auto& record = decoded->record;
    if (decoded->part) {
      KJ_REQUIRE(record.nodeEpoch == nodeEpoch && record.nodeSeq == sequence, "local WAL part has the wrong position");
    }
    if (isolated.contains(sequence) || recoveryExcluded(record, decoded->part)) {
      earlierExcluded[nodeEpoch][sequence] = std::move(record);
      if (disk != ownerWalParts.end()) ownerWalParts.erase(disk);
    } else {
      auto& pending = earlier[nodeEpoch];
      if (auto prior = pending.find(sequence); prior != pending.end()) {
        auto page = ownerWalParts.extract(position);
        unindexEarlierRecord(position, prior->second);
        if (!page.empty()) ownerWalParts.insert(std::move(page));
      }
      indexEarlierRecord(position, record);
      if (decoded->part) earlierParts.emplace(position, *decoded->part);
      pending[sequence] = std::move(record);
    }
  }
  if (nodeEpoch) {
    auto& info = predecessorLogs[nodeEpoch];
    info.complete = !logAppendFailed && !logPath.empty();
    info.sealedTo = sealedSeq;
    info.maxSeq = nextSeq;
    info.unpublishedShards.clear();
    info.unpublishedObjects.clear();
    info.unpublishedTracked.clear();
    for (const auto* held : {&earlier[nodeEpoch], &earlierExcluded[nodeEpoch]}) {
      for (const auto& [sequence, record] : *held) {
        const auto shard = std::make_pair(record.objectName.substr(0, record.objectName.find('/')), record.shard);
        noteEarlierUnpublished(info, record);info.shards.insert(shard);info.objects.insert(hostNameOf(record));
        info.objectEpochs[hostNameOf(record)] = std::max(info.objectEpochs[hostNameOf(record)], record.shardEpoch);
        info.startupUnsealed.emplace(record.objectName, record.shardEpoch);
      }
    }
    if (earlier[nodeEpoch].empty()) earlier.erase(nodeEpoch);
    if (earlierExcluded[nodeEpoch].empty()) earlierExcluded.erase(nodeEpoch);
  }
  for (auto& [id, peer] : peers) retirePeer(peer);
  inFlight.clear();
  confirmed.clear();
  fencedTailReadAttempts.clear();
  if (recoveryFd >= 0) { ::close(recoveryFd); recoveryFd = -1; }
  nodeEpoch = epoch;
  if (nodeEpochHook) nodeEpochHook(epoch);
  recoverySerial = 0;
  carriedRecoveryObjects.clear();
  logAppendFailed = false;
  // Finish any in-flight store request under its original identity, but do not
  // let an obsolete upload's retry delay block publication at the new epoch.
  nextSeq = appendedSeq = flushedSeq = 0;
  sealedSeq = 0;
  records.clear();
  parsed.clear();
  unsealedByObject.clear();
  recordBytes = pagedRecordBytes = 0;
  isolated.clear();
  logPath = path;
  if (logPath.empty()) co_return;
  if (opened.error) {
    logAppendFailed = true;
    log("log-file-failed", "\"path\":" + quote(logPath.string()) + ",\"errno\":" + std::to_string(opened.error));
  } else if (!opened.directorySynced || !initializeRecovery()) {
    failRecovery("the log epoch files and directory could not be made durable");
  }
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

bool DurableLog::readCacheMarker(std::string& reason) {
  sameBootCache = false;
  previousCacheBootId.clear();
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
    const auto marker = json::text(reader, "bootId");
    previousCacheBootId = marker;
    const auto current = bootId();
    sameBootCache = !current.empty() && current == marker;
    if (!current.empty() && current == marker) {
      reason = "the same boot of this machine: only the daemon or a durable process restarted";
      return true;
    }
    reason = current.empty() ? "no clean exit and this machine's boot cannot be read"
                             : "this machine restarted without a clean exit";
    return false;
  } catch (const kj::Exception&) {
    reason = "the marker does not read as one";
    return false;
  }
}

bool DurableLog::writeCacheMarker(bool clean) {
  const auto directory = settings.stackDirectory / "do";
  std::error_code code;
  std::filesystem::create_directories(directory, code);
  const auto path = directory / "cache.json";
  if (code) return false;
  std::string bytes = "{\"bootId\":" + quote(cacheMarkerBootOverride.value_or(bootId())) + ",\"clean\":" + (clean ? "true" : "false") +
      ",\"nodeId\":" + quote(settings.nodeId) + ",\"atUnixMs\":" + std::to_string(realClockUnixMs()) + "}\n";
  return atomicLocalFile(path, bytes, true);
}

void DurableLog::failRecovery(const std::string& reason) {
  recoveryWriteFailed = true;
  logAppendFailed = true;
  ++recoveryWriteFailures;
  if (recoveryFd >= 0) { ::close(recoveryFd); recoveryFd = -1; }
  log("recovery-write-failed", "\"reason\":" + quote(reason) + ",\"errno\":" + std::to_string(errno) +
      ",\"action\":\"all Durable Objects remain unavailable until restart\"");
}

DurableLog::RecoveryEvent DurableLog::recoveryEvent(RecoveryKind kind, const Object& object,
    RecoveryGeneration generation) const {
  return {kind, object.objectName, generation, object.shardEpoch, 0, object.dataEpoch, object.shard};
}

bool validTransactionRanges(uint64_t firstSequence, std::span<const std::pair<uint64_t, uint64_t>> ranges) {
  if (!firstSequence || ranges.empty() || ranges.front().first != firstSequence) return false;
  uint64_t previous = 0, count = 0;
  for (const auto& [first, last] : ranges) {
    if (first == 0 || last < first || (previous && first - 1 <= previous)) return false;
    const auto length = last - first + 1;
    if (length > MAX_TRANSACTION_PARTS - count) return false;
    count += length;
    previous = last;
  }
  return true;
}

bool DurableLog::validRecoveryGroup(const RecoveryGroup& group) {
  return group.key.first && group.txn && validTransactionRanges(group.key.second, group.ranges);
}

std::string DurableLog::recoveryGroupSource(const RecoveryEvent& event) {
  return event.objectName.substr(0, event.objectName.rfind('/') + 1) + std::to_string(event.group->sourceDataEpoch);
}

bool DurableLog::matchesRecoveryGroup(const RecoveryEvent& event, const LogRecord& record, TransactionPart part) {
  const auto& group = *event.group;
  return group.key == RecoveryGroupKey{record.nodeEpoch, part.firstSequence} && group.facet == record.facetId &&
      group.txn == record.txn && event.shardEpoch == record.shardEpoch &&
      recoveryGroupSource(event) == hostNameOf(record);
}

DurableLog::RecoveryEvent DurableLog::recoveryGroupEvent(const Object& object, RecoveryGeneration generation,
    const LogRecord& record, TransactionPart part) const {
  auto event = recoveryEvent(RecoveryKind::ISOLATED_GROUP, object, generation);
  event.shardEpoch = record.shardEpoch;
  event.group = RecoveryGroup{{record.nodeEpoch, part.firstSequence}, record.dataEpoch, record.txn, record.facetId, {}};
  return event;
}

void DurableLog::addRecoveryGroupSequence(RecoveryEvent& event, const LogRecord& record, TransactionPart part) {
  KJ_REQUIRE(matchesRecoveryGroup(event, record, part), "conflicting identities in a WAL exclusion group");
  auto& ranges = event.group->ranges;
  KJ_REQUIRE(ranges.empty() || record.nodeSeq > ranges.back().second, "unordered WAL group exclusion positions");
  if (!ranges.empty() && record.nodeSeq - 1 == ranges.back().second) ranges.back().second = record.nodeSeq;
  else ranges.emplace_back(record.nodeSeq, record.nodeSeq);
}

bool DurableLog::recoveryExcluded(const LogRecord& record, std::optional<TransactionPart> part) const {
  const auto state = recoveryStates.find(hostNameOf(record));
  if (state == recoveryStates.end()) return false;
  const auto position = state->second.exclusions.find({record.shardEpoch, record.nodeSeq});
  if (position != state->second.exclusions.end()) {
    // Keep the legacy position-only rule even if a later owner epoch reused
    // the position. Only a multipart record carries an identity to compare.
    if (!part || !position->second.group) return true;
    const auto& group = state->second.groupExclusions.at(*position->second.group);
    KJ_REQUIRE(matchesRecoveryGroup(group, record, *part),
        "a WAL record at an excluded position has a different identity", record.nodeSeq);
    return true;
  }
  if (!part) return false;
  const auto group = state->second.groupExclusions.find({record.nodeEpoch, part->firstSequence});
  if (group == state->second.groupExclusions.end()) return false;
  KJ_REQUIRE(matchesRecoveryGroup(group->second, record, *part), "an excluded WAL transaction changed identity");
  return true;
}

void DurableLog::applyRecovery(const RecoveryEvent& event) {
  if (event.kind == RecoveryKind::HEADER) return;
  auto& state = recoveryStates[event.objectName];
  switch (event.kind) {
    case RecoveryKind::REPAIR_BEGIN: state.repair = event.generation; state.repairPending = true; break;
    case RecoveryKind::ISOLATED: {
      auto& exclusion = state.exclusions[{event.shardEpoch, event.nodeSeq}];
      if (!exclusion.group) exclusion.generation = event.generation;
      break;
    }
    case RecoveryKind::ISOLATED_GROUP: {
      const auto& group = *event.group;
      const auto add = [&](RecoveryState& target) {
        target.groupExclusions.insert_or_assign(group.key, event);
        for (const auto& [first, last] : group.ranges) {
          for (auto sequence = first;; ++sequence) {
            target.exclusions[{event.shardEpoch, sequence}] = {event.generation, group.key};
            if (sequence == last) break;
          }
        }
      };
      add(state);
      const auto source = recoveryGroupSource(event);
      if (source != event.objectName) add(recoveryStates[source]);
      break;
    }
    case RecoveryKind::REPAIR_DONE:
      if (state.repair == event.generation) {
        state.repairPending = false; state.repaired = event.generation;
      }
      break;
    case RecoveryKind::REBUILD_BEGIN: state.rebuild = event.generation; state.rebuildPending = true; break;
    case RecoveryKind::REBUILD_DONE:
      if (state.rebuild == event.generation) state.rebuildPending = false;
      break;
    case RecoveryKind::PUBLISHED: state.published = true; break;
    case RecoveryKind::HEAL_BEGIN: state.healing = true; break;
    case RecoveryKind::HEAL_DONE: state.healing = false; state.published = true; break;
    case RecoveryKind::HEADER: break;
  }
}

bool DurableLog::appendRecovery(const std::vector<RecoveryEvent>& events, bool sync) {
  if (recoveryWriteFailed || recoveryFd < 0) {
    if (!recoveryWriteFailed) failRecovery("the recovery sidecar is not open");
    return false;
  }
  std::string bytes;
  for (const auto& event : events) {
    std::string body = "DOR1";
    putU8(body, uint8_t(event.kind));putText(body, event.objectName);
    putU64(body, event.generation.first);putU64(body, event.generation.second);
    putU64(body, event.shardEpoch);putU64(body, event.nodeSeq);putU64(body, event.dataEpoch);putU32(body, event.shard);
    if (event.kind == RecoveryKind::ISOLATED_GROUP) {
      KJ_REQUIRE(event.group.has_value() && validRecoveryGroup(*event.group), "invalid WAL group exclusion");
      const auto& group = *event.group;
      putU64(body, group.key.first); putU64(body, group.key.second);
      putU64(body, group.sourceDataEpoch); putU64(body, group.txn); putU32(body, group.facet);
      putU32(body, uint32_t(group.ranges.size()));
      for (const auto& [first, last] : group.ranges) { putU64(body, first); putU64(body, last); }
    }
    putU32(body, crc32c(body));putU32(bytes, uint32_t(body.size()));bytes += body;
  }
  ssize_t written;
  do { written = ::write(recoveryFd, bytes.data(), bytes.size()); } while (written < 0 && errno == EINTR);
  if (written != ssize_t(bytes.size()) || (sync && !syncFile(recoveryFd))) {
    failRecovery("a recovery event could not be appended and synchronized");
    return false;
  }
  for (const auto& event : events) applyRecovery(event);
  return true;
}

bool DurableLog::initializeRecovery() {
  if (recoveryWriteFailed) return false;
  const auto path = logDirectory() / (wide(nodeEpoch) + ".recovery");
  recoveryFd = ::open(path.c_str(), O_RDWR | O_CREAT | O_APPEND | O_CLOEXEC, 0600);
  if (recoveryFd < 0) return false;
  struct stat status;
  if (::fstat(recoveryFd, &status) != 0) return false;
  if (!status.st_size && !appendRecovery({RecoveryEvent{RecoveryKind::HEADER, settings.nodeId, {nodeEpoch, 1}}}, true))
    return false;
  if (!syncFile(recoveryFd) || !syncDirectory(logDirectory())) return false;
  recoveryEpochs[nodeEpoch] = {true, true, false, true};
  return true;
}

bool DurableLog::beginRepair(Object& object) {
  auto& state = recoveryStates[object.objectName];
  if (state.repairPending) { object.repairGeneration = state.repair; return !recoveryWriteFailed; }
  const RecoveryGeneration generation{nodeEpoch, ++recoverySerial};
  if (!appendRecovery({recoveryEvent(RecoveryKind::REPAIR_BEGIN, object, generation)}, true)) return false;
  object.repairGeneration = generation;
  return true;
}

bool DurableLog::markCrossedBoot(uint64_t epoch) {
  const auto path = logDirectory() / (wide(epoch) + ".crossed");
  if (!atomicLocalFile(path, "crossed-power-loss\n", true)) {
    failRecovery("the crossed-power-loss flag could not be made durable");
    return false;
  }
  recoveryEpochs[epoch].crossedBoot = true;
  if (auto found = predecessorLogs.find(epoch); found != predecessorLogs.end()) found->second.complete = false;
  return true;
}

kj::Promise<void> DurableLog::readRecovery(bool slice) {
  StartupSlice budget(slice);
  recoveryStates.clear();recoveryEpochs.clear();recoveryReadIncomplete = false;
  std::error_code code;
  std::vector<std::filesystem::path> files;
  for (const auto& entry : std::filesystem::directory_iterator(logDirectory(), code))
    if (entry.path().extension() == ".recovery") files.push_back(entry.path());
  if (code) { recoveryReadIncomplete = true;failRecovery("the recovery directory could not be listed");co_return; }
  std::sort(files.begin(), files.end());
  for (const auto& file : files) {
    const auto epoch = decimal(file.stem().string());
    auto& info = recoveryEpochs[epoch];
    info.present = true;
    auto fileBytes = co_await readStartupHistory(file, timer, slice);
    if (!fileBytes) {
      recoveryReadIncomplete = true;
      if (epoch == nodeEpoch) failRecovery("the active recovery sidecar could not be read");
      continue;
    }
    const auto& bytes = *fileBytes;
    std::string error;const auto pieces = co_await startupFrames(bytes, error, timer, slice);
    info.complete = error.empty();
    bool header = false;
    for (const auto piece : pieces) {
      if (budget.elapsed()) { co_await timer.afterDelay(0 * kj::MILLISECONDS); budget.reset(); }
      if (piece.size() < 8) { info.complete = false; break; }
      Reader checksum{std::string_view(piece).substr(piece.size() - 4)};
      const auto body = std::string_view(piece).substr(0, piece.size() - 4);
      if (checksum.u32() != crc32c(body)) { info.complete = false; break; }
      Reader in{body};
      if (in.block(4) != "DOR1") { info.complete = false; break; }
      RecoveryEvent event;event.kind = RecoveryKind(in.u8());event.objectName = in.text();
      event.generation = {in.u64(), in.u64()};event.shardEpoch = in.u64();event.nodeSeq = in.u64();
      event.dataEpoch = in.u64();event.shard = in.u32();
      if (event.kind == RecoveryKind::ISOLATED_GROUP) {
        RecoveryGroup group;
        group.key = {in.u64(), in.u64()};
        group.sourceDataEpoch = in.u64(); group.txn = in.u64(); group.facet = in.u32();
        const auto count = in.u32();
        if (count > MAX_TRANSACTION_PARTS || body.size() - in.at != uint64_t(count) * 16) {
          info.complete = false; break;
        }
        group.ranges.reserve(count);
        for (uint32_t i = 0; i < count; ++i) {
          const auto first = in.u64();
          group.ranges.emplace_back(first, in.u64());
        }
        if (event.nodeSeq || !validRecoveryGroup(group)) { info.complete = false; break; }
        event.group = std::move(group);
      }
      if (!in.ok || in.at != body.size() || uint8_t(event.kind) > uint8_t(RecoveryKind::ISOLATED_GROUP)) {
        info.complete = false;break;
      }
      if (!header) {
        if (event.kind != RecoveryKind::HEADER || event.objectName != settings.nodeId ||
            event.generation != RecoveryGeneration{epoch, 1}) { info.complete = false;break; }
        header = info.modern = true;continue;
      }
      if (event.kind == RecoveryKind::HEADER) { info.complete = false;break; }
      const auto identity = parseDurableHostName(event.objectName);
      if (!identity || identity->dataEpoch != event.dataEpoch) { info.complete = false;break; }
      applyRecovery(event);
      auto restoreObject = [&](const std::string& name, uint64_t dataEpoch) {
        auto& object = objects[name];
        object.objectName = name;object.namespaceId = identity->namespaceId;object.objectId = identity->objectId;
        object.dataEpoch = dataEpoch;object.shard = event.shard;
        object.shardEpoch = std::max(object.shardEpoch, event.shardEpoch);
        locate(object, identity->namespaceId, identity->objectId, dataEpoch);
      };
      restoreObject(event.objectName, event.dataEpoch);
      if (event.group && event.group->sourceDataEpoch != event.dataEpoch)
        restoreObject(recoveryGroupSource(event), event.group->sourceDataEpoch);
      if (event.generation.first == nodeEpoch) recoverySerial = std::max(recoverySerial, event.generation.second);
    }
    info.complete = info.complete && header;
    info.crossedBoot = std::filesystem::exists(logDirectory() / (wide(epoch) + ".crossed"), code);
    if (!info.complete) {
      recoveryReadIncomplete = true;
      log("recovery-prefix-incomplete", "\"epoch\":\"" + std::to_string(epoch) + "\"");
      if (epoch == nodeEpoch) failRecovery("the active recovery sidecar has an incomplete prefix");
    }
  }
}

// ---- Startup: this machine's files, and the records no segment covers ----

kj::Promise<void> DurableLog::start() {
  if (!enabled()) co_return;
  if (startupReady || startupInitializing) co_return;
  const bool slice = !startupAttempted;
  startupAttempted = true;startupInitializing = true;
  const auto initializing = kj::defer([this]() { startupInitializing = false; });
  std::error_code code;
  std::string reason;
  if (!startupMarkerRead) {
    diskTrusted = readCacheMarker(reason);startupNote = reason;startupMarkerRead = true;
  } else reason = startupNote;
  cacheMarkerBootOverride = diskTrusted ? std::nullopt : std::optional<std::string>(previousCacheBootId);
  // An old clean:true marker must not survive any change to object files. A
  // failed write gates all DO traffic and leaves those files untouched.
  if (!writeCacheMarker(false)) {
    ++startupMarkerFailures;startupRetryAfterMs = monotonicTimeMs() + 1000;
    log("startup-marker-failed", "\"reason\":\"clean:false could not be made durable; no object files changed\"");
    co_return;
  }
  if (recoveryWriteFailed) co_return;
  std::filesystem::create_directories(settings.stackDirectory / "do", code);
  KJ_REQUIRE(!code, "the Durable Object cache directory could not be created");
  const auto readingStarted = monotonicTimeMs();
  co_await readOwnLog(slice);
  startupLogReadMs = monotonicTimeMs() - readingStarted;startupLogPeakRssBytes = peakResidentBytes();
  if (!diskTrusted) {
    // The machine restarted and nothing says it was clean: with synchronous=OFF the files may hold pages the kernel
    // never wrote, so every object is rebuilt from its replicated history instead.
    for (auto& [epoch, info] : predecessorLogs) {
      if (epoch == nodeEpoch) continue;
      if (!markCrossedBoot(epoch)) co_return;
      info.complete = false;
    }
    uint64_t removed = 0;
    const auto directories = co_await objectDirectories(code, slice);
    StartupSlice cleanup(slice);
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
      ++startupCleanupFailures;startupRetryAfterMs = monotonicTimeMs() + 1000;
      log("cache-cleanup-failed", "\"reason\":\"untrusted files remain; the previous boot marker is retained\"");
      co_return;
    }
    // Raw log and exclusion prefixes survive power loss. They may contain the
    // only copy of an ACK and can never prove absence after crossing a boot.
    filesDropped += removed;
    log("cache-dropped", "\"reason\":" + quote(reason) + ",\"entries\":" + std::to_string(removed));
  } else {
    co_await readPositions(slice);
  }
  if (recoveryWriteFailed) co_return;
  co_await classifyEarlier(slice);
  startupPeakRssBytes = peakResidentBytes();
  if (recoveryWriteFailed) co_return;
  if (!diskTrusted) {
    // Do not turn an old boot into a same-boot cache while its invalid files
    // still exist. A crash before this point must repeat untrusted cleanup.
    cacheMarkerBootOverride.reset();
    if (!writeCacheMarker(false)) {
      ++startupMarkerFailures;startupRetryAfterMs = monotonicTimeMs() + 1000;
      log("startup-marker-failed", "\"reason\":\"the cleaned cache boot could not be activated\"");
      co_return;
    }
  }
  startupReady = true;
  // Startup alarm work comes only from owner markers and the small pending-H index. Empty local shards require no
  // object-store reads. The ordinary ownership chain reclaims same-id epochs before the publisher adopts hints.
  diskLimitBytes = settings.config.diskBytes;
  if (!diskLimitBytes) {
    auto space = std::filesystem::space(settings.stackDirectory, code);
    diskLimitBytes = code ? (8ull << 30) : space.capacity / 2;
  }
  if (!logWorker) logWorker = std::make_unique<FileWorker>();
  const auto logBytes = co_await logWorker->submit([path = logPath](int&) -> std::optional<uintmax_t> {
    std::error_code error;
    const auto size = std::filesystem::file_size(path, error);
    if (error) return std::nullopt;
    return size;
  });
  log("started", "\"trusted\":" + std::string(diskTrusted ? "true" : "false") + ",\"reason\":" + quote(reason) +
          ",\"logPath\":" + quote(logPath.string()) + ",\"logBytes\":" + (logBytes ? std::to_string(*logBytes) : "null") +
          ",\"objects\":" + std::to_string(objects.size()) + ",\"diskBytes\":\"" + std::to_string(diskLimitBytes) +
          "\",\"logReadMs\":" + std::to_string(startupLogReadMs) + ",\"logReadPeakRssBytes\":\"" + std::to_string(startupLogPeakRssBytes) +
          "\",\"startupPeakRssBytes\":\"" + std::to_string(startupPeakRssBytes) +
          "\",\"peers\":" + std::to_string(settings.config.peers));
}

// Reads the log files this node left and retains the possible writes after the last
// segment marker. Cache admission runs before prepareOpen() may truncate a WAL:
// unlogged frames may already have reached the database through a checkpoint.
kj::Promise<void> DurableLog::readOwnLog(bool slice) {
  predecessorLogs.clear();
  co_await readRecovery(slice);
  StartupSlice budget(slice);
  std::error_code code;
  if (!std::filesystem::exists(logDirectory(), code)) {
    if (code) failRecovery("the append-log directory could not be inspected");
    co_return;
  }
  std::vector<std::filesystem::path> files;
  for (const auto& entry : std::filesystem::directory_iterator(logDirectory(), code)) {
    if (budget.elapsed()) { co_await timer.afterDelay(0 * kj::MILLISECONDS); budget.reset(); }
    if (entry.path().extension() == ".log") files.push_back(entry.path());
    if (entry.path().extension() != ".closed") continue;
    const auto summaryEpoch = decimal(entry.path().stem().string());
    try {
      auto fileBytes = co_await readStartupHistory(entry.path(), timer, slice);
      KJ_REQUIRE(fileBytes.has_value(), "unreadable closed summary");
      const auto& bytes = *fileBytes;capnp::MallocMessageBuilder message;
      auto value = message.initRoot<capnp::JsonValue>();
      capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), value);
      const auto reader = value.asReader();const auto epoch = summaryEpoch;
      if (json::text(reader, "nodeId") != settings.nodeId || decimal(json::text(reader, "epoch")) != epoch ||
          !json::boolean(reader, "completeEOF")) continue;
      auto& info = predecessorLogs[epoch];info.closed = true;
      info.sealedTo = info.maxSeq = decimal(json::text(reader, "through"));
      const auto markerBoot = json::text(reader, "bootId");
      const bool crossed = json::boolean(reader, "crossedBoot") ||
          std::filesystem::exists(logDirectory() / (wide(epoch) + ".crossed"), code);
      info.complete = !code && !crossed && !markerBoot.empty() && markerBoot == bootId();
      auto& recovery = recoveryEpochs[epoch];recovery.modern = json::boolean(reader, "modern");
      recovery.complete = true;recovery.crossedBoot = crossed;
      const auto shards = json::field(reader, "shards");
      if (shards.isArray()) for (const auto& shard : shards.getArray())
        info.shards.emplace(json::text(shard, "namespaceId"), uint32_t(numberField(shard, "shard")));
      const auto savedObjects = json::field(reader, "objects");
      if (savedObjects.isArray()) for (const auto& saved : savedObjects.getArray()) {
        const auto name = json::text(saved, "objectName");const auto identity = parseDurableHostName(name);
        if (!identity) continue;
        const auto sourceEpoch = decimal(json::text(saved, "shardEpoch"));
        info.objects.insert(name);info.objectEpochs[name] = std::max(info.objectEpochs[name], sourceEpoch);
        auto& object = objects[name];object.objectName = name;object.namespaceId = identity->namespaceId;
        object.positionNodeEpoch = std::max(object.positionNodeEpoch, epoch);
        object.objectId = identity->objectId;object.dataEpoch = identity->dataEpoch;
        object.shard = uint32_t(numberField(saved, "shard"));object.shardEpoch = std::max(object.shardEpoch, sourceEpoch);
        locate(object, identity->namespaceId, identity->objectId, identity->dataEpoch);
      }
    } catch (const kj::Exception&) {
      predecessorLogs[summaryEpoch].complete = false;
      recoveryReadIncomplete = true;
      log("closed-summary-unreadable", "\"file\":" + quote(entry.path().filename().string()));
    }
  }
  if (code) { recoveryReadIncomplete = true;failRecovery("the append-log directory could not be listed completely");co_return; }
  std::sort(files.begin(), files.end());
  // The scan restores ownership identity. Rebuild derives the facet's position
  // only after validating the WAL through a complete transaction.
  struct LoggedObject {
    uint64_t nodeEpoch = 0, shardEpoch = 0;
    uint32_t shard = 0;
  };
  std::map<std::string, LoggedObject> loggedObjects;
  uint64_t read = 0, kept = 0, broken = 0;
  std::string fileNames = "[";
  for (const auto& file : files) {
    const auto epoch = decimal(file.stem().string());
    if (!logWorker) logWorker = std::make_unique<FileWorker>();
    auto [fileBytes, identity] = co_await logWorker->submit([file](int&) {
      struct stat identity{};
      auto bytes = readLocalHistory(file, &identity);
      return std::make_pair(std::move(bytes), identity);
    });
    if (!fileBytes) {
      recoveryReadIncomplete = true;
      predecessorLogs[epoch].complete = false;
      if (epoch == nodeEpoch) failRecovery("the active append log could not be read completely");
      log("log-read-incomplete", "\"epoch\":\"" + std::to_string(epoch) + "\"");
      continue;
    }
    const auto& bytes = *fileBytes;
    fileNames += (fileNames.size() > 1 ? "," : "") + quote(file.filename().string());
    uint64_t sealedTo = 0;
    std::map<uint64_t, LogRecord> unsealed;
    std::map<uint64_t, OwnerWalPart> parts;
    std::string splitError;
    const auto pieces = co_await startupFrames(bytes, splitError, timer, slice);
    bool complete = splitError.empty();
    if (!complete) ++broken;
    for (const auto encoded : pieces) {
      if (budget.elapsed()) { co_await timer.afterDelay(0 * kj::MILLISECONDS); budget.reset(); }
      std::string error;
      auto decoded = isTransactionPart(encoded) ? decodeTransactionMetadata(encoded, &error) :
          decodeTransactionRecord(encoded, &error);
      if (!decoded || decoded->record.nodeEpoch != epoch) {
        // Only the tail of the file can be cut short (one write per record, no flush): the rest is as it was.
        ++broken;
        complete = false;
        break;
      }
      auto* record = &decoded->record;
      ++read;
      auto& metadata = predecessorLogs[epoch];metadata.maxSeq = std::max(metadata.maxSeq, record->nodeSeq);
      if (record->kind == LogRecordKind::SEAL) {
        sealedTo = std::max(sealedTo, record->nodeSeq);
        continue;
      }
      const auto host = hostNameOf(*record);
      metadata.objects.insert(host);
      metadata.objectEpochs[host] = std::max(metadata.objectEpochs[host], record->shardEpoch);
      metadata.shards.emplace(record->objectName.substr(0, record->objectName.find('/')), record->shard);
      auto& position = loggedObjects[host];
      position.nodeEpoch = record->nodeEpoch;
      position.shard = record->shard;
      position.shardEpoch = std::max(position.shardEpoch, record->shardEpoch);
      const auto sequence = record->nodeSeq;
      if (decoded->part) {
        const auto offset = uint64_t(encoded.data() - bytes.data()) - 4;
        parts.insert_or_assign(sequence, locateOwnerWalPart(*decoded->part, offset,
            uint64_t(identity.st_dev), uint64_t(identity.st_ino), encoded));
      } else if (!parts.empty()) parts.erase(sequence);
      unsealed[sequence] = std::move(*record);
    }
    while (!unsealed.empty() && unsealed.begin()->first <= sealedTo) {
      if (budget.elapsed()) { co_await timer.afterDelay(0 * kj::MILLISECONDS); budget.reset(); }
      unsealed.erase(unsealed.begin());
    }
    auto& info = predecessorLogs[epoch];
    auto& recovery = recoveryEpochs[epoch];
    recovery.crossedBoot = recovery.crossedBoot || std::filesystem::exists(logDirectory() / (wide(epoch) + ".crossed"), code);
    info.complete = complete && !code && (!recovery.present || recovery.complete) && !recovery.crossedBoot;
    info.closed = false;
    if (!complete) recoveryReadIncomplete = true;
    if (epoch == nodeEpoch && !complete) failRecovery("the active append log has an incomplete prefix");
    info.sealedTo = sealedTo;
    for (const auto& [sequence, record] : unsealed) {
      if (budget.elapsed()) { co_await timer.afterDelay(0 * kj::MILLISECONDS); budget.reset(); }
      info.startupUnsealed.emplace(record.objectName, record.shardEpoch);
      noteEarlierUnpublished(info, record);
    }
    for (auto entry = unsealed.begin(); entry != unsealed.end();) {
      if (budget.elapsed()) { co_await timer.afterDelay(0 * kj::MILLISECONDS); budget.reset(); }
      const auto& record = entry->second;
      const auto part = parts.find(entry->first);
      if (!recoveryExcluded(record, part == parts.end() ? std::nullopt : std::optional(part->second.part))) {
        ++entry;
      } else {
        earlierExcluded[epoch][entry->first] = std::move(entry->second);
        entry = unsealed.erase(entry);
      }
    }
    kept += unsealed.size();
    if (!unsealed.empty()) {
      restoredEpochs.insert(epoch);
      if (auto prior = earlier.find(epoch); prior != earlier.end()) {
        for (const auto& [sequence, record] : prior->second) unindexEarlierRecord({epoch, sequence}, record);
      }
      // At every yield, any indexed position must already name a stored record.
      auto& held = earlier[epoch];
      held = std::move(unsealed);
      for (const auto& [sequence, record] : held) {
        if (budget.elapsed()) { co_await timer.afterDelay(0 * kj::MILLISECONDS); budget.reset(); }
        indexEarlierRecord({epoch, sequence}, record);
        if (auto part = parts.find(sequence); part != parts.end()) {
          earlierParts.emplace(EarlierPosition{epoch, sequence}, part->second.part);
          ownerWalParts.insert_or_assign(EarlierPosition{epoch, sequence}, std::move(part->second));
        }
      }
    }
  }
  // Keep the original ownership identity when classifying predecessor records.
  // Local database images are discarded at startup and rebuilt on first open.
  for (const auto& [name, position] : loggedObjects) {
    if (budget.elapsed()) { co_await timer.afterDelay(0 * kj::MILLISECONDS); budget.reset(); }
    auto reference = parseDurableHostName(name);
    if (!reference) continue;
    auto& object = objects[name];
    object.namespaceId = reference->namespaceId;
    object.objectId = reference->objectId;
    object.dataEpoch = reference->dataEpoch;
    object.objectName = name;
    locate(object, reference->namespaceId, reference->objectId, reference->dataEpoch);
    object.shard = position.shard;
    object.shardEpoch = std::max(object.shardEpoch, position.shardEpoch);
    object.positionNodeEpoch = std::max(object.positionNodeEpoch, position.nodeEpoch);
  }
  for (auto& [name, object] : objects)
    if (auto state = recoveryStates.find(name); state != recoveryStates.end() && state->second.repairPending)
      object.repairGeneration = state->second.repair;
  log("log-read", "\"files\":" + std::to_string(files.size()) + ",\"fileNames\":" + fileNames +
          "],\"records\":" + std::to_string(read) +
          ",\"unsealed\":" + std::to_string(kept) + ",\"objects\":" + std::to_string(objects.size()) +
          ",\"cutShort\":" + std::to_string(broken));
  co_return;
}

kj::Promise<void> DurableLog::classifyEarlier(bool slice) {
  StartupSlice budget(slice);
  const auto started = monotonicTimeMs();
  if (!store || earlier.empty()) co_return;
  using Position = std::pair<uint64_t, uint64_t>;
  using SegmentKey = std::tuple<std::string, uint64_t, uint64_t, uint64_t>;
  struct Candidate { std::string name, digest; uint64_t epoch, sequence, shardEpoch, bytes; uint32_t facet; };
  struct Receipt { std::string object, digest; Position position; uint32_t facet; };
  struct Cached { std::vector<Receipt> receipts; bool incomplete = false; uint64_t shardEpoch = 0; };
  std::map<std::string, std::vector<Candidate>> groups;
  std::set<std::tuple<std::string, uint64_t, uint64_t>> targets;
  for (const auto& [epoch, pending] : earlier) for (const auto& [sequence, record] : pending) {
    if (budget.elapsed()) { co_await timer.afterDelay(0 * kj::MILLISECONDS); budget.reset(); }
    const auto part = earlierParts.find({epoch, sequence});
    const auto disk = ownerWalParts.find({epoch, sequence});
    const auto bytes = disk != ownerWalParts.end() ? std::string() :
        part == earlierParts.end() ? encodeLogRecord(record) : encodeTransactionPart(record, part->second);
    groups[record.objectName].push_back({hostNameOf(record),
        disk == ownerWalParts.end() ? sha256Hex(bytes) : disk->second.digest, epoch, sequence, record.shardEpoch,
        disk == ownerWalParts.end() ? bytes.size() : disk->second.size, record.facetId});
    targets.emplace(record.objectName, record.shardEpoch, record.nodeSeq);
  }
  constexpr uint64_t MAX_SEGMENT_READS = 256, MAX_OLD_MANIFEST_READS = 256, RECEIPT_BYTES = 64ull << 20;
  uint64_t segmentReads = 0, oldReads = 0, receiptBytes = 0;
  std::map<SegmentKey, Cached> cache;
  auto segmentKey = [](const ManifestSegment& ref) { return SegmentKey{ref.nodeId, ref.nodeEpoch, ref.firstSeq, ref.lastSeq}; };
  auto load = [&](const ManifestSegment& ref) -> kj::Promise<void> {
    const auto key = segmentKey(ref);
    if (cache.contains(key)) co_return;
    const uint64_t keyBytes = sizeof(Cached) + sizeof(SegmentKey) + ref.nodeId.size() * 2 + 128;
    if (cache.size() >= MAX_SEGMENT_READS || receiptBytes + keyBytes > RECEIPT_BYTES) co_return;
    receiptBytes += keyBytes;
    auto& saved = cache[key];
    saved.shardEpoch = ref.shardEpoch;
    if (!ref.firstSeq || ref.lastSeq < ref.firstSeq) { saved.incomplete = true;co_return; }
    if (segmentReads >= MAX_SEGMENT_READS) { saved.incomplete = true;co_return; }
    ++segmentReads;++startupSegmentReads;
    try {
      auto response = co_await timer.timeoutAfter(std::max(settings.peerTimeoutMs, settings.config.confirmTimeoutMs) * kj::MILLISECONDS,
          store->get(nodeSegmentKey(ref.nodeId, ref.nodeEpoch, ref.segment)));
      requireStorage(response.status == 200, "a classification segment is unreadable");
      auto contents = decodeSegment(response.bytes);
      requireStorage(contents && contents->header.nodeId == ref.nodeId && contents->header.nodeEpoch == ref.nodeEpoch &&
          contents->header.segment == ref.segment && contents->header.firstSeq == ref.firstSeq && contents->header.lastSeq == ref.lastSeq,
          "a classification segment does not match its reference");
      for (const auto& record : contents->records) {
        if (!targets.contains({record.objectName, record.shardEpoch, record.nodeSeq})) continue;
        const uint64_t charge = 2 * (sizeof(Receipt) + record.objectName.size() + 64 + 128);
        if (receiptBytes + charge > RECEIPT_BYTES) { saved.incomplete = true;continue; }
        receiptBytes += charge;
        saved.receipts.push_back({record.objectName, sha256Hex(encodeLogRecord(record)), {record.shardEpoch, record.nodeSeq}, record.facetId});
      }
    } catch (const kj::Exception&) { saved.incomplete = true; }
  };
  struct Summary { uint64_t first = 0, last = 0, records = 0, bytes = 0;std::string digests; };
  for (const auto& [wanted, candidates] : groups) {
    std::optional<ObjectManifest> manifest;
    bool fallback = false;
    try { manifest = co_await readManifest(wanted.substr(0,64), wanted.substr(65)); }
    catch (const kj::Exception&) { fallback = true; }
    std::set<std::tuple<uint64_t, uint64_t, std::string>> found;
    std::map<SegmentKey, std::set<uint64_t>> currentRefs;
    if (manifest) for (const auto& ref : manifest->segments) currentRefs[segmentKey(ref)].insert(ref.shardEpoch);
    auto covered = [&](const Receipt& record) {
      if (!manifest || !manifest->hasSnapshot) return false;
      if (record.position.first < manifest->snapshotShardEpoch) return true;
      if (record.position.first != manifest->snapshotShardEpoch) return false;
      auto facet = std::find_if(manifest->facets.begin(), manifest->facets.end(), [&](const ManifestFacet& f) { return f.facetId == record.facet; });
      return facet != manifest->facets.end() && record.position.second <= facet->upToSeq;
    };
    auto scan = [&](const ObjectManifest& version, bool historical) -> kj::Promise<void> {
      std::map<SegmentKey, uint64_t> visited;
      for (const auto& ref : version.segments) {
        const auto key = segmentKey(ref);
        auto [seen, added] = visited.emplace(key, ref.shardEpoch);
        if (!added) { if (seen->second != ref.shardEpoch) fallback = true;continue; }
        auto current = currentRefs.find(key);
        if (historical && current != currentRefs.end() && current->second.contains(ref.shardEpoch)) continue;
        co_await load(ref);
        auto cached = cache.find(key);
        if (cached == cache.end()) { fallback = true;continue; }
        const auto& saved = cached->second;fallback = fallback || saved.incomplete;
        // Recovery groups can reuse a publisher's sequence range for another
        // source shard epoch. That is ambiguous evidence, not a byte receipt
        // for the different reference; retain the record as unpublished.
        if (saved.shardEpoch != ref.shardEpoch) { fallback = true;continue; }
        for (const auto& receipt : saved.receipts)
          if (receipt.object == wanted && (!historical || covered(receipt)))
            found.emplace(receipt.position.first, receipt.position.second, receipt.digest);
      }
    };
    if (manifest) {
      co_await scan(*manifest, false);
      auto missing = [&]() {
        return std::any_of(candidates.begin(), candidates.end(), [&](const Candidate& c) {
          return covered(Receipt{wanted, c.digest, {c.shardEpoch, c.sequence}, c.facet}) &&
              !found.contains({c.shardEpoch, c.sequence, c.digest});
        });
      };
      for (uint64_t revision = manifest->revision; revision > 1 && manifest->hasSnapshot && missing();) {
        if (oldReads >= MAX_OLD_MANIFEST_READS) { fallback = true;break; }
        --revision;++oldReads;++startupOldManifestReads;
        try {
          auto response = co_await timer.timeoutAfter(std::max(settings.peerTimeoutMs, settings.config.confirmTimeoutMs) * kj::MILLISECONDS,
              store->get(objectManifestKey(wanted.substr(0,64), wanted.substr(65), revision)));
          auto old = response.status == 200 ? parseObjectManifest(response.bytes) : std::nullopt;
          requireStorage(old && old->revision == revision && old->namespaceId + "/" + old->objectId == wanted,
              "an old classification manifest is unreadable");
          co_await scan(*old, true);
        } catch (const kj::Exception&) { fallback = true; }
      }
    }
    std::map<std::tuple<uint32_t, uint64_t, std::string, uint64_t>, Summary> summaries;
    for (const auto& candidate : candidates) {
      const auto object = objects.find(candidate.name);
      const bool history = found.contains({candidate.shardEpoch, candidate.sequence, candidate.digest});
      const bool fenced = !history && !fallback && manifest && object != objects.end() && manifest->shardEpoch > object->second.shardEpoch;
      const uint32_t kind = history ? 0 : fenced ? 1 : 2;
      auto& summary = summaries[{kind, candidate.epoch, candidate.name, candidate.shardEpoch}];
      if (!summary.first) summary.first = candidate.sequence;
      summary.last = candidate.sequence;++summary.records;summary.bytes += candidate.bytes;summary.digests += candidate.digest;
      if (history) ++startupHistoryRecords;
      else if (fenced) { ++startupFencedRecords;continue; }
      else { ++startupAdoptRecords;if (fallback) ++startupReadFallbackRecords;continue; }
      auto epoch = earlier.find(candidate.epoch);
      if (epoch == earlier.end()) continue;
      auto record = epoch->second.find(candidate.sequence);
      if (record == epoch->second.end()) continue;
      noteEarlierRetired(candidate.epoch, record->second);
      unindexEarlierRecord({candidate.epoch, candidate.sequence}, record->second);
      epoch->second.erase(record);
      if (epoch->second.empty()) earlier.erase(epoch);
    }
    for (const auto& [key, summary] : summaries) {
      const auto kind = std::get<0>(key);
      const auto fields = "\"classification\":" + quote(kind == 0 ? "already-history" : kind == 1 ? "higher-shard-fenced" : "adopt-reseal") +
          ",\"object\":" + quote(std::get<2>(key)) + ",\"sourceNodeEpoch\":\"" + std::to_string(std::get<1>(key)) +
          "\",\"sourceEpoch\":\"" + std::to_string(std::get<3>(key)) + "\",\"firstSeq\":\"" + std::to_string(summary.first) +
          "\",\"lastSeq\":\"" + std::to_string(summary.last) + "\",\"records\":" + std::to_string(summary.records) +
          ",\"bytes\":\"" + std::to_string(summary.bytes) + "\",\"sha256\":" + quote(sha256Hex(summary.digests)) +
          ",\"readFallback\":" + (fallback ? "true" : "false");
      log("restored-startup-classified", fields);
    }
  }
  co_await persistEarlierSealsAsync();
  startupClassificationMs = monotonicTimeMs() - started;
  log("startup-classification-complete", "\"history\":" + std::to_string(startupHistoryRecords) +
      ",\"fenced\":" + std::to_string(startupFencedRecords) + ",\"adopt\":" + std::to_string(startupAdoptRecords) +
      ",\"readFallback\":" + std::to_string(startupReadFallbackRecords) + ",\"segmentReads\":" + std::to_string(segmentReads) +
      ",\"oldManifestReads\":" + std::to_string(oldReads) + ",\"receiptBytes\":" + std::to_string(receiptBytes) +
      ",\"ms\":" + std::to_string(startupClassificationMs));
}

// Cuts a database's WAL back to `lastFrame` of the generation the log names and removes its shared memory, so that
// the next process to open it sees exactly what this node has: with synchronous=OFF the kernel keeps what was
// written, and what a process committed without handing it on was never answered to anybody.
std::optional<std::string> DurableLog::cutBackWal(const Object& object, uint32_t facetId, uint32_t salt1, uint32_t salt2,
    uint32_t pageSize, uint32_t lastFrame) {
  const auto& storageId = object.storageId;
  const auto wal = databasePath(object, facetId, "-wal");
  std::error_code code;
  if (!std::filesystem::exists(wal, code)) return std::nullopt;
  const auto size = std::filesystem::file_size(wal, code);
  if (code) return std::nullopt;
  auto failed = [&](const char* step, const char* operation, int error, ssize_t bytes = -1) -> std::optional<std::string> {
    ++walCutBackFailures;
    auto fields = "\"object\":" + quote(object.objectName) + ",\"storageId\":" + quote(storageId) +
        ",\"facet\":" + std::to_string(facetId) + ",\"step\":" + quote(step) + ",\"operation\":" + quote(operation) +
        ",\"errno\":" + std::to_string(error);
    if (bytes >= 0) fields += ",\"readBytes\":" + std::to_string(bytes);
    log("wal-cut-back-failed", fields);
    return std::string("WAL ") + (std::string_view(step) == "read" ? "read" : "write") +
        " failed at " + operation + " (errno " + std::to_string(error) + ")";
  };
  uint64_t want = 0;
  if (size >= 32 && pageSize >= 512) {
    const int fd = ::open(wal.c_str(), O_RDONLY);
    if (fd < 0) return failed("read", "open", errno);
    unsigned char header[32];
    ssize_t got;
    do { got = ::pread(fd, header, sizeof(header), 0); } while (got < 0 && errno == EINTR);
    const auto error = got < 0 ? errno : 0;
    ::close(fd);
    if (got < 0 || got != ssize_t(sizeof(header))) return failed("read", "pread", error, got);
    if (beU32(header + 16) == salt1 && beU32(header + 20) == salt2) {
      want = 32 + uint64_t(lastFrame) * (24 + uint64_t(pageSize));
    }
  }
  if (want && want >= size) {
    std::filesystem::remove(databasePath(object, facetId, "-shm"), code);
    return std::nullopt;
  }
  // Either a generation this node has no record of (its frames were never handed on) or a tail past the last record.
  if (want) {
    const int fd = ::open(wal.c_str(), O_WRONLY);
    if (fd < 0) return failed("truncate", "open", errno);
    if (::ftruncate(fd, off_t(want)) < 0) {
      const auto error = errno;
      ::close(fd);
      return failed("truncate", "ftruncate", error);
    }
    if (::fsync(fd) < 0) {
      const auto error = errno;
      ::close(fd);
      return failed("sync", "fsync", error);
    }
    ::close(fd);
  } else {
    std::filesystem::remove(wal, code);
    if (code) return failed("remove", "remove", code.value());
  }
  std::filesystem::remove(databasePath(object, facetId, "-shm"), code);
  ++walCutBacks;
  log("wal-cut-back", "\"storageId\":" + quote(storageId) + ",\"facet\":" + std::to_string(facetId) + ",\"was\":\"" +
          std::to_string(size) + "\",\"now\":\"" + std::to_string(want) + "\"");
  return std::nullopt;
}

kj::Promise<void> DurableLog::stop() {
  stopped = true;
  // Rebuild files are a cache and discarded on restart. Let only the jobs
  // already running finish. The separate WAL append queue must still drain.
  if (rebuildFileWorkers) rebuildFileWorkers->stop();
  for (auto& [id, peer] : peers) retirePeer(peer);
  if (!enabled()) co_return;
  try {
    if (epochChanging) co_await epochChange->addBranch();
    co_await waitForLogWrites();
  } catch (const kj::Exception& error) {
    log("drain-seal-failed", "\"error\":" + quote(std::string(error.getDescription().cStr())));
  }
  // Include predecessor logs when synchronizing the retained files.
  co_await waitForLogWrites();
  struct DrainResult {
    bool complete = false;
    std::vector<std::pair<std::string, int>> failures;
  };
  if (!logWorker) logWorker = std::make_unique<FileWorker>();
  auto drained = co_await logWorker->submit([directory = logDirectory()](int&) {
    DrainResult result;
    std::error_code code;
    for (const auto& entry : std::filesystem::directory_iterator(directory, code)) {
      if (entry.path().extension() != ".log" && entry.path().extension() != ".recovery") continue;
      const int fd = ::open(entry.path().c_str(), O_RDWR | O_CLOEXEC);
      if (fd < 0) {
        result.failures.emplace_back(entry.path().string(), errno);
        continue;
      }
      if (!syncFile(fd)) result.failures.emplace_back(entry.path().string(), errno);
      ::close(fd);
    }
    result.complete = !code && result.failures.empty();
    return result;
  });
  for (const auto& [path, error] : drained.failures)
    log("log-flush-failed", "\"path\":" + quote(path) + ",\"errno\":" + std::to_string(error));
  // Cache reuse is deliberately limited to the same kernel boot. The SQLite
  // files use synchronous=OFF; a drain is not a promise that their pages survived power loss.
  if (drained.complete && !logAppendFailed && !recoveryWriteFailed && startupReady) writeCacheMarker(false);
  log("stopped", "\"records\":" + std::to_string(records.size()) + ",\"sealedSeq\":\"" + std::to_string(sealedSeq) + "\"");
}

// ---- The channel to a durable process ----

void DurableLog::openChannel(const std::string& processId, uint64_t threadedGeneration, kj::OwnFd nodeEnd) {
  KJ_REQUIRE(threadedGeneration > 0, "the WAL channel requires a process generation");
  KJ_REQUIRE(!channels.contains(processId), "a generation of a process has one WAL channel");
  auto& channel = channels[processId];
  channel.processId = processId;
  channel.threadedGeneration = threadedGeneration;
  // An inherited or newly paired socket need not have FD_CLOEXEC yet.
  // Let the provider set it when taking ownership of the node endpoint.
  channel.stream = lowLevel.wrapSocketFd(kj::mv(nodeEnd));
  channel.open = true;
  channel.writeChain = kj::READY_NOW;
  channel.reader = readChannel(channel).eagerlyEvaluate([this, processId](kj::Exception&& error) {
    auto found = channels.find(processId);
    if (found != channels.end()) {
      // A failing frame handler is not retried on the close path.
      found->second.failed = true;
      found->second.inbox.clear();
      channelEnded(found->second, "the durable channel failed");
    }
    log("channel-ended", "\"processId\":" + quote(processId) + ",\"reason\":" +
            quote(std::string(error.getDescription().cStr())));
  });
}

kj::Promise<void> DurableLog::processEnded(const std::string& processId) {
  // A read that has just finished took its bytes from the socket, and the reader gets them before the queue is empty.
  return kj::evalLast([this, processId]() { closeChannel(processId); });
}

void DurableLog::closeChannel(const std::string& processId) {
  auto found = channels.find(processId);
  if (found == channels.end()) return;
  auto& channel = found->second;
  // The coroutine borrows this Channel and its stream. Cancel it before the map entry is destroyed.
  channel.reader = nullptr;
  if (!channel.failed && channel.stream.get() != nullptr) {  // none: a test has cut the channel
    // All that the process wrote is in the socket by now. Not until the end of the stream: somebody else may have
    // inherited the process's end, hold it open and even go on writing.
    const int fd = KJ_ASSERT_NONNULL(channel.stream->getFd());
    int left = 0;
    KJ_SYSCALL(::ioctl(fd, FIONREAD, &left));
    char bytes[65536];
    while (left > 0) {
      const auto read = ::recv(fd, bytes, std::min(size_t(left), sizeof(bytes)), MSG_DONTWAIT);
      if (read < 0 && errno == EINTR) continue;
      if (read <= 0) break;
      channel.inbox.append(bytes, size_t(read));
      left -= int(read);
    }
  }
  channelEnded(channel, "the durable process was closed");
  auto ended = channels.extract(found);
  for (auto& waiter : ended.mapped().drainWaiters) waiter->fulfill();
}

kj::Promise<void> DurableLog::drainChannel(const std::string& processId) {
  const auto found = channels.find(processId);
  if (found == channels.end()) return kj::READY_NOW;
  auto& channel = found->second;
  if (!std::exchange(channel.draining, true)) {
    for (const auto& [key, registration] : channel.openFacets)
      if (key.ends_with("/0")) askClose(channel, registration.id);
  }
  auto drained = kj::newPromiseAndFulfiller<void>();
  channel.drainWaiters.push_back(kj::mv(drained.fulfiller));
  checkDrained(channel);
  return kj::mv(drained.promise);
}

void DurableLog::checkDrained(Channel& channel) {
  // A channel that broke says nothing about the files any more. The end of the process answers then.
  if (!channel.draining || !channel.open || !channel.openFacets.empty() || channel.requests != 0) return;
  for (auto& waiter : std::exchange(channel.drainWaiters, {})) waiter->fulfill();
}

kj::Promise<void> DurableLog::readChannel(Channel& channel) {
  auto buffer = kj::heapArray<kj::byte>(65536);
  for (;;) {
    const auto read = co_await channel.stream->tryRead(buffer.begin(), 1, buffer.size());
    if (read == 0) {
      channelEnded(channel, "the durable channel reached EOF");
      log("channel-closed", "\"processId\":" + quote(channel.processId));
      co_return;
    }
    channel.inbox.append(reinterpret_cast<const char*>(buffer.begin()), read);
    while (consumeChannelInbox(channel, true)) co_await timer.afterDelay(1 * kj::MICROSECONDS);
  }
}

bool DurableLog::consumeChannelInbox(Channel& channel, bool sliced) {
  constexpr size_t FRAMES_PER_SLICE = 16;
  constexpr double SLICE_MS = 0.5;
  const auto began = sliced ? monotonicTimeMs() : 0;
  eventLoopTrace::Span slice(eventLoopTrace::DURABLE_CHANNEL_SLICE);
  size_t at = 0, frames = 0;
  // At every suspension the inbox starts at the first unprocessed frame. Close can cancel
  // the reader and drain this same inbox without replaying its already processed prefix.
  KJ_DEFER(if (at != 0) channel.inbox.erase(0, at));
  while (channel.inbox.size() - at >= 4) {
    uint32_t length = 0;
    for (int i = 0; i < 4; i++) length |= uint32_t(uint8_t(channel.inbox[at + i])) << (8 * i);
    if (channel.inbox.size() - at - 4 < length) break;
    const auto message = std::string_view(channel.inbox).substr(at + 4, length);
    at += 4 + length;
    ++channel.messages;
    ++frames;
    onMessage(channel, message);
    if (sliced && (frames >= FRAMES_PER_SLICE || monotonicTimeMs() - began >= SLICE_MS)) {
      slice.finish(frames);
      return true;
    }
  }
  slice.finish(frames);
  return false;
}

void DurableLog::sendToChannel(Channel& channel, std::string message) {
  if (!channel.open) return;
  std::string framed;
  putU32(framed, uint32_t(message.size()));
  framed += message;
  auto bytes = kj::heapArray<kj::byte>(framed.size());
  std::memcpy(bytes.begin(), framed.data(), framed.size());
  auto& stream = *channel.stream;
  channel.writeChain = channel.writeChain
                           .then([&stream, bytes = kj::mv(bytes)]() mutable -> kj::Promise<void> {
    auto promise = stream.write(bytes.asPtr());
    return promise.attach(kj::mv(bytes));
  }).eagerlyEvaluate([this, processId = channel.processId](kj::Exception&& error) {
    auto found = channels.find(processId);
    if (found != channels.end()) channelEnded(found->second, "the durable channel could not be written");
    log("channel-write-failed", "\"processId\":" + quote(processId) + ",\"error\":" +
            quote(std::string(error.getDescription().cStr())));
  });
}

void DurableLog::answer(Channel& channel, uint64_t request, uint8_t status) {
  std::string message;
  putU8(message, TO_ACK);
  putU64(message, request);
  putU8(message, status);
  sendToChannel(channel, std::move(message));
}

void DurableLog::tellSealed(const std::string& key, uint32_t salt1, uint32_t salt2, uint32_t upToFrame) {
  std::string payload;
  putU32(payload, salt1);
  putU32(payload, salt2);
  putU32(payload, upToFrame);
  sendToOpenChannels(TO_SEALED, key, payload);
}

void DurableLog::tellBreak(const std::string& key, const std::string& reason) {
  std::string payload;
  putText(payload, reason);
  sendToOpenChannels(TO_BREAK, key, payload);
}

void DurableLog::askCheckpoint(const std::string& key) {
  ++checkpointAsks;
  sendToOpenChannels(TO_CHECKPOINT, key, {});
}

void DurableLog::sendToOpenChannels(uint8_t type, const std::string& key, const std::string& payload) {
  for (auto& [id, channel] : channels) {
    std::string message;
    putU8(message, type);
    auto open = channel.openFacets.find(key);
    if (open == channel.openFacets.end()) continue;
    putU64(message, open->second.id);
    message += payload;
    sendToChannel(channel, std::move(message));
  }
}

namespace {
void readShippedFrames(Reader& in, LogRecord& record) {
  record.objectName = in.text();
  record.storageId = in.text();
  record.facetId = in.u32();
  record.parentFacetId = in.u32();
  record.facetName = in.text();
  record.generation = in.u64();
  record.salt1 = in.u32();
  record.salt2 = in.u32();
  record.pageSize = in.u32();
  record.firstFrame = in.u32();
  record.frames = in.u32();
  record.commits = in.u32();
  in.u64();  // when the commit was read, by the process's monotonic clock
  in.u64();  // how long reading the frames took
  record.sentAtMonotonicNs = in.u64();
  if (in.u8() != 0) record.header = in.block(32);
  record.frameBytes = in.block(in.bytes.size() - in.at);
}
}  // namespace

LogRecord readShippedCommitBatch(std::string_view message, uint64_t open, uint64_t& request) {
  Reader in{message};
  KJ_REQUIRE(in.u8() == FROM_FRAMES && open && in.u64() == open, "foreign WAL open");
  auto id = in.u64();
  auto key = in.text();
  LogRecord record;
  readShippedFrames(in, record);
  KJ_REQUIRE(in.ok && id && record.key() == key && !frameShapeError(record, record.frameBytes.size()) &&
      validWalFrameRange(record) && walCommitBoundary(record, record.frameBytes, true),
      "invalid threaded WAL frame batch");
  request = id;
  return record;
}

void DurableLog::onMessage(Channel& channel, std::string_view message) {
  Reader in{message};
  const auto type = in.u8();
  uint64_t openId = 0;
  if (type != FROM_HELLO) {
    KJ_REQUIRE(channel.pid != 0, "threaded WAL message before readiness");
    openId = in.u64();
    KJ_REQUIRE(in.ok && openId != 0, "missing threaded WAL open ID");
  }
  auto isCurrentOpen = [&](std::string_view key) {
    const auto registration = channel.openFacets.find(key);
    return registration != channel.openFacets.end() && registration->second.id == openId;
  };
  switch (type) {
    case FROM_HELLO: {
      const auto pid = in.u32();
      in.u64();  // child's monotonic time
      const auto revision = in.u32();
      const auto generation = in.u64();
      KJ_REQUIRE(channel.pid == 0 && pid != 0 && in.ok && in.at == message.size() &&
          revision == THREADED_WAL_REVISION && generation == channel.threadedGeneration,
          "threaded WAL readiness mismatch", revision, generation);
      std::string ready;
      putU8(ready, TO_READY);
      putU32(ready, THREADED_WAL_REVISION);
      putU64(ready, generation);
      sendToChannel(channel, std::move(ready));
      channel.pid = pid;
      log("process-attached", "\"processId\":" + quote(channel.processId) + ",\"pid\":" + std::to_string(channel.pid));
      return;
    }
    case FROM_FRAMES: {
      LogRecord record;
      const auto request = in.u64();
      const auto key = in.text();
      if (!isCurrentOpen(key)) {
        answer(channel, request, ACK_UNAVAILABLE);
        return;
      }
      readShippedFrames(in, record);
      if (!in.ok || record.key() != key) {
        log("message-refused", "\"processId\":" + quote(channel.processId) + ",\"reason\":\"frames do not read as a message\"");
        answer(channel, request, ACK_UNAVAILABLE);
        return;
      }
      record.kind = LogRecordKind::FRAMES;
      channel.frames += record.frames;
      channel.bytes += record.frameBytes.size();
      takeRecord(channel, std::move(record), request);
      return;
    }
    case FROM_OPEN: {
      const auto key = in.text();
      const auto objectName = in.text();
      const auto storageId = in.text();
      const auto facetId = in.u32();
      const auto parentFacetId = in.u32();
      const auto facetName = in.text();
      const auto salt1 = in.u32();
      const auto salt2 = in.u32();
      const auto frames = in.u32();
      const auto walBytes = in.u64();
      const auto databaseBytes = in.u64();
      if (!in.ok) return;
      if (message.size() - in.at >= 16) {
        in.u64();  // child's monotonic time
        const auto localOpenNs = in.u64();
        ++threadedHomeOpenSamples;
        threadedHomeOpenMaxNs = std::max(threadedHomeOpenMaxNs, localOpenNs);
      }
      auto* object = objectOf(objectName);
      KJ_REQUIRE(object != nullptr && object->dispatchedChannel == channel.processId &&
          storageId == object->storageId && key == objectName + "/" + std::to_string(facetId) &&
          !channel.openFacets.contains(key), "threaded WAL open does not match dispatch");
      log("root-storage-verified", "\"namespaceId\":" + quote(object->namespaceId) +
            ",\"objectId\":" + quote(object->objectId) + ",\"dataEpoch\":\"" + std::to_string(object->dataEpoch) +
            "\",\"uniqueKey\":" + quote(object->uniqueKey) + ",\"storageId\":" + quote(object->storageId) +
            ",\"reportedStorageId\":" + quote(storageId) + ",\"facetId\":" + std::to_string(facetId));
      object->dispatchPending = 0;
      object->dispatchSent = true;
      ++object->opens;
      auto& facet = object->facets[facetId];
      facet.open = true;facet.processId = channel.processId;
      scheduleIdleCheckpoint(*object);
      facet.openEpoch = object->openEpoch;facet.openGeneration = object->openGeneration;
      channel.openFacets[key] = {{object->openEpoch, object->openGeneration}, openId};
      facet.facetId = facetId;
      facet.parentFacetId = parentFacetId;
      facet.facetName = facetName;
      facet.databaseBytes = databaseBytes;
      sized(*object);
      // Refuse to open a copy with WAL frames the node has never received. This can happen if the process dies
      // after committing a transaction but before sending its frames.
      const bool sameGeneration = facet.salt1 == salt1 && facet.salt2 == salt2;
      const bool past = frames > (sameGeneration ? facet.lastFrame : 0);
      if (past && frames > 0) {
        ++positionMismatches;
        const auto reason = "this machine's copy of the object holds frames the node never confirmed";
        tellBreak(key, std::string("Durable Object storage is unavailable: ") + reason + " (STORAGE_UNAVAILABLE)");
        log("position-mismatch", "\"object\":" + quote(objectName) + ",\"facet\":" + std::to_string(facetId) +
                ",\"frames\":" + std::to_string(frames) + ",\"known\":" + std::to_string(sameGeneration ? facet.lastFrame : 0) +
                ",\"walBytes\":\"" + std::to_string(walBytes) + "\"");
        markRepair(*object, reason);
      } else {
        facet.salt1 = salt1;
        facet.salt2 = salt2;
        facet.lastFrame = frames;
      }
      if (object->state == ObjectState::LOCAL && !object->storageId.empty() && !object->cacheOpen) {
        object->cacheOpen = true;
        if (!writePosition(*object)) {
          object->cacheOpen = false;
          log("open-marker-failed", "\"object\":" + quote(objectName) + ",\"errno\":" + std::to_string(errno));
          const auto reason = "the object open marker could not be written";
          tellBreak(key, std::string("Durable Object storage is unavailable: ") + reason + " (STORAGE_UNAVAILABLE)");
          markRepair(*object, reason);
        }
      }
      const bool fenced = !catalog.active(object->namespaceId) ||
          (facetId == 0 && object->definitionDrainDeadline != kj::none);
      const bool authorized = object->state == ObjectState::LOCAL && !fenced && !epochChanging;
      std::string opened;
      putU8(opened, TO_OPENED);
      putU64(opened, openId);
      putU8(opened, authorized ? ACK_OK : ACK_UNAVAILABLE);
      sendToChannel(channel, std::move(opened));
      if (fenced && facetId == 0) {
        if (const auto deadline = object->definitionDrainDeadline;
            deadline != kj::none && timer.now() >= KJ_ASSERT_NONNULL(deadline)) {
          askCodeUpdateClose(channel, channel.openFacets.at(key), *object);
        } else {
          askClose(channel, openId);
        }
      } else if (channel.draining && facetId == 0) {
        askClose(channel, openId);
      }
      return;
    }
    case FROM_CHECKPOINT: {
      const auto key = in.text();
      if (!isCurrentOpen(key)) return;
      const auto generation = in.u64();
      const auto salt1 = in.u32();
      const auto salt2 = in.u32();
      const auto frames = in.u32();
      in.u32();  // of those, confirmed
      const auto databaseBytes = in.u64();
      if (!in.ok) return;
      if (message.size() - in.at >= 18) {
        in.u64();  // checkpoint start
        const auto tookNs = in.u64();
        in.text();  // checkpoint reason
        const auto bytes = in.u64();
        if (in.ok) {
          ++threadedHomeCheckpointSamples;
          threadedHomeCheckpointMaxNs = std::max(threadedHomeCheckpointMaxNs, tookNs);
          threadedHomeCheckpointMaxWalBytes = std::max(threadedHomeCheckpointMaxWalBytes, bytes);
        }
      }
      ++checkpoints;
      const auto split = key.rfind('/');
      if (split == std::string::npos) return;
      const auto objectName = key.substr(0, split);
      const auto facetId = uint32_t(decimal(key.substr(split + 1)));
      auto* object = objectOf(objectName);
      if (object == nullptr) return;
      auto& facet = object->facets[facetId];
      const auto known = facet.loggedGeneration == generation && facet.loggedSalt1 == salt1 && facet.loggedSalt2 == salt2
          ? facet.loggedFrame : 0;
      facet.checkpointGeneration = generation;facet.checkpointFrames = frames;
      facet.checkpointSalt1 = salt1;facet.checkpointSalt2 = salt2;
      facet.checkpointSafe = frames <= known;
      if (!facet.checkpointSafe) {
        ++positionMismatches;
        log("checkpoint-unlogged-frames", "\"object\":" + quote(objectName) + ",\"facet\":" + std::to_string(facetId) +
            ",\"frames\":" + std::to_string(frames) + ",\"logged\":" + std::to_string(known));
        markRepair(*object, "the database checkpoint contains frames absent from the daemon log");
        return;
      }
      facet.databaseBytes = databaseBytes;
      // The database file now holds every transaction of the generation that was checkpointed, so a snapshot taken
      // from here needs only the records after that one.
      facet.checkpointedSeq = facet.lastSeq;
      facet.lastFrame = 0;
      facet.salt1 = 0;
      facet.salt2 = 0;
      facet.generation = generation;
      sized(*object);
      const auto bytes = object->bytes;
      // A checkpoint can cover submitted frames while their append is still
      // queued. Keep that position in memory until the log has the frames.
      if (facet.loggedNodeEpoch != nodeEpoch || facet.loggedSeq <= appendedSeq) writePosition(*object);
      log("checkpoint", "\"object\":" + quote(objectName) + ",\"facet\":" + std::to_string(facetId) + ",\"frames\":" +
              std::to_string(frames) + ",\"databaseBytes\":\"" + std::to_string(databaseBytes) + "\"");
      return;
    }
    case FROM_RESET: {
      LogRecord record;
      if (!isCurrentOpen(in.text())) return;  // the key, which the fields below give again
      record.objectName = in.text();
      record.storageId = in.text();
      record.facetId = in.u32();
      record.parentFacetId = in.u32();
      record.facetName = in.text();
      if (!in.ok) return;
      record.kind = LogRecordKind::RESET;
      auto* object = objectOf(record.objectName);
      if (object != nullptr && record.storageId != object->storageId) {
        log("record-refused", "\"object\":" + quote(record.objectName) + ",\"reason\":\"storage identity mismatch\"");
        return;
      }
      if (object != nullptr) {
        auto& facet = object->facets[record.facetId];
        facet.lastFrame = 0;
        facet.salt1 = 0;
        facet.salt2 = 0;
        facet.checkpointedSeq = 0;
        facet.txn = 0;
      }
      takeRecord(channel, std::move(record), 0);
      return;
    }
    case FROM_DELETED:
    case FROM_CLOSED: {
      const auto key = in.text();
      if (!in.ok) return;
      const auto split = key.rfind('/');
      if (split == std::string::npos) return;
      const auto objectName = key.substr(0, split);
      const auto facetId = uint32_t(decimal(key.substr(split + 1)));
      if (type == FROM_CLOSED) {
        in.u64();  // when the process closed it, by its monotonic clock
        const auto databaseBytes = in.u64();
        if (!in.ok || in.at != message.size()) return;
        auto* object = objectOf(objectName);
        if (object == nullptr) return;
        const auto association = channel.openFacets.find(key);
        if (association == channel.openFacets.end()) return;
        if (association->second.id != openId) return;
        const auto generation = association->second.position;
        channel.openFacets.erase(association);
        channel.closeAsked.erase(openId);
        checkDrained(channel);
        auto& facet = object->facets[facetId];
        if (generation != std::make_pair(object->openEpoch, object->openGeneration) ||
            facet.processId != channel.processId || facet.openEpoch != generation.first ||
            facet.openGeneration != generation.second) return;
        facet.open = false;
        dirtyCacheSizes.insert(object->objectName);
        // The size as the instance left it: a small object may never checkpoint, and the tenant's storage and the
        // object's own limit are judged on this.
        if (in.ok && databaseBytes) {
          facet.databaseBytes = databaseBytes;
          sized(*object);
        }
        maybeCloseMarker(*object);
        return;
      }
      auto* object = objectOf(objectName);
      if (object == nullptr) return;
      const auto prefix = objectName + "/";
      auto sender = channel.openFacets.lower_bound(prefix);
      for (; sender != channel.openFacets.end() && sender->first.starts_with(prefix); ++sender) {
        if (sender->second.id == openId) break;
      }
      if (sender == channel.openFacets.end() || !sender->first.starts_with(prefix)) return;
      LogRecord record;
      record.kind = LogRecordKind::DELETED;
      record.objectName = objectName;
      record.storageId = object->storageId;
      record.facetId = facetId;
      takeRecord(channel, std::move(record), 0);
      return;
    }
    case FROM_ALARM: {
      if (!isCurrentOpen(in.text())) return;  // the key, which the fields below give again
      const auto objectName = in.text();
      const auto facetId = in.u32();
      const auto set = in.u8();
      const auto atUnixMs = in.u64();
      if (!in.ok) return;
      alarmReported(objectName, facetId, set ? atUnixMs : 0);
      return;
    }
    case FROM_ACTOR_RESET: {
      const auto objectName = in.text();
      const auto code = in.text();
      if (!in.ok || in.at != message.size() ||
          !isCurrentOpen(objectName + "/0")) return;
      const auto* object = objectOf(objectName);
      if (object == nullptr || object->dispatchedChannel != channel.processId || !actorResetHook) return;
      actorResetHook(identityOf(*object), code);
      return;
    }
    case FROM_GAVE_UP: {
      in.u64();  // the request the process gave up on
      const auto key = in.text();
      if (!in.ok || !isCurrentOpen(key)) return;
      const auto split = key.rfind('/');
      if (split == std::string::npos) return;
      const auto objectName = key.substr(0, split);
      auto* object = objectOf(objectName);
      ++confirmFailures;
      log("confirm-timeout", "\"object\":" + quote(objectName) + ",\"processId\":" + quote(channel.processId));
      if (object != nullptr) {
        isolate(key, 0, "the write was not confirmed within durableObjects.confirmTimeoutMs");
        markRepair(*object, "a write of this object was not confirmed");
      }
      return;
    }
    default:
      log("message-unknown", "\"processId\":" + quote(channel.processId) + ",\"type\":" + std::to_string(type));
      return;
  }
}

DurableLog::Object* DurableLog::objectOf(const std::string& objectName) {
  auto found = objects.find(objectName);
  return found == objects.end() ? nullptr : &found->second;
}

DurableLog::ObjectIdentity DurableLog::identityOf(const Object& object) {
  return {object.namespaceId, object.objectId, object.tenant, object.dataEpoch, object.shardEpoch, object.shard};
}

void DurableLog::setState(Object& object, ObjectState state) {
  const bool wasLocal = std::exchange(object.state, state) == ObjectState::LOCAL;
  if (wasLocal != (state == ObjectState::LOCAL) && objectLocalHook) objectLocalHook(identityOf(object), !wasLocal);
}

kj::Promise<void> DurableLog::waitForLogWrites() {
  if (!logWriting && pendingLogAppends.empty() && !logFlushRequested) return kj::READY_NOW;
  if (!logDrained) {
    auto pair = kj::newPromiseAndFulfiller<void>();
    logDrained.emplace(pair.promise.fork());
    logDrainFulfiller = kj::mv(pair.fulfiller);
  }
  return logDrained->addBranch();
}

void DurableLog::driveLogWrites() {
  if (logWriting) return;
  if (!recoveryWriteFailed && !logAppendFailed && logWorker &&
      (!pendingLogAppends.empty() || logFlushRequested)) {
    const bool flush = std::exchange(logFlushRequested, false) ||
        std::any_of(pendingLogAppends.begin(), pendingLogAppends.end(), [](const auto& append) { return append.flush; });
    logWriting = true;
    tasks.add(writeLogBatch(std::exchange(pendingLogAppends, {}), flush));
    return;
  }
  pendingLogAppends.clear();
  logFlushRequested = false;
  if (logDrained) {
    logDrainFulfiller->fulfill();
    logDrainFulfiller = nullptr;
    logDrained.reset();
  }
}

std::filesystem::path DurableLog::ownerWalPath(uint64_t epoch) const {
  return logDirectory() / (wide(epoch) + ".log");
}

DurableLog::OwnerWalPart DurableLog::locateOwnerWalPart(TransactionPart part, uint64_t offset,
    uint64_t device, uint64_t inode, std::string_view bytes) {
  return OwnerWalPart{part, offset, device, inode, uint32_t(bytes.size()), sha256Hex(bytes),
      peerAppendChunkChecksums(bytes)};
}

std::string DurableLog::readOwnerWalPart(const std::filesystem::path& path, const OwnerWalPart& part,
    std::optional<uint32_t> chunkOffset) {
  const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
  if (fd < 0) failStorage("the owner append log cannot be opened");
  const auto close = kj::defer([fd]() { ::close(fd); });
  struct stat file;
  requireStorage(::fstat(fd, &file) == 0 && S_ISREG(file.st_mode) && file.st_size >= 0 &&
      uint64_t(file.st_dev) == part.device && uint64_t(file.st_ino) == part.inode &&
      uint64_t(file.st_size) >= part.offset && uint64_t(file.st_size) - part.offset >= uint64_t(part.size) + 4,
      "the owner append log no longer contains the indexed WAL frame");
  auto readExact = [&](char* bytes, size_t size, uint64_t at) {
    while (size != 0) {
      const auto n = ::pread(fd, bytes, size, off_t(part.offset + at));
      if (n < 0 && errno == EINTR) continue;
      if (n <= 0) failStorage("the owner WAL frame could not be read completely");
      bytes += n;
      size -= size_t(n);
      at += size_t(n);
    }
  };
  auto checkLength = [&](const char* prefix) {
    uint32_t length = 0;
    for (size_t i = 0; i < 4; ++i) length |= uint32_t(uint8_t(prefix[i])) << (8 * i);
    requireStorage(length == part.size, "the owner WAL frame has a different length");
  };
  if (chunkOffset) {
    const auto at = *chunkOffset;
    const auto framedSize = uint64_t(part.size) + 4;
    KJ_REQUIRE(at % APPEND_CHUNK_BYTES == 0 && at < framedSize, "invalid owner WAL chunk offset");
    std::string chunk(std::min<uint64_t>(framedSize - at, APPEND_CHUNK_BYTES), '\0');
    readExact(chunk.data(), chunk.size(), at);
    if (at == 0) checkLength(chunk.data());
    requireStorage(crc32c(std::string_view(chunk).substr(at == 0 ? 4 : 0)) == part.chunks.at(at / APPEND_CHUNK_BYTES),
        "the owner WAL frame chunk changed after append");
    return chunk;
  }
  char prefix[4];
  readExact(prefix, sizeof(prefix), 0);
  checkLength(prefix);
  std::string bytes(part.size, '\0');
  readExact(bytes.data(), bytes.size(), sizeof(prefix));
  requireStorage(sha256Hex(bytes) == part.digest, "the owner WAL frame changed after append");
  return bytes;
}

kj::Promise<std::string> DurableLog::pageOwnerWalPart(uint64_t epoch, OwnerWalPart part,
    std::optional<uint32_t> chunkOffset) {
  if (!ownerWalReader) ownerWalReader = std::make_unique<FileWorker>();
  auto bytes = co_await ownerWalReader->submit([path = ownerWalPath(epoch), part = std::move(part), chunkOffset](int&) {
    return readOwnerWalPart(path, part, chunkOffset);
  });
  noteOwnerWalRead(bytes.size());
  co_return std::move(bytes);
}

void DurableLog::noteOwnerWalRead(size_t bytes) {
  ++ownerWalReads;
  ownerWalReadBytes += bytes;
  largestOwnerWalRead = std::max<uint64_t>(largestOwnerWalRead, bytes);
}

kj::Promise<TransactionRecord> DurableLog::pageOwnerTailRecord(OwnerTailRead read) {
  if (!ownerWalReader) ownerWalReader = std::make_unique<FileWorker>();
  const auto size = read.part.size;
  const auto path = ownerWalPath(std::get<0>(read.position));
  auto record = co_await ownerWalReader->submit(
      [path, read = std::move(read), hook = ownerTailReadHookForTest](int&) {
    if (hook) hook();
    const auto bytes = readOwnerWalPart(path, read.part, {});
    auto decoded = decodeTransactionRecord(bytes);
    requireStorage(decoded && decoded->part && std::make_tuple(decoded->record.nodeEpoch, decoded->record.nodeSeq,
        decoded->record.shardEpoch) == read.position, "an indexed owner tail record has the wrong position");
    return std::move(*decoded);
  });
  noteOwnerWalRead(size);
  co_return std::move(record);
}

kj::Promise<void> DurableLog::writeLogBatch(std::vector<LogAppend> batch, bool flush) {
  const auto before = appendedSeq;
  auto through = appendedSeq;
  for (const auto& append : batch) {
    if (append.sequence) through = append.sequence;
  }
  struct Outcome {
    int error = 0;
    size_t partialBytes = 0;
    bool flushFailed = false;
    std::optional<uint64_t> testDelayMs;
    std::vector<std::pair<uint64_t, OwnerWalPart>> parts;
  };
  const auto epoch = nodeEpoch;
  auto outcome = co_await logWorker->submit(
      [batch = std::move(batch), flush, epoch, limit = recordLimitBytes(settings.config), trigger = slowFlushForTest](int& fd) {
    auto fail = [&](int error, size_t partialBytes, bool flushFailed) {
      if (fd >= 0) ::close(std::exchange(fd, -1));
      return Outcome{error, partialBytes, flushFailed, std::nullopt, {}};
    };
    if (fd < 0) return fail(EBADF, 0, false);
    Outcome result;
    struct stat file{};
    const bool indexing = std::any_of(batch.begin(), batch.end(), [](const LogAppend& append) {
      return append.sequence && isTransactionPart(*append.encoded);
    });
    uint64_t offset = 0;
    if (indexing) {
      if (::fstat(fd, &file) != 0) return fail(errno, 0, false);
      if (!S_ISREG(file.st_mode) || file.st_size < 0) return fail(EINVAL, 0, false);
      offset = uint64_t(file.st_size);
    }
    for (const auto& append : batch) {
      const auto& encoded = *append.encoded;
      if (append.sequence && isTransactionPart(encoded)) {
        // A rejected frame leaves the batch without a complete append prefix through its last sequence.
        if (encoded.size() > limit) return fail(EFBIG, 0, false);
        const auto metadata = decodeTransactionMetadata(encoded);
        if (!metadata || !metadata->part || metadata->record.nodeEpoch != epoch ||
            metadata->record.nodeSeq != append.sequence) return fail(EINVAL, 0, false);
        result.parts.emplace_back(append.sequence,
            locateOwnerWalPart(*metadata->part, offset, uint64_t(file.st_dev), uint64_t(file.st_ino), encoded));
      }
      unsigned char length[4];
      for (unsigned i = 0; i < sizeof(length); ++i) length[i] = uint8_t(encoded.size() >> (8 * i));
      // Retry short writes without ever letting a subsequent record follow an
      // incomplete frame. The prefix and payload share a single normal write.
      iovec parts[] = {{length, sizeof(length)}, {const_cast<char*>(encoded.data()), encoded.size()}};
      unsigned part = 0;
      size_t done = 0;
      while (part < 2) {
        const auto written = ::writev(fd, parts + part, 2 - part);
        if (written < 0 && errno == EINTR) continue;
        if (written <= 0) return fail(written < 0 ? errno : EIO, done, false);
        done += size_t(written);
        auto remaining = size_t(written);
        while (part < 2 && remaining >= parts[part].iov_len) remaining -= parts[part++].iov_len;
        if (part < 2) {
          parts[part].iov_base = static_cast<char*>(parts[part].iov_base) + remaining;
          parts[part].iov_len -= remaining;
        }
      }
      offset += sizeof(length) + encoded.size();
    }
    if (!flush) return result;
    if (!syncFile(fd)) return fail(errno, 0, true);
    if (!trigger.empty()) {
      std::error_code code;
      if (std::filesystem::exists(trigger, code)) {
        try {
          const auto text = readFile(trigger);
          std::filesystem::remove(trigger, code);
          const auto ms = std::strtoull(text.c_str(), nullptr, 10);
          result.testDelayMs = ms;
          std::this_thread::sleep_for(std::chrono::milliseconds(std::min<uint64_t>(ms, 60000)));
        } catch (const kj::Exception&) {}
      }
    }
    return result;
  }).catch_([](kj::Exception&&) { return Outcome{EIO, 0, false, std::nullopt, {}}; });
  // Run the event-loop work before releasing the batch slot. A callback
  // failure still has to let the next batch and drain waiters make progress.
  auto completionError = kj::runCatchingExceptions([&]() {
    if (outcome.testDelayMs) log("slow-flush-for-test", "\"ms\":" + std::to_string(*outcome.testDelayMs));
    if (outcome.error) {
      log(outcome.flushFailed ? "log-flush-failed" : "log-write-failed",
          "\"errno\":" + std::to_string(outcome.error) + ",\"partialBytes\":\"" +
          std::to_string(outcome.partialBytes) + "\"");
      failLogWrites(outcome.flushFailed ? "the local log could not be flushed" : "the node's append log could not accept this write");
    } else {
      for (auto& [sequence, part] : outcome.parts) {
        auto record = records.find(sequence);
        if (record == records.end()) continue;
        const auto size = part.size;
        ownerWalParts.insert_or_assign(std::make_pair(epoch, sequence), std::move(part));
        pagedRecordBytes += size;
        record->second.reset();
      }
      appendedSeq = through;
      if (flush) {
        flushedSeq = through;
        // Requests made while this flush was in flight only cover sequences
        // the event loop already saw appended. This flush covers them all.
        logFlushRequested = false;
      }
      if (!epochChanging && !stopped && !recoveryWriteFailed) {
        checkConfirmations();
        if (!recoveryWriteFailed) sendAppendedRecords(before, through);
      }
    }
  });
  logWriting = false;
  driveLogWrites();
  KJ_IF_SOME(error, completionError) { kj::throwRecoverableException(kj::mv(error)); }
}

void DurableLog::failLogWrites(const std::string& reason) {
  logAppendFailed = true;
  std::set<std::string> names;
  for (const auto& [sequence, flight] : inFlight) {
    if (auto record = parsed.find(sequence); record != parsed.end()) names.insert(hostNameOf(record->second));
  }
  confirmFailures += inFlight.size();
  for (const auto& name : names)
    if (auto* object = objectOf(name)) markRepair(*object, reason);
}

uint64_t DurableLog::recordLimitBytes(const DurableLogConfig& config) {
  // The local FD uses UInt32 lengths. The fragment cap and peer RPC reader
  // are tighter bounds.
  const auto rawLimit = std::min({uint64_t(capnp::ReaderOptions().traversalLimitInWords * sizeof(capnp::word)),
      uint64_t(RECORD_BYTES_LIMIT), config.peerBufferBytes, uint64_t(UINT32_MAX)});
  return rawLimit > TAIL_RPC_HEADROOM_BYTES ? rawLimit - TAIL_RPC_HEADROOM_BYTES : 0;
}

uint64_t DurableLog::sqlWalFrameLimitBytes(const DurableLogConfig& config, const RootStorageRef& storage) {
  // takeRecord() encodes the canonical object identity, with an empty root facet
  // name. Reserve the WAL generation header that can accompany the first commit.
  LogRecord root;
  root.objectName = storage.namespaceId + "/" + storage.objectId;
  root.storageId = storage.storageId;
  root.header.resize(32);
  const auto overhead = encodedLogRecordSize(root);
  const auto limit = recordLimitBytes(config);
  KJ_REQUIRE(limit > overhead, "the recoverable record limit cannot fit a SQL WAL record");
  return limit - overhead;
}

// Append the record to the local log and send it to the object's shard peers. Confirmation waits for peer
// acknowledgments or, if no peers were selected, a local log flush. It can complete before segment upload.
void DurableLog::takeRecord(Channel& channel, LogRecord&& record, uint64_t request) {
  if (stopped || recoveryWriteFailed || (startupAttempted && !startupReady)) {
    if (request) answer(channel, request, ACK_UNAVAILABLE);
    return;
  }
  // The durable process names the root by its namespace/object/data-epoch identity; the history is the
  // object's, whichever copy of its files the frames came from.
  auto* object = objectOf(record.objectName);
  if (object != nullptr && record.storageId != object->storageId) {
    log("record-refused", "\"object\":" + quote(record.objectName) + ",\"reason\":\"storage identity mismatch\"");
    if (request) answer(channel, request, ACK_UNAVAILABLE);
    return;
  }
  if (object != nullptr) {
    record.dataEpoch = object->dataEpoch;
    record.objectName = object->namespaceId + "/" + object->objectId;
  }
  if (object == nullptr) {
    log("record-refused", "\"object\":" + quote(record.objectName) + ",\"reason\":\"this node does not serve it\"");
    if (request) answer(channel, request, ACK_UNAVAILABLE);
    return;
  }
  if (ownerFenced(object->namespaceId, object->shard, object->shardEpoch)) {
    if (request) answer(channel, request, ACK_UNAVAILABLE);
    return;
  }
  if (epochChanging) {
    markRepair(*object, "the node's log epoch changed before this write could be appended");
    if (request) answer(channel, request, ACK_UNAVAILABLE);
    return;
  }
  // The final WAL commit frame names the size after the transaction. An over-limit database may still delete
  // data or reuse its existing pages; RESET and DROP also reduce storage. Never infer this from the SQL text.
  const auto heldFacet = object->facets.find(record.facetId);
  bool nonGrowing = record.kind == LogRecordKind::RESET || record.kind == LogRecordKind::DELETED;
  if (record.kind == LogRecordKind::FRAMES && record.frames && record.pageSize &&
      record.frameBytes.size() == uint64_t(record.frames) * (24 + uint64_t(record.pageSize)) &&
      heldFacet != object->facets.end()) {
    const auto* last = reinterpret_cast<const unsigned char*>(record.frameBytes.data()) +
        uint64_t(record.frames - 1) * (24 + uint64_t(record.pageSize));
    const auto pages = beU32(last + 4);
    nonGrowing = pages != 0 && uint64_t(pages) * record.pageSize <= heldFacet->second.databaseBytes;
  }
  if (object->overLimit && !nonGrowing) {
    ++overLimitAnswers;
    if (request) answer(channel, request, ACK_TOO_LARGE);
    markRepair(*object, "a growing write exceeded the object size limit");
    return;
  }
  // The tenant's durableObjectBytes quota: only the write is refused, and only while the tenant is over it. What the
  // tenant holds is what the nodes published of their own objects (every hour), so this is approximate by design --
  // it bounds the storage, it does not account for it.
  if (!object->tenant.empty()) {
    const auto quota = catalog.quotaBytes(object->tenant);
    if (quota && tenantBytes(object->tenant) > quota && !nonGrowing) {
      ++quotaRefusals;
      log("quota-exceeded", "\"tenant\":" + quote(object->tenant) + ",\"bytes\":\"" +
              std::to_string(tenantBytes(object->tenant)) + "\",\"quota\":\"" + std::to_string(quota) + "\"");
      if (request) answer(channel, request, ACK_QUOTA);
      markRepair(*object, "a growing write exceeded the tenant storage quota");
      return;
    }
  }
  if (object->state != ObjectState::LOCAL) {
    log("record-refused", "\"object\":" + quote(record.objectName) + ",\"reason\":" + quote(object->repairReason.empty()
            ? std::string("the object is being rebuilt") : object->repairReason));
    if (request) answer(channel, request, ACK_UNAVAILABLE);
    return;
  }
  // A record of an epoch whose lease is gone is refused before it enters the log (one that waits for a heartbeat
  // in flight is taken; its confirmation waits). The same reading times the confirmation.
  const auto judgment = judgeLease();
  if (judgment.verdict == LeaseTracker::Verdict::EXPIRED || judgment.verdict == LeaseTracker::Verdict::NOT_HELD) {
    ++leaseRefusals;
    if (request) answer(channel, request, ACK_UNAVAILABLE);
    loseLease(judgment);
    return;
  }
  const auto takenAtMs = judgment.atMs;
  record.nodeSeq = nextSeq + 1;
  record.nodeEpoch = nodeEpoch;
  record.shard = object->shard;
  record.shardEpoch = object->shardEpoch;
  record.txn = heldFacet == object->facets.end() ? 1 : heldFacet->second.txn + 1;
  auto encoded = encodeLogRecord(record);
  const auto limit = recordLimitBytes(settings.config);
  if (encoded.size() > limit) {
    ++recordLimitRefusals;
    const std::string reason = "the encoded WAL record exceeds the recoverable record limit";
    log("record-limit-refused", "\"object\":" + quote(object->objectName) + ",\"bytes\":\"" +
        std::to_string(encoded.size()) + "\",\"limitBytes\":\"" + std::to_string(limit) +
        "\",\"code\":\"STORAGE_UNAVAILABLE\"");
    if (request) answer(channel, request, ACK_UNAVAILABLE);
    // It never entered the log or any peer. Isolate any other pending frames of
    // this facet, then discard the refused local commit via the existing repair.
    isolate(record.shipperKey(), 0, reason);
    markRepair(*object, reason);
    return;
  }
  if (!logWorker || logAppendFailed) {
    ++confirmFailures;
    // As with an append error, the WAL already contains this unlogged commit.
    markRepair(*object, "the node's append log could not accept this write");
    if (request) answer(channel, request, ACK_UNAVAILABLE);
    return;
  }
  auto& facet = object->facets[record.facetId];
  facet.facetId = record.facetId;
  if (!record.facetName.empty()) {
    facet.parentFacetId = record.parentFacetId;
    facet.facetName = record.facetName;
  }
  facet.open = true;
  dirtyCacheSizes.insert(object->objectName);
  scheduleIdleCheckpoint(*object);
  MemoryWatermark::noteDaemonAppend();
  ++nextSeq;
  auto& localEpoch = predecessorLogs[nodeEpoch];
  localEpoch.maxSeq = std::max(localEpoch.maxSeq, record.nodeSeq);
  localEpoch.objects.insert(object->objectName);
  localEpoch.objectEpochs[object->objectName] = std::max(localEpoch.objectEpochs[object->objectName], record.shardEpoch);
  localEpoch.shards.emplace(object->namespaceId, object->shard);
  if (record.kind == LogRecordKind::FRAMES) {
    facet.txn += record.commits;
    facet.lastFrame = record.firstFrame + record.frames - 1;
    facet.salt1 = record.salt1;
    facet.salt2 = record.salt2;
    facet.generation = record.generation;
    facet.loggedNodeEpoch = nodeEpoch;facet.loggedSeq = record.nodeSeq;
    facet.loggedGeneration = record.generation;facet.loggedSalt1 = record.salt1;facet.loggedSalt2 = record.salt2;
    facet.loggedFrame = facet.lastFrame;facet.loggedPageSize = record.pageSize;
    framesTaken += record.frames;
  }
  facet.lastSeq = record.nodeSeq;
  facet.deleted = record.kind == LogRecordKind::DELETED;
  if (facet.deleted && facetDeletedHook) facetDeletedHook(identityOf(*object), record.facetId);
  ++recordsTaken;
  bytesTaken += encoded.size();
  recordBytes += encoded.size();
  object->sinceSnapshotBytes += encoded.size();
  const auto bytes = encoded.size();
  auto payload = std::make_shared<const std::string>(std::move(encoded));
  records.emplace(record.nodeSeq, payload);
  // The frames live in `records` alone: what is kept beside them is the record without its bytes, for the segments'
  // index and for the answers (a rebuild decodes the ones it needs).
  {
    // Drop payload capacity as well as size before retaining metadata.
    std::string().swap(record.frameBytes);
    std::string().swap(record.header);
    rememberParsedRecord(record);
  }
  InFlight flight;
  flight.nodeSeq = record.nodeSeq;
  flight.request = request;
  flight.processId = channel.processId;
  flight.objectKey = record.key();
  flight.shipperKey = record.shipperKey();
  flight.sentAtMs = takenAtMs;
  flight.bytes = bytes;
  flight.endsAtFrame = record.kind == LogRecordKind::FRAMES ? record.firstFrame + record.frames - 1 : 0;
  flight.generation = record.generation;
  flight.peers = peersOf(object->namespaceId, object->shard);
  pendingLogAppends.push_back({std::move(payload), record.nodeSeq, flight.peers.empty()});
  inFlight.emplace(record.nodeSeq, std::move(flight));
  driveLogWrites();
}

void DurableLog::sendAppendedRecords(uint64_t from, uint64_t through) {
  if (from == through) return;
  drivePeers();
  for (auto it = inFlight.upper_bound(from); it != inFlight.end() && it->first <= through; ++it) {
    const auto& [sequence, flight] = *it;
    if (isolated.contains(sequence)) continue;
    for (const auto& id : flight.peers) {
      auto found = peers.find(id);
      // A newly opened session takes the entire backlog. An already usable one takes only this record.
      if (found != peers.end() && !found->second.connecting && found->second.sink != kj::none &&
          currentPeer(id, found->second.session) != nullptr && found->second.sentSeq < sequence) {
        sendRecord(found->second, sequence, records.at(sequence));
      }
    }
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

// The peers of one shard: the first entries after it on the member ring -- the same order on every node, so a new
// owner knows whom to ask for the tail of the previous owner's log.
std::vector<std::string> DurableLog::peersOf(const std::string& namespaceId, uint32_t shard) const {
  std::vector<std::string> ids;
  for (const auto& [id, member] : membership.members) {
    if (id == settings.nodeId || member.state == "draining" || member.durableProcesses == 0) continue;
    ids.push_back(id);
  }
  if (ids.empty()) return {};
  auto order = rendezvousOrder(namespaceId + "/" + std::to_string(shard), ids);
  const auto want = std::min(size_t(settings.config.peers), order.size());
  order.resize(want);
  return order;
}

void DurableLog::sendOne(PeerStream& peer, uint64_t sequence, const std::string& encoded) {
  // One record goes in pieces of at most APPEND_CHUNK_BYTES, in order on the same stream; the peer takes it whole at
  // the piece that is not partial.
  const auto framed = frameRecords({encoded});
  const bool multipart = isTransactionPart(encoded);
  size_t at = 0;
  while (framed.size() - at > APPEND_CHUNK_BYTES) {
    peer.queue.push_back(Queued{sequence, framed.substr(at, APPEND_CHUNK_BYTES), true, uint32_t(at), multipart});
    peer.queuedBytes += APPEND_CHUNK_BYTES;
    at += APPEND_CHUNK_BYTES;
  }
  peer.queue.push_back(Queued{sequence, framed.substr(at), false, uint32_t(at), multipart});
  peer.queuedBytes += framed.size() - at;
  pumpPeer(peer);
}

void DurableLog::sendRecord(PeerStream& peer, uint64_t sequence, const std::shared_ptr<const std::string>& encoded) {
  if (encoded) {
    sendOne(peer, sequence, *encoded);
    return;
  }
  peer.queue.push_back(Queued{sequence, {}, false, 0, true, true});
  pumpPeer(peer);
}

kj::Promise<void> DurableLog::sendOwnerWalChunk(std::string nodeId, uint64_t session, uint64_t sequence,
    uint32_t offset) {
  const auto epoch = nodeEpoch;
  const auto frame = ownerWalParts.find({epoch, sequence});
  if (frame == ownerWalParts.end()) co_return;
  const auto framedSize = uint64_t(frame->second.size) + 4;
  try {
    auto bytes = co_await pageOwnerWalPart(epoch, frame->second, offset);
    auto* peer = currentPeer(nodeId, session);
    if (peer == nullptr) co_return;
    peer->readingOwnerLog = false;
    if (!ownerWalParts.contains({epoch, sequence}) || isolated.contains(sequence)) {
      peer->queue.pop_front();
    } else {
      const auto next = offset + uint32_t(bytes.size());
      const bool partial = next < framedSize;
      if (partial) peer->queue.front().recordOffset = next;
      else peer->queue.pop_front();
      peer->queuedBytes += bytes.size();
      peer->queue.push_front(Queued{sequence, std::move(bytes), partial, offset, true});
    }
    pumpPeer(*peer);
  } catch (const kj::Exception& error) {
    auto* peer = currentPeer(nodeId, session);
    if (peer == nullptr) co_return;
    retirePeer(*peer);
    peer->lastRefusal = error.getDescription().cStr();
    log("owner-wal-resend-failed", "\"peer\":" + quote(nodeId) + ",\"sequence\":\"" + std::to_string(sequence) +
        "\",\"error\":" + quote(peer->lastRefusal));
  }
}

// A session is tied to both ends' identities. Membership can change between a send and its continuation,
// before the background loop observes it, so every continuation checks the live view as well as its token.
std::string DurableLog::peerIdentity(const std::string& nodeId) const {
  auto found = membership.members.find(nodeId);
  return found == membership.members.end() ? std::string() : found->second.address + "#" + found->second.epoch;
}

DurableLog::PeerStream* DurableLog::currentPeer(const std::string& nodeId, uint64_t session) {
  auto found = peers.find(nodeId);
  if (stopped || found == peers.end()) return nullptr;
  auto& peer = found->second;
  return peer.session == session && peer.ownerEpoch == nodeEpoch && peer.identity == peerIdentity(nodeId)
      ? &peer : nullptr;
}

void DurableLog::retirePeer(PeerStream& peer) {
  peer.session = ++nextPeerSession;
  peer.sink = kj::none;
  peer.connecting = false;
  peer.broken = true;
  peer.readingOwnerLog = false;
  peer.queue.clear();
  peer.appendReplyTail.reset();
  peer.queuedBytes = peer.inFlightBytes = 0;
  peer.firstSeq = peer.ackedSeq = peer.sentSeq = 0;
  peer.refusedSeqs.clear();
  peer.multipartReceipts.clear();
  peer.fullRetries.clear();
}

// One scheduler per peer, independent of business writes. A confirmed but unsealed tail also needs replication
// after a peer restarts. Neither isolated records nor a fully sealed prefix keep retrying an idle connection.
void DurableLog::drivePeers() {
  if (stopped || !nodeEpoch) return;
  for (const auto& [sequence, flight] : inFlight) {
    for (const auto& id : flight.peers) peers[id].nodeId = id;
  }
  const bool backlog = std::any_of(records.begin(), records.end(), [this](const auto& record) {
    return record.first <= appendedSeq && !isolated.contains(record.first);
  });
  const auto now = monotonicTimeMs();
  for (auto& [id, peer] : peers) {
    const auto identity = peerIdentity(id);
    if (peer.ownerEpoch != nodeEpoch || peer.identity != identity) {
      retirePeer(peer);
      peer.identity = identity;
      peer.ownerEpoch = nodeEpoch;
    }
    if (!backlog || identity.empty() || peer.connecting || (!peer.broken && peer.sink != kj::none)) continue;
    if (peer.attemptedAtMs != 0 && now - peer.attemptedAtMs < PEER_RETRY_MS) continue;
    tasks.add(openPeer(id));
  }
}

kj::Promise<void> DurableLog::peerLoop() {
  while (!stopped) {
    if (!cutChannelForTest.empty()) {
      std::error_code error;
      const auto size = std::filesystem::file_size(cutChannelForTest, error);
      if (!error && size > 0 && size <= 128) {
        std::string processId;
        KJ_IF_SOME(readError, kj::runCatchingExceptions([&] { processId = readFile(cutChannelForTest); })) {
          log("channel-test-trigger-read-failed", "\"reason\":" + quote(readError.getDescription().cStr()));
        }
        std::optional<uint32_t> pid;
        auto found = channels.find(processId);
        if (found != channels.end() && found->second.open) {
          auto& channel = found->second;
          channel.reader = nullptr;
          channelEnded(channel, "fixture cut the durable channel");
          channel.writeChain = nullptr;
          channel.stream = nullptr;
          pid = channel.pid;
        } else if (hooks.cutWriterForTest) {
          pid = hooks.cutWriterForTest(processId);
        }
        if (pid) log("channel-cut-for-test", "\"processId\":" + quote(processId) + ",\"pid\":" +
            std::to_string(*pid));
      }
    }
    drivePeers();
    co_await timer.afterDelay(100 * kj::MILLISECONDS);
  }
}

// Sends what the stream's window allows, and again as the answers come back.
void DurableLog::pumpPeer(PeerStream& peer) {
  while (!peer.queue.empty() && peer.inFlightBytes < APPEND_WINDOW_BYTES) {
    if (peer.broken || peer.connecting || peer.sink == kj::none ||
        currentPeer(peer.nodeId, peer.session) == nullptr) return;
    if (peer.queue.front().readFromOwnerLog) {
      if (peer.readingOwnerLog) return;
      const auto& next = peer.queue.front();
      auto& sink = KJ_ASSERT_NONNULL(peer.sink);
      if (!sink->value->usesPersistentAppend() || !sink->value->supportsMultipartAppend()) {
        peer.refusedSeqs.insert(next.sequence);
        peer.queue.pop_front();
        continue;
      }
      const auto page = ownerWalParts.find({nodeEpoch, next.sequence});
      if (isolated.contains(next.sequence) || page == ownerWalParts.end()) {
        peer.queue.pop_front();
        continue;
      }
      const auto size = std::min<uint64_t>(uint64_t(page->second.size) + 4 - next.recordOffset, APPEND_CHUNK_BYTES);
      if (peer.inFlightBytes + size > APPEND_WINDOW_BYTES) return;
      peer.readingOwnerLog = true;
      tasks.add(sendOwnerWalChunk(peer.nodeId, peer.session, next.sequence, next.recordOffset));
      return;
    }
    auto item = std::move(peer.queue.front());
    peer.queue.pop_front();
    const auto size = item.bytes.size();
    const auto sequence = item.sequence;
    const bool partial = item.partial;
    const bool multipart = item.multipart;
    peer.queuedBytes -= std::min(peer.queuedBytes, uint64_t(size));
    if (isolated.contains(item.sequence)) continue;
    auto& sink = KJ_ASSERT_NONNULL(peer.sink);
    const bool persistent = sink->value->usesPersistentAppend();
    if (multipart && (!persistent || !sink->value->supportsMultipartAppend())) {
      peer.refusedSeqs.insert(sequence);
      continue;
    }
    peer.inFlightBytes += size;
    ++peer.appends;
    peer.sentSeq = std::max(peer.sentSeq, item.sequence);
    const auto nodeId = peer.nodeId;
    const auto session = peer.session;
    auto reply = sink->value->append(std::move(item.bytes), item.partial, item.recordOffset);
    if (persistent && peer.appendReplyTail) {
      // An immediate full refusal can overtake an earlier receipt on the wire.
      // Hold the send-window charge until the reply is accounted for in order.
      reply = peer.appendReplyTail->addBranch().then([reply = kj::mv(reply)]() mutable { return kj::mv(reply); });
    }
    auto handled = reply.then([this, nodeId, session, size, sequence, partial, multipart](PeerSink::Accepted accepted) {
      auto* current = currentPeer(nodeId, session);
      if (current == nullptr) return;
      current->inFlightBytes -= std::min(current->inFlightBytes, uint64_t(size));
      if (!accepted.refusal.empty()) {
        ++refusals;
        ++current->refusals;
        current->lastRefusal = accepted.refusal;
        if (accepted.refusal.find("fenced") != std::string::npos) ++fencedRecords;
        if (accepted.refusal.starts_with("fenced:")) checkFencedShard(sequence);
        // A record the peer refused, for any reason, never counts as held there (checkConfirmations) until the
        // peer takes it; a full buffer is tried again on this session after a growing wait.
        current->refusedSeqs.insert(sequence);
        if (accepted.refusal.starts_with("full") && inFlight.contains(sequence) && !isolated.contains(sequence)) {
          auto& retry = current->fullRetries[sequence];
          if (!retry.pending && retry.attempts < FULL_RETRIES) {
            retry.pending = true;
            // Spread out: the records refused together are not all sent again at the same moment.
            const auto step = uint64_t(FULL_RETRY_FIRST_MS) << retry.attempts++;
            const auto waitMs = step + randomBelow(step / 2 + 1);
            tasks.add(timer.afterDelay(waitMs * kj::MILLISECONDS).then([this, nodeId, session, sequence]() {
              retryRefused(nodeId, session, sequence);
            }));
          }
        }
        log("peer-refused", "\"peer\":" + quote(nodeId) + ",\"reason\":" + quote(accepted.refusal) +
            ",\"seq\":\"" + std::to_string(sequence) + "\"");
        pumpPeer(*current);
        return;
      }
      current->lastRefusal.clear();
      current->lastAckMs = monotonicTimeMs();
      const bool newPartReceipt = multipart && !partial && accepted.sequence >= sequence &&
          !isolated.contains(sequence) && current->multipartReceipts.insert(sequence).second;
      // An answer accounts for its own record and those before it -- not for one sent after it whose own answer,
      // possibly a refusal, has not come back yet (the peer's highest sequence can come from an earlier stream). A
      // piece that is not a record's last accounts only for the records before it: the record is held once its last
      // piece is taken.
      onPeerAck(nodeId, std::min(accepted.sequence, partial ? sequence - 1 : sequence));
      if (!partial && !current->refusedSeqs.empty() && current->refusedSeqs.erase(sequence)) {
        current->fullRetries.erase(sequence);
        checkConfirmations();
      } else if (newPartReceipt) {
        checkConfirmations();
      }
      pumpPeer(*current);
    }).catch_([this, nodeId, session](kj::Exception&& error) {
      auto* current = currentPeer(nodeId, session);
      if (current == nullptr) return;
      retirePeer(*current);
      ++peerSwitches;
      log("peer-lost", "\"peer\":" + quote(nodeId) + ",\"session\":\"" + std::to_string(session) +
              "\",\"error\":" + quote(std::string(error.getDescription().cStr())));
    }).attach(sink.addRef());
    if (persistent) {
      peer.appendReplyTail.emplace(handled.fork());
      tasks.add(peer.appendReplyTail->addBranch());
    } else {
      tasks.add(kj::mv(handled));
    }
  }
}

// A peer refused a record as fenced: it knows a newer epoch of the record's shard. That is believed once the object
// store shows the next epoch after the record's (an epoch object is created only by the node that takes the shard),
// and then this node has lost the shard: raising its own floor to that epoch (fenceOwner) refuses the shard's
// pending and later writes at once, closes its objects here and drops it from the shards this node holds, so that
// requests go to the newer owner -- instead of each write waiting for confirmTimeoutMs. Only the fence does this; a
// full buffer or any other refusal does not. The read is shared with the peer floor's (raiseFloor).
void DurableLog::checkFencedShard(uint64_t sequence) {
  const auto record = parsed.find(sequence);
  if (record == parsed.end() || !record->second.shardEpoch) return;
  const auto& name = record->second.objectName;
  const auto namespaceId = name.substr(0, name.find('/'));
  const auto shard = record->second.shard;
  const auto epoch = record->second.shardEpoch;
  if (ownerFenced(namespaceId, shard, epoch)) return;
  ++fencedShardChecks;
  // Counted and logged when the fence comes, whichever read raises it (fenceOwner).
  auto& watched = lostShardChecks[{namespaceId, shard}];
  watched = std::max(watched, epoch);
  // This node already knows a newer epoch (its shards' view, read from the store, can learn it first): no read. The
  // fence is raised on the next turn, not inside the answer's own callback (it replaces the peer sessions).
  if (knownEpoch(namespaceId, shard) > epoch) {
    tasks.add(kj::evalLater([this, namespaceId, shard, epoch]() {
      if (!ownerFenced(namespaceId, shard, epoch))
        fenceOwner(namespaceId, shard, epoch, "a peer refused this node's append as fenced", true);
    }));
    return;
  }
  tasks.add(raiseFloor(namespaceId, shard, epoch + 1, "a peer refused this node's append as fenced"));
}

// A record the peer refused because its buffer was full, sent again on the same session while it still waits.
void DurableLog::retryRefused(const std::string& nodeId, uint64_t session, uint64_t sequence) {
  auto* current = currentPeer(nodeId, session);
  if (current == nullptr) return;
  if (auto retry = current->fullRetries.find(sequence); retry != current->fullRetries.end()) retry->second.pending = false;
  const auto record = records.find(sequence);
  if (!current->refusedSeqs.contains(sequence) || isolated.contains(sequence) || !inFlight.contains(sequence) ||
      record == records.end()) return;
  ++fullRetriesSent;
  sendRecord(*current, sequence, record->second);
}

// The open floor is captured before awaiting the connection. If sealing moves it meanwhile, discard this
// attempt and reopen at the new floor; assigning a newer floor to the old request would misdescribe its backlog.
kj::Promise<void> DurableLog::openPeer(std::string nodeId) {
  uint64_t session;
  const auto firstSeq = sealedSeq + 1;
  const auto ownerEpoch = nodeEpoch;
  {
    auto& peer = peers[nodeId];
    if (stopped || peer.connecting) co_return;
    retirePeer(peer);
    peer.nodeId = nodeId;
    peer.ownerEpoch = ownerEpoch;
    peer.identity = peerIdentity(nodeId);
    peer.connecting = true;
    peer.broken = false;
    peer.attemptedAtMs = peer.openedAtMs = monotonicTimeMs();
    session = peer.session;
  }
  try {
    auto sink = co_await timer.timeoutAfter(PEER_RETRY_MS * kj::MILLISECONDS,
        hooks.openStream(nodeId, ownerEpoch, firstSeq));
    if (currentPeer(nodeId, session) == nullptr) co_return;
    // Isolation can advance during DROP as well. No append is dispatched until the current exclusions are held.
    std::set<uint64_t> dropped;
    while (dropped != isolated) {
      dropped = isolated;
      co_await timer.timeoutAfter(PEER_RETRY_MS * kj::MILLISECONDS,
          sink->drop(std::vector<uint64_t>(dropped.begin(), dropped.end())));
      if (currentPeer(nodeId, session) == nullptr) co_return;
    }
    auto* entry = currentPeer(nodeId, session);
    if (entry == nullptr) co_return;
    if (firstSeq != sealedSeq + 1) {
      retirePeer(*entry);
      co_return;
    }
    entry->sink = kj::rc<PeerStream::Sink>(kj::mv(sink));
    entry->firstSeq = firstSeq;
    entry->connecting = false;
    log("peer-opened", "\"peer\":" + quote(nodeId) + ",\"session\":\"" + std::to_string(session) +
            "\",\"receiver\":" + quote(entry->identity) + ",\"firstSeq\":\"" + std::to_string(firstSeq) + "\"");
    for (const auto& [sequence, encoded] : records) {
      if (sequence > appendedSeq) break;
      if (sequence < firstSeq || isolated.contains(sequence)) continue;
      // Nor the records of a shard this node has given up (fenced): its newer owner has their tail already.
      if (!ownerFenceThrough.empty()) {
        if (const auto record = parsed.find(sequence); record != parsed.end() &&
            ownerFenced(record->second.objectName.substr(0, record->second.objectName.find('/')), record->second.shard,
                record->second.shardEpoch)) continue;
      }
      sendRecord(*entry, sequence, encoded);
    }
  } catch (const kj::Exception& error) {
    auto* entry = currentPeer(nodeId, session);
    if (entry == nullptr) co_return;
    retirePeer(*entry);
    entry->lastRefusal = std::string(error.getDescription().cStr());
    log("peer-open-failed", "\"peer\":" + quote(nodeId) + ",\"session\":\"" + std::to_string(session) +
            "\",\"error\":" + quote(entry->lastRefusal));
  }
}

void DurableLog::onPeerAck(const std::string& nodeId, uint64_t accepted) {
  auto found = peers.find(nodeId);
  if (found == peers.end()) return;
  if (accepted <= found->second.ackedSeq) return;
  found->second.ackedSeq = accepted;
  checkConfirmations();
}

// A record is confirmed once K peers of its shard hold it and every earlier record of the same database is
// confirmed: the answers of one object are released in the order its transactions were committed.
void DurableLog::checkConfirmations() {
  if (stopped || epochChanging || recoveryWriteFailed || logAppendFailed || (startupAttempted && !startupReady)) return;
  std::set<std::string> fencedObjects;
  for (const auto& [sequence, flight] : inFlight) {
    auto record = parsed.find(sequence);
    if (record != parsed.end() && ownerFenced(
        record->second.objectName.substr(0, record->second.objectName.find('/')),
        record->second.shard, record->second.shardEpoch))
      fencedObjects.insert(hostNameOf(record->second));
  }
  for (const auto& name : fencedObjects) {
    if (auto* object = objectOf(name)) isolateObjectPending(*object, "the owner epoch was fenced");
  }
  if (recoveryWriteFailed) return;
  std::map<uint64_t, std::vector<uint64_t>> multipart;
  for (const auto& [sequence, flight] : inFlight)
    if (flight.part) multipart[flight.part->firstSequence].push_back(sequence);
  const auto groupReady = [&](const InFlight& first, const std::vector<uint64_t>& parts) {
    if (parts.front() != first.nodeSeq || parts.back() > appendedSeq) return false;
    const auto begin = parsed.find(first.nodeSeq);
    if (begin == parsed.end() || !begin->second.txn || !begin->second.firstFrame) return false;
    const auto& identity = begin->second;
    uint64_t nextFrame = identity.firstFrame;
    for (size_t i = 0; i < parts.size(); ++i) {
      const auto& flight = inFlight.at(parts[i]);
      const auto record = parsed.find(parts[i]);
      if (record == parsed.end() || isolated.contains(parts[i]) || flight.shipperKey != first.shipperKey ||
          flight.part->number != i || flight.part->final != (i + 1 == parts.size())) return false;
      const auto& part = record->second;
      if (part.kind != LogRecordKind::FRAMES || part.nodeEpoch != nodeEpoch || part.nodeSeq != parts[i] ||
          !sameTransactionWal(identity, part) || !validWalFrameRange(part) || part.firstFrame != nextFrame ||
          part.commits != uint32_t(flight.part->final)) return false;
      nextFrame += part.frames;
    }
    if (first.peers.empty()) {
      if (parts.back() <= flushedSeq) return true;
      logFlushRequested = true;
      return false;
    }
    // This group keeps its selected holders. A disconnected or downgraded
    // holder doesn't lower the required count or fall back to a local flush.
    for (const auto& id : first.peers) {
      auto found = peers.find(id);
      if (found == peers.end()) return false;
      const auto* peer = currentPeer(id, found->second.session);
      if (peer == nullptr || peer->broken || peer->sink == kj::none) return false;
      const auto& sink = KJ_ASSERT_NONNULL(peer->sink);
      if (!sink->value->usesPersistentAppend() || !sink->value->supportsMultipartAppend()) return false;
      for (const auto sequence : parts)
        if (!peer->multipartReceipts.contains(sequence) || peer->refusedSeqs.contains(sequence)) return false;
    }
    return true;
  };
  std::set<std::string> blocked;
  const auto configured = peerCount();
  std::vector<uint64_t> done;
  for (const auto& [sequence, flight] : inFlight) {
    if (sequence > appendedSeq) break;
    if (isolated.contains(sequence)) continue;
    if (blocked.contains(flight.objectKey)) continue;
    if (flight.part) {
      if (sequence != flight.part->firstSequence) {
        const auto first = inFlight.find(flight.part->firstSequence);
        if (first == inFlight.end() || !first->second.part || first->second.objectKey != flight.objectKey)
          blocked.insert(flight.objectKey);
        continue;
      }
      if (groupReady(flight, multipart.at(sequence))) done.push_back(sequence);
      else blocked.insert(flight.objectKey);
      continue;
    }
    uint32_t held = 0, reachable = 0;
    for (const auto& peer : flight.peers) {
      auto found = peers.find(peer);
      if (found == peers.end()) continue;
      if (currentPeer(peer, found->second.session) == nullptr) continue;
      if (found->second.sink != kj::none && !found->second.broken) ++reachable;
      if (found->second.ackedSeq >= sequence &&
          (found->second.refusedSeqs.empty() || !found->second.refusedSeqs.contains(sequence))) ++held;
    }
    // A nonempty selected peer list waits when none is reachable. Only an empty list uses the local disk.
    const auto want = std::min(configured, reachable);
    if (held < want || (reachable == 0 && !flight.peers.empty())) {
      blocked.insert(flight.objectKey);
      continue;
    }
    if (want == 0) {
      if (configured > 0 && !noPeerWarned) {
        noPeerWarned = true;
        log("no-peer-reachable", "\"warning\":\"no peer of a shard can be reached: its writes are answered once this "
            "machine's own disk holds them, and the peers take over again as soon as one answers\"");
      }
      if (sequence > flushedSeq) {
        logFlushRequested = true;
        blocked.insert(flight.objectKey);
        continue;
      }
    }
    done.push_back(sequence);
  }
  driveLogWrites();
  // The lease, judged by a reading of its clock taken just before each answer -- after the local flush above, with
  // nothing that waits between it and the answer. A peer's acknowledgement never overrides it. Waiting for a heartbeat
  // in flight leaves the records unconfirmed until it settles or its end passes; a lost lease refuses them all.
  NodeLease::Judgment judgment{{LeaseTracker::Verdict::HELD, 0, ""}};
  for (auto sequence : done) {
    auto found = inFlight.find(sequence);
    if (found == inFlight.end()) continue;
    judgment = judgeLease();
    if (judgment.verdict != LeaseTracker::Verdict::HELD) break;
    const auto& flight = found->second;
    const auto took = judgment.atMs - flight.sentAtMs;
    // A multipart request is answered once, by its final record, after marking
    // the entire transaction confirmed in the same lease-checked turn.
    const auto group = flight.part ? multipart.find(sequence) : multipart.end();
    const auto& response = group == multipart.end() ? flight : inFlight.at(group->second.back());
    const auto request = response.request;
    auto channel = request ? channels.find(response.processId) : channels.end();
    recordConfirmations(1, took);
    if (group == multipart.end()) {
      confirmed.insert(sequence);
      inFlight.erase(found);
    } else {
      for (const auto position : group->second) {
        confirmed.insert(position);
        inFlight.erase(position);
      }
    }
    if (channel != channels.end()) answer(channel->second, request, ACK_OK);
  }
  if (judgment.verdict == LeaseTracker::Verdict::WAIT) {
    ++leaseWaits;
    wakeForLease(judgment.untilMs);
  } else if (judgment.verdict != LeaseTracker::Verdict::HELD) {
    loseLease(judgment);
  }
}

NodeLease::Judgment DurableLog::judgeLease() const {
  if (lease) return lease->judge(nodeEpoch);
  return {{LeaseTracker::Verdict::HELD, 0, ""}, leaseClockMs()};
}

// Every record still waiting is refused (ACK_UNAVAILABLE, the write's STORAGE_UNAVAILABLE) and excluded the way any
// unconfirmed write is; confirmed records and the peers' valid tails stay. Then, once, the membership learns that the
// lease of this epoch ended. Whether that gives up any shard is its decision: an older epoch's went when that epoch
// expired. A current epoch not held yet (NOT_HELD) is not announced; the membership's expiry check decides it.
void DurableLog::loseLease(const NodeLease::Judgment& judgment) {
  const bool first = leaseLostEpoch != nodeEpoch;
  if (judgment.verdict == LeaseTracker::Verdict::EXPIRED) leaseLostEpoch = nodeEpoch;
  std::set<std::string> names;
  for (const auto& [sequence, flight] : inFlight) {
    if (isolated.contains(sequence)) continue;
    ++leaseRefusals;
    if (auto record = parsed.find(sequence); record != parsed.end()) names.insert(hostNameOf(record->second));
  }
  if (first || !names.empty()) {
    if (first && judgment.verdict == LeaseTracker::Verdict::EXPIRED) ++leaseLosses;
    log("lease-refused", "\"objects\":" + std::to_string(names.size()) + ",\"verdict\":\"" +
        (judgment.verdict == LeaseTracker::Verdict::EXPIRED ? "expired" : "not-held") + "\",\"reason\":" +
        quote(judgment.reason));
  }
  for (const auto& name : names)
    if (auto* object = objectOf(name)) isolateObjectPending(*object, "the node's membership lease ended before confirmation");
  if (first && judgment.verdict == LeaseTracker::Verdict::EXPIRED && leaseEnded) leaseEnded(nodeEpoch);
}

// A WAIT is judged again when a heartbeat settles (leaseSettled) and at the earliest end it named.
void DurableLog::wakeForLease(double untilMs) {
  if (leaseWakeAtMs != 0 && leaseWakeAtMs <= untilMs) return;
  leaseWakeAtMs = untilMs;
  const auto generation = ++leaseWakeGeneration;
  const auto delayUs = int64_t(std::ceil(std::max(0.0, untilMs - leaseClockMs()) * 1000)) + 1000;
  tasks.add(timer.afterDelay(delayUs * kj::MICROSECONDS).then([this, generation]() {
    if (generation != leaseWakeGeneration) return;
    leaseWakeAtMs = 0;
    checkConfirmations();
  }));
}

void DurableLog::leaseSettled() {
  if (!inFlight.empty()) checkConfirmations();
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

// Records this node will never confirm and never put in a segment: the write was answered with a failure, so a
// rebuild of the object must not bring it back. The peers are told to drop them; the manifest names them as well,
// for a peer that was out of reach when they were isolated.
void DurableLog::isolate(const std::string& objectKey, uint64_t fromSeq, const std::string& reason) {
  std::vector<uint64_t> dropped;
  for (const auto& [sequence, record] : parsed) {
    if (record.shipperKey() != objectKey || sequence < fromSeq) continue;
    if (confirmed.contains(sequence) || isolated.contains(sequence)) continue;
    dropped.push_back(sequence);
  }
  isolateRecords(dropped, objectKey, reason);
}

void DurableLog::isolateRecords(const std::vector<uint64_t>& positions,
    const std::string& objectKey, const std::string& reason) {
  if (positions.empty()) return;
  std::set<uint64_t> dropped(positions.begin(), positions.end());
  std::vector<RecoveryEvent> exclusions;
  std::map<RecoveryGroupKey, RecoveryEvent> groups;
  const auto readPart = [&](uint64_t sequence) -> std::optional<TransactionPart> {
    const auto found = records.find(sequence);
    if (found == records.end()) return std::nullopt;
    if (!found->second) return ownerWalParts.at({nodeEpoch, sequence}).part;
    if (!isTransactionPart(*found->second)) return std::nullopt;
    auto decoded = decodeTransactionMetadata(*found->second);
    KJ_REQUIRE(decoded.has_value() && decoded->part.has_value(),
        "an excluded local WAL part cannot be decoded", sequence);
    return decoded->part;
  };
  for (auto sequence : positions) {
    auto record = parsed.find(sequence);
    if (record == parsed.end()) continue;
    auto* object = objectOf(hostNameOf(record->second));
    if (object == nullptr || !beginRepair(*object)) continue;
    if (auto part = readPart(sequence)) {
      const RecoveryGroupKey key{record->second.nodeEpoch, part->firstSequence};
      if (!groups.contains(key))
        groups.emplace(key, recoveryGroupEvent(*object, object->repairGeneration, record->second, *part));
      continue;
    }
    auto event = recoveryEvent(RecoveryKind::ISOLATED, *object, object->repairGeneration);
    event.shardEpoch = record->second.shardEpoch;event.nodeSeq = sequence;
    exclusions.push_back(std::move(event));
  }
  for (auto& [key, event] : groups) {
    // Earlier parts may already have earned transport credit. Include every
    // record of this transaction still held, even if only one part was refused.
    const auto end = event.objectName.rfind('/');
    const auto& sequences = unsealedByObject.at(event.objectName.substr(0, end));
    for (auto at = sequences.lower_bound(key.second); at != sequences.end(); ++at) {
      const auto part = readPart(*at);
      if (!part || part->firstSequence != key.second) continue;
      const auto& record = parsed.at(*at);
      addRecoveryGroupSequence(event, record, *part);
      dropped.insert(*at);
    }
    exclusions.push_back(std::move(event));
  }
  // Even on failure remove in-flight ACKs below. The sticky epoch gate then
  // prevents file replacement, publication and every subsequent confirmation.
  if (!exclusions.empty()) appendRecovery(exclusions, true);
  for (auto sequence : dropped) {
    isolated.insert(sequence);
    auto record = parsed.find(sequence);
    if (record != parsed.end()) {
      auto* object = objectOf(hostNameOf(record->second));
      if (object != nullptr) {
        object->isolatedRecords.emplace_back(record->second.shardEpoch, sequence);
      }
    }
    auto flight = inFlight.find(sequence);
    if (flight != inFlight.end()) {
      if (flight->second.request) {
        auto channel = channels.find(flight->second.processId);
        if (channel != channels.end()) answer(channel->second, flight->second.request, ACK_UNAVAILABLE);
      }
      inFlight.erase(flight);
    }
  }
  ++isolations;
  for (auto& [id, peer] : peers) {
    if (peer.sink != kj::none) {
      auto& sink = KJ_ASSERT_NONNULL(peer.sink);
      tasks.add(sink->value->drop(std::vector<uint64_t>(dropped.begin(), dropped.end()))
          .catch_([](kj::Exception&&) {}).attach(sink.addRef()));
    }
    // Invalidate pending ACKs and queued fragments as well. The replacement sends all exclusions before its tail.
    retirePeer(peer);
  }
  log("isolated", "\"object\":" + quote(objectKey) + ",\"records\":" + std::to_string(dropped.size()) + ",\"from\":\"" +
          std::to_string(*dropped.begin()) + "\",\"reason\":" + quote(reason));
}

void DurableLog::isolateObjectPending(Object& object, const std::string& reason) {
  std::vector<uint64_t> dropped;
  for (const auto& [sequence, flight] : inFlight) {
    auto record = parsed.find(sequence);
    if (record != parsed.end() && hostNameOf(record->second) == object.objectName &&
        !confirmed.contains(sequence) && !isolated.contains(sequence)) dropped.push_back(sequence);
  }
  isolateRecords(dropped, object.objectName, reason);
}

// Quarantine a refused legacy writer. Only the registered path can install a new image.
void DurableLog::markRepair(Object& object, const std::string& reason) {
  beginRepair(object);
  if (object.state == ObjectState::REPAIR) return;
  setState(object, ObjectState::REPAIR);
  isolateObjectPending(object, reason);
  object.repairReason = reason;
  ++repairs;
  ++object.repairs;
  log("repair-needed", "\"object\":" + quote(object.objectName) + ",\"reason\":" + quote(reason));
}

// ---- Background work on the log loop ----

kj::Promise<void> DurableLog::run() {
  if (!enabled()) co_await kj::Promise<void>(kj::NEVER_DONE);
  tasks.add(peerLoop());
  tasks.add(housekeeping());
  tasks.add(usageLoop());
  co_await kj::Promise<void>(kj::NEVER_DONE);
}

void DurableLog::markObjectGone(Object& object) {
  if (object.state == ObjectState::GONE) return;
  object.state = ObjectState::GONE;
  ++object.ownershipLossGeneration;
}

// The object's latest manifest: the revisions are listed and the largest read (the design leaves the `current` hint
// out of this path -- a reader lists, and only when it rebuilds, which is the cheaper of the two).
kj::Promise<std::optional<ObjectManifest>> DurableLog::readManifest(std::string namespaceId, std::string objectId) {
  const auto prefix = objectManifestPrefix(namespaceId, objectId);
  const auto revision = latestRevision(co_await store->list(prefix + "/"), prefix);
  if (!revision) co_return std::nullopt;
  co_return co_await readManifestRevision(std::move(namespaceId), std::move(objectId), revision);
}

kj::Promise<ObjectManifest> DurableLog::readManifestRevision(std::string namespaceId, std::string objectId, uint64_t revision) {
  auto object = co_await store->get(objectManifestKey(namespaceId, objectId, revision));
  requireStorage(object.status == 200, "the listed Durable Object manifest could not be read");
  auto manifest = parseObjectManifest(object.bytes);
  if (!manifest || manifest->revision != revision || manifest->namespaceId != namespaceId || manifest->objectId != objectId) {
    log("manifest-unreadable", "\"object\":" + quote(namespaceId + "/" + objectId) + ",\"revision\":\"" +
            std::to_string(revision) + "\"");
    failStorage("the latest Durable Object manifest is invalid");
  }
  co_return std::move(*manifest);
}

void DurableLog::rememberParsedRecord(const LogRecord& record) {
  parsed[record.nodeSeq] = record;
  unsealedByObject[record.objectName].insert(record.nodeSeq);
}

void DurableLog::forgetParsedRecord(uint64_t sequence) {
  auto metadata = parsed.find(sequence);
  if (metadata == parsed.end()) return;
  auto local = unsealedByObject.find(metadata->second.objectName);
  KJ_DASSERT(local != unsealedByObject.end() && local->second.contains(sequence));
  if (local != unsealedByObject.end()) {
    local->second.erase(sequence);
    if (local->second.empty()) unsealedByObject.erase(local);
  }
  parsed.erase(metadata);
}

void DurableLog::indexEarlierRecord(EarlierPosition position, const LogRecord& record) {
  earlierByObject[record.objectName].insert(position);
}

void DurableLog::unindexEarlierRecord(EarlierPosition position, const LogRecord& record) {
  earlierParts.erase(position);
  ownerWalParts.erase(position);
  auto indexed = earlierByObject.find(record.objectName);
  KJ_DASSERT(indexed != earlierByObject.end() && indexed->second.contains(position));
  if (indexed == earlierByObject.end()) return;
  indexed->second.erase(position);
  if (indexed->second.empty()) earlierByObject.erase(indexed);
}

// Housekeeping checkpoints idle objects and evicts cold files under disk pressure.
void DurableLog::scheduleIdleCheckpoint(Object& object) {
  if (object.lastAccessMs == 0) return;
  auto due = std::max(object.lastAccessMs, object.lastCheckpointAskMs) + settings.config.idleCheckpointMs;
  // An interval of zero still means once per housekeeping pass, never twice in the same one.
  if (settings.config.idleCheckpointMs == 0 && object.lastCheckpointAskMs > 0)
    due = std::nextafter(due, std::numeric_limits<double>::infinity());
  if (due == object.checkpointDueMs) return;
  if (object.checkpointDueMs != 0) idleCheckpoints.erase({object.checkpointDueMs, object.objectName});
  idleCheckpoints.emplace(due, object.objectName);
  object.checkpointDueMs = due;
}

kj::Promise<void> DurableLog::checkpointIdleObjects(double now) {
  size_t inspected = 0;
  auto began = monotonicTimeMs();
  while (!idleCheckpoints.empty() && idleCheckpoints.begin()->first <= now) {
    {
      eventLoopTrace::Span scan(eventLoopTrace::CHECKPOINT_SCAN);
      auto due = idleCheckpoints.extract(idleCheckpoints.begin());
      if (auto* object = objectOf(due.value().second)) {
        object->checkpointDueMs = 0;
        if (object->state == ObjectState::LOCAL) {
          object->lastCheckpointAskMs = now;
          bool open = false;
          for (const auto& [facetId, facet] : object->facets) {
            if (!facet.open) continue;
            askCheckpoint(object->objectName + "/" + std::to_string(facetId));
            open = true;
          }
          if (open) scheduleIdleCheckpoint(*object);
        }
      }
      scan.finish(1);
    }
    if (++inspected == 16 || monotonicTimeMs() - began >= 0.5) {
      co_await timer.afterDelay(1 * kj::MICROSECONDS);
      inspected = 0;
      began = monotonicTimeMs();
    }
  }
}

kj::Promise<void> DurableLog::housekeeping() {
  for (;;) {
    co_await timer.afterDelay(1 * kj::SECONDS);
    co_await checkpointIdleObjects(monotonicTimeMs());
    try {
      co_await cleanupClosedEpoch();
      co_await dropColdFiles();
    } catch (const kj::Exception& error) {
      log("housekeeping-failed", "\"error\":" + quote(std::string(error.getDescription().cStr())));
    }
  }
}

void DurableLog::noteEarlierRetired(uint64_t epoch, const LogRecord& record) {
  auto& info = predecessorLogs[epoch];
  info.retiredTo = std::max(info.retiredTo, record.nodeSeq);
  const auto key = std::make_pair(record.objectName.substr(0, record.objectName.find('/')), record.shard);
  auto held = info.unpublishedShards.find(key);
  if (held != info.unpublishedShards.end() && held->second && --held->second == 0)
    info.unpublishedShards.erase(held);
  auto object = info.unpublishedObjects.find(record.objectName);
  if (object != info.unpublishedObjects.end() && object->second && --object->second == 0)
    info.unpublishedObjects.erase(object);
  auto tracked = info.unpublishedTracked.find(key);
  if (tracked != info.unpublishedTracked.end() && tracked->second && --tracked->second == 0)
    info.unpublishedTracked.erase(tracked);
}

void DurableLog::noteEarlierUnpublished(PredecessorLog& info, const LogRecord& record) {
  const auto shard = std::make_pair(record.objectName.substr(0, record.objectName.find('/')), record.shard);
  ++info.unpublishedShards[shard];
  ++info.unpublishedObjects[record.objectName];
  ++info.unpublishedTracked[shard];
}

bool DurableLog::restoredObjectPending(const PredecessorLog& info, uint64_t epoch, const std::string& objectName) const {
  if (auto held = info.unpublishedObjects.find(objectName); held != info.unpublishedObjects.end() && held->second)
    return true;
  if (auto indexed = earlierByObject.find(objectName); indexed != earlierByObject.end()) {
    const auto position = indexed->second.lower_bound({epoch, 0});
    if (position != indexed->second.end() && position->first == epoch) return true;
  }
  if (auto excluded = earlierExcluded.find(epoch); excluded != earlierExcluded.end())
    for (const auto& [sequence, record] : excluded->second)
      if (record.objectName == objectName) return true;
  return false;
}

kj::Promise<void> DurableLog::cleanupClosedEpoch() {
  if (recoveryWriteFailed || recoveryReadIncomplete || !nodeEpoch || (startupAttempted && !startupReady) ||
      persistingSeals || cleaningEpoch) co_return;
  cleaningEpoch = true;
  const auto cleaning = kj::defer([this]() { cleaningEpoch = false; });
  for (auto& [epoch, info] : predecessorLogs) {
    if (epoch == nodeEpoch || info.closed || !info.complete || info.sealedTo < info.maxSeq ||
        earlier.contains(epoch) || earlierExcluded.contains(epoch)) continue;
    if (std::any_of(info.unpublishedShards.begin(), info.unpublishedShards.end(), [](const auto& entry) { return entry.second != 0; })) continue;
    const auto original = logDirectory() / (wide(epoch) + ".log");
    if (!co_await backgroundValue([original]() {
      std::error_code code;
      return std::filesystem::is_regular_file(original, code) && !code;
    })) continue;
    if (recoveryWriteFailed) co_return;
    std::optional<eventLoopTrace::Span> cleanup(std::in_place, eventLoopTrace::CLOSED_EPOCH_CLEANUP);  // the loop's part only
    std::vector<RecoveryEvent> carry;
    std::vector<std::string> carried;
    // Snapshot aggregate object state once per destination epoch. Later live
    // changes append to that same sidecar. The original files remain until the
    // whole snapshot and the replacement summary are durable.
    for (const auto& [name, state] : recoveryStates) {
      if (carriedRecoveryObjects.contains(name)) continue;
      auto found = objects.find(name);
      if (found == objects.end()) co_return;
      const auto& object = found->second;
      auto add = [&](RecoveryKind kind, RecoveryGeneration generation) {
        carry.push_back(recoveryEvent(kind, object, generation));
      };
      if (state.repaired.first) {
        add(RecoveryKind::REPAIR_BEGIN, state.repaired);add(RecoveryKind::REPAIR_DONE, state.repaired);
      }
      for (const auto& [position, exclusion] : state.exclusions) {
        if (exclusion.group) continue;
        auto event = recoveryEvent(RecoveryKind::ISOLATED, object, exclusion.generation);
        event.shardEpoch = position.first;event.nodeSeq = position.second;carry.push_back(std::move(event));
      }
      for (const auto& [key, event] : state.groupExclusions)
        if (event.objectName == name) carry.push_back(event);
      if (state.repairPending) add(RecoveryKind::REPAIR_BEGIN, state.repair);
      if (state.rebuild.first) {
        add(RecoveryKind::REBUILD_BEGIN, state.rebuild);
        if (!state.rebuildPending) add(RecoveryKind::REBUILD_DONE, state.rebuild);
      }
      if (state.published) add(RecoveryKind::PUBLISHED, state.rebuild);
      if (state.healing) add(RecoveryKind::HEAL_BEGIN, state.rebuild);
      carried.push_back(name);
    }
    // Appended here, synchronized on a worker thread before anything below relies on it.
    if (!appendRecovery(carry, false)) co_return;
    for (const auto& name : carried) carriedRecoveryObjects.insert(name);
    cleanup.reset();
    if (!carry.empty() && !co_await synchronizeRecoveryFile(recoveryFd) && !syncFile(recoveryFd)) {
      failRecovery("a recovery event could not be appended and synchronized");
      co_return;
    }
    std::ostringstream summary;
    summary << "{\"nodeId\":" << quote(settings.nodeId) << ",\"epoch\":\"" << epoch
        << "\",\"completeEOF\":true,\"crossedBoot\":false,\"bootId\":" << quote(bootId())
        << ",\"modern\":" << (recoveryEpochs[epoch].modern ? "true" : "false")
        << ",\"through\":\"" << info.maxSeq << "\",\"shards\":[";
    bool first = true;
    for (const auto& [namespaceId, shard] : info.shards) {
      summary << (first ? "" : ",") << "{\"namespaceId\":" << quote(namespaceId) << ",\"shard\":" << shard << "}";
      first = false;
    }
    summary << "],\"objects\":[";first = true;
    for (const auto& [name, sourceEpoch] : info.objectEpochs) {
      const auto object = objects.find(name);if (object == objects.end()) continue;
      summary << (first ? "" : ",") << "{\"objectName\":" << quote(name) << ",\"shardEpoch\":\"" << sourceEpoch
          << "\",\"shard\":" << object->second.shard << "}";first = false;
    }
    summary << "]}\n";
    const auto replacement = logDirectory() / (wide(epoch) + ".closed");
    const auto closedEpoch = epoch;
    const auto through = info.maxSeq;
    const auto summaryBytes = summary.str().size();
    // The summary, the removal of the old log and of its sidecar, and the directory's synchronization: on a worker
    // thread (the old log can be hundreds of MiB).
    const auto outcome = co_await backgroundValue([replacement, text = summary.str(), original,
        sidecar = logDirectory() / (wide(epoch) + ".recovery"), directory = logDirectory()]() {
      if (!atomicLocalFile(replacement, text, true)) return 1;
      if (::unlink(original.c_str()) != 0 || (::unlink(sidecar.c_str()) != 0 && errno != ENOENT) ||
          !syncDirectory(directory)) return 2;
      return 0;
    });
    if (outcome == 1) { failRecovery("the released-epoch summary could not be made durable"); co_return; }
    if (outcome == 2) { failRecovery("the released log epoch could not be replaced by its durable summary"); co_return; }
    if (auto closed = predecessorLogs.find(closedEpoch); closed != predecessorLogs.end()) closed->second.closed = true;
    log("log-epoch-closed", "\"epoch\":\"" + std::to_string(closedEpoch) + "\",\"through\":\"" + std::to_string(through) +
        "\",\"summaryBytes\":" + std::to_string(summaryBytes));
    co_return;  // At most one cleanup per housekeeping pass.
  }
}

kj::Promise<void> DurableLog::persistEarlierSealsAsync() {
  if (recoveryWriteFailed || persistingSeals) co_return;
  struct Seal { uint64_t epoch, through; std::string path, framed; };
  std::vector<Seal> seals;
  for (auto& [epoch, info] : predecessorLogs) {
    if (epoch == nodeEpoch || !info.complete || info.sealFailures >= 5) continue;
    auto through = info.retiredTo;
    if (auto pending = earlier.find(epoch); pending != earlier.end() && !pending->second.empty())
      through = std::min(through, pending->second.begin()->first - 1);
    if (auto pending = earlierExcluded.find(epoch); pending != earlierExcluded.end() && !pending->second.empty())
      through = std::min(through, pending->second.begin()->first - 1);
    if (through <= info.sealedTo) continue;
    LogRecord marker;marker.kind = LogRecordKind::SEAL;marker.nodeEpoch = epoch;marker.nodeSeq = through;
    seals.push_back({epoch, through, (logDirectory() / (wide(epoch) + ".log")).string(), frameRecords({encodeLogRecord(marker)})});
  }
  if (seals.empty()) co_return;
  persistingSeals = true;
  const auto done = kj::defer([this]() { persistingSeals = false; });
  struct Outcome { int openErrno = 0; size_t written = 0; bool synced = false; };
  auto outcomes = co_await backgroundValue([seals]() {
    std::vector<Outcome> out;
    for (const auto& seal : seals) {
      Outcome outcome;
      const int fd = ::open(seal.path.c_str(), O_WRONLY | O_APPEND | O_CLOEXEC);
      if (fd < 0) { outcome.openErrno = errno; out.push_back(outcome); continue; }
      while (outcome.written < seal.framed.size()) {
        const auto n = ::write(fd, seal.framed.data() + outcome.written, seal.framed.size() - outcome.written);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) break;
        outcome.written += size_t(n);
      }
#ifdef __APPLE__
      outcome.synced = outcome.written == seal.framed.size() && ::fsync(fd) == 0;
#else
      outcome.synced = outcome.written == seal.framed.size() && ::fdatasync(fd) == 0;
#endif
      ::close(fd);
      out.push_back(outcome);
    }
    return out;
  });
  for (size_t i = 0; i < seals.size(); ++i) {
    auto found = predecessorLogs.find(seals[i].epoch);
    if (found == predecessorLogs.end()) continue;
    auto& info = found->second;
    const auto& outcome = outcomes[i];
    if (outcome.openErrno) {
      ++info.sealFailures;
      log("earlier-log-seal-failed", "\"epoch\":\"" + std::to_string(seals[i].epoch) +
          "\",\"errno\":" + std::to_string(outcome.openErrno));
      continue;
    }
    if (!outcome.synced) {
      ++info.sealFailures;
      info.complete = false;
      log("earlier-log-seal-failed", "\"epoch\":\"" + std::to_string(seals[i].epoch) +
          "\",\"partialBytes\":\"" + std::to_string(outcome.written) + "\"");
      continue;
    }
    info.sealedTo = std::max(info.sealedTo, seals[i].through);
    info.sealFailures = 0;
    log("earlier-log-sealed", "\"epoch\":\"" + std::to_string(seals[i].epoch) +
        "\",\"through\":\"" + std::to_string(seals[i].through) + "\"");
  }
}

// This machine's files are a cache: when they take more than their share, the objects nothing has asked for in the
// longest time and whose changes are all in a segment lose theirs. The object is rebuilt from its history when it
// is asked for again.
void DurableLog::accountCacheSize(Object& object) {
  std::error_code code;
  uint64_t bytes = 0;
  eventLoopTrace::Span disk(eventLoopTrace::COLD_OBJECT_FILES);
  auto accountFacet = [&](uint32_t facetId) {
    const auto database = std::filesystem::file_size(databasePath(object, facetId), code);
    if (!code) bytes += database;
    const auto wal = std::filesystem::file_size(databasePath(object, facetId, "-wal"), code);
    if (!code) bytes += wal;
  };
  for (const auto& [facetId, facet] : object.facets) accountFacet(facetId);
  cachedObjectDiskBytes -= object.cachedDiskBytes;
  cachedObjectDiskBytes += bytes;
  object.cachedDiskBytes = bytes;
  dirtyCacheSizes.erase(object.objectName);
  disk.finish(1);
}

kj::Promise<void> DurableLog::dropColdFiles() {
  if (scanningColdFiles) co_return;
  scanningColdFiles = true;
  const auto release = kj::defer([this]() { scanningColdFiles = false; });
  const auto target = diskLimitBytes;
  const auto scanEpoch = nodeEpoch;
  coldFilesSkippedLive = 0;
  if (recoveryWriteFailed || (startupAttempted && !startupReady)) co_return;
  const auto logBytes = co_await backgroundValue([directory = logDirectory()]() {
    std::error_code code;
    uint64_t bytes = 0;
    for (const auto& entry : std::filesystem::directory_iterator(directory, code)) {
      if (!entry.is_regular_file(code)) continue;
      const auto size = entry.file_size(code);
      if (!code) bytes += size;
    }
    return bytes;
  });
  if (scanEpoch != nodeEpoch || recoveryWriteFailed) co_return;
  std::error_code code;
  auto began = monotonicTimeMs();
  size_t items = 0;
  auto sliceFull = [&] { return ++items >= 16 || monotonicTimeMs() - began >= 0.5; };
  auto resetSlice = [&] { items = 0; began = monotonicTimeMs(); };
  auto dirty = std::move(dirtyCacheSizes);
  while (!dirty.empty()) {
    auto entry = dirty.extract(dirty.begin());
    if (auto* object = objectOf(entry.value())) accountCacheSize(*object);
    if (sliceFull()) {
      co_await timer.afterDelay(1 * kj::MICROSECONDS);
      resetSlice();
    }
  }
  uint64_t total = logBytes + cachedObjectDiskBytes;
  if ((total > target && diskUsedBytes <= target) || monotonicTimeMs() >= nextDiskReconciliationMs) {
    for (auto& [name, object] : objects) {
      accountCacheSize(object);
      if (sliceFull()) {
        co_await timer.afterDelay(1 * kj::MICROSECONDS);
        resetSlice();
      }
    }
    nextDiskReconciliationMs = monotonicTimeMs() + 60000;
    total = logBytes + cachedObjectDiskBytes;
  }
  diskUsedBytes = total;
  if (total <= target || nodeEpoch != scanEpoch || recoveryWriteFailed) co_return;
  std::set<std::string> pendingEarlier;
  for (const auto& [epoch, pending] : earlier)
    for (const auto& [sequence, record] : pending) pendingEarlier.insert(hostNameOf(record));
  auto eligible = [&](const Object& object) {
    return (object.lastAccessMs == 0 || monotonicTimeMs() - object.lastAccessMs > 60000) &&
        !pendingEarlier.contains(object.objectName) && object.state == ObjectState::LOCAL &&
        object.cachedDiskBytes != 0 && object.manifestRevision > 0 &&
        std::none_of(object.facets.begin(), object.facets.end(),
                     [&](const auto& entry) { return entry.second.lastSeq > sealedSeq; });
  };
  std::set<std::pair<double, std::string>> cold;
  for (const auto& [name, object] : objects) {
    if (eligible(object)) cold.emplace(object.lastAccessMs, name);
    if (sliceFull()) {
      co_await timer.afterDelay(1 * kj::MICROSECONDS);
      resetSlice();
    }
  }
  while (!cold.empty()) {
    auto entry = cold.extract(cold.begin());
    const auto& [access, name] = entry.value();
    if (sliceFull()) {
      co_await timer.afterDelay(1 * kj::MICROSECONDS);
      resetSlice();
    }
    if (total <= target || nodeEpoch != scanEpoch || recoveryWriteFailed) continue;
    auto* object = objectOf(name);
    if (object == nullptr || object->lastAccessMs != access || !eligible(*object)) continue;
    if (hasLiveOpenFacets(*object) || hasLiveHolders(*object)) {
      ++coldFilesSkippedLive;
      continue;
    }
    eventLoopTrace::Span removal(eventLoopTrace::COLD_REMOVE);
    uint64_t freed = 0;
    for (const auto& [facetId, facet] : object->facets) {
      for (const char* suffix : {"", "-wal", "-shm"}) {
        const auto path = databasePath(*object, facetId, suffix);
        const auto size = std::filesystem::file_size(path, code);
        if (!code) freed += size;
        std::filesystem::remove(path, code);
      }
    }
    std::filesystem::remove(object->facetIndexPath(settings.stackDirectory), code);
    setState(*object, ObjectState::UNKNOWN);
    object->facets.clear();
    accountCacheSize(*object);
    total -= std::min<uint64_t>(total, freed);
    ++filesDropped;
    log("files-dropped", "\"object\":" + quote(name) + ",\"bytes\":\"" + std::to_string(freed) +
            "\",\"reason\":\"this machine's share of Durable Object files is full\"");
  }
  diskUsedBytes = total;
  if (coldFilesSkippedLive != 0) {
    const auto now = monotonicTimeMs();
    if (lastColdFilesSkippedLogMs == 0 || now - lastColdFilesSkippedLogMs >= 60000) {
      lastColdFilesSkippedLogMs = now;
      log("files-drop-live-skipped", "\"objects\":" + std::to_string(coldFilesSkippedLive));
    }
  }
  co_return;
}

// ---- Opening an object: its files are brought up to date with its replicated history first ----

DurableLog::ObjectReady DurableLog::prepareObjectDispatch(
    Object* object, const ObjectIdentity& identity, const std::string& target, std::string_view definition) {
  const auto notReady = [](std::string code, std::string reason) {
    ObjectReady result{false, 503, std::move(code), std::move(reason)};
    result.notReady = true;
    return result;
  };
  if (recoveryWriteFailed) return {false, 503, "STORAGE_UNAVAILABLE", "the node's recovery log is not ready"};
  if ((startupAttempted && !startupReady) || epochChanging)
    return notReady("STORAGE_UNAVAILABLE", "the node's recovery log is not ready");
  if (judgeLease().verdict == LeaseTracker::Verdict::EXPIRED)
    return {false, 503, "DO_OWNER_EXPIRED", "this node's membership expired: it holds no shard until it registers again"};
  if (ownerFenced(identity.namespaceId, identity.shard, identity.shardEpoch) ||
      (object != nullptr && (object->shardEpoch != identity.shardEpoch || object->state == ObjectState::GONE)))
    return {false, 409, "DO_SHARD_EPOCH_MISMATCH", "the object's shard ownership changed before dispatch"};
  if (object == nullptr || object->state != ObjectState::LOCAL)
    return notReady("DO_RECOVERING", "the object needs recovery before dispatch");
  const auto selectedChannel = channels.find(target);
  // A process that has just been started: its first message is still to be read.
  if (selectedChannel != channels.end() && selectedChannel->second.open && selectedChannel->second.pid == 0)
    return notReady("DO_UNAVAILABLE", "the selected durable generation has not introduced itself yet");
  if (selectedChannel == channels.end() || !selectedChannel->second.open) {
    ObjectReady result{false, 503, "STORAGE_UNAVAILABLE", "the selected durable generation has no replication channel"};
    result.channelMissing = true;
    return result;
  }
  if (selectedChannel->second.draining)
    return notReady("DO_UNAVAILABLE", "the selected durable generation is draining");
  for (const auto& [id, channel] : channels) {
    if (id == target) continue;
    if (object->dispatchedChannel == id)
      return {false, 503, "DO_UNAVAILABLE", "another durable generation still holds the object"};
    if (channel.open && channelHasOpenObject(channel, *object))
      return {false, 503, "DO_UNAVAILABLE", "another durable generation still holds the object"};
  }
  if (!definition.empty() && !object->threadedDefinition.empty() &&
      (definition != object->threadedDefinition || object->definitionDrainDeadline != kj::none)) {
    auto old = channels.find(object->dispatchedChannel);
    if (old != channels.end()) {
      if (auto open = old->second.openFacets.find(object->objectName + "/0"); open != old->second.openFacets.end())
        askClose(old->second, open->second.id);
      const bool closeUnacknowledged =
          !old->second.open || hasLiveOpenFacets(*object) || object->dispatchPending != 0;
      if (closeUnacknowledged || hasLiveHolders(*object)) {
        if (object->definitionDrainDeadline == kj::none) {
          auto deadline = timer.now() + settings.config.versionDrainTimeoutMs * kj::MILLISECONDS;
          object->definitionDrainDeadline = deadline;
          tasks.add(endDefinitionDrain(object->objectName, old->first, deadline));
        }
        ObjectReady result{false, 503, "DO_VERSION_DRAINING", "the previous Durable Object definition is draining"};
        result.generationMustClose = closeUnacknowledged &&
            timer.now() >= KJ_ASSERT_NONNULL(object->definitionDrainDeadline) +
                settings.config.confirmTimeoutMs * kj::MILLISECONDS;
        return result;
      }
    }
    object->definitionDrainDeadline = kj::none;
  }
  if (auto error = prepareOpen(*object, &target))
    return {false, 503, "STORAGE_UNAVAILABLE", *error};
  if (!definition.empty()) object->threadedDefinition.assign(definition);
  return {};
}

DurableLog::ObjectReservation DurableLog::reserveObject(
    const ObjectIdentity& identity, const std::string& processId, uint64_t generation,
    std::string_view definition) {
  if (!enabled()) return {};
  auto name = durableHostName(identity.namespaceId, identity.objectId, identity.dataEpoch);
  auto target = processId + "-" + std::to_string(generation);
  auto* object = objectOf(name);
  ObjectReservation reservation{prepareObjectDispatch(object, identity, target, definition), {}};
  if (!reservation.ready) return reservation;
  // What can fail comes first. The registration itself cannot, so there is nothing to take back.
  object->lastAccessMs = monotonicTimeMs();
  scheduleIdleCheckpoint(*object);
  const bool closed = !hasLiveOpenFacets(*object);
  auto bound = target;
  auto& channel = channels.at(target);
  auto& holder = object->holders[target];
  ++holder.requests;
  ++channel.requests;
  if (object->dispatchedChannel != bound) {
    object->dispatchedChannel.swap(bound);
    object->dispatchSent = false;
  }
  if (closed) ++object->dispatchPending;
  reservation.hold = ObjectHold(*this, std::move(name), std::move(target),
      closed ? std::optional(object->opens) : std::nullopt);
  return reservation;
}

DurableLog::ObjectHold::ObjectHold(ObjectHold&& other) noexcept
    : log(std::exchange(other.log, nullptr)), objectName(std::move(other.objectName)), channel(std::move(other.channel)),
      expectedOpen(other.expectedOpen), unsent(other.unsent) {}

DurableLog::ObjectHold& DurableLog::ObjectHold::operator=(ObjectHold&& other) noexcept {
  if (this == &other) return *this;
  finish();
  log = std::exchange(other.log, nullptr);
  objectName = std::move(other.objectName);
  channel = std::move(other.channel);
  expectedOpen = other.expectedOpen;
  unsent = other.unsent;
  return *this;
}

void DurableLog::ObjectHold::sent() { unsent = false; }

void DurableLog::ObjectHold::neverSent() {
  if (const auto held = std::exchange(log, nullptr); held && *held)
    (*held)->objectNeverSent(objectName, channel, expectedOpen);
}

void DurableLog::ObjectHold::finish() {
  if (unsent) return neverSent();
  if (const auto held = std::exchange(log, nullptr); held && *held) (*held)->objectRequestFinished(objectName, channel);
}

std::vector<std::string> DurableLog::drainThreadedNamespaces(const std::vector<std::string>& namespaces) {
  std::vector<std::string> drained;
  for (const auto& ns : namespaces) {
    auto prefix = ns + "/";
    bool open = false;
    for (auto& [id, channel] : channels) {
      if (!channel.open) {
        open = true;
        continue;
      }
      for (auto it = channel.openFacets.lower_bound(prefix);
          it != channel.openFacets.end() && it->first.starts_with(prefix); ++it) {
        open = true;
        if (it->first.ends_with("/0")) askClose(channel, it->second.id);
      }
    }
    if (!open) drained.push_back(ns);
  }
  return drained;
}

void DurableLog::objectNeverSent(
    const std::string& objectName, const std::string& channel, std::optional<uint64_t> expectedOpen) {
  channelRequestEnded(channel);
  auto* object = objectOf(objectName);
  if (object == nullptr) return;
  finishObjectHolder(*object, channel, false);
  // The generation ended in the meantime and the object has gone on to another one.
  if (object->dispatchedChannel != channel) return;
  // An open that came after the reservation was made for another request and has cleared the count for all of them.
  if (expectedOpen == object->opens && object->dispatchPending != 0) --object->dispatchPending;
  if (!object->dispatchSent && !object->holders.contains(channel)) object->dispatchedChannel.clear();
  if (object->dispatchPending == 0) maybeCloseMarker(*object);
}

void DurableLog::objectRequestFinished(const std::string& objectName, const std::string& channel) {
  channelRequestEnded(channel);
  auto* object = objectOf(objectName);
  if (object == nullptr) return;
  finishObjectHolder(*object, channel, false);
  // The object stays bound: the open for this request can still be on the way, and one without the binding ends the
  // channel.
  if (object->dispatchedChannel == channel) object->dispatchSent = true;
}

kj::Own<void> DurableLog::holdConnection(const ObjectIdentity& identity, const std::string& processId, uint64_t generation) {
  auto name = durableHostName(identity.namespaceId, identity.objectId, identity.dataEpoch);
  auto channel = processId + "-" + std::to_string(generation);
  auto* object = objectOf(name);
  if (object == nullptr) return {};
  ++object->holders[channel].connections;
  return kj::heap(kj::defer([log = present, name = std::move(name), channel = std::move(channel)]() {
    if (*log == nullptr) return;
    if (auto* object = (*log)->objectOf(name)) (*log)->finishObjectHolder(*object, channel, true);
  }));
}

void DurableLog::channelRequestEnded(const std::string& processId) {
  const auto found = channels.find(processId);
  if (found == channels.end()) return;
  if (found->second.requests != 0) --found->second.requests;
  checkDrained(found->second);
}

void DurableLog::finishObjectHolder(Object& object, const std::string& channel, bool connection) {
  auto holder = object.holders.find(channel);
  if (holder == object.holders.end()) return;
  auto& count = connection ? holder->second.connections : holder->second.requests;
  if (count != 0) --count;
  if (holder->second.requests == 0 && holder->second.connections == 0) object.holders.erase(holder);
}

std::optional<DurableLog::SocketOpenAuthority> DurableLog::authorizeSocketOpen(
    const ObjectIdentity& identity, uint64_t generation, uint64_t openId) {
  const auto key = durableHostName(identity.namespaceId, identity.objectId, identity.dataEpoch);
  auto found = objects.find(key);
  const auto* object = found == objects.end() ? nullptr : &found->second;
  if (!object || object->state != ObjectState::LOCAL || object->shardEpoch != identity.shardEpoch ||
      object->definitionDrainDeadline != kj::none) return std::nullopt;
  auto channel = channels.find(object->dispatchedChannel);
  if (channel == channels.end() || !channel->second.open || channel->second.draining ||
      generation != channel->second.threadedGeneration || openId == 0 ||
      channel->second.closeAsked.contains(openId)) return std::nullopt;
  auto registration = channel->second.openFacets.find(key + "/0");
  if (registration == channel->second.openFacets.end() || registration->second.id != openId)
    return std::nullopt;
  auto& transitions = registration->second.sockets;
  if (!transitions) transitions = std::make_shared<SocketTransitions>();
  return SocketOpenAuthority{channel->first.substr(0, channel->first.rfind('-')), transitions};
}

void DurableLog::askClose(Channel& channel, uint64_t openId) {
  if (!channel.closeAsked.insert(openId).second) return;
  std::string message;
  putU8(message, TO_CLOSE);
  putU64(message, openId);
  sendToChannel(channel, std::move(message));
}

void DurableLog::askCodeUpdateClose(Channel& channel, Channel::Open& root, const Object& object) {
  if (root.codeUpdateAsked) return;
  root.codeUpdateAsked = true;
  std::string message;
  putU8(message, TO_CLOSE_FOR_CODE_UPDATE);
  putU64(message, root.id);
  sendToChannel(channel, std::move(message));
  log("version-drain-expired", "\"object\":" + quote(object.objectName));
}

kj::Promise<void> DurableLog::endDefinitionDrain(std::string objectName, std::string channelId,
    kj::TimePoint deadline) {
  co_await timer.atTime(deadline);
  const auto* object = objectOf(objectName);
  if (object == nullptr || object->state != ObjectState::LOCAL || object->definitionDrainDeadline != deadline ||
      object->dispatchedChannel != channelId) co_return;
  auto channel = channels.find(channelId);
  if (channel == channels.end() || !channel->second.open) co_return;
  auto root = channel->second.openFacets.find(objectName + "/0");
  // An open still preparing its WAL registers separately. The registration
  // path checks this same deadline before accepting that open.
  if (root != channel->second.openFacets.end()) askCodeUpdateClose(channel->second, root->second, *object);
}

kj::Promise<bool> DurableLog::closeThreadedObject(const std::string& objectName) {
  const auto* object = objectOf(objectName);
  if (object == nullptr || object->state != ObjectState::REBUILDING) co_return false;
  const auto processId = object->dispatchedChannel;
  auto channel = channels.find(processId);
  if (channel == channels.end() || !channel->second.open) co_return false;
  const auto root = channel->second.openFacets.find(objectName + "/0");
  if (root == channel->second.openFacets.end()) co_return false;
  const auto expected = object->rebuildGeneration;
  const auto openId = root->second.id;
  askClose(channel->second, openId);
  const auto end = timer.now() + settings.config.confirmTimeoutMs * kj::MILLISECONDS;
  for (;;) {
    const auto* current = objectOf(objectName);
    KJ_REQUIRE(current != nullptr && current->state == ObjectState::REBUILDING &&
        current->rebuildGeneration == expected, "recovery changed while closing the durable home");
    auto owner = channels.find(processId);
    if (owner == channels.end()) co_return true;  // the pool reaped the generation
    if (!owner->second.open) co_return false;  // EOF alone cannot prove the child closed SQLite
    if (!hasLiveOpenFacets(*current) && !hasLiveHolders(*current) &&
        current->dispatchPending == 0) {
      log("object-closed", "\"object\":" + quote(objectName) + ",\"processId\":" + quote(processId) +
          ",\"openId\":\"" + std::to_string(openId) + "\"");
      co_return true;
    }
    if (timer.now() >= end) co_return false;
    co_await timer.afterDelay(10 * kj::MILLISECONDS);
  }
}

template <typename Function>
auto DurableLog::runRebuildFileJob(const std::string& objectName, Function work) {
  KJ_REQUIRE(!stopped, "recovery file workers have stopped");
  if (!rebuildFileWorkers)
    rebuildFileWorkers = std::make_unique<RebuildFileWorkers>(settings.config.rebuildConcurrency);
  KJ_REQUIRE(pendingRebuildFiles.insert(objectName).second, "database file job already active");
  auto release = kj::defer([this, objectName] { pendingRebuildFiles.erase(objectName); });
  auto result = rebuildFileWorkers->submit(objectName, std::move(work)).attach(kj::mv(release)).fork();
  // Keep the completion gate alive when ownership cancels the caller's branch.
  tasks.add(result.addBranch().ignoreResult().catch_([](kj::Exception&&) {}));
  return result.addBranch();
}

data::PartnerQueue DurableLog::partnerQueue() {
  KJ_REQUIRE(!stopped && logWorker, "partner queue outside log lifetime");
  return logWorker->partnerQueue();
}

kj::Promise<std::shared_ptr<const data::OwnerInventory>> DurableLog::restoreJournals() {
  KJ_REQUIRE(!stopped && logWorker, "journal recovery before log startup");
  return logWorker->restoreJournals(settings.stackDirectory);
}

// The same serialized file worker orders a stream's flushes, coverage
// and retries. Cancelling a mailbox question never cancels queued I/O.
kj::Promise<std::shared_ptr<const data::OwnerFileReply>> DurableLog::ownerFiles(
    std::shared_ptr<const data::OwnerFileJob> job) {
  KJ_REQUIRE(bool(job) && !job->registration.expired() && job->owner.nodeId == settings.nodeId &&
      job->owner.nodeEpoch == nodeEpoch && registeredAt(nodeEpoch) && lease && enabled() &&
      !stopped && logWorker, "unregistered owner file job");
  return logWorker->submit([job = std::move(job), lease = lease, root = settings.stackDirectory](int&) {
    KJ_REQUIRE(lease->judge(job->owner.nodeEpoch).verdict == LeaseTracker::Verdict::HELD,
        "lost owner before disk dispatch");
    return std::make_shared<const data::OwnerFileReply>(job->run(root));
  });
}

kj::Promise<std::shared_ptr<const data::OwnerIndexReply>> DurableLog::ownerIndex(
    std::shared_ptr<const data::OwnerIndexJob> job) {
  KJ_REQUIRE(bool(job) && !job->registration.expired() && job->owner.nodeId == settings.nodeId &&
      job->owner.nodeEpoch == nodeEpoch && registeredAt(nodeEpoch) && lease && enabled() &&
      !stopped && logWorker, "unregistered owner inventory");
  return logWorker->submit([job = std::move(job), lease = lease, root = settings.stackDirectory](int&) {
    KJ_REQUIRE(lease->judge(job->owner.nodeEpoch).verdict == LeaseTracker::Verdict::HELD,
        "lost owner before inventory dispatch");
    return std::make_shared<const data::OwnerIndexReply>(data::OwnerIndexReply::run(root, *job));
  });
}

kj::Promise<std::shared_ptr<const data::ReplayReply>> DurableLog::stageDatabase(
    std::shared_ptr<const data::ReplayJob> job,
    std::shared_ptr<const data::WriterOpening> publisher) {
  KJ_REQUIRE(bool(job) && job->current() && job->owner.nodeId == settings.nodeId &&
      job->owner.nodeEpoch == nodeEpoch && registeredAt(nodeEpoch) && lease && enabled(),
      "expired or unrelated database recovery");
  // A term can be revoked within a still live registration. Publication
  // receipts also check the exact opening on the worker before saving.
  KJ_REQUIRE(job->publishedCursor.has_value() == bool(publisher) &&
      (!publisher || (publisher->db() == job->db && publisher->term() == job->term &&
          publisher->start.local == job->owner && publisher->owns())), "unrelated receipt producer");
  auto name = data::databasePrefix(job->db);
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

// Hold the database's rebuild gate through completion even if CONTROL
// abandons the request. No later selection may race this installation.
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
  auto auth = active.at(pos.database.object.namespaceId).authority;
  KJ_REQUIRE(current(auth) && log.lease && pos.term.generation == WRITE_GENERATION &&
      pos.shard == shardOf(pos.database.object.objectId, auth.registration.shards));
  auto tag = "partner/" + databasePrefix(pos.database) + std::to_string(pos.term.number);
  if (!log.rebuildFileWorkers)
    log.rebuildFileWorkers = std::make_unique<DurableLog::RebuildFileWorkers>(log.settings.config.rebuildConcurrency);
  auto result = co_await log.runRebuildFileJob(tag, [auth, lease = log.lease, pool = log.rebuildFileWorkers.get(),
      pos = std::move(pos), files = std::move(files), config = log.workerStoreConfig,
      root = log.settings.stackDirectory]() mutable -> std::optional<PartnerImage> {
    auto live = [&] {
      KJ_REQUIRE(pool->running() && auth.start.current() &&
          lease->judge(auth.start.local.nodeEpoch).verdict == LeaseTracker::Verdict::HELD &&
          !auth.revocations->isNamespaceDeleted(auth.registration.namespaceId), "lost partner prefix authority");
    };
    auto point = readPartnerPrefix(std::move(config), root, pos.database, pos.term, pos.through, files, live);
    if (!point) return std::nullopt;
    return PartnerImage{point->image.through, point->checksum, point->image.pageSize};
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

// The object's size as its databases last reported it, and the single-object limit judged on it: past the limit only
// its writes are refused (413 DO_OBJECT_TOO_LARGE); everything that reads is served.
void DurableLog::sized(Object& object) {
  dirtyCacheSizes.insert(object.objectName);
  uint64_t bytes = 0;
  for (const auto& [id, entry] : object.facets) bytes += entry.databaseBytes;
  object.bytes = bytes;
  if (bytes > settings.config.objectBytes && !object.overLimit) {
    object.overLimit = true;
    log("object-too-large", "\"object\":" + quote(object.objectName) + ",\"bytes\":\"" + std::to_string(bytes) +
            "\",\"limit\":\"" + std::to_string(settings.config.objectBytes) + "\"");
  } else if (bytes <= settings.config.objectBytes && object.overLimit) {
    object.overLimit = false;
    log("object-within-limit", "\"object\":" + quote(object.objectName) + ",\"bytes\":\"" +
            std::to_string(bytes) + "\"");
  }
}

void DurableLog::alarmReported(const std::string& objectName, uint32_t facetId, uint64_t atUnixMs) {
  if (facetId != 0) {
    log("alarm-invalid-facet", "\"facet\":" + std::to_string(facetId));
    return;
  }
  auto* object = objectOf(objectName);
  if (object == nullptr) {
    log("alarm-unknown", "\"object\":" + quote(objectName) + ",\"facet\":" + std::to_string(facetId));
    return;
  }
  if (alarmReportedHook) alarmReportedHook(identityOf(*object), atUnixMs);
  if (objectLocalHook) objectLocalHook(identityOf(*object), object->state == ObjectState::LOCAL);
}

// ---- What this machine's files are at, so the same boot reuses them ----
// This machine's files are a cache. Keeping "I have served this data epoch" in memory alone used to discard the
// cache at the first request after a daemon or durable-process restart, so an object was rebuilt
// from its whole history (a gibibyte took 19.5 s). The position beside the files says how far they are confirmed, so
// a same-boot start can reuse a closed, admitted cache. A clean exit alone never
// authorizes reuse after a machine reboot.
bool DurableLog::writePosition(const Object& object) {
  if (object.state != ObjectState::LOCAL || object.storageId.empty()) return false;
  if (!atomicLocalFile(object.positionPath(settings.stackDirectory), encodePosition(object), false)) return false;
  ++positionWrites;
  return true;
}

std::string DurableLog::encodePosition(const Object& object) const {
  std::ostringstream out;
  out << "{\"objectName\":" << quote(object.objectName) << ",\"namespaceId\":" << quote(object.namespaceId)
      << ",\"objectId\":" << quote(object.objectId) << ",\"tenant\":" << quote(object.tenant)
      << ",\"dataEpoch\":\"" << object.dataEpoch << "\",\"shardEpoch\":\"" << object.shardEpoch
      << "\",\"shard\":" << object.shard << ",\"nodeId\":" << quote(settings.nodeId)
      << ",\"positionNodeEpoch\":\"" << nodeEpoch << "\",\"cacheOpen\":" << (object.cacheOpen ? "true" : "false")
      << ",\"openEpoch\":\"" << object.openEpoch << "\",\"openGeneration\":\"" << object.openGeneration
      << "\",\"imageRepairEpoch\":\"" << object.imageRepairGeneration.first
      << "\",\"imageRepairSerial\":\"" << object.imageRepairGeneration.second
      << "\",\"recoveryPublished\":" << (object.recoveryPublished ? "true" : "false")
      << ",\"snapshotSequence\":\"" << object.snapshotSequence << "\",\"snapshotAtUnixMs\":"
      << object.snapshotAtUnixMs << ",\"sinceSnapshotBytes\":\"" << object.sinceSnapshotBytes
      << "\",\"bytes\":\"" << object.bytes << "\",\"atUnixMs\":" << realClockUnixMs() << ",\"facets\":[";
  bool first = true;
  for (const auto& [facetId, facet] : object.facets) {
    out << (first ? "" : ",") << "{\"facetId\":" << facetId << ",\"parentFacetId\":" << facet.parentFacetId
        << ",\"facetName\":" << quote(facet.facetName) << ",\"txn\":\"" << facet.txn << "\",\"generation\":\""
        << facet.generation << "\",\"lastSeq\":\"" << facet.lastSeq << "\",\"checkpointedSeq\":\""
        << facet.checkpointedSeq << "\",\"lastFrame\":" << facet.lastFrame << ",\"salt1\":" << facet.salt1
        << ",\"salt2\":" << facet.salt2 << ",\"databaseBytes\":\"" << facet.databaseBytes
        << "\",\"deleted\":" << (facet.deleted ? "true" : "false")
        << ",\"checkpointGeneration\":\"" << facet.checkpointGeneration << "\",\"checkpointFrames\":" << facet.checkpointFrames
        << ",\"checkpointSalt1\":" << facet.checkpointSalt1 << ",\"checkpointSalt2\":" << facet.checkpointSalt2
        << ",\"checkpointSafe\":" << (facet.checkpointSafe ? "true" : "false") << "}";
    first = false;
  }
  out << "]}\n";
  return out.str();
}

bool DurableLog::channelHasOpenObject(const Channel& channel, const Object& object) const {
  const auto prefix = object.objectName + "/";
  const auto generation = std::make_pair(object.openEpoch, object.openGeneration);
  for (auto it = channel.openFacets.lower_bound(prefix);
      it != channel.openFacets.end() && it->first.starts_with(prefix); ++it)
    if (it->second.position == generation) return true;
  return false;
}

bool DurableLog::hasLiveOpenFacets(const Object& object) const {
  for (const auto& [id, channel] : channels)
    if (channel.open && channelHasOpenObject(channel, object)) return true;
  return false;
}

bool DurableLog::hasLiveHolders(const Object& object) const {
  for (const auto& [id, holder] : object.holders) {
    const auto channel = channels.find(id);
    if ((holder.requests != 0 || holder.connections != 0) && channel != channels.end() && channel->second.open)
      return true;
  }
  return false;
}

bool DurableLog::hasLiveDispatch(const Object& object) const {
  const auto channel = channels.find(object.dispatchedChannel);
  return channel != channels.end() && channel->second.open;
}

std::optional<std::string> DurableLog::prepareOpen(Object& object, const std::string* targetChannel) {
  if (recoveryWriteFailed || object.state != ObjectState::LOCAL) return "the object open marker could not be written";
  const bool live = targetChannel == nullptr ? hasLiveOpenFacets(object) : [&]() {
    const auto channel = channels.find(*targetChannel);
    if (channel == channels.end() || !channel->second.open) return false;
    return channelHasOpenObject(channel->second, object);
  }();
  if (live) {
    if (targetChannel != nullptr && !object.cacheOpen) {
      object.cacheOpen = true;
      if (!writePosition(object)) {
        object.cacheOpen = false;
        log("open-marker-failed", "\"object\":" + quote(object.objectName) + ",\"errno\":" + std::to_string(errno));
        return "the object open marker could not be written";
      }
    }
    return std::nullopt;
  }
  const bool dispatched = hasLiveDispatch(object) &&
      (targetChannel == nullptr || object.dispatchedChannel == *targetChannel);
  if (dispatched && object.cacheOpen) return std::nullopt;
  if (!dispatched) {
    object.dispatchedChannel.clear();
    object.dispatchPending = 0;
    for (const auto& [facetId, facet] : object.facets)
      if (!facet.deleted && !facet.loggedCheckpointCovered) {
        if (facet.loggedNodeEpoch == nodeEpoch && facet.loggedSeq > appendedSeq)
          return "the object's WAL frames are still being appended";
        // Even a failed cut can have changed the files before reporting its error.
        dirtyCacheSizes.insert(object.objectName);
        if (auto error = cutBackWal(object, facetId, facet.loggedSalt1, facet.loggedSalt2, facet.loggedPageSize, facet.loggedFrame))
          return error;
      }
  }
  const bool wasOpen = object.cacheOpen;
  object.openGeneration = object.openEpoch == nodeEpoch ? object.openGeneration + 1 : 1;
  object.openEpoch = nodeEpoch;object.cacheOpen = true;
  if (writePosition(object)) return std::nullopt;
  object.cacheOpen = wasOpen;
  log("open-marker-failed", "\"object\":" + quote(object.objectName) + ",\"errno\":" + std::to_string(errno));
  return "the object open marker could not be written";
}



void DurableLog::maybeCloseMarker(Object& object) {
  if (object.state != ObjectState::LOCAL || recoveryWriteFailed) return;
  if (auto state = recoveryStates.find(object.objectName); state != recoveryStates.end() &&
      (state->second.repairPending || state->second.rebuildPending)) return;
  for (const auto& [facetId, facet] : object.facets)
    if (facet.open || !facet.checkpointSafe ||
        (facet.loggedNodeEpoch == nodeEpoch && facet.loggedSeq > appendedSeq)) return;
  const bool wasOpen = object.cacheOpen;
  object.cacheOpen = false;
  if (!writePosition(object)) object.cacheOpen = wasOpen;
}

void DurableLog::channelEnded(Channel& channel, const std::string& reason) {
  channel.open = false;
  // Bytes already read from the process remain authoritative. In particular a buffered close
  // may remove a facet from openFacets before we decide which objects need repair.
  KJ_IF_SOME(error, kj::runCatchingExceptions([&]() { consumeChannelInbox(channel, false); })) {
    log("channel-drain-failed", "\"processId\":" + quote(channel.processId) + ",\"reason\":" +
        quote(std::string(error.getDescription().cStr())));
  }
  // A write-side failure can precede EOF. Retain an incomplete tail for the reader;
  // explicit close destroys the inbox after this drain.
  std::set<std::string> affected;
  for (const auto& [key, registration] : channel.openFacets) {
    const auto split = key.rfind('/');
    if (split == std::string::npos) continue;
    auto* object = objectOf(key.substr(0, split));
    if (object == nullptr || registration.position != std::make_pair(object->openEpoch, object->openGeneration)) continue;
    auto facet = object->facets.find(uint32_t(decimal(key.substr(split + 1))));
    if (facet == object->facets.end() || facet->second.processId != channel.processId || !facet->second.open) continue;
    facet->second.open = false;affected.insert(object->objectName);
  }
  channel.openFacets.clear();
  for (const auto& name : affected) {
    auto* object = objectOf(name);
    // An ongoing rebuild already has its begin marker. Killing its live
    // process must not restart that rebuild or reset other processes again.
    if (object != nullptr && object->state == ObjectState::LOCAL) markRepair(*object, reason);
    dirtyCacheSizes.insert(name);
  }
}

kj::Promise<void> DurableLog::readPositions(bool slice) {
  std::error_code code;
  const auto directories = co_await objectDirectories(code, slice);
  StartupSlice budget(slice);
  uint64_t restored = 0, removed = 0;
  for (const auto& directory : directories) {
    if (code) break;
    for (std::filesystem::directory_iterator it(directory, code), end;
        !code && it != end; it.increment(code)) {
      if (budget.elapsed()) { co_await timer.afterDelay(0 * kj::MILLISECONDS); budget.reset(); }
      if (it->path().extension() != ".position") continue;
      if (!std::filesystem::is_regular_file(it->symlink_status(code))) continue;
      try {
        const auto bytes = readFile(it->path());
        capnp::MallocMessageBuilder message;
        auto value = message.initRoot<capnp::JsonValue>();
        capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), value);
        auto reader = value.asReader();
        const auto objectName = json::text(reader, "objectName");
        const auto namespaceId = json::text(reader, "namespaceId");
        const auto objectId = json::text(reader, "objectId");
        const auto dataEpoch = decimal(json::text(reader, "dataEpoch"));
        if (namespaceId.size() != 64 || objectId.size() != 64 ||
            objectName != durableHostName(namespaceId, objectId, dataEpoch)) continue;
        auto ref = makeRootStorageRef(namespaceId, objectId, dataEpoch);
        if (it->path() != ref.positionPath(settings.stackDirectory)) continue;
        auto& object = objects[objectName];
        // Positions retain identity and pre-open usage, never a reusable image.
        static_cast<RootStorageRef&>(object) = std::move(ref);
        object.objectName = objectName;
        object.tenant = json::text(reader, "tenant");
        object.shardEpoch = std::max(object.shardEpoch, decimal(json::text(reader, "shardEpoch")));
        object.shard = uint32_t(numberField(reader, "shard"));
        object.bytes = decimal(json::text(reader, "bytes"));
        if (auto state = recoveryStates.find(objectName); state != recoveryStates.end() && state->second.repairPending)
          object.repairGeneration = state->second.repair;
        ++restored;
      } catch (const kj::Exception&) {
        continue;
      }
    }
  }
  if (restored) log("positions-read", "\"objects\":" + std::to_string(restored));
  for (const auto& directory : directories) {
    if (code) break;
    for (std::filesystem::directory_iterator it(directory, code), end;
        !code && it != end; it.increment(code)) {
      if (budget.elapsed()) { co_await timer.afterDelay(0 * kj::MILLISECONDS); budget.reset(); }
      if (it->path().filename().string().ends_with(".position")) continue;
      std::error_code removal;
      std::filesystem::remove_all(it->path(), removal);
      if (removal) {
        ++startupCleanupFailures;
        log("cache-cleanup-failed", "\"file\":" + quote(it->path().filename().string()) +
            ",\"reason\":" + quote(removal.message()));
      } else ++removed;
    }
  }
  if (code) {
    ++startupCleanupFailures;
    log("cache-cleanup-failed", "\"reason\":" + quote(code.message()));
  }
  filesDropped += removed;
  if (removed) log("cache-dropped", "\"reason\":\"rebuild on first open after restart\",\"entries\":" + std::to_string(removed));
}



// ---- Durable Object storage per tenant (the durableObjectBytes quota) ----
bool DurableLog::Catalog::active(const std::string& namespaceId) const {
  if (!namespaces) return true;
  const auto found = namespaces->find(namespaceId);
  return found != namespaces->end() && found->second.active();
}

void DurableLog::setCatalog(Catalog applied) {
  auto before = std::exchange(catalog, std::move(applied));
  if (before.namespaces && catalog.namespaces && before.namespaces != catalog.namespaces)
    tasks.add(forgetNamespaces(std::move(before.namespaces)));
}

// Drops what was learned of the shards of every namespace that was in the catalog and is not in it any more. One that
// never was is newer than the catalog.
kj::Promise<void> DurableLog::forgetNamespaces(std::shared_ptr<const DeploymentState::NamespaceOwners> before) {
  StartupSlice budget(true);
  for (const auto& [namespaceId, owner] : *before) {
    if (!namespaceRegistered(namespaceId)) {
      learnedShardEpochs.erase(learnedShardEpochs.lower_bound({namespaceId, 0}),
          learnedShardEpochs.upper_bound({namespaceId, UINT32_MAX}));
    }
    if (budget.elapsed()) { co_await timer.afterDelay(0 * kj::MILLISECONDS); budget.reset(); }
  }
}

bool DurableLog::namespaceRegistered(const std::string& namespaceId) const {
  return catalog.namespaces && catalog.namespaces->contains(namespaceId);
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
  for (;;) {
    try {
      co_await publishUsage();
      co_await readUsage();
    } catch (const kj::Exception& error) {
      log("usage-failed", "\"error\":" + quote(std::string(error.getDescription().cStr())));
    }
    co_await timer.afterDelay(std::max<uint32_t>(settings.config.usagePublishMs, 1000) * kj::MILLISECONDS);
  }
}

kj::Promise<void> DurableLog::publishUsage() {
  if (!enabled()) co_return;
  eventLoopTrace::Span build(eventLoopTrace::USAGE_BUILD);
  std::map<std::string, uint64_t> mine;
  for (const auto& [tenant, usage]: growth->tenantUsage()) {
    if (usage.localBytes) mine.emplace(tenant, usage.localBytes);
  }
  build.finish(mine.size());
  std::ostringstream out;
  out << "{\"nodeId\":" << quote(settings.nodeId) << ",\"atUnixMs\":" << realClockUnixMs() << ",\"tenants\":{";
  bool first = true;
  for (const auto& [tenant, bytes] : mine) {
    out << (first ? "" : ",") << quote(tenant) << ":\"" << bytes << "\"";
    first = false;
  }
  out << "}}\n";
  try {
    co_await store->put(nodeDurableUsageKey(settings.nodeId), out.str());
    ++usagePublishes;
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

uint64_t DurableLog::knownEpoch(const std::string& namespaceId, uint32_t shard) const {
  const std::pair key{namespaceId, shard};
  const auto learned = learnedShardEpochs.find(key);
  const auto fence = ownerFenceThrough.find(key);
  return std::max(learned == learnedShardEpochs.end() ? 0 : learned->second,
      fence == ownerFenceThrough.end() ? 0 : fence->second + 1);
}

void DurableLog::guardRoot(ObjectResponse accepted, std::function<void()> changed) {
  if (!enabled()) return;
  rootGuard = kj::heap<DurableRootGuard>(*store, timer, std::move(accepted));
  rootGuard->onFence = [changed = std::move(changed)](std::string) { changed(); };
}

void DurableLog::shardEpochLearned(const std::string& namespaceId, uint32_t shard, uint64_t shardEpoch,
    std::shared_ptr<const ObjectResponse> predecessor) {
  const std::pair key{namespaceId, shard};
  auto& known = learnedShardEpochs[key];
  known = std::max(known, shardEpoch);
  if (predecessor) predecessorEpochs[key] = {shardEpoch, std::move(predecessor)};
}

uint32_t DurableLog::fenceOwner(const std::string& namespaceId, uint32_t shard, uint64_t through,
    const std::string& reason, bool notifyShard) {
  if (!through) return 0;
  if (const auto held = predecessorEpochs.find({namespaceId, shard});
      held != predecessorEpochs.end() && held->second.heldEpoch <= through) predecessorEpochs.erase(held);
  auto& boundary = ownerFenceThrough[{namespaceId, shard}];
  if (through > boundary) {
    boundary = through;
    ++ownerFenceEvents;
    log("owner-fenced", "\"namespaceId\":" + quote(namespaceId) + ",\"shard\":" + std::to_string(shard) +
        ",\"throughShardEpoch\":\"" + std::to_string(through) + "\",\"reason\":" + quote(reason));
  }
  // A shard a peer's fenced refusal made this node check is lost once the fence covers the refused record.
  if (!lostShardChecks.empty()) {
    if (const auto watched = lostShardChecks.find({namespaceId, shard});
        watched != lostShardChecks.end() && watched->second <= boundary) {
      ++fencedShardsLost;
      log("shard-lost-fenced", "\"namespaceId\":" + quote(namespaceId) + ",\"shard\":" + std::to_string(shard) +
          ",\"shardEpoch\":\"" + std::to_string(watched->second) + "\"");
      lostShardChecks.erase(watched);
    }
  }
  uint32_t covered = 0;
  for (auto& [name, object] : objects) {
    if (object.namespaceId != namespaceId || object.shard != shard || object.shardEpoch > boundary) continue;
    ++covered;
    isolateObjectPending(object, reason);
    markObjectGone(object);
  }
  if (notifyShard && ownerFenceHook) ownerFenceHook(namespaceId, shard, boundary);
  return covered;
}

void DurableLog::shardGone(const std::string& namespaceId, uint32_t shard, uint64_t shardEpoch,
    const std::string& reason, uint32_t droppedAlarms) {
  // DurableShards has given the shard up itself: the loss is not reported back to it.
  const auto count = fenceOwner(namespaceId, shard, shardEpoch, reason, false);
  if (count || droppedAlarms)
    log("shard-gone", "\"namespaceId\":" + quote(namespaceId) + ",\"shard\":" + std::to_string(shard) +
            ",\"objects\":" + std::to_string(count) + ",\"alarms\":" + std::to_string(droppedAlarms) +
            ",\"reason\":" + quote(reason));
}

// ---- As a peer of other nodes ----

std::string DurableLog::openIncoming(const std::string& nodeId, uint64_t ownerEpoch, const std::string& instance,
    const std::string& destinationEpoch, uint64_t firstSeq, uint64_t& streamId, bool persistent, bool multipart) {
  if (!enabled()) return "this node keeps no Durable Object log";
  if (!nodeIdName(nodeId) || !ownerEpoch) return "the session does not name a node and an epoch";
  if (!destinationEpoch.empty() && !membership.heldEpochs.contains(destinationEpoch))
    return "this node does not hold the epoch the stream is for";
  if (persistent && ((!hooks.peerJournal && !hooks.appendPeerJournal) || stopped || epochChanging || !nodeEpoch || instance.empty() ||
      destinationEpoch != std::to_string(nodeEpoch))) return "persistent peer append is unavailable";
  if (multipart && !persistent) return "multipart WAL requires persistent peer append";
  // One stream per owner epoch: an owner that opens a new one leaves the old one's records where they are until a
  // segment covers them or the owner says they are isolated.
  for (auto it = incoming.begin(); it != incoming.end(); ++it) {
    auto& buffer = it->second;
    if (buffer.nodeId == nodeId && buffer.nodeEpoch == ownerEpoch && buffer.instance == instance &&
        persistent == (buffer.receiverEpoch != 0)) {
      if (buffer.multipart && !multipart) return "a retained multipart stream requires multipart support";
      buffer.multipart = multipart;
      streamId = it->first;
      buffer.openedAtMs = monotonicTimeMs();
      // The pieces of a record the previous stream was carrying are not part of what this one sends.
      clearIncomingFragment(buffer);
      if (persistent) {
        buffer.heldRetry.reset();
        buffer.fragmentedJournalRetry.reset();
        buffer.needsAppendStart = false;
        // Keep the appended records and existing queue, while any delayed
        // completion from a retired sink loses the authority to grant credit.
        auto retained = incoming.extract(it);
        streamId = ++nextStreamId;
        retained.key() = streamId;
        retained.mapped().streamId = streamId;
        if (retained.mapped().receiverEpoch != nodeEpoch) retained.mapped().acceptedSeq = 0;
        retained.mapped().receiverEpoch = nodeEpoch;
        incoming.insert(std::move(retained));
      }
      return {};
    }
  }
  streamId = ++nextStreamId;
  auto& buffer = incoming[streamId];
  buffer.nodeId = nodeId;
  buffer.nodeEpoch = ownerEpoch;
  buffer.instance = instance;
  buffer.streamId = streamId;
  buffer.receiverEpoch = persistent ? nodeEpoch : 0;
  buffer.multipart = multipart;
  // A protected stream's append start is not a durable publication watermark.
  buffer.droppedTo = !persistent && firstSeq ? firstSeq - 1 : 0;
  buffer.openedAtMs = monotonicTimeMs();
  log("peer-stream", "\"owner\":" + quote(nodeId) + ",\"ownerEpoch\":\"" + std::to_string(ownerEpoch) +
          "\",\"firstSeq\":\"" + std::to_string(firstSeq) + "\",\"stream\":\"" + std::to_string(streamId) + "\"");
  return {};
}

bool DurableLog::incomingRoom(uint64_t bytes) const {
  const auto available = settings.config.peerBufferBytes - std::min(incomingBytes, settings.config.peerBufferBytes);
  return bytes <= available - std::min(pendingPeerAppendBytes, available);
}

uint64_t DurableLog::peerJournalIndexLimit() const {
  return std::min(settings.config.peerBufferBytes / 4, hooks.peerJournal->diskByteLimit());
}

uint64_t DurableLog::peerJournalRecordCharge(const LogRecord& record, size_t retryChecksumCapacity) {
  // Count the held payload slot, its position, the credit slot and both
  // levels of the object index. Charge the object slot per record even
  // when several records share it, with room for tree and allocator overhead.
  constexpr uint64_t fixed = sizeof(std::pair<const uint64_t, std::string>) +
      sizeof(std::pair<const uint64_t, PeerBuffer::HeldPosition>) + 2 * sizeof(uint64_t) +
      sizeof(std::pair<const std::string, std::set<uint64_t>>) + 5 * 64;
  return fixed + 2 * (record.objectName.capacity() + 1) + record.storageId.capacity() + 1 +
      record.facetName.capacity() + 1 + retryChecksumCapacity * sizeof(uint32_t);
}

void DurableLog::clearIncomingFragment(PeerBuffer& buffer) {
  incomingBytes -= std::min<uint64_t>(incomingBytes, buffer.fragment.size());
  buffer.bytes -= std::min<uint64_t>(buffer.bytes, buffer.fragment.size());
  std::string().swap(buffer.fragment);
}

DurableLog::AppendResult DurableLog::prepareIncoming(PeerBuffer& buffer, std::string_view& bytes,
    bool partial, std::string& whole) {
  AppendResult result{buffer.answeredSeq(), {}};
  if (!bytes.empty()) MemoryWatermark::noteDaemonAppend();
  if (partial) {
    // A piece of a record the next calls complete: held, counted, and taken only when the record is whole.
    const bool tooLarge = buffer.fragment.size() + bytes.size() > tailRecordBytes() + 4;
    if (!incomingRoom(bytes.size()) || tooLarge) {
      if (tooLarge) ++recordLimitRefusals;
      ++bufferRefusals;
      clearIncomingFragment(buffer);
      result.accepted = buffer.answeredSeq();
      result.refusal = tooLarge ? "a fragmented record exceeds the recoverable RPC limit"
          : "full: this node buffers durableObjects.peerBufferBytes for the owners it is a peer of";
      return result;
    }
    buffer.fragment += std::string(bytes);
    buffer.bytes += bytes.size();
    incomingBytes += bytes.size();
    result.accepted = buffer.answeredSeq();
    return result;
  }
  if (!buffer.fragment.empty()) {
    whole = std::move(buffer.fragment);
    buffer.fragment.clear();
    incomingBytes -= std::min<uint64_t>(incomingBytes, whole.size());
    buffer.bytes -= std::min<uint64_t>(buffer.bytes, whole.size());
    whole += std::string(bytes);
    bytes = whole;
  }
  // A record this node already holds, sent again after a reconnect, is taken again (as a duplicate) rather than
  // refused for room it does not need.
  if (!incomingRoom(bytes.size()) && !buffer.holdsFramed(bytes)) {
    ++bufferRefusals;
    ++buffer.refusedRecords;
    result.accepted = buffer.answeredSeq();
    result.refusal = "full: this node buffers durableObjects.peerBufferBytes for the owners it is a peer of";
  }
  return result;
}

bool DurableLog::holdIncoming(PeerBuffer& buffer, LogRecord&& record, const std::string& encoded,
    uint64_t receiptEpoch, std::optional<TransactionPart> part,
    std::optional<PeerJournalDataLocation> journalLocation, std::vector<uint32_t> retryChunkChecksums,
    uint64_t indexCharge) {
  const auto sequence = record.nodeSeq;
  const bool inserted = buffer.held.try_emplace(sequence, encoded).second;
  if (inserted) {
    buffer.bytes += encoded.size();
    incomingBytes += encoded.size();
    ++buffer.records;
    std::string().swap(record.frameBytes);
    std::string().swap(record.header);
    buffer.byObject[record.objectName].insert(sequence);
    buffer.positions.emplace(sequence, PeerBuffer::HeldPosition{std::move(record), receiptEpoch, part, journalLocation,
        std::move(retryChunkChecksums), uint32_t(encoded.size()), indexCharge});
    if (receiptEpoch) buffer.uncredited.insert(sequence);
  }
  if (!receiptEpoch) buffer.acceptedSeq = std::max(buffer.acceptedSeq, sequence);
  return inserted;
}

void DurableLog::incomingGap(uint64_t streamId) {
  auto found = incoming.find(streamId);
  if (found == incoming.end()) return;
  auto& buffer = found->second;
  ++bufferRefusals;
  if (!buffer.receiverEpoch) return clearIncomingFragment(buffer);
  buffer.heldRetry.reset();
  buffer.fragmentedJournalRetry.reset();
  buffer.needsAppendStart = true;
}

// Legacy sessions still answer after memory admission. Protected sessions can
// only grant credit through the append worker's receipt.
DurableLog::AppendResult DurableLog::appendIncoming(uint64_t streamId, std::string_view bytes, bool partial) {
  auto found = incoming.find(streamId);
  if (found == incoming.end()) return {0, "this stream is not open"};
  auto& buffer = found->second;
  if (buffer.receiverEpoch) return {0, "this stream requires a filesystem append"};
  std::string whole;
  auto result = prepareIncoming(buffer, bytes, partial, whole);
  if (partial || !result.refusal.empty()) return result;
  std::string error;
  auto records = splitRecords(bytes, &error);
  if (!error.empty()) {
    result.accepted = buffer.answeredSeq();
    result.refusal = "the records are cut short: " + error;
    return result;
  }
  for (const auto& encoded : records) {
    if (encoded.size() > tailRecordBytes()) {
      ++recordLimitRefusals;
      result.accepted = buffer.answeredSeq();
      result.refusal = "a record exceeds the recoverable RPC limit";
      return result;
    }
    std::string reason;
    auto record = decodeLogRecord(encoded, &reason);
    if (!record) {
      // Reject corrupt or malformed records before they enter the peer buffer used for rebuilds.
      result.accepted = buffer.answeredSeq();
      result.refusal = "a record does not add up: " + reason;
      log("record-refused", "\"owner\":" + quote(buffer.nodeId) + ",\"reason\":" + quote(reason));
      return result;
    }
    if (record->nodeEpoch != buffer.nodeEpoch) {
      result.accepted = buffer.answeredSeq();
      result.refusal = "a record of another epoch of the owner";
      return result;
    }
    // A record this node already holds, sent again after the owner reconnected, was taken before any floor that
    // would refuse it now and is in a newer owner's tail: it is taken again as a duplicate, not refused -- refusing it
    // would hold back the owner's answers for its other shards until a trim. Only the same bytes are that record; a
    // different record under a held sequence is checked like any new one.
    if (record->nodeSeq <= buffer.droppedTo || buffer.isolated.contains(record->nodeSeq)) continue;
    const auto heldAt = buffer.held.find(record->nodeSeq);
    const bool duplicate = heldAt != buffer.held.end() && heldAt->second == encoded;
    if (record->kind != LogRecordKind::SEAL && !duplicate) {
      const auto known = knownEpoch(record->objectName.substr(0, record->objectName.find('/')), record->shard);
      if (known != 0 && record->shardEpoch < known) {
        ++fencedRecords;
        // The refused record is not held, so no answer of this stream may reach it until the owner drops it.
        if (record->nodeSeq > buffer.droppedTo && !buffer.isolated.contains(record->nodeSeq))
          buffer.fencedSeqs.insert(record->nodeSeq);
        result.accepted = buffer.answeredSeq();
        result.refusal = "fenced: this node knows a newer epoch of the shard";
        log("record-fenced", "\"owner\":" + quote(buffer.nodeId) + ",\"shard\":" + std::to_string(record->shard) +
                ",\"theirs\":\"" + std::to_string(record->shardEpoch) + "\",\"known\":\"" + std::to_string(known) + "\"");
        return result;
      }
    }
    holdIncoming(buffer, std::move(*record), encoded);
  }
  buffer.lastAppendMs = monotonicTimeMs();
  result.accepted = buffer.answeredSeq();
  return result;
}

kj::Promise<DurableLog::AppendResult> DurableLog::appendPersistentIncoming(
    uint64_t streamId, std::string_view bytes, bool partial, uint32_t recordOffset) {
  auto* current = currentPersistentIncoming(streamId);
  if (!current) {
    return AppendResult{0, "this persistent stream is not open"};
  }
  auto& buffer = *current;
  if (buffer.controlFailed) return AppendResult{0, "full: peer journal control durability is unresolved"};
  // Count completion entries even when they carry no payload. Share the owner
  // quota across its epochs, instances and reconnects while their calls drain.
  auto owner = pendingPeerAppendCallsByOwner.find(buffer.nodeId);
  if (pendingPeerAppendCalls >= MAX_PENDING_PEER_APPEND_CALLS ||
      (owner != pendingPeerAppendCallsByOwner.end() && owner->second >= MAX_PENDING_PEER_APPEND_CALLS_PER_OWNER)) {
    incomingGap(streamId);
    return AppendResult{0, "full: too many persistent peer append calls are pending"};
  }
  // A rejected piece leaves a gap. Previously admitted calls keep their place
  // in the chain, but new continuations cannot use their reassembly state.
  if (buffer.needsAppendStart && recordOffset != 0) {
    ++bufferRefusals;
    return AppendResult{0, "full: retry the persistent record from its first piece"};
  }
  buffer.needsAppendStart = false;
  if (recordOffset == 0) buffer.fragmentedJournalRetry.reset();
  const bool continuingRetry = recordOffset != 0 && buffer.heldRetry.has_value();
  const auto heldMatch = buffer.matchHeldAppend(bytes, partial, recordOffset);
  const auto duplicate = heldMatch && !heldMatch->diskOnly ? std::optional(heldMatch->sequence) : std::nullopt;
  std::optional<JournalRetry> journalRetry;
  auto fragmented = buffer.fragmentedJournalRetry;
  std::shared_ptr<PeerRecoveryStaging> retryStaging;
  std::string journalRefusal;
  uint32_t checksum = 0;
  if (heldMatch && heldMatch->diskOnly) {
    const auto position = buffer.positions.find(heldMatch->sequence);
    if (partial && position != buffer.positions.end() && !position->second.retryChunkChecksums.empty() &&
        position->second.journalLocation) {
      if (heldMatch->declaredRecordBytes != position->second.encodedLength) {
        buffer.needsAppendStart = true;
        journalRefusal = "conflicting bytes or length for a persistent record";
      } else {
        fragmented = std::make_shared<FragmentedJournalRetry>(FragmentedJournalRetry{
            {heldMatch->sequence, position->second.receiverEpoch, *position->second.journalLocation},
            position->second.encodedLength + 4});
      }
    } else if (partial || bytes.size() > APPEND_CHUNK_BYTES) {
      buffer.needsAppendStart = true;
      journalRefusal = "full: a disk-only retry requires a complete append chunk";
    } else if (heldMatch->declaredRecordBytes != bytes.size() - 4) {
      journalRefusal = "conflicting bytes or length for a persistent record";
    } else if (!hooks.peerJournal || position == buffer.positions.end() || !position->second.journalLocation) {
      journalRefusal = "the persistent record has no readable journal receipt";
    } else if (!peerRecoveryStaging.expired()) {
      journalRefusal = "full: peer journal recovery staging is in use";
    } else {
      // Reserve recovery staging before copying this one append chunk, even
      // when the holder has no ordinary incoming payload budget left.
      retryStaging = std::make_shared<PeerRecoveryStaging>();
      peerRecoveryStaging = retryStaging;
      journalRetry = JournalRetry{heldMatch->sequence, position->second.receiverEpoch, *position->second.journalLocation};
    }
  }
  if (fragmented) {
    journalRefusal = admitFragmentedJournalRetry(buffer, *fragmented, recordOffset, bytes.size(), partial,
        retryStaging, checksum);
    if (!journalRefusal.empty()) {
      buffer.fragmentedJournalRetry.reset();
      buffer.needsAppendStart = true;
      fragmented.reset();
    }
  }
  const bool full = !incomingRoom(bytes.size());
  const bool conflictingRetry = continuingRetry && !duplicate;
  const auto admittedAt = hooks.peerJournal ? hooks.peerJournal->now() : PeerJournalWorker::Clock::now();
  const auto fragmentCharge = fragmented ? bytes.size() : 0;
  if (fragmented) retryStaging->retryBytes += fragmentCharge;
  auto releaseRetry = kj::defer([staging = retryStaging, fragmentCharge] {
    if (fragmentCharge) staging->retryBytes -= fragmentCharge;
  });
  std::string queued;
  if (fragmented) queued = bytes.substr(recordOffset == 0 ? 4 : 0);
  else if (journalRetry) queued = bytes.substr(4);
  else if (journalRefusal.empty() && !full && !duplicate && !conflictingRetry) queued = bytes;
  const auto queuedBytes = (fragmented || journalRetry) ? 0 : queued.size();
  const auto endOffset = fragmented ? recordOffset + uint32_t(bytes.size()) : 0;
  if (fragmented) {
    fragmented->admittedThrough = endOffset;
    buffer.fragmentedJournalRetry = partial ? fragmented : nullptr;
  }
  auto reply = kj::newPromiseAndFulfiller<AppendResult>();
  if (owner == pendingPeerAppendCallsByOwner.end()) {
    owner = pendingPeerAppendCallsByOwner.try_emplace(buffer.nodeId, 0).first;
  }
  ++owner->second;
  pendingPeerAppendBytes += queuedBytes;
  ++pendingPeerAppendCalls;
  auto& tail = buffer.appendTail;
  kj::Promise<void> prior = tail ? tail->addBranch() : kj::Promise<void>(kj::READY_NOW);
  tail.emplace(prior.then([this, streamId, partial, recordOffset, full, duplicate, conflictingRetry, admittedAt,
                            queuedBytes, journalRetry, fragmented = std::move(fragmented), endOffset, checksum,
                            releaseRetry = kj::mv(releaseRetry),
                            journalRefusal = std::move(journalRefusal),
                            queued = std::move(queued)]() mutable -> kj::Promise<AppendResult> {
    pendingPeerAppendBytes -= queuedBytes;
    if (fragmented) {
      return retryPersistentJournalPiece(streamId, std::move(fragmented), recordOffset, endOffset, checksum,
          std::move(queued)).attach(kj::mv(releaseRetry));
    }
    if (journalRetry) {
      return retryPersistentJournal(streamId, *journalRetry, std::move(queued)).attach(kj::mv(releaseRetry));
    }
    if (!journalRefusal.empty()) {
      auto* buffer = currentPersistentIncoming(streamId);
      if (!buffer) return AppendResult{0, "this persistent stream was retired"};
      clearIncomingFragment(*buffer);
      return AppendResult{0, std::move(journalRefusal)};
    }
    if (duplicate || conflictingRetry || full) {
      auto* buffer = currentPersistentIncoming(streamId);
      if (!buffer) return AppendResult{0, "this persistent stream was retired"};
      // The compact reply waits behind earlier appends. Recheck the record
      // when its turn comes rather than granting a receipt at queue admission.
      if (recordOffset == 0 || !duplicate) clearIncomingFragment(*buffer);
      if (duplicate) return creditPersistentRecord(*buffer, *duplicate, partial);
      if (conflictingRetry) return AppendResult{0, "conflicting bytes or length for a persistent record"};
      ++bufferRefusals;
      return AppendResult{0, "full: the persistent peer append queue is full"};
    }
    return appendPersistentRecord(streamId, std::move(queued), partial, recordOffset, admittedAt);
  }).catch_([this](kj::Exception&& error) {
    log("peer-journal-append-failed", "\"reason\":" + quote(error.getDescription().cStr()));
    return AppendResult{0, "the peer journal could not append"};
  }).then([this, owner, reply = kj::mv(reply.fulfiller)](AppendResult result) mutable {
    --pendingPeerAppendCalls;
    if (--owner->second == 0) pendingPeerAppendCallsByOwner.erase(owner);
    reply->fulfill(std::move(result));
  }).fork());
  // The file job and its accounting finish even when an RPC is cancelled.
  tasks.add(tail->addBranch());
  return kj::mv(reply.promise);
}

DurableLog::PeerBuffer* DurableLog::currentPersistentIncoming(uint64_t streamId) {
  auto found = incoming.find(streamId);
  if (found == incoming.end() || !found->second.streamId || stopped || epochChanging || !nodeEpoch ||
      found->second.receiverEpoch != nodeEpoch) {
    return nullptr;
  }
  return &found->second;
}

bool DurableLog::persistentControlOwner(const PeerBuffer& buffer) const {
  const auto owner = membership.members.find(buffer.nodeId);
  return owner != membership.members.end() && owner->second.epoch == std::to_string(buffer.nodeEpoch) &&
      owner->second.instance == buffer.instance;
}

std::string DurableLog::persistentRecordRefusal(PeerBuffer& buffer, const LogRecord& record) {
  if (record.nodeSeq <= buffer.droppedTo || buffer.isolated.contains(record.nodeSeq)) {
    return "the persistent record was retired";
  }
  const auto namespaceId = record.objectName.substr(0, record.objectName.find('/'));
  if (record.shardEpoch < knownEpoch(namespaceId, record.shard)) {
    ++fencedRecords;
    buffer.fencedSeqs.insert(record.nodeSeq);
    return "fenced: this node knows a newer epoch of the shard";
  }
  return {};
}

DurableLog::AppendResult DurableLog::creditPersistentRecord(PeerBuffer& buffer, uint64_t sequence, bool partial) {
  const auto position = buffer.positions.find(sequence);
  if (position == buffer.positions.end()) return {0, "the persistent record was retired"};
  // Older receipts stay available to recovery. The recovery/control path
  // must reconcile their provenance before a new receiver epoch can use them.
  if (position->second.receiverEpoch != buffer.receiverEpoch) {
    return {0, "the persistent record belongs to an earlier receiver epoch"};
  }
  if (hooks.peerJournal && !position->second.journalLocation) return {0, "the persistent record has no journal location"};
  const auto through = partial ? sequence - 1 : sequence;
  if (auto refusal = persistentRecordRefusal(buffer, position->second.record); !refusal.empty()) {
    return {std::min(through, buffer.answeredSeq()), std::move(refusal)};
  }
  if (buffer.controlBlocksCredit()) return {0, "full: peer journal control is not durable"};
  if (hooks.peerJournal) {
    if (auto refusal = hooks.peerJournal->creditRefusal(); !refusal.empty()) return {0, std::move(refusal)};
  }
  if (!partial && buffer.uncredited.erase(sequence)) {
    buffer.acceptedSeq = std::max(buffer.acceptedSeq, sequence);
    buffer.lastAppendMs = monotonicTimeMs();
  }
  return {std::min(through, buffer.answeredSeq()), {}};
}

bool DurableLog::holdsJournalReceipt(const PeerBuffer& buffer, const JournalRetry& retry) {
  const auto position = buffer.positions.find(retry.sequence);
  return position != buffer.positions.end() && position->second.receiverEpoch == retry.receiverEpoch &&
      position->second.journalLocation == retry.location;
}

kj::Promise<DurableLog::AppendResult> DurableLog::retryPersistentJournal(
    uint64_t streamId, JournalRetry retry, std::string encoded) {
  auto* buffer = currentPersistentIncoming(streamId);
  if (!buffer) co_return AppendResult{0, "this persistent stream was retired"};
  clearIncomingFragment(*buffer);
  if (buffer->receiverEpoch != retry.receiverEpoch)
    co_return AppendResult{0, "the persistent record belongs to an earlier receiver epoch"};
  if (!holdsJournalReceipt(*buffer, retry)) co_return AppendResult{0, "the persistent record was retired"};
  if (buffer->controlBlocksCredit()) co_return AppendResult{0, "full: peer journal control is not durable"};
  if (auto refusal = persistentRecordRefusal(*buffer, buffer->positions.at(retry.sequence).record); !refusal.empty())
    co_return AppendResult{0, std::move(refusal)};

  const PeerJournalSource source{buffer->nodeId, buffer->nodeEpoch, buffer->instance, retry.receiverEpoch};
  const auto worker = hooks.peerJournal;
  bool sameBytes;
  try {
    // Start the read inside the handler for its synchronous admission refusal.
    const auto frame = co_await worker->readSynced(retry.location, source, retry.sequence);
    sameBytes = frame.entry().encoded == encoded;
  } catch (const kj::Exception& error) {
    log("peer-journal-retry-read-failed", "\"owner\":" + quote(source.nodeId) +
        ",\"sequence\":" + std::to_string(retry.sequence) + ",\"reason\":" + quote(error.getDescription().cStr()));
    co_return AppendResult{0, "full: the peer journal could not verify a persistent retry"};
  }
  buffer = currentPersistentIncoming(streamId);
  if (!buffer) co_return AppendResult{0, "this persistent stream was retired"};
  if (!holdsJournalReceipt(*buffer, retry)) co_return AppendResult{0, "the persistent record was retired"};
  if (!sameBytes) co_return AppendResult{0, "conflicting bytes for a persistent record"};
  co_return creditPersistentRecord(*buffer, retry.sequence, false);
}

std::string DurableLog::admitFragmentedJournalRetry(PeerBuffer& buffer, FragmentedJournalRetry& retry,
    uint32_t recordOffset, size_t bytes, bool partial, std::shared_ptr<PeerRecoveryStaging>& staging,
    uint32_t& checksum) {
  if (retry.failed || retry.admittedThrough != recordOffset)
    return "full: retry the persistent record from its first piece";
  if (recordOffset >= retry.framedLength || recordOffset % APPEND_CHUNK_BYTES != 0 ||
      bytes != std::min<size_t>(APPEND_CHUNK_BYTES, retry.framedLength - recordOffset) ||
      partial != (bytes < retry.framedLength - recordOffset)) {
    return "conflicting bytes or length for a persistent record";
  }
  if (buffer.receiverEpoch != retry.receipt.receiverEpoch)
    return "the persistent record belongs to an earlier receiver epoch";
  if (!hooks.peerJournal || !holdsJournalReceipt(buffer, retry.receipt))
    return "the persistent record has no readable journal receipt";
  if (buffer.controlBlocksCredit()) return "full: peer journal control is not durable";
  const auto& checksums = buffer.positions.at(retry.receipt.sequence).retryChunkChecksums;
  const auto index = recordOffset / APPEND_CHUNK_BYTES;
  if (index >= checksums.size()) return "the persistent record has no retry piece checksum";

  auto available = peerRecoveryStaging.lock();
  if (available) {
    if (retry.staging.lock() != available || bytes > APPEND_WINDOW_BYTES - available->retryBytes)
      return "full: peer journal recovery staging is in use";
  } else {
    available = std::make_shared<PeerRecoveryStaging>();
    retry.staging = available;
    peerRecoveryStaging = available;
  }
  staging = std::move(available);
  checksum = checksums[index];
  return {};
}

kj::Promise<DurableLog::AppendResult> DurableLog::retryPersistentJournalPiece(uint64_t streamId,
    std::shared_ptr<FragmentedJournalRetry> retry, uint32_t recordOffset, uint32_t endOffset, uint32_t checksum,
    std::string encoded) {
  const auto& receipt = retry->receipt;
  const auto sequence = receipt.sequence;
  const auto partial = endOffset < retry->framedLength;
  bool verified = false;
  KJ_DEFER(if (!verified) retry->failed = true);
  // Admission may be ahead of comparison because the owner pipelines pieces.
  // Only the ordered chain can advance the prefix that has actually matched.
  if (retry->failed || retry->verifiedThrough != recordOffset)
    co_return AppendResult{0, "full: retry the persistent record from its first piece"};
  auto* buffer = currentPersistentIncoming(streamId);
  if (!buffer) co_return AppendResult{0, "this persistent stream was retired"};
  if (recordOffset == 0) clearIncomingFragment(*buffer);
  if (buffer->receiverEpoch != receipt.receiverEpoch)
    co_return AppendResult{0, "the persistent record belongs to an earlier receiver epoch"};
  if (!holdsJournalReceipt(*buffer, receipt)) co_return AppendResult{0, "the persistent record was retired"};
  if (buffer->controlBlocksCredit()) co_return AppendResult{0, "full: peer journal control is not durable"};
  if (auto refusal = persistentRecordRefusal(*buffer, buffer->positions.at(sequence).record); !refusal.empty())
    co_return AppendResult{0, std::move(refusal)};

  const PeerJournalSource source{buffer->nodeId, buffer->nodeEpoch, buffer->instance, receipt.receiverEpoch};
  const auto worker = hooks.peerJournal;
  bool sameBytes;
  try {
    sameBytes = co_await worker->compareSyncedRetryChunk(
        receipt.location, source, sequence, recordOffset, checksum, std::move(encoded));
  } catch (const kj::Exception& error) {
    log("peer-journal-retry-read-failed", "\"owner\":" + quote(source.nodeId) +
        ",\"sequence\":" + std::to_string(sequence) + ",\"offset\":" + std::to_string(recordOffset) +
        ",\"reason\":" + quote(error.getDescription().cStr()));
    co_return AppendResult{0, "full: the peer journal could not verify a persistent retry"};
  }
  buffer = currentPersistentIncoming(streamId);
  if (!buffer) co_return AppendResult{0, "this persistent stream was retired"};
  if (!holdsJournalReceipt(*buffer, receipt)) co_return AppendResult{0, "the persistent record was retired"};
  if (!sameBytes) co_return AppendResult{0, "conflicting bytes for a persistent record"};
  auto result = creditPersistentRecord(*buffer, sequence, partial);
  if (result.refusal.empty()) {
    retry->verifiedThrough = endOffset;
    verified = true;
  }
  co_return result;
}

kj::Promise<DurableLog::AppendResult> DurableLog::appendPersistentRecord(
    uint64_t streamId, std::string bytes, bool partial, uint32_t recordOffset,
    std::chrono::steady_clock::time_point admittedAt) {
  auto* buffer = currentPersistentIncoming(streamId);
  if (!buffer) co_return AppendResult{0, "this persistent stream was retired"};
  if (buffer->fragment.size() != recordOffset) {
    clearIncomingFragment(*buffer);
    if (recordOffset != 0) co_return AppendResult{0, "missing pieces of a persistent record"};
  }
  std::string whole;
  std::string_view input(bytes);
  auto result = prepareIncoming(*buffer, input, partial, whole);
  if (partial || !result.refusal.empty()) co_return result;

  Reader frame{input};
  const auto length = frame.u32();
  if (!frame.ok || length != input.size() - 4) {
    co_return AppendResult{result.accepted, "a persistent append requires exactly one complete record"};
  }
  if (length > tailRecordBytes()) {
    ++recordLimitRefusals;
    co_return AppendResult{result.accepted, "a record exceeds the recoverable RPC limit"};
  }
  auto encoded = std::make_shared<const std::string>(input.substr(4));
  std::string().swap(bytes);
  std::string().swap(whole);
  pendingPeerAppendBytes += encoded->size();
  KJ_DEFER(pendingPeerAppendBytes -= encoded->size());
  const PeerJournalSource source{buffer->nodeId, buffer->nodeEpoch, buffer->instance, buffer->receiverEpoch};
  const auto worker = hooks.peerJournal;
  std::optional<PeerJournalWorker::Validated> validated;
  std::optional<TransactionRecord> record;
  if (isTransactionPart(*encoded) && !buffer->multipart) {
    co_return AppendResult{0, "this protected stream does not support multipart WAL"};
  }
  if (worker) {
    auto validation = co_await worker->validate(source, encoded, buffer->multipart);
    if (!validation.record) co_return AppendResult{0, std::move(validation.refusal)};
    validated = std::move(validation.record);
    record.emplace(TransactionRecord{validated->metadata(), validated->transactionPart()});
    buffer = currentPersistentIncoming(streamId);
    if (!buffer) co_return AppendResult{0, "this persistent stream was retired"};
  } else {
    record = decodeTransactionMetadata(*encoded);
  }
  if (!record || record->record.kind == LogRecordKind::SEAL ||
      record->record.nodeEpoch != buffer->nodeEpoch || !record->record.nodeSeq) {
    co_return AppendResult{result.accepted, "invalid record for this persistent peer stream"};
  }
  const auto sequence = record->record.nodeSeq;
  if (auto existing = buffer->held.find(sequence); existing != buffer->held.end()) {
    if (existing->second != *encoded) co_return AppendResult{0, "conflicting bytes for a persistent record"};
    co_return creditPersistentRecord(*buffer, sequence, false);
  }
  if (auto refusal = persistentRecordRefusal(*buffer, record->record); !refusal.empty()) {
    co_return AppendResult{buffer->answeredSeq(), std::move(refusal)};
  }

  PeerJournalFile::Position receipt;
  std::optional<PeerJournalDataLocation> journalLocation;
  std::vector<uint32_t> retryChunkChecksums;
  uint64_t indexCharge = 0;
  KJ_DEFER(peerJournalIndexBytes -= indexCharge);
  if (worker) {
    const auto charge = peerJournalRecordCharge(record->record, validated->retryChecksumCapacity());
    const auto limit = peerJournalIndexLimit();
    if (charge > limit - std::min(peerJournalIndexBytes, limit)) {
      ++bufferRefusals;
      co_return AppendResult{0, "full: peer journal record index budget"};
    }
    peerJournalIndexBytes += charge;
    indexCharge = charge;
    auto appended = co_await worker->append(std::move(*validated), admittedAt);
    if (!appended.position) co_return AppendResult{0, std::move(appended.refusal)};
    KJ_REQUIRE(appended.dataGeneration != 0, "the peer journal returned a receipt without a file generation");
    receipt = *appended.position;
    journalLocation = PeerJournalDataLocation{appended.dataGeneration, receipt};
    retryChunkChecksums = std::move(appended.retryChunkChecksums);
  } else {
    receipt = co_await hooks.appendPeerJournal(source, encoded);
  }
  KJ_REQUIRE(receipt.end >= receipt.offset && receipt.end - receipt.offset >= encoded->size(),
      "the peer journal returned an incomplete append receipt");
  buffer = currentPersistentIncoming(streamId);
  // A reconnect rotates the stream id but retains the source queue and records.
  // Retain a late receipt under its original receiver epoch even if this
  // source now has a stream in a different epoch.
  auto* retained = buffer;
  if (!retained) {
    for (auto& [id, candidate] : incoming) {
      if (candidate.receiverEpoch && candidate.nodeId == source.nodeId &&
          candidate.nodeEpoch == source.nodeEpoch && candidate.instance == source.instance) {
        retained = &candidate;
        break;
      }
    }
  }
  if (retained && sequence > retained->droppedTo && !retained->isolated.contains(sequence)) {
    if (holdIncoming(*retained, std::move(record->record), *encoded, source.receiverEpoch, record->part, journalLocation,
        std::move(retryChunkChecksums), indexCharge)) indexCharge = 0;
  }
  if (!buffer) co_return AppendResult{0, "this persistent stream was retired"};
  co_return creditPersistentRecord(*buffer, sequence, false);
}

struct FramedRecordPrefix {
  uint32_t length;
  uint64_t sequence;
};

static std::optional<FramedRecordPrefix> framedRecordPrefix(std::string_view framed) {
  if (framed.size() < 13) return std::nullopt;
  Reader reader{framed};
  const auto length = reader.u32();
  reader.u8();
  return FramedRecordPrefix{length, reader.u64()};
}

std::optional<DurableLog::PeerBuffer::HeldMatch> DurableLog::PeerBuffer::matchHeldAppend(
    std::string_view chunk, bool partial, uint32_t recordOffset) {
  const auto retry = std::exchange(heldRetry, std::nullopt);
  std::optional<FramedRecordPrefix> prefix;
  uint64_t sequence;
  size_t matched = 0;
  if (recordOffset == 0) {
    prefix = framedRecordPrefix(chunk);
    if (!prefix) return std::nullopt;
    sequence = prefix->sequence;
    chunk.remove_prefix(4);
  } else {
    if (!retry || retry->nextOffset != recordOffset) return std::nullopt;
    sequence = retry->sequence;
    matched = recordOffset - 4;
  }
  // Held bytes already have a filesystem receipt. Trim or drop can remove a
  // sequence, but its bytes cannot change in place.
  const auto entry = held.find(sequence);
  if (entry == held.end()) return std::nullopt;
  if (entry->second.empty() && prefix) return HeldMatch{sequence, true, prefix->length};
  if (matched > entry->second.size() || (prefix && prefix->length != entry->second.size())) return std::nullopt;
  const std::string_view encoded = entry->second;
  const auto remaining = encoded.size() - matched;
  if (chunk.empty() || chunk.size() > remaining || partial != (chunk.size() < remaining) ||
      encoded.substr(matched, chunk.size()) != chunk) return std::nullopt;
  if (partial) heldRetry = HeldRetry{sequence, 4 + matched + chunk.size()};
  return HeldMatch{sequence, false};
}

bool DurableLog::PeerBuffer::holdsFramed(std::string_view framed) const {
  const auto prefix = framedRecordPrefix(framed);
  return prefix && prefix->length == framed.size() - 4 &&
      (held.contains(prefix->sequence) || prefix->sequence <= droppedTo || isolated.contains(prefix->sequence));
}

uint64_t DurableLog::PeerBuffer::forgetPosition(uint64_t sequence) {
  uncredited.erase(sequence);
  auto position = positions.find(sequence);
  if (position == positions.end()) return 0;
  auto indexed = byObject.find(position->second.record.objectName);
  KJ_DASSERT(indexed != byObject.end() && indexed->second.contains(sequence));
  indexed->second.erase(sequence);
  if (indexed->second.empty()) byObject.erase(indexed);
  const auto indexCharge = position->second.indexCharge;
  positions.erase(position);
  return indexCharge;
}

void DurableLog::trimIncoming(uint64_t streamId, uint64_t upTo) {
  auto found = incoming.find(streamId);
  if (found == incoming.end()) return;
  auto& buffer = found->second;
  for (auto entry = buffer.held.begin(); entry != buffer.held.end();) {
    if (entry->first > upTo) break;
    incomingBytes -= std::min<uint64_t>(incomingBytes, entry->second.size());
    buffer.bytes -= std::min<uint64_t>(buffer.bytes, entry->second.size());
    peerJournalIndexBytes -= buffer.forgetPosition(entry->first);
    entry = buffer.held.erase(entry);
  }
  buffer.droppedTo = std::max(buffer.droppedTo, upTo);
  buffer.isolated.erase(buffer.isolated.begin(), buffer.isolated.upper_bound(buffer.droppedTo));
  buffer.fencedSeqs.erase(buffer.fencedSeqs.begin(), buffer.fencedSeqs.upper_bound(buffer.droppedTo));
}

void DurableLog::dropIncoming(uint64_t streamId, const std::vector<uint64_t>& sequences) {
  auto found = incoming.find(streamId);
  if (found == incoming.end()) return;
  auto& buffer = found->second;
  for (auto sequence : sequences) {
    if (!buffer.receiverEpoch || sequence > buffer.droppedTo) buffer.isolated.insert(sequence);
    buffer.fencedSeqs.erase(sequence);
    peerJournalIndexBytes -= buffer.forgetPosition(sequence);
    auto entry = buffer.held.find(sequence);
    if (entry == buffer.held.end()) continue;
    incomingBytes -= std::min<uint64_t>(incomingBytes, entry->second.size());
    buffer.bytes -= std::min<uint64_t>(buffer.bytes, entry->second.size());
    buffer.held.erase(entry);
  }
  log("peer-dropped", "\"owner\":" + quote(buffer.nodeId) + ",\"records\":" + std::to_string(sequences.size()));
}

bool DurableLog::persistentPeerControlsEnabled() const {
  return hooks.peerJournal && hooks.peerJournal->controlsEnabled();
}

kj::Promise<void> DurableLog::trimPersistentIncoming(uint64_t streamId, uint64_t through) {
  return controlPersistentIncoming(streamId, 1, /*fenceOnRefusal=*/false,
      [through](const PeerBuffer& buffer) -> PeerJournalControl::Operation {
    KJ_REQUIRE(through >= buffer.droppedTo, "peer journal trim goes backwards");
    return PeerJournalControl::Trim{through};
  });
}

kj::Promise<void> DurableLog::dropPersistentIncoming(uint64_t streamId, size_t positions,
    kj::FunctionParam<uint64_t(size_t)> readPosition) {
  return controlPersistentIncoming(streamId, positions, /*fenceOnRefusal=*/true,
      [&](const PeerBuffer&) -> PeerJournalControl::Operation {
    std::vector<uint64_t> sequences;
    sequences.reserve(positions);
    for (size_t i = 0; i < positions; ++i) sequences.push_back(readPosition(i));
    return PeerJournalControl::Drop{std::move(sequences)};
  });
}

kj::Promise<void> DurableLog::controlPersistentIncoming(uint64_t streamId, size_t positions,
    bool fenceOnRefusal,
    kj::FunctionParam<PeerJournalControl::Operation(const PeerBuffer&)> materialize) {
  auto* buffer = currentPersistentIncoming(streamId);
  KJ_REQUIRE(buffer && persistentControlOwner(*buffer), "peer journal control requires the current source stream");
  // An authorized DROP may carry an owner exclusion even when the holder
  // cannot read or journal it. Keep the whole source unknown to recovery and
  // stop its credit without materializing a refused list or losing its data.
  bool tracked = false;
  KJ_DEFER(if (fenceOnRefusal && !tracked) buffer->controlFailed = true);
  auto& worker = hooks.peerJournal;
  KJ_REQUIRE(worker != nullptr && !buffer->controlFailed, "full: peer journal controls are unavailable");
  auto admission = worker->appendControl({buffer->nodeId, buffer->nodeEpoch, buffer->instance, buffer->receiverEpoch},
      positions, [&] { return materialize(*buffer); });
  KJ_REQUIRE(admission.completion.has_value(), admission.refusal.c_str());
  const auto& control = *admission.control;
  ++buffer->pendingControls;
  // Close the credit and recovery barriers before removing live records, even
  // when the data append for one of these positions is still in flight.
  if (const auto* trim = std::get_if<PeerJournalControl::Trim>(&control.operation)) {
    trimIncoming(streamId, trim->through);
  } else {
    dropIncoming(streamId, std::get<PeerJournalControl::Drop>(control.operation).sequences);
  }

  auto settled = kj::mv(*admission.completion).then([this, streamId, buffer](PeerJournalWorker::Receipt receipt) {
    // Persistent source buffers survive stream retirement and keep their address
    // when openIncoming moves the map entry to a new stream ID.
    --buffer->pendingControls;
    if (!receipt.position) {
      buffer->controlFailed = true;
      KJ_FAIL_REQUIRE(receipt.refusal.c_str());
    }
    KJ_REQUIRE(currentPersistentIncoming(streamId) == buffer && persistentControlOwner(*buffer),
        "the peer journal control stream was retired before its receipt");
  }).fork();
  auto response = settled.addBranch();
  // The control and live-state accounting finish even if its RPC is canceled.
  tasks.add(settled.addBranch().catch_([](kj::Exception&&) {}));
  tracked = true;
  return response;
}

void DurableLog::closeIncoming(uint64_t streamId) {
  auto found = incoming.find(streamId);
  if (found == incoming.end()) return;
  if (found->second.receiverEpoch) {
    auto& buffer = found->second;
    buffer.streamId = 0;
    clearIncomingFragment(buffer);
    buffer.heldRetry.reset();
    buffer.fragmentedJournalRetry.reset();
    return;
  }
  incomingBytes -= std::min<uint64_t>(incomingBytes, found->second.bytes);
  incoming.erase(found);
}

bool DurableLog::canAnswerRestoredTail(const DurableTailAsk& ask, const std::string& destinationEpoch,
    std::string* refusal) {
  if (refusal != nullptr) refusal->clear();
  if (ask.ownerNodeId != settings.nodeId || !ask.ownerNodeEpoch || ask.ownerNodeEpoch == nodeEpoch ||
      destinationEpoch != std::to_string(ask.ownerNodeEpoch) ||
      (membership.heldEpochs.contains(destinationEpoch) && !restoredEpochs.contains(ask.ownerNodeEpoch))) return false;
  auto found = predecessorLogs.find(ask.ownerNodeEpoch);
  if (diskTrusted && sameBootCache && found != predecessorLogs.end() && found->second.complete) return true;
  ++restoredLogUnavailableAnswers;
  const auto reason = !diskTrusted ? "untrusted-start" : !sameBootCache ? "different-boot" :
      found == predecessorLogs.end() ? "missing" : "incomplete";
  if (refusal != nullptr) *refusal = "this node does not hold the epoch; the complete predecessor log is unavailable (" +
      std::string(reason) + ")";
  log("restored-owner-log-unavailable", "\"namespaceId\":" + quote(ask.namespaceId) +
      ",\"shard\":" + std::to_string(ask.shard) + ",\"sourceNodeEpoch\":\"" +
      std::to_string(ask.ownerNodeEpoch) + "\",\"reason\":" + quote(reason));
  return false;
}

// What this node holds of another node's log for one shard: the records above `afterSeq`, without a gap, so that the
// new owner can tell how far the history reaches.
DurableTailAnswer DurableLog::tailFor(const DurableTailAsk& ask, bool remote) {
  return tailForPage(ask, remote, TAIL_ANSWER_BYTES);
}

namespace {
DurableHeldTail refuseTail(std::string reason) {
  DurableHeldTail answer;
  answer.refusal = std::move(reason);
  return answer;
}
}

kj::Promise<DurableHeldTail> DurableLog::readRemoteTail(DurableTailAsk ask) {
  return readRemoteTailPage(std::move(ask), TAIL_ANSWER_BYTES);
}

kj::Own<void> DurableLog::tryReservePeerTailReply() {
  if (!peerTailReply.expired()) return {};
  auto lease = std::make_shared<PeerTailReplyReservation>();
  peerTailReply = lease;
  return kj::heap(std::move(lease));
}

kj::Promise<DurableHeldTail> DurableLog::readRemoteTailPage(DurableTailAsk ask, size_t pageBytes) {
  return readTailPage(std::move(ask), true, pageBytes);
}

kj::Promise<DurableHeldTail> DurableLog::readTailPage(DurableTailAsk ask, bool remote, size_t pageBytes) {
  TailDiskPage disk;
  auto answer = tailForPage(ask, remote, pageBytes, &disk);
  if (!answer.refusal.empty()) return refuseTail(std::move(answer.refusal));
  if (disk.reads.empty() && disk.peerReads.empty()) return DurableHeldTail{std::move(answer), {}};
  return readSelectedTailPage(std::move(ask), remote, pageBytes, std::move(disk));
}

kj::Promise<DurableHeldTail> DurableLog::readSelectedTailPage(
    DurableTailAsk ask, bool remote, size_t pageBytes, TailDiskPage disk) {
  const auto journal = hooks.peerJournal;
  if (!disk.peerReads.empty()) {
    if (!journal) co_return refuseTail("the peer tail requires a journal reader");
    if (!peerRecoveryStaging.expired()) co_return refuseTail("full: peer journal recovery staging is in use");
    disk.holderPermit = std::make_shared<PeerRecoveryStaging>();
    peerRecoveryStaging = disk.holderPermit;
  }
  const auto epoch = nodeEpoch;
  const auto registered = registeredEpoch;
  const auto shardEpoch = knownEpoch(ask.namespaceId, ask.shard);
  const auto source = std::to_string(ask.ownerNodeEpoch);
  const auto held = membership.heldEpochs.contains(source);
  auto current = [&] {
    return !stopped && !epochChanging && nodeEpoch == epoch && registeredEpoch == registered &&
        knownEpoch(ask.namespaceId, ask.shard) == shardEpoch && membership.heldEpochs.contains(source) == held;
  };
  kj::Maybe<kj::Own<RecoveryGate::Permit>> permit;
  if (!disk.reads.empty()) {
    permit = co_await ownerTailPages.acquire();
    if (!current()) co_return refuseTail("the owner tail changed while waiting for local WAL");
  }
  disk.loaded.reserve(disk.reads.size());
  try {
    for (const auto& read : disk.reads) {
      auto loaded = co_await pageOwnerTailRecord(read);
      if (!current()) co_return refuseTail("the owner tail changed while reading local WAL");
      disk.loaded.push_back(std::move(loaded));
    }
  } catch (const kj::Exception& error) {
    co_return refuseTail(error.getDescription().cStr());
  }
  disk.peerLoaded.reserve(disk.peerReads.size());
  uint64_t journalBytes = 0;
  for (const auto& read : disk.peerReads) {
    const auto sequence = std::get<1>(read.position);
    try {
      // Admission can throw before it returns a promise. Keep the page
      // reservation through the worker read and release each frame lease
      // before asking for another frame.
      auto staged = co_await journal->readSyncedTailRecord(read.location, read.source, sequence, disk.holderPermit);
      if (!current()) co_return refuseTail("the peer tail changed while reading the journal");
      auto record = std::move(staged).take();
      const auto& metadata = record.record;
      const bool same = staged.encodedBytes() == read.size && record.part == read.part &&
          std::make_tuple(metadata.nodeEpoch, metadata.nodeSeq, metadata.shardEpoch) == read.position &&
          metadata.objectName == read.objectName && metadata.shard == read.shard && metadata.facetId == read.facet &&
          metadata.dataEpoch == read.dataEpoch && metadata.txn == read.txn && metadata.kind == read.kind;
      KJ_REQUIRE(same, "peer journal tail record differs from its indexed metadata");
      journalBytes += read.size;
      disk.peerLoaded.push_back(std::move(record));
    } catch (const kj::Exception& error) {
      const std::string_view reason(error.getDescription().cStr());
      if (reason.starts_with("full:")) co_return refuseTail(std::string(reason));
      log("peer-journal-tail-read-failed", "\"owner\":" + quote(read.source.nodeId) +
          ",\"ownerEpoch\":" + std::to_string(read.source.nodeEpoch) + ",\"sequence\":" + std::to_string(sequence) +
          ",\"generation\":" + std::to_string(read.location.generation) +
          ",\"reason\":" + quote(error.getDescription().cStr()));
      co_return refuseTail("the peer journal could not read the held tail");
    }
  }

  // Re-select from live state. It checks exclusions, conflict, ownership
  // and page boundaries in one turn, without keeping borrowed pointers
  // into the owner log or holder buffers across a disk read.
  auto answer = tailForPage(ask, remote, pageBytes, &disk);
  if (!answer.refusal.empty()) co_return refuseTail(std::move(answer.refusal));
  if (!disk.revalidated) co_return refuseTail(disk.holderPermit ? "the peer tail changed while reading the journal" :
      "the owner tail changed while reading local WAL");
  if (disk.holderPermit) {
    const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - disk.started).count();
    log("peer-journal-tail-page", "\"owner\":" + quote(ask.ownerNodeId) +
        ",\"ownerEpoch\":" + std::to_string(ask.ownerNodeEpoch) + ",\"afterSeq\":" + std::to_string(ask.afterSeq) +
        ",\"lastSeq\":" + std::to_string(answer.lastSeq) + ",\"journalRecords\":" +
        std::to_string(disk.peerReads.size()) + ",\"journalBytes\":" + std::to_string(journalBytes) +
        ",\"elapsedUs\":" + std::to_string(elapsed) + ",\"more\":" + (answer.more ? "true" : "false"));
  }
  co_return DurableHeldTail{std::move(answer), std::move(disk.holderPermit)};
}

// A peer answering a newer owner's tail request first raises its floor for the shard,
// so that an older owner -- one whose clock stood still while its machine was frozen, or an older version without the
// lease check -- cannot have an append confirmed here after the newer owner has cut its tail. The number in the
// request is believed only once the object store shows that epoch: an epoch object is created by the node that takes
// the shard, only if absent, so every owner of a lower epoch has been replaced, and the newest owner, whose epoch is
// at least this one, is never fenced by it. The answer is computed after the raise: an append taken before it is in
// the answer; one after it is refused. A request this node cannot check (store error or slowness, no such object, an
// object that is another epoch) is answered as before and raises nothing; the floor only grows. The requests of one
// epoch of a shard share one read (checkPeerFence), and a failed one is not read again for OWNER_REREAD_MS.
// When serving its own older tail (an owner proof), tailForPage can fence ownership below the requested epoch
// without verifying that epoch in the object store. For a restored epoch, it can answer for one object once
// that object's records are published. It fences only when giving a proof after all records for that shard
// in the restored epoch are published.
kj::Promise<void> DurableLog::raisePeerFence(DurableTailAsk ask) {
  if (!enabled() || ask.shardEpoch < 2 || ask.namespaceId.empty() || ask.ownerNodeId == settings.nodeId) co_return;
  co_await raiseFloor(ask.namespaceId, ask.shard, ask.shardEpoch, "a newer epoch of the shard asked for a tail");
}

kj::Promise<void> DurableLog::raiseFloor(std::string namespaceId, uint32_t shard, uint64_t epoch, std::string reason) {
  if (!enabled() || epoch < 2 || epoch <= knownEpoch(namespaceId, shard)) co_return;
  const auto now = timer.now();
  for (auto it = fenceChecks.begin(); it != fenceChecks.end();)
    it = it->second.settled && now - it->second.at >= int64_t(OWNER_REREAD_MS) * kj::MILLISECONDS ? fenceChecks.erase(it)
                                                                                                    : std::next(it);
  const auto key = std::make_tuple(namespaceId, shard, epoch);
  auto found = fenceChecks.find(key);
  // A check of this epoch that failed within OWNER_REREAD_MS: answered at once, as before (a background read follows).
  if (found != fenceChecks.end() && found->second.settled) co_return;
  if (found == fenceChecks.end()) {
    ++peerFenceChecks;
    auto check = checkPeerFence(namespaceId, shard, epoch, 0, std::move(reason)).fork();
    found = fenceChecks.emplace(key, FenceCheck{kj::mv(check), now, false}).first;
  }
  co_await found->second.done.addBranch();
  // Settled: kept for OWNER_REREAD_MS (a failure is not read again meanwhile; a success is past the early return).
  if (auto settled = fenceChecks.find(key); settled != fenceChecks.end() && !settled->second.settled) {
    settled->second.settled = true;
    settled->second.at = timer.now();
  }
}

// The read behind raisePeerFence, shared by every request of the same epoch of the shard meanwhile. A success raises
// the floor here, before any of them is answered; a failure is kept for OWNER_REREAD_MS, and the epoch is read again
// in the background -- after OWNER_REREAD_MS, doubled each time, at most FENCE_REREADS times, while it is still not
// known -- so that the floor goes up soon after the store answers again.
kj::Promise<void> DurableLog::checkPeerFence(std::string namespaceId, uint32_t shard, uint64_t epoch, uint32_t reread,
    std::string reason) {
  std::string failure;
  try {
    const auto waitMs = std::max<uint32_t>(1, settings.peerTimeoutMs / 2);
    auto object = co_await timer.timeoutAfter(waitMs * kj::MILLISECONDS,
        store->get(shardEpochKey(namespaceId, shard, epoch)));
    if (object.status == 200) {
      const auto record = parseShardEpoch(object.bytes);
      if (record && record->epoch == epoch && record->namespaceId == namespaceId && record->shard == shard) {
        if (epoch > knownEpoch(namespaceId, shard)) {
          ++peerFenceRaises;
          fenceOwner(namespaceId, shard, epoch - 1, reason, true);
        }
        if (reread) fenceRereading.erase({namespaceId, shard, epoch});
        co_return;
      }
      failure = "the object at that epoch's key is not that epoch";
    } else {
      failure = "the store answered HTTP " + std::to_string(object.status);
    }
  } catch (const kj::Exception& error) {
    failure = error.getDescription().cStr();
  }
  ++peerFenceUnverified;
  log("peer-fence-unverified", "\"namespaceId\":" + quote(namespaceId) + ",\"shard\":" + std::to_string(shard) +
      ",\"shardEpoch\":\"" + std::to_string(epoch) + "\",\"reread\":" + std::to_string(reread) +
      ",\"reason\":" + quote(failure));
  const auto key = std::make_tuple(namespaceId, shard, epoch);
  if (reread == 0 && !fenceRereading.insert(key).second) co_return;  // a chain of rereads is already under way
  if (reread >= FENCE_REREADS) {
    fenceRereading.erase(key);
    co_return;
  }
  const auto waitMs = int64_t(OWNER_REREAD_MS) << reread;
  tasks.add(timer.afterDelay(waitMs * kj::MILLISECONDS).then([this, namespaceId, shard, epoch, reread, reason]() {
    if (epoch > knownEpoch(namespaceId, shard)) return checkPeerFence(namespaceId, shard, epoch, reread + 1, reason);
    fenceRereading.erase({namespaceId, shard, epoch});
    return kj::Promise<void>(kj::READY_NOW);
  }));
}

DurableTailAnswer DurableLog::tailForPage(const DurableTailAsk& ask, bool remote, size_t pageBytes,
    TailDiskPage* diskPage) {
  DurableTailAnswer answer;
  const bool revalidating = diskPage && (!diskPage->loaded.empty() || !diskPage->peerLoaded.empty());
  if (!enabled()) {
    answer.refusal = "this node keeps no Durable Object log";
    return answer;
  }
  if (ask.shardEpoch && knownEpoch(ask.namespaceId, ask.shard) > ask.shardEpoch) {
    answer.refusal = "the requesting shard epoch has been fenced";
    return answer;
  }
  const auto sourceEpoch = std::to_string(ask.ownerNodeEpoch);
  // Restored bytes require the predecessor proof even if the membership view also claims this source.
  if (ask.ownerNodeId == settings.nodeId && ask.ownerNodeEpoch &&
      (restoredEpochs.contains(ask.ownerNodeEpoch) ||
          (ask.ownerNodeEpoch != nodeEpoch && !membership.heldEpochs.contains(sourceEpoch)))) {
    if (!canAnswerRestoredTail(ask, sourceEpoch)) {
      answer.refusal = "this node does not hold the epoch; the complete predecessor log is unavailable";
      return answer;
    }
    const auto& info = predecessorLogs.at(ask.ownerNodeEpoch);
    const auto pending = info.unpublishedShards.find({ask.namespaceId, ask.shard});
    const bool shardPending = pending != info.unpublishedShards.end() && pending->second;
    // A request naming its object is answered for that object: once no record of it in this epoch is left
    // unnamed by a manifest, the rest of the shard does not make the new owner wait. Never "nothing left" while any
    // record of the object is unpublished (restoredObjectPending). A request without an object is answered for the
    // shard, as before.
    const auto named = ask.objectId.empty() ? std::string() : ask.namespaceId + "/" + ask.objectId;
    const auto tracked = info.unpublishedTracked.find({ask.namespaceId, ask.shard});
    const bool accounted = !shardPending ||
        (tracked != info.unpublishedTracked.end() && tracked->second == pending->second);
    const bool stillPending = (named.empty() || !accounted ||
        restoredTailControlForTest == RestoredTailControl::SHARD_ONLY)
        ? shardPending : restoredObjectPending(info, ask.ownerNodeEpoch, named);
    if (stillPending) {
      if (revalidating) return refuseTail("the restored owner shard still has unpublished records");
      answer.refusal = "the restored owner shard still has unpublished records";
      log("restored-owner-tail-pending", "\"namespaceId\":" + quote(ask.namespaceId) +
          ",\"shard\":" + std::to_string(ask.shard) + ",\"sourceNodeEpoch\":\"" +
          sourceEpoch + "\",\"records\":" + std::to_string(shardPending ? pending->second : 0) +
          (named.empty() ? std::string() : ",\"objectId\":" + quote(ask.objectId.substr(0, 12))));
      return answer;
    }
    if (revalidating) return refuseTail("the owner tail changed while reading local WAL");
    // The shard's owner proof (and its fence) stays what it was: only once the whole shard is published.
    if (remote && ask.shardEpoch > 1 && !shardPending)
      fenceOwner(ask.namespaceId, ask.shard, ask.shardEpoch - 1, "a remote complete owner proof", true);
    ++tailAnswers;++restoredEmptyAnswers;
    if (shardPending) ++restoredObjectAnswers;
    answer.ownerConfirmed = true;
    log(shardPending ? "restored-owner-object-empty" : "restored-owner-tail-empty", "\"namespaceId\":" +
        quote(ask.namespaceId) + ",\"shard\":" + std::to_string(ask.shard) + ",\"sourceNodeEpoch\":\"" + sourceEpoch +
        "\"" + (named.empty() ? std::string() : ",\"objectId\":" + quote(ask.objectId.substr(0, 12))));
    return answer;
  }
  if (!revalidating) {
    if (remote && ask.ownerNodeId == settings.nodeId && ask.shardEpoch > 1)
      fenceOwner(ask.namespaceId, ask.shard, ask.shardEpoch - 1, "a remote complete owner proof", true);
    ++tailAnswers;
  }
  answer.ownerConfirmed = ask.ownerNodeId == settings.nodeId;
  struct TailPayload {
    const std::string* resident;
    const OwnerWalPart* disk;
    const LogRecord* diskMetadata;
    const PeerBuffer* holder;
    const PeerBuffer::HeldPosition* held;
  };
  std::map<std::tuple<uint64_t, uint64_t, uint64_t>, TailPayload> ordered;
  std::deque<std::string> temporary;
  auto matches = [&](const LogRecord& record) {
    return record.kind != LogRecordKind::SEAL && record.shard == ask.shard && record.nodeSeq > ask.afterSeq &&
        (!ask.ownerNodeEpoch || record.nodeEpoch == ask.ownerNodeEpoch) &&
        (!ask.shardEpoch || record.shardEpoch <= ask.shardEpoch) &&
        (ask.namespaceId.empty() || record.objectName.starts_with(ask.namespaceId + "/"));
  };
  auto take = [&](const std::string* encoded, const LogRecord* metadata, const OwnerWalPart* disk = nullptr,
                  const PeerBuffer* holder = nullptr, const PeerBuffer::HeldPosition* held = nullptr) {
    std::optional<TransactionRecord> decoded;
    if (metadata == nullptr) {
      decoded = decodeTransactionMetadata(*encoded);
      if (!decoded) { answer.refusal = "a buffered tail record failed validation"; return; }
      metadata = &decoded->record;
    }
    if (!matches(*metadata)) return;
    if (!ask.acceptMultipart && (disk || (held ? held->part.has_value() : isTransactionPart(*encoded)))) {
      answer.refusal = "this tail includes multipart WAL";
      return;
    }
    const auto position = std::make_tuple(metadata->nodeEpoch, metadata->nodeSeq, metadata->shardEpoch);
    auto [entry, added] = ordered.emplace(position, TailPayload{encoded, disk, disk ? metadata : nullptr, holder, held});
    if (!added) {
      const auto& other = entry->second;
      // A distinct claim for an evicted position needs byte evidence. We
      // cannot establish equality from its index metadata alone.
      const bool same = held || other.held ? held && held == other.held && holder == other.holder :
          !disk && !other.disk ? *encoded == *other.resident :
          (disk ? disk->digest : sha256Hex(*encoded)) == (other.disk ? other.disk->digest : sha256Hex(*other.resident));
      if (!same) answer.refusal = "conflicting bytes for one tail record";
    }
  };
  const auto wanted = ask.objectId.empty() ? std::string() : ask.namespaceId + "/" + ask.objectId;
  auto sourceMatches = [&](const PeerBuffer& buffer) {
    return (ask.ownerNodeId.empty() || buffer.nodeId == ask.ownerNodeId) &&
        (!ask.ownerNodeEpoch || buffer.nodeEpoch == ask.ownerNodeEpoch);
  };
  auto earlierMatches = [&](uint64_t epoch) {
    return (!ask.ownerNodeEpoch || ask.ownerNodeEpoch == epoch) && !restoredEpochs.contains(epoch) &&
        membership.heldEpochs.contains(std::to_string(epoch));
  };
  const bool own = ask.ownerNodeId.empty() || ask.ownerNodeId == settings.nodeId;
  const bool current = own && (!ask.ownerNodeEpoch || ask.ownerNodeEpoch == nodeEpoch);
  auto takePeer = [&](const PeerBuffer& buffer, uint64_t sequence, const std::string& bytes) {
    if (sequence <= buffer.droppedTo || buffer.isolated.contains(sequence) || buffer.uncredited.contains(sequence))
      return;
    auto metadata = buffer.positions.find(sequence);
    if (!bytes.empty()) {
      take(&bytes, metadata == buffer.positions.end() ? nullptr : &metadata->second.record);
      return;
    }
    if (metadata != buffer.positions.end() && !matches(metadata->second.record)) return;
    if (metadata == buffer.positions.end() || !metadata->second.receiverEpoch || !metadata->second.encodedLength ||
        !metadata->second.journalLocation) {
      answer.refusal = "an evicted peer tail record has no journal receipt";
      return;
    }
    const auto& held = metadata->second;
    take(nullptr, &held.record, nullptr, &buffer, &held);
  };
  auto takeCurrent = [&](uint64_t sequence, const std::shared_ptr<const std::string>& bytes) {
    if (!confirmed.contains(sequence) || isolated.contains(sequence)) return;
    auto metadata = parsed.find(sequence);
    // Local recovery reads the local WAL directly.
    if (!remote && (!bytes || isTransactionPart(*bytes))) return;
    if (bytes) take(bytes.get(), metadata == parsed.end() ? nullptr : &metadata->second);
    else take(nullptr, &parsed.at(sequence), &ownerWalParts.at({nodeEpoch, sequence}));
  };
  auto takeEarlier = [&](const LogRecord& record) {
    if (!matches(record)) return;
    if (auto part = earlierParts.find({record.nodeEpoch, record.nodeSeq}); part != earlierParts.end()) {
      if (!remote) return;  // Local recovery reads the local WAL directly.
      if (!ask.acceptMultipart) {
        answer.refusal = "this tail includes multipart WAL";
        return;
      }
      if (auto disk = ownerWalParts.find({record.nodeEpoch, record.nodeSeq}); disk != ownerWalParts.end()) {
        take(nullptr, &record, &disk->second);
        return;
      }
      temporary.push_back(encodeTransactionPart(record, part->second));
    } else {
      temporary.push_back(encodeLogRecord(record));
    }
    take(&temporary.back(), &record);
  };
  for (const auto& [streamId, buffer] : incoming) {
    if (!sourceMatches(buffer)) continue;
    if (buffer.controlBlocksCredit()) {
      answer.refusal = "peer journal control durability is unresolved";
      return answer;
    }
    // The drop watermark belongs to the source, even if it has no record of this object.
    answer.droppedTo = std::max(answer.droppedTo, buffer.droppedTo);
    if (wanted.empty()) {
      for (auto it = buffer.held.upper_bound(ask.afterSeq); it != buffer.held.end(); ++it)
        takePeer(buffer, it->first, it->second);
    } else if (auto index = buffer.byObject.find(wanted); index != buffer.byObject.end()) {
      for (auto seq = index->second.upper_bound(ask.afterSeq); seq != index->second.end(); ++seq)
        takePeer(buffer, *seq, buffer.held.at(*seq));
    }
  }
  if (current) {
    if (wanted.empty()) {
      for (auto it = records.upper_bound(ask.afterSeq); it != records.end() && it->first <= appendedSeq; ++it)
        takeCurrent(it->first, it->second);
    } else if (auto index = unsealedByObject.find(wanted); index != unsealedByObject.end()) {
      for (auto seq = index->second.upper_bound(ask.afterSeq); seq != index->second.end() && *seq <= appendedSeq; ++seq)
        takeCurrent(*seq, records.at(*seq));
    }
  }
  if (own) {
    if (wanted.empty()) {
      for (const auto& [epoch, held] : earlier) {
        if (!earlierMatches(epoch)) continue;
        for (auto it = held.upper_bound(ask.afterSeq); it != held.end(); ++it) takeEarlier(it->second);
      }
    } else if (auto index = earlierByObject.find(wanted); index != earlierByObject.end()) {
      const auto& positions = index->second;
      auto position = ask.ownerNodeEpoch ? positions.upper_bound({ask.ownerNodeEpoch, ask.afterSeq}) : positions.begin();
      for (; position != positions.end(); ++position) {
        const auto [epoch, sequence] = *position;
        if (ask.ownerNodeEpoch && epoch != ask.ownerNodeEpoch) break;
        if (sequence > ask.afterSeq && earlierMatches(epoch)) takeEarlier(earlier.at(epoch).at(sequence));
      }
    }
  }
  // Keep the old duplicate-identity check at the positions we give out. A second
  // stream can claim the same position under a different object name; look up
  // that position without scanning or adding the other object's tail to the page.
  if (!wanted.empty() && answer.refusal.empty()) {
    for (const auto& [position, bytes] : ordered) {
      const auto [epoch, sequence, shardEpoch] = position;
      auto conflict = [&](const LogRecord& record) {
        return record.objectName != wanted && record.nodeEpoch == epoch && record.shardEpoch == shardEpoch && matches(record);
      };
      for (const auto& [streamId, buffer] : incoming) {
        if (!sourceMatches(buffer) || buffer.nodeEpoch != epoch || buffer.isolated.contains(sequence) ||
            buffer.uncredited.contains(sequence)) continue;
        auto at = buffer.positions.find(sequence);
        if (at != buffer.positions.end() && conflict(at->second.record))
          answer.refusal = "conflicting bytes for one tail record";
      }
      if (current && epoch == nodeEpoch && confirmed.contains(sequence) && !isolated.contains(sequence)) {
        auto at = parsed.find(sequence);
        if (at != parsed.end() && conflict(at->second)) answer.refusal = "conflicting bytes for one tail record";
      } else if (own && earlierMatches(epoch)) {
        if (auto held = earlier.find(epoch); held != earlier.end()) {
          auto at = held->second.find(sequence);
          if (at != held->second.end() && conflict(at->second)) answer.refusal = "conflicting bytes for one tail record";
        }
      }
      if (!answer.refusal.empty()) break;
    }
  }
  if (!answer.refusal.empty()) return answer;
  size_t bytes = 0;
  auto end = ordered.begin();
  for (; end != ordered.end(); ++end) {
    const auto& payload = end->second;
    const auto size = payload.held ? payload.held->encodedLength :
        payload.disk ? payload.disk->size : payload.resident->size();
    if (size > tailRecordBytes()) return refuseTail("a historical record exceeds the recoverable RPC limit");
    if (bytes && bytes + size > pageBytes) break;
    bytes += size;
    if (size > pageBytes) {
      ++end;
      break;  // One over-budget record occupies the page alone.
    }
  }
  answer.more = end != ordered.end();

  const auto ownership = [&](const TailPayload& payload) {
    const auto owner = objects.find(hostNameOf(*payload.diskMetadata));
    return owner == objects.end() ? std::make_tuple(uint64_t(0), uint64_t(0), ObjectState::UNKNOWN) :
        std::make_tuple(owner->second.shardEpoch, owner->second.ownershipLossGeneration, owner->second.state);
  };
  const auto peerRead = [](const auto& position, const TailPayload& payload, size_t slot) {
    const auto& holder = *payload.holder;
    const auto& held = *payload.held;
    const auto& record = held.record;
    return PeerTailRead{position, {holder.nodeId, holder.nodeEpoch, holder.instance, held.receiverEpoch},
        *held.journalLocation, holder.streamId, holder.receiverEpoch, held.encodedLength, record.shard,
        record.facetId, record.dataEpoch, record.txn, record.kind, record.objectName, held.part, slot};
  };
  if (!revalidating) {
    size_t slot = 0;
    for (auto it = ordered.begin(); it != end; ++it, ++slot) {
      const auto& payload = it->second;
      if (payload.held) {
        if (!diskPage) return refuseTail("the peer tail requires a journal read");
        diskPage->peerReads.push_back(peerRead(it->first, payload, slot));
      }
      if (!payload.disk) continue;
      if (!diskPage) return refuseTail("the owner tail requires a disk read");
      diskPage->reads.push_back({it->first, ownership(payload), slot, *payload.disk});
    }
    // Stage disk locations alone until the async reader has its permit.
    if (diskPage && (!diskPage->reads.empty() || !diskPage->peerReads.empty())) return answer;
  }
  size_t loaded = 0, peerLoaded = 0;
  for (auto it = ordered.begin(); it != end; ++it) {
    const auto& payload = it->second;
    std::optional<TransactionRecord> record;
    if (payload.held) {
      KJ_DASSERT(revalidating);
      if (peerLoaded >= diskPage->peerReads.size() ||
          diskPage->peerReads[peerLoaded] != peerRead(it->first, payload, answer.records.size()))
        return refuseTail("the peer tail changed while reading the journal");
      record.emplace(std::move(diskPage->peerLoaded[peerLoaded++]));
    } else if (payload.disk) {
      KJ_DASSERT(revalidating);
      if (loaded >= diskPage->reads.size()) return refuseTail("the owner tail changed while reading local WAL");
      const auto& read = diskPage->reads[loaded];
      const auto& live = *payload.disk;
      if (read.position != it->first || read.owner != ownership(payload) || read.slot != answer.records.size() ||
          read.part.offset != live.offset || read.part.device != live.device || read.part.inode != live.inode ||
          read.part.size != live.size || read.part.digest != live.digest)
        return refuseTail("the owner tail changed while reading local WAL");
      record.emplace(std::move(diskPage->loaded[loaded++]));
    } else {
      record = decodeTransactionRecord(*payload.resident);
    }
    if (!record) return refuseTail("a buffered tail record failed validation");
    if (!answer.firstSeq) answer.firstSeq = record->record.nodeSeq;
    answer.lastSeq = std::max(answer.lastSeq, record->record.nodeSeq);
    answer.records.push_back(std::move(*record));
    ++answer.count;
  }
  if (revalidating) {
    if (loaded != diskPage->reads.size()) return refuseTail("the owner tail changed while reading local WAL");
    if (peerLoaded != diskPage->peerReads.size()) return refuseTail("the peer tail changed while reading the journal");
    diskPage->revalidated = true;
  }
  return answer;
}

// ---- The state endpoint ----

std::string DurableLog::json(const std::string& alarms, uint64_t unconfirmed, uint64_t unconfirmedBytes) const {
  std::ostringstream out;
  uint64_t earlierRecords = 0;
  for (const auto& [epoch, pending] : earlier) earlierRecords += pending.size();
  for (const auto& [epoch, pending] : earlierExcluded) earlierRecords += pending.size();
  const auto now = monotonicTimeMs();
  for (const auto& [sequence, flight] : inFlight) {
    ++unconfirmed;
    unconfirmedBytes += flight.bytes;
  }
  const auto [activeFiles, queuedFiles] = rebuildFileWorkers ? rebuildFileWorkers->load() : std::pair<size_t, size_t>{};
  uint32_t local = 0, rebuildingNow = 0, repairing = 0, openCaches = 0;
  uint64_t activeRequests = 0, activeConnections = 0;
  for (const auto& [name, object] : objects) {
    for (const auto& [id, holder] : object.holders) {
      const auto channel = channels.find(id);
      if (channel != channels.end() && channel->second.open) {
        activeRequests += holder.requests;
        activeConnections += holder.connections;
      }
    }
    if (object.cacheOpen) ++openCaches;
    if (object.state == ObjectState::LOCAL) ++local;
    else if (object.state == ObjectState::REBUILDING) ++rebuildingNow;
    else if (object.state == ObjectState::REPAIR) ++repairing;
  }
  out << "{\"enabled\":" << (enabled() ? "true" : "false") << ",\"nodeEpoch\":\"" << nodeEpoch
      << "\",\"earlierRecords\":" << earlierRecords << ",\"ownerFences\":" << ownerFenceEvents
      << ",\"storeClient\":" << (store ? store->stats().json() : std::string("null"))
      << ",\"storeProcess\":" << objectStoreProcessConnections().json()
      << ",\"localRecovery\":{\"writeFailed\":" << (recoveryWriteFailed ? "true" : "false")
      << ",\"writeFailures\":" << recoveryWriteFailures << ",\"startupReady\":" << ((!startupAttempted || startupReady) ? "true" : "false")
      << ",\"startupMarkerFailures\":" << startupMarkerFailures << ",\"startupCleanupFailures\":" << startupCleanupFailures << "}"
      << ",\"startupClassification\":{\"history\":" << startupHistoryRecords << ",\"fenced\":" << startupFencedRecords
      << ",\"adopt\":" << startupAdoptRecords << ",\"readFallback\":" << startupReadFallbackRecords
      << ",\"segmentReads\":" << startupSegmentReads << ",\"oldManifestReads\":" << startupOldManifestReads
      << ",\"ms\":" << startupClassificationMs << ",\"logReadMs\":" << startupLogReadMs
      << ",\"logReadPeakRssBytes\":\"" << startupLogPeakRssBytes << "\",\"peakRssBytes\":\"" << startupPeakRssBytes << "\"}"
      << ",\"peers\":{\"want\":" << peerCount() << ",\"configured\":" << settings.config.peers << ",\"streams\":[";
  bool first = true;
  for (const auto& [id, peer] : peers) {
    if (!first) out << ",";
    first = false;
    const bool current = !stopped && peer.ownerEpoch == nodeEpoch && peer.identity == peerIdentity(id);
    out << "{\"nodeId\":" << quote(id) << ",\"open\":"
        << ((current && peer.sink != kj::none && !peer.connecting && !peer.broken) ? "true" : "false")
        << ",\"session\":\"" << peer.session << "\",\"ownerEpoch\":\"" << peer.ownerEpoch
        << "\",\"receiver\":" << quote(peer.identity) << ",\"connecting\":" << (peer.connecting ? "true" : "false")
        << ",\"firstSeq\":\"" << peer.firstSeq << "\""
        << ",\"ackedSeq\":\"" << peer.ackedSeq << "\",\"sentSeq\":\"" << peer.sentSeq << "\",\"appends\":"
        << peer.appends << ",\"inFlightBytes\":\"" << peer.inFlightBytes << "\",\"queuedBytes\":\""
        << peer.queuedBytes << "\",\"lastAckAgoMs\":" << (peer.lastAckMs ? uint64_t(now - peer.lastAckMs) : 0)
        << ",\"refusal\":" << quote(peer.lastRefusal) << "}";
  }
  out << "],\"switches\":" << peerSwitches;
  if (!peerAckGateForTest.empty()) out << ",\"heldAcksForTest\":" << heldPeerAcksForTest;
  out << "},\"confirm\":{\"confirmations\":" << confirmations
      << ",\"failures\":" << confirmFailures << ",\"refusals\":" << refusals << ",\"isolations\":" << isolations
      << ",\"unconfirmed\":" << unconfirmed << ",\"unconfirmedBytes\":\"" << unconfirmedBytes
      << "\",\"meanMs\":" << (confirmations ? confirmMsTotal / double(confirmations) : 0) << ",\"p50Ms\":"
      << percentile(confirmSamples, 0.5) << ",\"p99Ms\":" << percentile(confirmSamples, 0.99)
      << ",\"leaseRefusals\":" << leaseRefusals << ",\"leaseWaits\":" << leaseWaits << ",\"leaseLosses\":" << leaseLosses
      << "},\"log\":{\"records\":" << recordsTaken << ",\"frames\":" << framesTaken << ",\"bytes\":\"" << bytesTaken
      << "\",\"unsealed\":" << records.size() << ",\"unsealedBytes\":\"" << recordBytes << "\",\"nextSeq\":\""
      << nextSeq << "\",\"sealedSeq\":\"" << sealedSeq << "\",\"walCutBacks\":" << walCutBacks
      << ",\"walCutBackFailures\":" << walCutBackFailures
      << ",\"positionMismatches\":" << positionMismatches << "},\"checkpoints\":{\"done\":"
      << checkpoints << ",\"asked\":" << checkpointAsks << "},\"threadedHomeIo\":{\"openSamples\":"
      << threadedHomeOpenSamples << ",\"maxOpenNs\":" << threadedHomeOpenMaxNs
      << ",\"checkpointSamples\":" << threadedHomeCheckpointSamples
      << ",\"maxCheckpointNs\":" << threadedHomeCheckpointMaxNs
      << ",\"maxCheckpointWalBytes\":" << threadedHomeCheckpointMaxWalBytes
      << "},\"objects\":{\"known\":" << objects.size()
      << ",\"local\":" << local << ",\"rebuilding\":" << rebuildingNow << ",\"repairing\":" << repairing
      << ",\"rootInstalls\":" << rootInstalls
      << ",\"activeFileJobs\":" << activeFiles << ",\"queuedFileJobs\":" << queuedFiles
      << ",\"openCache\":" << openCaches
      << ",\"activeRequests\":" << activeRequests << ",\"activeConnections\":" << activeConnections
      << ",\"repairs\":" << repairs << ",\"tooLargeAnswers\":" << overLimitAnswers << "},\"disk\":{\"trusted\":"
      << (diskTrusted ? "true" : "false") << ",\"note\":" << quote(startupNote) << ",\"limitBytes\":\""
      << diskLimitBytes << "\",\"usedBytes\":\"" << diskUsedBytes << "\",\"filesDropped\":" << filesDropped
      << ",\"coldFilesSkippedLive\":" << coldFilesSkippedLive
      << "},\"buffer\":{\"bytes\":\"" << incomingBytes << "\",\"limitBytes\":\"" << settings.config.peerBufferBytes
      << "\",\"streams\":" << incoming.size() << ",\"refusals\":" << bufferRefusals << ",\"fencedRecords\":"
      << fencedRecords << ",\"peerFenceChecks\":" << peerFenceChecks << ",\"peerFenceRaises\":" << peerFenceRaises
      << ",\"peerFenceUnverified\":" << peerFenceUnverified << ",\"ownerFences\":" << ownerFenceThrough.size()
      << ",\"fullRetriesSent\":" << fullRetriesSent << ",\"fencedShardChecks\":" << fencedShardChecks << ",\"fencedShardsLost\":" << fencedShardsLost
      << ",\"tailAnswers\":" << tailAnswers << ",\"owners\":[";
  first = true;
  for (const auto& [streamId, buffer] : incoming) {
    if (!first) out << ",";
    first = false;
    out << "{\"nodeId\":" << quote(buffer.nodeId) << ",\"nodeEpoch\":\"" << buffer.nodeEpoch << "\",\"records\":"
        << buffer.held.size() << ",\"bytes\":\"" << buffer.bytes << "\",\"acceptedSeq\":\"" << buffer.acceptedSeq
        << "\",\"answeredSeq\":\"" << buffer.answeredSeq() << "\",\"fencedHeldBack\":" << buffer.fencedSeqs.size()
        << ",\"droppedTo\":\"" << buffer.droppedTo << "\"}";
  }
  out << "]";
  if (hooks.peerJournal) {
    const auto journal = hooks.peerJournal->snapshot();
    out << ",\"journal\":{\"reservedBytes\":\"" << journal.reservedBytes << "\",\"appendedBytes\":\""
        << journal.appendedBytes << "\",\"syncedBytes\":\"" << journal.syncedBytes << "\",\"syncedDataGeneration\":\""
        << journal.syncedDataGeneration << "\",\"oldestUnsyncedMs\":"
        << journal.oldestUnsynced.count() << ",\"refusal\":" << quote(journal.refusal)
        << ",\"recordIndexBytes\":\"" << peerJournalIndexBytes << "\",\"recordIndexLimitBytes\":\""
        << peerJournalIndexLimit() << "\""
        << ",\"restartRequired\":" << (journal.restartRequired ? "true" : "false")
        << ",\"failedSyncFile\":" << (journal.failedSyncFile.empty() ? "null" : quote(journal.failedSyncFile)) << "}";
  }
  out << "},\"channels\":[";
  first = true;
  for (const auto& [id, channel] : channels) {
    if (!first) out << ",";
    first = false;
    out << "{\"processId\":" << quote(id) << ",\"pid\":" << channel.pid << ",\"open\":"
        << (channel.open ? "true" : "false") << ",\"messages\":" << channel.messages << ",\"frames\":"
        << channel.frames << ",\"bytes\":\"" << channel.bytes << "\"}";
  }
  out << "],\"recovery\":{\"restoredUnaccountedRecords\":" << restoredUnaccountedRecords
      << ",\"restoredUnaccountedBytes\":\"" << restoredUnaccountedBytes
      << "\",\"restoredEmptyAnswers\":" << restoredEmptyAnswers
      << ",\"restoredObjectAnswers\":" << restoredObjectAnswers
      << ",\"restoredLogUnavailableAnswers\":" << restoredLogUnavailableAnswers
      << ",\"recordLimitRefusals\":" << recordLimitRefusals
      << ",\"objectFailures\":" << objectFailures << "},\"alarms\":" << alarms << ",\"namespaces\":[";
  // The namespaces this node owns shards of: how many objects it holds of each, their bytes and the shards.
  first = true;
  {
    std::map<std::string, std::tuple<std::string, uint64_t, uint64_t>> byNamespace;  // tenant, objects, bytes
    std::map<std::string, std::set<uint32_t>> shardsOf;
    for (const auto& [name, object] : objects) {
      if (object.state == ObjectState::GONE || !catalog.active(object.namespaceId)) continue;
      auto& entry = byNamespace[object.namespaceId];
      if (std::get<0>(entry).empty()) std::get<0>(entry) = object.tenant;
      ++std::get<1>(entry);
      std::get<2>(entry) += object.bytes;
      shardsOf[object.namespaceId].insert(object.shard);
    }
    for (const auto& [namespaceId, entry] : byNamespace) {
      if (!first) out << ",";
      first = false;
      out << "{\"namespaceId\":" << quote(namespaceId) << ",\"tenant\":" << quote(std::get<0>(entry))
          << ",\"objects\":" << std::get<1>(entry) << ",\"bytes\":\"" << std::get<2>(entry) << "\",\"shards\":[";
      bool firstShard = true;
      for (const auto shard : shardsOf[namespaceId]) {
        out << (firstShard ? "" : ",") << shard;
        firstShard = false;
      }
      out << "]}";
    }
  }
  // What the tenants' objects hold: this node's own, and every node's as they last published it.
  out << "],\"storage\":{\"quotaRefusals\":" << quotaRefusals << ",\"publishes\":" << usagePublishes
      << ",\"publishFailures\":" << usagePublishFailures << ",\"reads\":" << usageReads
      << ",\"positionWrites\":" << positionWrites
      << ",\"tenants\":[";
  first = true;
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
      << "\",\"segmentIntervalMs\":" << settings.config.segmentIntervalMs
      << ",\"segmentBytes\":\"" << settings.config.segmentBytes << "\",\"snapshotBytes\":\""
      << settings.config.snapshotBytes << "\",\"objectBytes\":\"" << settings.config.objectBytes
      << "\",\"checkpointBytes\":\"" << settings.config.checkpointBytes << "\",\"recoverParallelism\":"
      << settings.config.recoverParallelism << ",\"rebuildConcurrency\":" << settings.config.rebuildConcurrency
      << ",\"residentObjects\":" << settings.config.residentObjects
      << ",\"usagePublishMs\":" << settings.config.usagePublishMs << "}}";
  return out.str();
}


std::string DurableLog::memoryJson(size_t reportedAlarms, size_t scheduledAlarms) const {
  MemoryContainers out;
  out.count("records", records.size(), recordBytes - pagedRecordBytes);  // Unsealed payload still resident on the owner.
  out.count("ownerWalParts", ownerWalParts.size());  // Disk positions, erased when the owner retires their records.
  uint64_t parsedBytes = 0, earlierEntries = 0, earlierBytes = 0;
  const auto payload = [](const LogRecord& r) { return r.header.size() + r.frameBytes.size() +
      r.objectName.size() + r.storageId.size() + r.facetName.size(); };
  for (const auto& [seq, r] : parsed) parsedBytes += payload(r);
  out.count("parsed", parsed.size(), parsedBytes);  // Same seal floor as records; decoded payload only.
  out.count("confirmed", confirmed.size());  // Erased at the successfully published seal floor.
  out.count("isolated", isolated.size());  // Retained until nodeEpoch changes, for repeated peer DROP.
  uint64_t exclusions = 0, exclusionBytes = 0;
  for (const auto& [name, object] : objects) {
    exclusions += object.isolatedRecords.size();
    exclusionBytes += object.isolatedRecords.capacity() * sizeof(std::pair<uint64_t, uint64_t>);
  }
  out.count("isolatedReported", exclusions, exclusionBytes);  // Object-scoped manifest exclusions.
  uint64_t persistentExclusions = 0;
  for (const auto& [name, state] : recoveryStates) persistentExclusions += state.exclusions.size();
  out.count("recoveryStates", recoveryStates.size());
  out.count("recoveryExclusions", persistentExclusions);
  out.count("recoveryEpochs", recoveryEpochs.size());
  out.count("predecessorLogs", predecessorLogs.size());
  out.count("ownerFences", ownerFenceThrough.size());
  out.count("carriedRecoveryObjects", carriedRecoveryObjects.size());
  // This table holds confirmation metadata. confirm.unconfirmedBytes reports logical WAL bytes.
  out.count("inFlight", inFlight.size(), 0);
  out.count("incoming", incoming.size(), incomingBytes);  // Streams retire with owner identity; peerBufferBytes caps payload.
  uint64_t held = 0, heldBytes = 0, dropped = 0, fragmentBytes = 0;
  std::ostringstream streams; streams << '['; bool first = true;
  for (const auto& [id, b] : incoming) {
    uint64_t bytes = 0;
    for (const auto& [seq, encoded] : b.held) bytes += encoded.size();
    held += b.held.size(); heldBytes += bytes; dropped += b.isolated.size(); fragmentBytes += b.fragment.size();
    if (!first) streams << ','; first = false;
    streams << "{\"streamId\":" << id << ",\"held\":{\"entries\":" << b.held.size()
        << ",\"bytes\":" << bytes << "},\"isolated\":{\"entries\":" << b.isolated.size()
        << "},\"fragmentBytes\":" << b.fragment.size() << '}';
  }
  streams << ']';
  out.count("incomingHeld", held, heldBytes);  // Erased on owner's TRIM/DROP; included in incomingBytes.
  out.count("incomingIsolated", dropped);  // DROP exclusions live with the stream; do not count toward held bytes.
  out.count("incomingFragments", incoming.size(), fragmentBytes);  // Cleared when the last fragment arrives or stream retires.
  out.count("objects", objects.size());  // Known object metadata retained for this daemon lifetime; disk cache eviction does not erase it.
  uint64_t facets = 0;
  for (const auto& [name, o] : objects) {
    facets += o.facets.size();
  }
  out.count("objectFacets", facets);  // Per known object's databases; removed with the object/facet.
  out.count("objectAlarms", reportedAlarms);  // Objects whose latest report was an alarm; removed when it is cleared.
  out.count("alarms", scheduledAlarms);  // Removed when cleared/fired or ownership is lost; one per scheduled facet.
  uint64_t inboxBytes = 0, queued = 0, queuedBytes = 0;
  for (const auto& [id, c] : channels) inboxBytes += c.inbox.size();
  for (const auto& [id, peer] : peers) { queued += peer.queue.size(); queuedBytes += peer.queuedBytes; }
  out.count("channels", channels.size(), inboxBytes);  // One per durable process; closed with the generation.
  uint64_t channelFacets = 0;
  for (const auto& [id, channel] : channels) channelFacets += channel.openFacets.size();
  out.count("channelOpenFacets", channelFacets);
  out.count("peers", peers.size());  // Streams are reconciled to current peer identities; node-id metadata is retained.
  out.count("peerQueue", queued, queuedBytes);  // Counts bytes owned by the queue. Disk markers carry no payload.
  uint64_t tenants = 0;
  for (const auto& [node, values] : publishedBytes) tenants += values.size();
  out.count("publishedBytes", publishedBytes.size());  // One latest usage table per node seen; refreshed at usageReadMs, without a fixed node-id cap.
  out.count("publishedTenants", tenants);  // Latest tenant entries of publishedBytes (values are stored disk usage).
  for (const auto& [epoch, values] : earlier) for (const auto& [seq, r] : values) {
    ++earlierEntries; earlierBytes += payload(r);
  }
  uint64_t excludedEarlier = 0;
  for (const auto& [epoch, values] : earlierExcluded) for (const auto& [seq, r] : values) {
    ++excludedEarlier;++earlierEntries;earlierBytes += payload(r);
  }
  out.count("earlierExcludedRecords", excludedEarlier);
  out.count("earlier", earlier.size());  // Retained predecessor records by epoch.
  out.count("earlierRecords", earlierEntries, earlierBytes);  // Decoded payload bytes.
  out.count("confirmSamples", confirmSamples.size(), confirmSamples.capacity() * sizeof(double));  // Capped at 4096.
  auto result = out.json(); result.pop_back();
  return result + ",\"incomingStreams\":" + streams.str() + '}';
}

}  // namespace coworkerd
