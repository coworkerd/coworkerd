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
#include <limits>
#include <array>
#include <cstring>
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

// Little-endian reading and writing of local log records.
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

}  // namespace

uint32_t crc32c(std::string_view bytes) {
  const auto& table = crcTable();
  uint32_t crc = 0xffffffffu;
  for (unsigned char c : bytes) crc = table[(crc ^ c) & 0xff] ^ (crc >> 8);
  return crc ^ 0xffffffffu;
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
  constexpr uint8_t FROM_FRAMES = 2;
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

// Field by field what encodeLogRecord writes: 116 bytes of fixed fields, length prefixes and checksum, then the texts,
// the WAL header when there is one and the frames.
uint64_t encodedLogRecordSize(const LogRecord& record) {
  return 116 + record.objectName.size() + record.storageId.size() + record.facetName.size() +
      (record.header.empty() ? 0 : 32) + record.frameBytes.size();
}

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
  }

  void enqueue(kj::Function<void()> work) {
    {
      std::lock_guard lock(mutex);
      jobs.push_back(kj::mv(work));
    }
    ready.notify_one();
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

  // Install both inventories before any peer can use this worker.
  // A cancelled caller cannot let a second scan overtake disk writes.
  auto restoreJournals(std::filesystem::path stack) {
    KJ_REQUIRE(!partnerView, "partner journal already requested");
    partnerView = std::make_shared<data::PartnerFileIndex>();
    return submit([this, stack = std::move(stack)]() {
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

  void run() {
    for (;;) {
      kj::Function<void()> job;
      {
        std::unique_lock lock(mutex);
        ready.wait(lock, [this] { return stopping || !jobs.empty(); });
        if (jobs.empty()) break;
        job = std::move(jobs.front());
        jobs.pop_front();
      }
      job();
    }
    partners.reset();
  }

  std::mutex mutex;
  std::condition_variable ready;
  std::deque<kj::Function<void()>> jobs;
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
  if (const auto* v = std::getenv("COWORKERD_HOLD_PEER_ACK_FOR_TEST"); v != nullptr) peerAckGateForTest = v;
  if (const auto* v = std::getenv("COWORKERD_CUT_DURABLE_CHANNEL_FOR_TEST"); v != nullptr) cutChannelForTest = v;
  if (enabled(settings, storeConfig)) {
    store.emplace(storeConfig, network, timer);
    workerStoreConfig = storeConfig;
  }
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
  co_await sampleDiskUsage();
  startupPeakRssBytes = peakResidentBytes();
  startupReady = true;
  log("started", "\"trusted\":" + std::string(diskTrusted ? "true" : "false") + ",\"reason\":" + quote(startupNote) +
      ",\"diskBytes\":\"" + std::to_string(diskLimitBytes) + "\",\"peers\":" + std::to_string(settings.config.peers));
}

kj::Promise<void> DurableLog::stop() {
  stopped = true;
  if (rebuildFileWorkers) rebuildFileWorkers->stop();
  if (epochChanging) co_await epochChange->addBranch();
  // Each journal mutation synchronizes its own files before it returns.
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

uint32_t DurableLog::peerCount() const {
  uint32_t live = 0;
  for (const auto& [id, member] : membership.members) {
    if (id == settings.nodeId || member.state == "draining" || member.durableProcesses == 0) continue;
    ++live;
  }
  return std::min(settings.config.peers, live);
}

kj::Promise<void> DurableLog::watchWriterCutForTest() {
  while (!stopped) {
    std::error_code error;
    const auto size = std::filesystem::file_size(cutChannelForTest, error);
    if (!error && size > 0 && size <= 128) {
      std::string processId;
      KJ_IF_SOME(readError, kj::runCatchingExceptions([&] { processId = readFile(cutChannelForTest); })) {
        log("channel-test-trigger-read-failed", "\"reason\":" + quote(readError.getDescription().cStr()));
      }
      auto pid = hooks.cutWriterForTest(processId);
      if (pid) log("channel-cut-for-test", "\"processId\":" + quote(processId) + ",\"pid\":" +
          std::to_string(*pid));
    }
    co_await timer.afterDelay(100 * kj::MILLISECONDS);
  }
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
  diskUsedBytes = co_await backgroundValue([root = settings.stackDirectory] {
    uint64_t total = 0;
    for (auto name: {"do", "owner-records", "partner-records"}) {
      auto directory = root / name;
      if (!std::filesystem::is_directory(std::filesystem::symlink_status(directory))) continue;
      for (auto& file: std::filesystem::recursive_directory_iterator(directory)) {
        if (!std::filesystem::is_regular_file(file.symlink_status())) continue;
        std::error_code code;
        auto size = file.file_size(code);
        if (code == std::errc::no_such_file_or_directory) continue;
        KJ_REQUIRE(!code, "could not measure a database file", code.message().c_str());
        total += size;
      }
    }
    return total;
  });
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
  if (!cutChannelForTest.empty() && hooks.cutWriterForTest) tasks.add(watchWriterCutForTest());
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
  return logWorker->submit([job = std::move(job), lease = lease, root = settings.stackDirectory]() {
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
  return logWorker->submit([job = std::move(job), lease = lease, root = settings.stackDirectory]() {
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
  StartupSlice budget;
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
    std::shared_ptr<const ObjectResponse>) {
  const std::pair key{namespaceId, shard};
  auto& known = learnedShardEpochs[key];
  known = std::max(known, shardEpoch);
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

std::string DurableLog::json(const std::string& alarms, uint64_t unconfirmed, uint64_t unconfirmedBytes) const {
  std::ostringstream out;
  const auto [activeFiles, queuedFiles] = rebuildFileWorkers ? rebuildFileWorkers->load() : std::pair<size_t, size_t>{};
  out << "{\"enabled\":" << (enabled() ? "true" : "false") << ",\"nodeEpoch\":\"" << nodeEpoch
      << "\",\"ownerFences\":" << ownerFenceEvents
      << ",\"storeClient\":" << (store ? store->stats().json() : std::string("null"))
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
