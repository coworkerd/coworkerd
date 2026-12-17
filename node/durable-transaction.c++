#include "durable-transaction.h"

#include <kj/debug.h>
#include <cstring>

namespace coworkerd {
namespace {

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
    if (!need(length)) return {};
    const auto value = bytes.substr(at, length);
    at += length;
    return std::string(value);
  }
};

uint32_t beU32(const unsigned char* p) {
  return (uint32_t(p[0]) << 24) | (uint32_t(p[1]) << 16) | (uint32_t(p[2]) << 8) | uint32_t(p[3]);
}

// SQLite checksums pairs of words in the byte order indicated by the WAL magic.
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

// SQLite numbers frames from one. The position after the last uint32 frame is a 64-bit cursor.
bool validWalFrameRange(const ShippedCommitBatch& record) {
  return record.firstFrame && record.frames && uint64_t(record.firstFrame) + record.frames - 1 <= UINT32_MAX;
}

const char* frameShapeError(const ShippedCommitBatch& record) {
  if (record.pageSize < 512 || record.pageSize > 65536 || !record.frames) return "frames";
  if (record.frameBytes.size() != uint64_t(record.frames) * (24 + record.pageSize)) return "frame bytes";
  return nullptr;
}

bool completeBatch(const ShippedCommitBatch& record) {
  const auto& frames = record.frameBytes;
  const size_t frameSize = 24 + size_t(record.pageSize);
  uint32_t commits = 0;
  bool committed = false;
  for (size_t offset = 0; offset < frames.size(); offset += frameSize) {
    const auto* frame = reinterpret_cast<const unsigned char*>(frames.data() + offset);
    committed = beU32(frame + 4) != 0;
    commits += committed;
  }
  return commits == record.commits && committed;
}

}  // namespace

ShippedCommitBatch readShippedCommitBatch(std::string_view message, uint64_t open, uint64_t& request) {
  constexpr uint8_t FROM_FRAMES = 2;
  Reader in{message};
  KJ_REQUIRE(in.u8() == FROM_FRAMES && open && in.u64() == open, "foreign WAL open");
  auto id = in.u64();
  auto key = in.text();
  ShippedCommitBatch record;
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
  // Process read time, duration and send time are diagnostic values.
  in.u64();
  in.u64();
  in.u64();
  if (in.u8() != 0) record.header = in.block(32);
  record.frameBytes = in.block(in.bytes.size() - in.at);
  KJ_REQUIRE(in.ok && id && record.objectName + "/" + std::to_string(record.facetId) == key &&
      !frameShapeError(record) && validWalFrameRange(record) &&
      completeBatch(record), "invalid threaded WAL frame batch");
  request = id;
  return record;
}

bool WalValidator::generationHeader(std::string_view bytes, std::string* error) {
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
  if (walHeader != bytes) {
    magic = m;
    pageSize = size;
    salt1 = beU32(header + 16);
    salt2 = beU32(header + 20);
    cksum1 = s1;
    cksum2 = s2;
    nextFrame = 1;
    walHeader = bytes;
  }
  return true;
}

bool WalValidator::resumeValidation(std::string_view header, uint32_t width, uint32_t frames,
    std::string_view end) {
  if (!walHeader.empty() || !frames || end.size() != 16 || header.size() != 32 ||
      header.substr(16, 8) != end.substr(0, 8) ||
      beU32(reinterpret_cast<const unsigned char*>(header.data() + 8)) != width ||
      !generationHeader(header, nullptr)) return false;
  auto tail = reinterpret_cast<const unsigned char*>(end.data());
  cksum1 = beU32(tail + 8);
  cksum2 = beU32(tail + 12);
  nextFrame = uint64_t(frames) + 1;
  return true;
}

bool WalValidator::apply(const ShippedCommitBatch& record, std::string* error) {
  const auto refuse = [&](const char* reason) {
    if (error != nullptr) *error = reason;
    return false;
  };
  if (auto problem = frameShapeError(record)) return refuse(problem);
  if (!record.header.empty() && !generationHeader(record.header, error)) return false;
  if (walHeader.empty()) return refuse("frames without their generation's header");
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
  }
  cksum1 = s1;
  cksum2 = s2;
  nextFrame = uint64_t(record.firstFrame) + record.frames;
  return true;
}

}  // namespace coworkerd
