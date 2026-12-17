#include "durable-transaction.h"

#include <kj/debug.h>

#include <initializer_list>

namespace coworkerd {
namespace {


constexpr uint32_t PAGE_BYTES = 512;
constexpr uint32_t FRAME_BYTES = 24 + PAGE_BYTES;
constexpr uint32_t SALT1 = 0x12345678;
constexpr uint32_t SALT2 = 0x90abcdef;

void writeWord(std::string& bytes, size_t offset, uint32_t value) {
  for (size_t i = 0; i < 4; ++i) bytes[offset + i] = char(value >> (24 - 8 * i));
}

struct Wal {
  Wal(bool bigEndianChecksum, std::initializer_list<uint32_t> commitSizes): bigEndianChecksum(bigEndianChecksum) {
    header.resize(32);
    writeWord(header, 0, bigEndianChecksum ? 0x377f0683 : 0x377f0682);
    writeWord(header, 4, 3007000);
    writeWord(header, 8, PAGE_BYTES);
    writeWord(header, 16, SALT1);
    writeWord(header, 20, SALT2);
    checksum(std::string_view(header).substr(0, 24));
    writeWord(header, 24, first);
    writeWord(header, 28, second);

    for (uint32_t commit : commitSizes) {
      const auto page = uint32_t(frames.size() / FRAME_BYTES) + 1;
      std::string frame(FRAME_BYTES, char(page));
      writeWord(frame, 0, page);
      writeWord(frame, 4, commit);
      writeWord(frame, 8, SALT1);
      writeWord(frame, 12, SALT2);
      checksum(std::string_view(frame).substr(0, 8));
      checksum(std::string_view(frame).substr(24));
      writeWord(frame, 16, first);
      writeWord(frame, 20, second);
      frames += frame;
    }
  }

  ShippedCommitBatch record(uint32_t start, uint32_t count, uint32_t commits) const {
    ShippedCommitBatch out;
    out.objectName = "namespace/object";
    out.storageId = "storage";
    out.facetId = 1;
    out.generation = 5;
    out.salt1 = SALT1;
    out.salt2 = SALT2;
    out.pageSize = PAGE_BYTES;
    out.firstFrame = start;
    out.frames = count;
    out.commits = commits;
    if (start == 1) out.header = header;
    out.frameBytes = frames.substr(size_t(start - 1) * FRAME_BYTES, size_t(count) * FRAME_BYTES);
    return out;
  }

private:
  void checksum(std::string_view bytes) {
    auto word = [&](size_t offset) {
      uint32_t result = 0;
      for (size_t i = 0; i < 4; ++i)
        result = (result << 8) | uint8_t(bytes[offset + (bigEndianChecksum ? i : 3 - i)]);
      return result;
    };
    for (size_t offset = 0; offset < bytes.size(); offset += 8) {
      first += word(offset) + second;
      second += word(offset + 4) + first;
    }
  }

  const bool bigEndianChecksum;
  uint32_t first = 0, second = 0;
  std::string header, frames;
};

void checkCommitBoundary() {
  // A complete SQLite transaction followed by an uncommitted frame
  // has a valid checksum and count but cannot be delivered as a batch.
  auto message = [](const Wal& wal) {
    auto little = [](uint64_t value, unsigned size) {
      std::string bytes;
      for (unsigned i = 0; i < size; ++i) bytes += char(value >> (8 * i));
      return bytes;
    };
    auto text = [&](std::string s) { return little(s.size(), 2) + s; };
    auto batch = wal.record(1, 2, 1);
    return little(2, 1) + little(7, 8) + little(17, 8) + text("namespace/object/1") +
        text(batch.objectName) + text(batch.storageId) + little(1, 4) + little(0, 4) + text("child") +
        little(batch.generation, 8) + little(SALT1, 4) + little(SALT2, 4) + little(PAGE_BYTES, 4) +
        little(1, 4) + little(2, 4) + little(1, 4) + std::string(24, 0) + little(1, 1) +
        batch.header + batch.frameBytes;
  };
  uint64_t request = 0;
  auto batch = readShippedCommitBatch(message(Wal(true, {0, 2})), 7, request);
  KJ_REQUIRE(request == 17 && batch.frames == 2 && batch.commits == 1 && batch.facetName == "child");
  request = 0;
  KJ_REQUIRE(kj::runCatchingExceptions([&] {
    readShippedCommitBatch(message(Wal(true, {1, 0})), 7, request);
  }) != kj::none && !request);
}

void validateHistory(bool bigEndianChecksum) {
  const Wal wal(bigEndianChecksum, {0, 2, 3});
  WalValidator chain;
  KJ_REQUIRE(chain.apply(wal.record(1, 2, 1), nullptr));
  auto last = wal.record(3, 1, 1);
  KJ_REQUIRE(chain.apply(last, nullptr));
  KJ_REQUIRE(!chain.apply(last, nullptr), "repeated WAL frame");

  WalValidator batch;
  auto all = wal.record(1, 3, 2);
  KJ_REQUIRE(batch.apply(all, nullptr));
  WalValidator truncated;
  auto shortBatch = all;
  shortBatch.frameBytes.pop_back();
  KJ_REQUIRE(!truncated.apply(shortBatch, nullptr));
  WalValidator corrupt;
  all.frameBytes.back() ^= 1;
  KJ_REQUIRE(!corrupt.apply(all, nullptr), "corrupt second commit");
}

}  // namespace

void runDurableTransactionTests() {
  checkCommitBoundary();
  validateHistory(true);
  validateHistory(false);
}

}  // namespace coworkerd
