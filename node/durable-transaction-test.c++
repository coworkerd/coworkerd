#include "durable-transaction.h"

#include <kj/debug.h>

#include <initializer_list>

namespace coworkerd {
namespace {

using Result = TransactionBoundaryValidator::Result;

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

  LogRecord record(uint64_t sequence, uint64_t txn, uint32_t start, uint32_t count, uint32_t commits) const {
    LogRecord out;
    out.nodeSeq = sequence;
    out.nodeEpoch = 7;
    out.shardEpoch = 3;
    out.shard = 4;
    out.objectName = "namespace/object";
    out.storageId = "storage";
    out.facetId = 1;
    out.txn = txn;
    out.dataEpoch = 2;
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

TransactionRecord roundTripPart(const LogRecord& record, TransactionPart part) {
  const auto encoded = encodeTransactionPart(record, part);
  KJ_REQUIRE(encoded.size() == encodedTransactionPartSize(record));
  std::string error;
  KJ_REQUIRE(!decodeLogRecord(encoded, &error) && error == "kind", "legacy readers must refuse part records");
  auto corrupt = encoded;
  corrupt.back() ^= 1;
  KJ_REQUIRE(!decodeTransactionRecord(corrupt, &error) && error == "checksum");
  // The final flag precedes the header flag, optional header, payload length,
  // payload and CRC. A valid record CRC cannot make an unknown flag valid.
  const auto finalFlag = corrupt.size() - record.frameBytes.size() - record.header.size() - 10;
  corrupt[finalFlag] = 2;
  const auto crc = crc32c(std::string_view(corrupt).substr(0, corrupt.size() - 4));
  for (size_t i = 0; i < 4; ++i) corrupt[corrupt.size() - 4 + i] = char(crc >> (8 * i));
  KJ_REQUIRE(!decodeTransactionRecord(corrupt, &error) && error == "transaction part final flag");

  // Deliver each part in a separately framed batch, as tail pages would.
  const auto page = frameRecords({encoded});
  const auto records = splitRecords(page);
  KJ_REQUIRE(records.size() == 1);
  auto decoded = decodeTransactionRecord(records.front());
  KJ_REQUIRE(decoded.has_value() && decoded->part.has_value());
  KJ_REQUIRE(decoded->part->firstSequence == part.firstSequence &&
      decoded->part->number == part.number && decoded->part->final == part.final);
  KJ_REQUIRE(decoded->record.frameBytes == record.frameBytes && decoded->record.header == record.header);
  KJ_REQUIRE(encodeTransactionPart(decoded->record, *decoded->part) == encoded);
  return std::move(*decoded);
}

void validateHistory(bool bigEndianChecksum) {
  const Wal wal(bigEndianChecksum, {1, 0, 0, 0, 5, 6});
  const auto legacy = wal.record(8, 1, 1, 1, 1);
  const auto encoded = encodeLogRecord(legacy);
  KJ_REQUIRE(encoded.size() == encodedLogRecordSize(legacy));
  const auto legacyRead = decodeLogRecord(encoded);
  const auto prior = decodeTransactionRecord(encoded);
  KJ_REQUIRE(legacyRead.has_value() && prior.has_value() && !prior->part && encodeLogRecord(prior->record) == encoded);

  const auto head = roundTripPart(wal.record(9, 2, 2, 2, 0), {9, 0, false});
  const auto middle = roundTripPart(wal.record(12, 2, 4, 1, 0), {9, 1, false});
  const auto final = roundTripPart(wal.record(14, 2, 5, 1, 1), {9, 2, true});
  const TransactionRecord next{wal.record(15, 3, 6, 1, 1), std::nullopt};
  TransactionBoundaryValidator complete;
  KJ_REQUIRE(complete.push(*prior) == Result::COMPLETE);
  KJ_REQUIRE(complete.push(head) == Result::INCOMPLETE && complete.hasUnfinishedTransaction());
  KJ_REQUIRE(complete.push(middle) == Result::INCOMPLETE && complete.hasUnfinishedTransaction());
  KJ_REQUIRE(complete.push(final) == Result::COMPLETE && !complete.hasUnfinishedTransaction());
  KJ_REQUIRE(complete.push(next) == Result::COMPLETE);

  auto rejectsAfterHead = [&](const TransactionRecord& corrupt, std::string_view reason) {
    TransactionBoundaryValidator check;
    std::string error;
    KJ_REQUIRE(check.push(*prior) == Result::COMPLETE);
    KJ_REQUIRE(check.push(head) == Result::INCOMPLETE);
    KJ_REQUIRE(check.push(corrupt, &error) == Result::INVALID && error.find(reason) != std::string::npos,
        error.c_str());
    KJ_REQUIRE(check.push(middle) == Result::INVALID, "failed validation cannot advance the boundary");
  };
  rejectsAfterHead(final, "out-of-order");
  rejectsAfterHead(head, "out-of-order");
  rejectsAfterHead(next, "out-of-order");
  auto corrupt = middle;
  corrupt.part->firstSequence = 10;
  rejectsAfterHead(corrupt, "identity");
  corrupt = middle;
  ++corrupt.record.nodeEpoch;
  rejectsAfterHead(corrupt, "identity");
  corrupt = middle;
  ++corrupt.record.shardEpoch;
  rejectsAfterHead(corrupt, "identity");
  corrupt = middle;
  ++corrupt.record.facetId;
  rejectsAfterHead(corrupt, "another facet");
  corrupt = middle;
  ++corrupt.record.generation;
  rejectsAfterHead(corrupt, "WAL generation");
  corrupt = middle;
  ++corrupt.record.salt1;
  rejectsAfterHead(corrupt, "another generation");
  corrupt = middle;
  corrupt.record.frameBytes[8] ^= 1;
  rejectsAfterHead(corrupt, "frame of another generation");
  corrupt = middle;
  ++corrupt.record.firstFrame;
  rejectsAfterHead(corrupt, "gap in the frames");
  corrupt = middle;
  corrupt.record.frameBytes.back() ^= 1;
  rejectsAfterHead(corrupt, "frame's checksum");
  corrupt = middle;
  corrupt.record.frameBytes.pop_back();
  rejectsAfterHead(corrupt, "frame bytes");
  corrupt = middle;
  corrupt.part->final = true;
  corrupt.record.commits = 1;
  rejectsAfterHead(corrupt, "WAL commit frames");

  // An interior commit also invalidates a non-final part when its last frame
  // has no commit marker. The fixture supplies correct SQLite checksums.
  const Wal earlyCommit(bigEndianChecksum, {1, 2, 0});
  const TransactionRecord premature{earlyCommit.record(9, 2, 2, 2, 0), head.part};
  TransactionBoundaryValidator truncated;
  std::string error;
  KJ_REQUIRE(truncated.push(*prior) == Result::COMPLETE);
  KJ_REQUIRE(truncated.push(middle, &error) == Result::INVALID && error == "transaction starts without part zero");
  TransactionBoundaryValidator early;
  KJ_REQUIRE(early.push(*prior) == Result::COMPLETE);
  KJ_REQUIRE(early.push(premature, &error) == Result::INVALID && error.starts_with("WAL commit frames"));
  TransactionBoundaryValidator legacyIncomplete;
  KJ_REQUIRE(legacyIncomplete.push(*prior) == Result::COMPLETE);
  KJ_REQUIRE(legacyIncomplete.push({head.record, std::nullopt}) == Result::INVALID,
      "a legacy record must end in a commit");

  const Wal batched(bigEndianChecksum, {1, 0, 3});
  TransactionBoundaryValidator legacyBatch;
  KJ_REQUIRE(legacyBatch.push({batched.record(8, 1, 1, 3, 2), std::nullopt}) == Result::COMPLETE);

  // Both frames fit when the second one has the largest SQLite frame number.
  // The fixture has no earlier history at that position: replay still requires it.
  const Wal lastFrames(bigEndianChecksum, {0, 2});
  auto pair = lastFrames.record(1, 1, 1, 2, 1);
  pair.firstFrame = UINT32_MAX - 1;
  const TransactionPart single{1, 0, true};
  const auto lastPair = roundTripPart(pair, single);
  TransactionBoundaryValidator atLimit;
  KJ_REQUIRE(atLimit.push(lastPair, &error) == Result::INVALID && error == "a gap in the frames");
  ++pair.firstFrame;
  KJ_REQUIRE(!decodeTransactionRecord(encodeTransactionPart(pair, single)));
  TransactionBoundaryValidator pastLimit;
  KJ_REQUIRE(pastLimit.push(pair, single, &error) == Result::INVALID && error == "invalid WAL frame range");

  const Wal startingWal(bigEndianChecksum, {0, 2});
  TransactionBoundaryValidator newGeneration;
  KJ_REQUIRE(newGeneration.push(roundTripPart(startingWal.record(1, 1, 1, 1, 0), {1, 0, false})) == Result::INCOMPLETE);
  KJ_REQUIRE(newGeneration.push(roundTripPart(startingWal.record(2, 1, 2, 1, 1), {1, 1, true})) == Result::COMPLETE);
}

}  // namespace

void runDurableTransactionTests() {
  validateHistory(true);
  validateHistory(false);
}

}  // namespace coworkerd
