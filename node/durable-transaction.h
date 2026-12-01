#pragma once

#include "durable-log.h"
#include <span>

namespace coworkerd {

// Wire kind 5 uses the legacy frames layout with the first owner sequence,
// part number and final flag before the optional WAL header. The record CRC
// covers those fields. Use the transaction decoder on paths that also validate
// boundaries. The legacy decoder refuses kind 5.
std::string encodeTransactionPart(const LogRecord& record, TransactionPart part);
uint64_t encodedTransactionPartSize(const LogRecord& record);
bool isTransactionPart(std::string_view bytes);
std::optional<TransactionRecord> decodeTransactionRecord(std::string_view bytes, std::string* error = nullptr);
std::optional<TransactionRecord> decodeTransactionMetadata(std::string_view bytes, std::string* error = nullptr);
// Both owner and holder journals expand at most this many positions from one
// exclusion frame. The emitter must also fit the encoded ranges in a control.
constexpr uint32_t MAX_TRANSACTION_PARTS = 4096;
bool validTransactionRanges(uint64_t firstSequence, std::span<const std::pair<uint64_t, uint64_t>> ranges);

struct TransactionSegment {
  SegmentHeader header;
  std::vector<TransactionRecord> records;
};
std::optional<TransactionSegment> decodeTransactionSegment(const std::string& bytes, std::string* error = nullptr);

// Build one store segment within its byte ceiling. A group may span several
// segments. The caller must publish their references together after validating
// the complete group.
class TransactionSegmentBuilder {
public:
  TransactionSegmentBuilder(SegmentHeader header, uint64_t targetBytes);
  bool add(const LogRecord& record, std::optional<TransactionPart> part = std::nullopt);
  // The owner already holds the encoded record. Share it until finish().
  bool addEncoded(const LogRecord& record, std::shared_ptr<const std::string> bytes);
  bool canAdd(const LogRecord& record, uint64_t size) const;
  std::string finish();
  const SegmentHeader& segmentHeader() const { return header; }

private:
  bool add(const LogRecord& record, uint64_t size, kj::FunctionParam<std::shared_ptr<const std::string>()> retain);

  SegmentHeader header;
  uint64_t targetBytes;
  uint64_t wireBytes;
  std::map<std::pair<std::string, uint32_t>, SegmentIndexEntry> index;
  std::vector<std::shared_ptr<const std::string>> encoded;
};

// Validate one facet in replay order after its snapshot cut. A caller keeps
// this state across input pages and segments. It holds no frame payload and
// never writes pages. An INCOMPLETE group must stay staged until COMPLETE.
// INVALID is terminal. Each caller decides whether the end of its input
// requires COMPLETE or permits dropping an unfinished trailing group.
class TransactionBoundaryValidator {
public:
  enum class Result { COMPLETE, INCOMPLETE, INVALID };

  Result push(const TransactionRecord& entry, std::string* error = nullptr) {
    return push(entry.record, entry.part, error);
  }
  Result push(const LogRecord& record, std::optional<TransactionPart> part, std::string* error = nullptr);
  bool hasUnfinishedTransaction() const { return pending.has_value(); }

private:
  struct Pending {
    uint64_t nodeEpoch, shardEpoch, dataEpoch, txn, generation, firstSequence, lastSequence;
    uint32_t shard, nextPart;
    std::string storageId;
  };

  DatabaseReplay wal{{}, false, true};
  std::string objectName;
  uint32_t facetId = 0;
  std::optional<Pending> pending;
  bool haveFacet = false;
  bool failed = false;
};

}  // namespace coworkerd
