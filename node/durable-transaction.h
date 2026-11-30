#pragma once

#include "durable-log.h"

namespace coworkerd {

struct TransactionPart {
  uint64_t firstSequence;  // owner sequence of part zero in this source epoch, object and facet
  uint32_t number;         // zero-based within the transaction
  bool final;
};

struct TransactionRecord {
  LogRecord record;
  std::optional<TransactionPart> part;  // absent on legacy records
};

// Wire kind 5 uses the legacy frames layout with the first owner sequence,
// part number and final flag before the optional WAL header. The record CRC
// covers those fields. Use the transaction decoder on paths that also validate
// boundaries. The legacy decoder refuses kind 5.
std::string encodeTransactionPart(const LogRecord& record, TransactionPart part);
uint64_t encodedTransactionPartSize(const LogRecord& record);
std::optional<TransactionRecord> decodeTransactionRecord(std::string_view bytes, std::string* error = nullptr);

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
