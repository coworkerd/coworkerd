#pragma once

#include "durable-log.h"

#include <chrono>

namespace coworkerd {

// The data journal's execution and admission boundary. Startup recovery and
// durable exclusions must be installed before a node exposes this worker.
class PeerJournalWorker {
  class Impl;
  struct ReadLease {};

public:
  using Clock = std::chrono::steady_clock;

  struct Settings {
    // A fresh, existing directory. The startup/recovery owner persists its ancestors.
    std::filesystem::path directory;
    uint32_t recordBytes;
    uint64_t rotationBytes;
    uint64_t diskBytes;
    uint64_t queueBytes;
    size_t queueCalls;
    std::chrono::milliseconds flushInterval;
    std::optional<Clock::time_point> initialClockForTest;
    // Reserve space inside diskBytes for a separate, bounded control file.
    // Zero disables control admission. Startup still owns recovery and rotation.
    uint64_t controlFileBytes = 0;
  };

  class Validated {
  public:
    Validated(Validated&&) noexcept = default;
    Validated& operator=(Validated&&) noexcept = default;
    const LogRecord& metadata() const { return record; }
    std::optional<TransactionPart> transactionPart() const { return part; }
    size_t retryChecksumCapacity() const { return retryChunkChecksums.capacity(); }

  private:
    friend class Impl;
    Validated(PeerJournalSource source, std::shared_ptr<const std::string> bytes, LogRecord record,
        std::optional<TransactionPart> part, std::vector<uint32_t> retryChunkChecksums)
        : source(std::move(source)), bytes(std::move(bytes)), record(std::move(record)), part(part),
          retryChunkChecksums(std::move(retryChunkChecksums)) {}
    PeerJournalSource source;
    std::shared_ptr<const std::string> bytes;
    LogRecord record;
    std::optional<TransactionPart> part;
    std::vector<uint32_t> retryChunkChecksums;
  };
  struct Validation {
    std::optional<Validated> record;
    std::string refusal;
  };
  struct Receipt {
    std::optional<PeerJournalFile::Position> position;
    std::string refusal;
    uint64_t dataGeneration = 0;  // Set only on successful data append.
    // Set only on successful data appends that span more than one chunk.
    std::vector<uint32_t> retryChunkChecksums = {};
  };
  struct ControlAdmission {
    std::optional<kj::Promise<Receipt>> completion;
    std::string refusal;
    std::shared_ptr<const PeerJournalControl> control = {};
  };
  class StagedRead {
  public:
    StagedRead(StagedRead&&) noexcept = default;
    const PeerJournalFile::Entry& entry() const { return frame; }

  private:
    friend class Impl;
    StagedRead(std::shared_ptr<ReadLease> lease, PeerJournalFile::Entry frame)
        : lease(std::move(lease)), frame(std::move(frame)) {}
    // Destroy the frame before releasing its staging slot.
    std::shared_ptr<ReadLease> lease;
    PeerJournalFile::Entry frame;
  };
  class StagedTailRecord {
  public:
    StagedTailRecord(StagedTailRecord&&) noexcept = default;
    TransactionRecord take() && { return std::move(record); }
    size_t encodedBytes() const { return bytes; }

  private:
    friend class Impl;
    StagedTailRecord(std::shared_ptr<ReadLease> lease, std::shared_ptr<void> page, TransactionRecord record, size_t bytes)
        : lease(std::move(lease)), page(std::move(page)), record(std::move(record)), bytes(bytes) {}
    // Keep both reservations until the result is consumed or discarded.
    std::shared_ptr<ReadLease> lease;
    std::shared_ptr<void> page;
    TransactionRecord record;
    size_t bytes;
  };
  struct Snapshot {
    uint64_t reservedBytes, appendedBytes, syncedBytes;
    std::chrono::milliseconds oldestUnsynced;
    std::string refusal;
    bool restartRequired;
    // Set only for a permanent data-file sync failure. This file cannot earn
    // coverage again and the holder remains closed until restart.
    std::string failedSyncFile;
    // High-water mark for successful data receipts from this worker. It
    // advances after file and directory sync. Control bytes are separate.
    uint64_t syncedDataGeneration;
  };

  explicit PeerJournalWorker(Settings settings);
  ~PeerJournalWorker();

  // Both jobs run on the append thread. The immutable validated bytes may
  // cross back to the node loop for its live fence checks between the jobs.
  kj::Promise<Validation> validate(
      PeerJournalSource source, std::shared_ptr<const std::string> encoded, bool multipart = false);
  kj::Promise<Receipt> append(Validated record, Clock::time_point admittedAt);
  // One off-loop read from a generation covered by a completed sync. Refuse
  // while an earlier read or its result holds the one-frame staging slot.
  // Admission refusals throw synchronously from this call. The returned
  // promise reports failures that occur on the read worker.
  // The caller rechecks live fences, controls and eligibility after the read
  // and reserves its own staging for any copies retained after this result.
  kj::Promise<StagedRead> readSynced(
      PeerJournalDataLocation location, PeerJournalSource expected, uint64_t ownerSequence);
  // Read and decode one synced frame on the read worker. Admission refusals
  // throw synchronously. Keep the caller's page reservation through active
  // I/O even on cancellation. Move the result into that same page before
  // releasing this one-record lease and requesting the next frame.
  kj::Promise<StagedTailRecord> readSyncedTailRecord(PeerJournalDataLocation location, PeerJournalSource expected,
      uint64_t ownerSequence, std::shared_ptr<void> page);
  // Compare one append piece on the same read worker and staging slot as
  // readSynced. Admission refusals throw synchronously. The promise returns
  // false on a request mismatch and rejects on invalid disk evidence or I/O.
  // The caller reserves staging before copying encodedChunk and rechecks
  // live eligibility after the comparison before using it for credit.
  kj::Promise<bool> compareSyncedRetryChunk(PeerJournalDataLocation location, PeerJournalSource expected,
      uint64_t ownerSequence, uint32_t wireOffset, uint32_t expectedChecksum, std::string encodedChunk);
  // Charge one framed position for TRIM or the full DROP position count.
  // The materializer runs synchronously after disk and queue admission.
  ControlAdmission appendControl(PeerJournalSource source, size_t positions,
      kj::FunctionParam<PeerJournalControl::Operation()> materialize);
  bool controlsEnabled() const;
  uint64_t diskByteLimit() const;
  Snapshot snapshot() const;
  std::string creditRefusal() const;
  Clock::time_point now() const;
  void advanceClockForTest(std::chrono::milliseconds elapsed);

private:
  std::unique_ptr<Impl> impl;
};

}  // namespace coworkerd
