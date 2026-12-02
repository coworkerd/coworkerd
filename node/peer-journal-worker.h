#pragma once

#include "durable-log.h"

#include <chrono>

namespace coworkerd {

// The data journal's execution and admission boundary. Startup recovery and
// durable exclusions must be installed before a node exposes this worker.
class PeerJournalWorker {
  class Impl;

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

  private:
    friend class Impl;
    Validated(PeerJournalSource source, std::shared_ptr<const std::string> bytes, LogRecord record,
        std::optional<TransactionPart> part)
        : source(std::move(source)), bytes(std::move(bytes)), record(std::move(record)), part(part) {}
    PeerJournalSource source;
    std::shared_ptr<const std::string> bytes;
    LogRecord record;
    std::optional<TransactionPart> part;
  };
  struct Validation {
    std::optional<Validated> record;
    std::string refusal;
  };
  struct Receipt {
    std::optional<PeerJournalFile::Position> position;
    std::string refusal;
    uint64_t dataGeneration = 0;  // Set only on successful data append.
  };
  struct ControlAdmission {
    std::optional<kj::Promise<Receipt>> completion;
    std::string refusal;
    std::shared_ptr<const PeerJournalControl> control = {};
  };
  struct Snapshot {
    uint64_t reservedBytes, appendedBytes, syncedBytes;
    std::chrono::milliseconds oldestUnsynced;
    std::string refusal;
    bool restartRequired;
    // Set only for a permanent data-file sync failure. This file cannot earn
    // coverage again and the holder remains closed until restart.
    std::string failedSyncFile;
  };

  explicit PeerJournalWorker(Settings settings);
  ~PeerJournalWorker();

  // Both jobs run on the append thread. The immutable validated bytes may
  // cross back to the node loop for its live fence checks between the jobs.
  kj::Promise<Validation> validate(
      PeerJournalSource source, std::shared_ptr<const std::string> encoded, bool multipart = false);
  kj::Promise<Receipt> append(Validated record, Clock::time_point admittedAt);
  // Blocking read of one frame from a generation covered by a successful
  // sync. Call on a read worker with staging reserved. The caller rechecks
  // live fence, control and eligibility state after the read.
  PeerJournalFile::Entry readSynced(const PeerJournalDataLocation& location,
      const PeerJournalSource& expected, uint64_t ownerSequence) const;
  // Charge one framed position for TRIM or the full DROP position count.
  // The materializer runs synchronously after disk and queue admission.
  ControlAdmission appendControl(PeerJournalSource source, size_t positions,
      kj::FunctionParam<PeerJournalControl::Operation()> materialize);
  bool controlsEnabled() const;
  Snapshot snapshot() const;
  std::string creditRefusal() const;
  Clock::time_point now() const;
  void advanceClockForTest(std::chrono::milliseconds elapsed);

private:
  std::unique_ptr<Impl> impl;
};

}  // namespace coworkerd
