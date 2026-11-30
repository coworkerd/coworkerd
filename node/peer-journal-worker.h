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
  };
  struct Snapshot {
    uint64_t reservedBytes, appendedBytes, syncedBytes;
    std::chrono::milliseconds oldestUnsynced;
    std::string refusal;
  };

  explicit PeerJournalWorker(Settings settings);
  ~PeerJournalWorker();

  // Both jobs run on the append thread. The immutable validated bytes may
  // cross back to the node loop for its live fence checks between the jobs.
  kj::Promise<Validation> validate(
      PeerJournalSource source, std::shared_ptr<const std::string> encoded, bool multipart = false);
  kj::Promise<Receipt> append(Validated record, Clock::time_point admittedAt);
  Snapshot snapshot() const;
  std::string creditRefusal() const;
  Clock::time_point now() const;
  void advanceClockForTest(std::chrono::milliseconds elapsed);

private:
  std::unique_ptr<Impl> impl;
};

}  // namespace coworkerd
