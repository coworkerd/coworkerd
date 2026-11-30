#pragma once

#include <kj/function.h>
#include <kj/io.h>

#include <cstdint>
#include <filesystem>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

namespace coworkerd {

class PeerJournalWorker;
struct LogRecord;

struct PeerJournalSource {
  std::string nodeId;
  uint64_t nodeEpoch;
  std::string instance;
  uint64_t receiverEpoch;
};

// One file of the peer's data journal. The caller owns admission, rotation and
// synchronization scheduling. A sync worker only receives a closed append file.
class PeerJournalFile {
public:
  struct Position {
    uint64_t offset;
    uint64_t end;
  };

  struct Entry {
    PeerJournalSource source;
    Position position;
    std::string encoded;
  };

  struct Scan {
    enum class End { COMPLETE, TORN, CORRUPT, RECORD_LIMIT };
    uint64_t through;
    End end;
  };

  class Closed {
  public:
    Closed(Closed&&) noexcept = default;
    ~Closed() noexcept;
    // Pre-sync repair can be retried. A failed sync or empty-file removal
    // permanently prevents coverage for this file and stops new journal admissions.
    // Preserve credited records. Remove a failed file with no complete
    // record and sync its absence in the parent directory before returning.
    // The caller persists any newly created ancestor directories.
    void sync();
    bool hasSyncFailure() const { return syncFailed; }

  private:
    friend class PeerJournalFile;
    Closed(std::filesystem::path path, kj::AutoCloseFd fd, std::optional<uint64_t> truncateTo);
    std::filesystem::path path;
    kj::AutoCloseFd fd;
    std::optional<uint64_t> truncateTo;
    bool syncFailed = false;
  };

  // Prepare the next file exclusively so no restart can overwrite a retained file.
  PeerJournalFile(std::filesystem::path path, uint32_t recordLimit);
  ~PeerJournalFile() noexcept;

  // Validate the encoded record and return its position after the complete
  // filesystem write. Appends and closure serialize on this file.
  Position append(const PeerJournalSource& source, std::string_view encoded);
  Closed closeForAppend() &&;

  // Scan a file that has stopped changing, such as one left by a process crash.
  // Visit only complete, valid records in order. A torn end yields the preceding
  // valid extent. Corruption, the reader's limit and I/O errors leave coverage
  // incomplete.
  static Scan scan(const std::filesystem::path& path, uint32_t recordLimit,
      kj::FunctionParam<void(Entry&&)> visit);

private:
  friend class PeerJournalWorker;
  static bool validateRecord(const PeerJournalSource& source, std::string_view encoded,
      uint32_t recordLimit, LogRecord& metadata);
  static uint64_t entryBytes(const PeerJournalSource& source, size_t encodedBytes);
  Position appendValidated(const PeerJournalSource& source, std::string_view encoded);

  std::filesystem::path path;
  kj::AutoCloseFd fd;
  uint32_t recordLimit;
  std::mutex appendMutex;
  uint64_t through = 0;
  bool failed = false;
};

struct PeerJournalControl {
  struct Trim { uint64_t through; };
  struct Drop { std::vector<uint64_t> sequences; };

  PeerJournalSource source;
  std::variant<Trim, Drop> operation;
};

// A separate, bounded file for already authorized controls. Replay applies a
// trim as a cumulative prefix and a drop as an exact set of positions within
// the source node, owner epoch and instance. The receiver epoch preserves the
// original authority for the control, including across local epoch changes.
class PeerJournalControlFile {
public:
  PeerJournalControlFile(std::filesystem::path path, uint32_t recordLimit, uint64_t fileLimit);
  ~PeerJournalControlFile() noexcept;

  // A DROP contains strictly increasing, nonzero sequences and is committed
  // as one record. A receipt covers the file and its parent directory. The
  // caller persists any newly created ancestor directories. A failed write or
  // sync seals this handle.
  PeerJournalFile::Position appendAndSync(const PeerJournalControl& control);

  // Visit the complete, checked prefix in order after appends have stopped.
  // A complete control may survive even when it missed its live receipt.
  static PeerJournalFile::Scan scan(const std::filesystem::path& path, uint32_t recordLimit,
      kj::FunctionParam<void(PeerJournalControl&&)> visit);

private:
  std::filesystem::path path;
  kj::AutoCloseFd fd;
  uint32_t recordLimit;
  uint64_t fileLimit;
  std::mutex appendMutex;
  uint64_t through = 0;
  bool failed = false;
};

}  // namespace coworkerd
