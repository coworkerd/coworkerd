#pragma once

#include <kj/function.h>
#include <kj/io.h>

#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>

namespace coworkerd {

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
    enum class End { COMPLETE, TORN, CORRUPT };
    uint64_t through;
    End end;
  };

  class Closed {
  public:
    // Discard any incomplete append before syncing the complete prefix. The
    // caller can retry on the same closed file if repair or sync fails.
    // The parent directory's entry must survive along with the file's bytes.
    // The caller persists any newly created ancestor directories.
    void sync();

  private:
    friend class PeerJournalFile;
    Closed(std::filesystem::path path, kj::AutoCloseFd fd, std::optional<uint64_t> truncateTo);
    std::filesystem::path path;
    kj::AutoCloseFd fd;
    std::optional<uint64_t> truncateTo;
  };

  // Prepare the next file exclusively so no restart can overwrite a retained file.
  PeerJournalFile(std::filesystem::path path, uint32_t recordLimit);

  // The receiver has validated the encoded LogRecord and bound it to this
  // source. Return its position after the complete filesystem write. The
  // write performs no sync.
  Position append(const PeerJournalSource& source, std::string_view encoded);
  Closed closeForAppend() &&;

  // Scan a file that has stopped changing, such as one left by a process crash.
  // Visit only complete, valid records in order. A torn end yields the preceding
  // valid extent. Complete malformed bytes or an I/O error cannot prove EOF.
  static Scan scan(const std::filesystem::path& path, uint32_t recordLimit,
      kj::FunctionParam<void(Entry&&)> visit);

private:
  std::filesystem::path path;
  kj::AutoCloseFd fd;
  uint32_t recordLimit;
  uint64_t through = 0;
  bool failed = false;
};

}  // namespace coworkerd
