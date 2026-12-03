#pragma once

#include <kj/function.h>
#include <kj/io.h>

#include <cstdint>
#include <filesystem>
#include <map>
#include <memory_resource>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <variant>
#include <vector>

namespace coworkerd {

class PeerJournalWorker;
struct LogRecord;
struct TransactionPart;
struct TransactionRecord;

// A peer sends larger framed records in pieces of at most this size.
inline constexpr size_t APPEND_CHUNK_BYTES = 4u << 20;

// Checksums in wire order, covering the encoded bytes of each append
// chunk. The first checksum excludes the four-byte wire length.
std::vector<uint32_t> peerAppendChunkChecksums(std::string_view encoded);

struct PeerJournalSource {
  std::string nodeId;
  uint64_t nodeEpoch;
  std::string instance;
  uint64_t receiverEpoch;
  bool operator==(const PeerJournalSource&) const = default;
};

// One file of the peer's data journal. The caller owns admission, rotation and
// synchronization scheduling. A sync worker only receives a closed append file.
class PeerJournalFile {
public:
  struct Position {
    uint64_t offset;
    uint64_t end;
    bool operator==(const Position&) const = default;
  };

  struct Entry {
    PeerJournalSource source;
    Position position;
    std::string encoded;
    uint64_t nodeSequence;
  };

  struct Scan {
    enum class End { COMPLETE, TORN, CORRUPT, RECORD_LIMIT };
    uint64_t through;
    End end;
  };

  // Pin a selected data file for indexed reads and fix its length at open.
  // Use only with files closed for append. Open and read off the node loop.
  // The caller owns generation selection and live eligibility.
  class Reader {
  public:
    Reader(std::filesystem::path path, uint32_t recordLimit);
    Reader(Reader&&) noexcept = default;
    ~Reader() noexcept;

    // Read one complete checked frame at exactly the supplied extent.
    // Throw on an extent mismatch, invalid frame, read limit or I/O failure.
    Entry read(Position position) const;
    // Use the same checked extent scan and retain the decoded payload too.
    Entry readRecord(Position position, TransactionRecord& decoded) const;

    // Compare one canonical append piece using the checksum stored for
    // this piece when the receipt was indexed. wireOffset includes the
    // four-byte record length, but the compared bytes exclude it. Throw on
    // invalid provenance, extent, checksum or I/O. The caller checks the
    // incoming length prefix and verifies every piece in order, then
    // rechecks live eligibility before granting credit.
    bool matchesRetryChunk(Position position, const PeerJournalSource& expected, uint64_t ownerSequence,
        uint32_t wireOffset, uint32_t expectedChecksum, std::string_view encodedChunk) const;

  private:
    Entry readFrame(Position position, TransactionRecord* decoded) const;
    void checkPosition(Position position) const;
    std::filesystem::path path;
    kj::AutoCloseFd fd;
    const uint32_t recordLimit;
    const uint64_t bytes;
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
    std::string filename() const { return path.filename().string(); }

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
  Position append(const PeerJournalSource& source, std::string_view encoded, bool multipart = false);
  Closed closeForAppend() &&;

  // Scan a file that has stopped changing, such as one left by a process crash.
  // Visit only complete, valid records in order. A torn end yields the preceding
  // valid extent. Corruption, the reader's limit and I/O errors leave coverage
  // incomplete.
  static Scan scan(const std::filesystem::path& path, uint32_t recordLimit,
      kj::FunctionParam<void(Entry&&)> visit);

private:
  friend class PeerJournalWorker;
  friend class PeerJournalRecovery;
  using CheckedVisitor = kj::FunctionParam<void(Entry&&, TransactionRecord&&)>;
  struct CheckedHeader {
    PeerJournalSource source;
    uint64_t payloadOffset;
    uint32_t recordBytes;
  };
  static bool validateRecord(const PeerJournalSource& source, std::string_view encoded,
      uint32_t recordLimit, bool multipart, TransactionRecord& metadata, bool includePayload = false);
  static uint64_t entryBytes(const PeerJournalSource& source, size_t encodedBytes);
  static Scan scanChecked(const std::filesystem::path& path, uint32_t recordLimit, CheckedVisitor visit);
  static Scan scanHeader(int fd, uint64_t offset, uint64_t bound, uint32_t recordLimit,
      std::optional<CheckedHeader>& checked);
  static Scan scanFrame(int fd, uint64_t offset, uint64_t bound, uint32_t recordLimit, CheckedVisitor& visit,
      bool includePayload = false);
  Position appendValidated(const PeerJournalSource& source, std::string_view encoded);

  std::filesystem::path path;
  kj::AutoCloseFd fd;
  uint32_t recordLimit;
  std::mutex appendMutex;
  uint64_t through = 0;
  bool failed = false;
};

// A complete frame within one holder journal's named generation.
struct PeerJournalDataLocation {
  uint64_t generation;
  PeerJournalFile::Position frame;
  bool operator==(const PeerJournalDataLocation&) const = default;
};

struct PeerJournalControl {
  struct Trim { uint64_t through; };
  struct Drop { std::vector<uint64_t> sequences; };
  // Authorization compares the identity at each held position before writing
  // this control. The source identity above applies to the whole group.
  struct DropGroup {
    using Identity = std::tuple<std::string_view, uint64_t, uint64_t, uint64_t, uint64_t, uint32_t>;
    std::string objectName;
    uint64_t dataEpoch, shardEpoch, txn, firstSequence;
    uint32_t facet;
    std::vector<std::pair<uint64_t, uint64_t>> ranges;

    // Reserve only the operation body here. The worker also charges the
    // source identity, framing and CRC before materializing a control.
    static std::optional<uint64_t> payloadBytes(size_t objectBytes, size_t rangeCount);
    bool namesPosition(uint64_t sequence) const;
    Identity identity() const;
    static Identity identityOf(const LogRecord& record, const TransactionPart& part);
    // Compare identity separately from membership in ranges to fence a late
    // continuation. The caller has already checked the journal source.
    bool matches(const LogRecord& record, const TransactionPart& part) const;
  };
  using Operation = std::variant<Trim, Drop, DropGroup>;

  PeerJournalSource source;
  Operation operation;
};

// Replay the checked control frames for one owner and instance. A receiver
// epoch change does not create a new source. The caller supplies a bounded
// index allocator and discards staged replay if a file or operation fails.
class PeerJournalControlReplay {
public:
  enum class Disposition { KEEP, RETIRED, EXCLUDED, CONFLICT };

  PeerJournalControlReplay(const PeerJournalSource& source, std::pmr::memory_resource& indexMemory);
  PeerJournalControlReplay(const PeerJournalControlReplay&) = delete;
  PeerJournalControlReplay& operator=(const PeerJournalControlReplay&) = delete;
  void apply(const PeerJournalControl& checked);
  uint64_t trimmedThrough() const;
  Disposition classify(const PeerJournalSource& source, const LogRecord& record,
      const TransactionPart* part) const;

private:
  using GroupView = PeerJournalControl::DropGroup::Identity;
  struct Group {
    std::pmr::string objectName;
    uint64_t dataEpoch, shardEpoch, txn, firstSequence;
    uint32_t facet;
    GroupView view() const { return {objectName, dataEpoch, shardEpoch, txn, firstSequence, facet}; }
  };
  struct GroupLess {
    using is_transparent = void;
    bool operator()(const Group& a, const Group& b) const { return a.view() < b.view(); }
    bool operator()(const Group& a, const GroupView& b) const { return a.view() < b; }
    bool operator()(const GroupView& a, const Group& b) const { return a < b.view(); }
  };
  struct Range { uint64_t end; const Group* group; };

  bool matches(const PeerJournalSource& source) const;
  void applyGroup(const PeerJournalControl::DropGroup& operation);

  std::pmr::memory_resource& indexMemory;
  const std::pmr::string nodeId, instance;
  const uint64_t nodeEpoch;
  uint64_t trimmed = 0;
  bool failed = false;
  std::pmr::set<uint64_t> dropped;
  std::pmr::set<Group, GroupLess> groups;
  std::pmr::map<uint64_t, Range> ranges;
};

// A separate, bounded file for already authorized controls. Replay verifies
// the source identity and receiver epoch provenance before applying controls.
// For each source node, owner epoch and instance, take the maximum verified
// TRIM across files and receiver epochs, and apply DROP to exact positions.
// A receiver epoch change does not reset that source's trim watermark.
class PeerJournalControlFile {
public:
  PeerJournalControlFile(std::filesystem::path path, uint32_t recordLimit, uint64_t fileLimit);
  ~PeerJournalControlFile() noexcept;

  // Reject a TRIM below this handle's last synced watermark for that source.
  // A DROP contains strictly increasing, nonzero sequences. A DROP_GROUP
  // contains the entire group identity and exact positions in one record.
  // A receipt covers the file and its parent directory. The caller
  // persists any newly created ancestor directories. A failed write or sync
  // seals this handle.
  PeerJournalFile::Position appendAndSync(const PeerJournalControl& control);

  // Visit the complete, checked prefix in order after appends have stopped.
  // A complete control may survive even when it missed its live receipt.
  static PeerJournalFile::Scan scan(const std::filesystem::path& path, uint32_t recordLimit,
      kj::FunctionParam<void(PeerJournalControl&&)> visit);

private:
  friend class PeerJournalWorker;
  using TrimSource = std::tuple<std::string, uint64_t, std::string>;
  static uint64_t minimumEntryBytes();
  static std::optional<uint64_t> entryBytes(const PeerJournalSource& source, size_t positions, uint32_t recordLimit);
  static std::optional<uint64_t> entryBytes(const PeerJournalControl& control, uint32_t recordLimit);

  std::filesystem::path path;
  kj::AutoCloseFd fd;
  uint32_t recordLimit;
  uint64_t fileLimit;
  std::mutex appendMutex;
  // At most one entry per distinct source with a synced TRIM in this file,
  // plus the pending entry under appendMutex. Each was admitted within fileLimit.
  std::map<TrimSource, uint64_t> trimWatermarks;
  uint64_t through = 0;
  bool failed = false;
};

// The holder's disk identity outlives process instances and membership epochs.
// The caller owns the stack and supplies its verified, stable 64-hex-digit ID.
// Journal files live in directory / "files". Use these blocking methods off
// the node loop while the journal is stopped.
class PeerJournalIdentity {
public:
  // Create a journal in a new directory. Never initialize an existing one,
  // even if its marker is missing. Return a synced 32-hex-digit journal ID.
  static std::string create(const std::filesystem::path& directory, const std::string& nodeId,
      std::string_view stackId);

  // Return null only when the journal directory is absent. An incomplete,
  // unreadable, damaged or mismatched identity throws and remains unknown.
  // The identity identifies the disk journal, not its record coverage.
  static std::optional<std::string> load(const std::filesystem::path& directory, const std::string& nodeId,
      std::string_view stackId);
};

// Startup scan for the data and control files in a quiescent journal directory.
// The caller owns the directory and must validate its holder identity. Results
// describe the files present on disk, without proving that no file is missing
// or that a checked extent has completed sync.
class PeerJournalRecovery {
public:
  enum class Kind { CONTROL, DATA };
  enum class End { CLEAN, REPAIRABLE_TAIL, INCOMPLETE };

  struct Limits {
    uint32_t recordBytes;
    uint64_t diskBytes;
    size_t files;
  };

  struct Extent {
    Kind kind;
    uint64_t generation;
    uint64_t bytes;
    std::optional<PeerJournalFile::Scan> checked;
  };

  struct MissingGeneration {
    Kind kind;
    uint64_t generation;
  };

  struct Scan {
    End end = End::CLEAN;
    uint64_t diskBytes = 0;
    std::vector<Extent> extents;
    std::optional<MissingGeneration> firstMissing;
  };

  struct StartupScan {
    enum class Status { ABSENT, SCANNED, INCOMPLETE };
    Status status = Status::INCOMPLETE;
    std::optional<std::string> journalId;
    std::optional<Scan> files;
    std::string refusal;
  };

  class StartupControls {
  public:
    explicit StartupControls(std::pmr::memory_resource& indexMemory): sources(&indexMemory) {}
    StartupControls(StartupControls&&) noexcept = default;
    StartupControls(const StartupControls&) = delete;
    const PeerJournalControlReplay* find(const PeerJournalSource& source) const;

  private:
    friend class PeerJournalRecovery;
    using Source = std::tuple<std::pmr::string, uint64_t, std::pmr::string>;
    using SourceView = std::tuple<std::string_view, uint64_t, std::string_view>;
    struct SourceLess {
      using is_transparent = void;
      bool operator()(const SourceView& a, const SourceView& b) const { return a < b; }
    };

    void apply(const PeerJournalControl& control);
    std::pmr::map<Source, PeerJournalControlReplay, SourceLess> sources;
  };

  struct StartupReplay {
    StartupScan scan;
    std::optional<StartupControls> controls;  // Present only for SCANNED.
  };

  // Preflight the directory bounds and names before calling either visitor.
  // Visit checked controls before data, in increasing generation within each
  // lane. A torn suffix can be repaired only in that lane's last nonempty file.
  // Results and visits are provisional until startup has accepted the scan.
  // I/O errors and invalid or over-budget layouts throw.
  static Scan scan(const std::filesystem::path& directory, Limits limits,
      kj::FunctionParam<void(uint64_t generation, PeerJournalControl&&)> visitControl,
      kj::FunctionParam<void(uint64_t generation, PeerJournalFile::Entry&&)> visitData);

  // Inspect a stopped journal off the node loop under its verified binding.
  // Report local failures so membership can continue while it waits for
  // coverage. Identify an empty unpublished journal for operator cleanup.
  // A reserved "rewrite" directory marks interrupted publication.
  // Refuse gaps until startup can verify durable retirement evidence. A
  // successful scan alone cannot detect a missing last generation or prove sync.
  static StartupScan scanStartup(const std::filesystem::path& directory, const std::string& nodeId,
      std::string_view stackId, Limits limits,
      kj::FunctionParam<void(uint64_t generation, PeerJournalControl&&)> visitControl,
      kj::FunctionParam<void(uint64_t generation, PeerJournalFile::Entry&&)> visitData);

  // Replay checked controls before staging records that survive trim and
  // exclusions. Pass the location, source and validated metadata without the
  // WAL payload. A data/control identity conflict refuses the scan. The caller
  // discards staged data unless the scan succeeds.
  // A successful scan carries the checked prefixes, including repairable tails.
  // Startup establishes sync coverage separately. Recovery still verifies
  // each complete transaction before replaying it.
  // The bounded index allocator must outlive the result and its control state.
  static StartupReplay replayStartup(const std::filesystem::path& directory, const std::string& nodeId,
      std::string_view stackId, Limits limits, std::pmr::memory_resource& indexMemory,
      kj::FunctionParam<void(PeerJournalDataLocation, PeerJournalSource&&, TransactionRecord&&)> stageData);

private:
  using ControlVisitor = kj::FunctionParam<void(uint64_t, PeerJournalControl&&)>;
  using CheckedDataVisitor = kj::FunctionParam<void(uint64_t, PeerJournalFile::Entry&&, TransactionRecord&&)>;
  static StartupScan scanStartupChecked(const std::filesystem::path& directory, const std::string& nodeId,
      std::string_view stackId, Limits limits, ControlVisitor visitControl, CheckedDataVisitor visitData);
  static Scan scanFiles(const std::filesystem::path& directory, Limits limits, bool requireContiguousGenerations,
      ControlVisitor visitControl, CheckedDataVisitor visitData);
};

}  // namespace coworkerd
