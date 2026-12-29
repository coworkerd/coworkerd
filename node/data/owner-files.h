#pragma once

#include "journal-entry.h"
#include "owner-recovery.h"

#include <array>
#include <filesystem>
#include <unordered_map>
#include <unordered_set>

namespace coworkerd::data {

// All calls, including inspection after cancellation, use the same
// serialized file worker. A failed operation must not authorize deletion.
class OwnerFiles {
public:
  OwnerFiles(const kj::Directory& parent, Database db, Term epoch, uint32_t shard, LateDisk late = {});

  static kj::Path roster(const Shard&, uint64_t number);
  void prepare(const state::NamespaceRegistration&, const File& answered, const VerifiedHistory&);
  // Returns once the record is in its file, or on the disk if flushed. With
  // a RecordGroup the group flushes it.
  OwnerEvidence append(const Commit&, bool flush = true);
  std::optional<Commit> read(uint64_t number) const;
  void published(const FileKey&, uint64_t previous, bool onlyCopy = true);
  static constexpr const char* SUPERSEDED = "owner-superseded";
  std::string reclaim(const SelectedOwnerCut&, const kj::Directory& stack);
  // Only after the stream stopped, fully published and the exact
  // permanent facet mark was confirmed. Never releases an upload charge.
  void settlePublishedFacet(const FacetKey& mark);
  std::optional<uint64_t> inspect(const FlushCheck&) const;
  OwnerEvidence evidence() const { return journal.read(); }

private:
  const kj::Directory& directory;
  Database db;
  Term epoch;
  uint32_t shard;
  LateDisk late;
  RecoveryJournal journal;
  kj::Path path(uint64_t number) const;
};

// The files of append() for one stream, see RecordReader. Without the worker.
RecordReader ownerRecordReader(const std::filesystem::path& stack, Database, Term, uint32_t shard);

struct OwnerCoverage {
  FileKey accepted;
  uint64_t previous;
};

// The log worker verifies the records one at a time. Only the stream
// identity, image boundaries and charges pass to CONTROL at startup. A
// possible exposure is not a confirmation or permission to publish.
struct OwnerInventory {
  struct Retained {
    OwnerEvidence evidence;
    std::optional<uint32_t> shard;
    std::vector<uint64_t> bytes;  // contiguous from published + 1
    // Same order as bytes, including intermediate sizes before a
    // shrink. Size accounting must also include the verified base.
    struct Image {
      uint32_t pageSize, pageCount;
      uint64_t checksum;
      static Image from(const Commit&);
      bool operator==(const Image&) const = default;
    };
    std::vector<Image> images = {};

    // CONTROL alone advances this cursor on the shared startup inventory.
    // A cancelled file job may already have removed part of its range.
    // Keep the exact request until the worker acknowledges the final sync.
    mutable std::optional<OwnerCoverage> pendingTrim = {};
    mutable uint64_t trimmed = 0;
    uint64_t firstPreChecksum = 0;  // predecessor of the first retained commit
  };
  std::vector<Retained> streams;
  std::vector<FileKey> credits;
  // A private range index can return individual credits. The physical
  // suffix is still required and only contiguous coverage permits trim.
  using LoadRanges = std::function<std::vector<FileKey>(const kj::Directory&, const OwnerEvidence&)>;
  static OwnerInventory load(const std::filesystem::path& stack, const LoadRanges& ranges = {});
  // Read the current suffix without restoring charges or trimming files.
  static OwnerInventory departing(const std::filesystem::path& stack);
  // A live account needs receipts even on retry. Departure takes no credit.
  static void reclaimNamespace(const std::filesystem::path& stack, const std::string& id,
      DeletionBasis, std::vector<OwnerEvidence>* receipts = nullptr);
  void restore(NodeUploadBudget&) const;
};

// What a later term has replaced: the journal of an earlier term of the
// same database once all its records are in the bucket, and the used
// receipt of an earlier term of the same shard. A term begins only after
// the one before it has ended, so nobody asks for either again.
// One look at all names finds them. The file worker checks each file
// again before it removes it. Records themselves are never among them.
//
// The file worker shows it all names once, at the start of the node, and from
// then on each file that it creates itself. The directory is not read again.
class ReplacedRecords {
public:
  struct Older {
    std::string stream, suffix;  // file name without its term
    Term term, later;
    std::string name() const { return stream + termDigits(term) + suffix; }
  };
  void observe(std::string_view name);
  std::vector<Older> take();  // earliest terms first
  // Whether nothing depends on the file any more. After the start the caller
  // also has to wait until the records of its term have left the disk.
  static bool removable(const kj::Directory& ownerRecords, const Older&);

private:
  std::unordered_map<size_t, Term> latest;
  std::unordered_set<size_t> records;  // streams with records on the disk
  std::vector<Older> older;
};

class ReplayResult;
struct OwnerBase {
  File cut;
  std::shared_ptr<const ReplayResult> result;
};
// Only the returning publisher can ask to expose the next record.
// The worker reads the same immutable bytes again before persisting.
struct RetainedCommit {
  uint64_t number;
  bool expose;
};
using OwnerAction = std::variant<OwnerBase, Commit, OwnerCoverage, FlushCheck, RetainedCommit, FacetKey,
    SelectedOwnerCut>;
struct OwnerFileReply {
  OwnerEvidence evidence;
  FlushCheck checked = {};
  std::optional<uint64_t> bytes = {};
  std::optional<Commit> retained = {};
  std::string archived = {};
};
using SubmitOwnerFile = std::function<kj::Promise<std::shared_ptr<const OwnerFileReply>>(OwnerAction)>;
using WriteOwnerFile = std::function<kj::Promise<void>(OwnerAction)>;

// Only immutable data crosses the loop boundary. A cancelled caller
// cannot reclaim bytes while the worker is still writing them.
struct OwnerFileJob {
  Member owner;
  std::weak_ptr<const Member> registration;
  state::NamespaceRegistration space;
  Database db;
  Term term;
  uint32_t shard;
  OwnerAction action;

  // A term without partners: this disk alone has its records.
  bool onlyCopy = true;

  OwnerFileReply run(const std::filesystem::path& stack, LateDisk late = {}) const;
  void verify(const OwnerFileReply&) const;
  // A new record. Its refusal ends the stream, so a lease in doubt has to
  // do for it. Every other action clears or settles something on evidence
  // from the bucket and can be tried again: that takes a held lease.
  bool appends() const { return std::holds_alternative<Commit>(action); }
};

// The caller must use the original interrupted() ticket throughout,
// including after cancellation or an inconclusive disk response. The
// retirement proof is independent of the local observation.
kj::Promise<void> reconcileOwnerFlush(std::shared_ptr<NodeUploadBudget> budget,
    FlushCheck check, SuffixRecovery& retirement, SubmitOwnerFile submit, std::function<bool()> stopped);

}  // namespace coworkerd::data
