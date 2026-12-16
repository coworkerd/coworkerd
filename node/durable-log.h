#pragma once

#include "config.h"
#include "coworkerd.capnp.h"
#include "deployment.h"
#include "membership.h"
#include "object-store.h"
#include "peer-journal.h"
#include "recovery-gate.h"
#include "root-objects.h"
#include "tenants.h"

#include <kj/async-io.h>
#include <kj/refcount.h>

#include <atomic>
#include <cstdint>
#include <chrono>
#include <deque>
#include <filesystem>
#include <functional>
#include <map>
#include <list>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

// A Durable Object's data does not stay on the node that owns it (docs/cluster-state.md, section 12). The durable
// processes ship the WAL frames of every committed transaction to this node's replicator over the descriptor they
// inherit (see coworkerd-wal-shipper.h in workerd); the replicator sends each record to K peers over the signed peer session and the
// object's answer waits for their confirmation, merges the records of all its objects into segments of about 16 MiB
// on the object store (nodes/<id>/wal/<epoch>/<segment>), and keeps each object's manifest
// (do/<ns>/objects/<id>/manifest/<rev>) naming its latest snapshot and the segments after it. A node that takes a
// shard over rebuilds its objects from that history -- snapshot, segments, and what the peers still hold of the
// previous owner's log -- and never reads the previous owner's files. This machine's files are a cache: they are
// reused after a restart of the daemon or a durable process, and thrown away when the machine itself restarted
// unclean.
namespace coworkerd {

namespace data {
struct WriterOpening;
struct IdleClose;
struct ReplayJob;
struct ReplayReply;
struct OwnerFileJob;
struct OwnerFileReply;
struct OwnerInventory;
struct OwnerIndexJob;
struct OwnerIndexReply;
}
class DurableRootGuard;

struct SegmentReadStats;  // node/recovery-history.h
class SegmentDecodeCache;  // node/recovery-history.h
class PeerJournalWorker;
namespace data { struct PartnerQueue; class LocalPartner; class WriterHost; class GrowthAccount; }
struct TransactionPart {
  uint64_t firstSequence;  // owner sequence of part zero in this source epoch, object and facet
  uint32_t number;         // zero-based within the transaction
  bool final;
  bool operator==(const TransactionPart&) const = default;
};

// ---- The objects of the store ----
//   nodes/<nodeId>/wal/<nodeEpoch>/<segment>           a segment of the node's log (immutable, 20 digits wide)
//   do/<ns>/objects/<id>/manifest/<rev> (+ /current)   the object's manifest (immutable revisions, created only if absent)
//   do/<ns>/objects/<id>/snapshot/<seq>/index          a snapshot's index, written after all of its parts
//   do/<ns>/objects/<id>/snapshot/<seq>/<part>         one part of a snapshot (immutable)
std::string nodeLogPrefix(const std::string& nodeId);                                    // nodes/<id>/wal/
std::string nodeLogEpochPrefix(const std::string& nodeId, uint64_t nodeEpoch);
std::string nodeSegmentKey(const std::string& nodeId, uint64_t nodeEpoch, uint64_t segment);
std::string objectPrefix(const std::string& namespaceId, const std::string& objectId);   // do/<ns>/objects/<id>/
std::string objectManifestPrefix(const std::string& namespaceId, const std::string& objectId);
std::string objectManifestKey(const std::string& namespaceId, const std::string& objectId, uint64_t revision);
std::string objectManifestHintKey(const std::string& namespaceId, const std::string& objectId);
std::string objectSnapshotPrefix(const std::string& namespaceId, const std::string& objectId, uint64_t sequence);
std::string objectSnapshotIndexKey(const std::string& namespaceId, const std::string& objectId, uint64_t sequence);
std::string objectSnapshotPartKey(const std::string& namespaceId, const std::string& objectId, uint64_t sequence,
    uint32_t facetId, uint64_t part);

// The id of an object's local storage, as workerd derives it from the namespace's unique key and the name
// (src/workerd/server/actor-id-impl.c++): HMAC-SHA256 of the key over the name, its first 16 bytes, then the HMAC of
// those -- 64 hexadecimal digits, which name the object's files.
std::string durableHostId(const std::string& uniqueKey, const std::string& name);
// The storage object's name is "<namespace>/<object>/<data epoch>".
std::string durableHostName(const std::string& namespaceId, const std::string& objectId, uint64_t dataEpoch);
// The three parts of such a name.
struct DurableObjectRef {
  std::string namespaceId, objectId;
  uint64_t dataEpoch = 0;
};
std::optional<DurableObjectRef> parseDurableHostName(const std::string& name);

// ---- The records of the node's log ----
// A record carries the node's epoch and the shard's, so a fenced owner's records are confirmed by nobody and reach no
// manifest; the object, which of its databases (facet 0 is the object itself) and, for a facet, its name and parent,
// from which a rebuild writes the facet tree index; and, for FRAMES, the bytes of the WAL frames exactly as the
// database wrote them.
enum class LogRecordKind : uint8_t {
  FRAMES = 1,   // the frames of one or more transactions, whole
  RESET = 2,    // the object's database was emptied (deleteAll())
  DELETED = 3,  // a facet's files were removed outside its own transactions
  SEAL = 4,     // this node's own log file only: everything up to `nodeSeq` is in the segment `segment`
};

struct LogRecord {
  LogRecordKind kind = LogRecordKind::FRAMES;
  uint64_t nodeSeq = 0, nodeEpoch = 0, shardEpoch = 0;
  uint32_t shard = 0;
  std::string objectName, storageId, facetName;
  uint32_t facetId = 0, parentFacetId = 0;
  uint64_t txn = 0;              // the object's transaction number this record starts at
  // Which copy of the object's files on the owner's disk the frames came from: the data epoch is part of the name the
  // object's storage was opened with, but not of the object's history -- a node that takes the shard over writes the same
  // history into files of its own data epoch.
  uint64_t dataEpoch = 0;
  uint64_t sentAtMonotonicNs = 0;
  // FRAMES: the WAL generation and its frames.
  uint64_t generation = 0;
  uint32_t salt1 = 0, salt2 = 0, pageSize = 0, firstFrame = 0, frames = 0, commits = 0;
  std::string header;            // the generation's 32 byte WAL header, with its first record
  std::string frameBytes;        // frames x (24 byte frame header + one page)
  uint64_t segment = 0;          // SEAL
  // Read-time evidence only; never encoded. The original shard owner put this
  // record in a normal segment, so another object's old exclusion cannot drop it.
  bool ownerSealed = false;
  // The object in the history: "<namespace>/<object>", without the data epoch.
  std::string key() const { return objectName + "/" + std::to_string(facetId); }
  // The database as the durable process names it: the namespace/object/data-epoch identity and the facet.
  std::string shipperKey() const {
    return objectName + "/" + std::to_string(dataEpoch) + "/" + std::to_string(facetId);
  }
};

// The body of an existing MSG_FRAMES message, without its length prefix.
LogRecord readShippedCommitBatch(std::string_view message, uint64_t open, uint64_t& request);

struct TransactionRecord {
  LogRecord record;
  std::optional<TransactionPart> part;  // absent on legacy records
};

// The record includes a CRC32C. Peers check it when accepting records so a corrupt record is refused
// before it can reach a rebuild.
std::string encodeLogRecord(const LogRecord& record);
std::optional<LogRecord> decodeLogRecord(std::string_view bytes, std::string* error = nullptr);
// Applies the same checksum and structural checks without copying the WAL bytes.
std::optional<LogRecord> decodeLogRecordMetadata(std::string_view bytes);
// Records one after another, each behind its length (UInt32, little endian), as a stream carries them.
std::string frameRecords(const std::vector<std::string>& encoded);
std::vector<std::string> splitRecords(std::string_view bytes, std::string* error = nullptr);
uint32_t crc32c(std::string_view bytes);

// ---- Segments ----
// "CWSEG001" | UInt32 header length | the header as JSON | (UInt32 length + record) x N | SHA-256 of all of it.
struct SegmentIndexEntry {
  std::string objectName;
  uint32_t facetId = 0;
  uint64_t records = 0, firstTxn = 0, lastTxn = 0;
};
struct SegmentHeader {
  std::string nodeId, reason;
  uint64_t nodeEpoch = 0, segment = 0, firstSeq = 0, lastSeq = 0, records = 0, bytes = 0, sealedAtUnixMs = 0;
  std::vector<SegmentIndexEntry> objects;
};
std::string encodeSegment(const SegmentHeader& header, const std::vector<std::string>& records);
// encodeLogRecord(record).size(), without encoding the record.
uint64_t encodedLogRecordSize(const LogRecord& record);
// What a restored holder's reseal hands its background thread: copies of the records of one earlier-epoch segment, in
// sequence order, with their sequence numbers and encoded sizes.
struct EarlierSegmentInput {
  std::vector<LogRecord> records;
  std::vector<uint64_t> sequences, sizes;
};
struct EarlierSegmentBuild {
  SegmentHeader header;
  std::string body, sha256;
  std::set<std::string> touched;                // the records' objects, as host names
  std::map<std::string, uint64_t> sourceEpochs;  // host name -> the highest shard epoch of its records here
};
// Encodes the records, indexes them per object and facet, encodes the segment and hashes it, byte for byte as
// the earlier event-loop implementation did. `header` carries everything but the records' counts and index.
EarlierSegmentBuild buildEarlierSegment(SegmentHeader header, EarlierSegmentInput input);
// The records of a segment, with its header; none when the magic, the length or the digest do not hold.
struct SegmentContents {
  SegmentHeader header;
  std::vector<LogRecord> records;
};
std::optional<SegmentContents> decodeSegment(const std::string& bytes, std::string* error = nullptr);

// ---- Manifests ----
struct ManifestFacet {
  uint32_t facetId = 0, parentFacetId = 0;
  std::string name, sha256;
  uint64_t bytes = 0, parts = 0;
  // The node sequence of the snapshot's own shard epoch this database already holds: the records up to it were in
  // the file when it was copied, and a rebuild replays only what follows.
  uint64_t upToSeq = 0;
};
struct ManifestSegment {
  std::string nodeId;
  uint64_t nodeEpoch = 0, segment = 0, firstSeq = 0, lastSeq = 0, shardEpoch = 0;
};
struct ObjectManifest {
  std::string namespaceId, objectId;
  uint64_t revision = 0, shardEpoch = 0;
  uint32_t shard = 0;
  // The snapshot every segment below follows, if there is one.
  bool hasSnapshot = false;
  uint64_t snapshotSequence = 0, snapshotParts = 0, snapshotBytes = 0, snapshotAtUnixMs = 0;
  std::string snapshotNodeId;
  uint64_t snapshotNodeEpoch = 0, snapshotShardEpoch = 0;
  std::vector<ManifestFacet> facets;
  std::vector<ManifestSegment> segments;
  // Records this object's owner isolated: never confirmed, never in a segment, and left out of a rebuild even when a
  // peer still holds them.
  std::vector<std::pair<uint64_t, uint64_t>> isolated;  // (shardEpoch, nodeSeq)
  // Who wrote this revision: the node, its membership epoch, the process and a random value of the write, so that a
  // create whose answer was lost is decided by reading the bytes back.
  std::string writerNodeId, instance, nonce;
  uint64_t writerNodeEpoch = 0, writtenAtUnixMs = 0, databaseBytes = 0;
};
std::string objectManifestJson(const ObjectManifest& manifest);
std::optional<ObjectManifest> parseObjectManifest(const std::string& bytes);

// ---- Replaying records into database files ----
// Replay writes WAL frames at their database page offsets and truncates the file to the size in each commit frame,
// producing the same database bytes as a checkpoint of the owner's WAL.
class DatabaseReplay {
public:
  explicit DatabaseReplay(std::filesystem::path path, bool fromEmpty, bool validateOnly = false);
  ~DatabaseReplay();
  // Applies one record; false (with the reason) when its frames do not check out, which ends the replay there.
  bool apply(const LogRecord& record, std::string* error);
  // Validation only, once per verified kernel reopen. The next batch
  // must extend this checksum chain or begin a new WAL generation.
  bool resumeValidation(std::string_view header, uint32_t width, uint32_t frames, std::string_view end);
  bool finish();
  kj::Promise<bool> finishAsync();
  uint64_t appliedRecords() const { return records; }
  uint64_t appliedFrames() const { return framesApplied; }

private:
  std::filesystem::path path;
  int fd = -1;
  bool validateOnly = false;
  bool generationHeader(std::string_view bytes, std::string* error);
  uint64_t records = 0, framesApplied = 0;
  // The generation being applied: its header's values and the running checksum.
  bool haveHeader = false;
  std::string walHeader;
  uint32_t magic = 0, pageSize = 0, salt1 = 0, salt2 = 0, cksum1 = 0, cksum2 = 0;
  uint64_t nextFrame = 0;
};

// What one node's objects hold, by tenant (nodes/<id>/durable-usage, overwritable): every node publishes its own
// every hour and reads the others' for the durableObjectBytes quota.
std::string nodeDurableUsageKey(const std::string& nodeId);

// ---- The replicator ----
// What a node asks another for when it rebuilds an object of a shard it took over.
struct DurableTailAsk {
  std::string namespaceId, ownerNodeId;
  uint32_t shard = 0;
  uint64_t shardEpoch = 0, ownerNodeEpoch = 0, afterSeq = 0;
  std::string objectId;  // Empty means the legacy shard-wide request.
  bool acceptMultipart = false;
};
struct DurableTailAnswer {
  std::vector<TransactionRecord> records;
  uint64_t firstSeq = 0, lastSeq = 0, droppedTo = 0;
  uint32_t count = 0;
  bool more = false;
  std::string refusal;
  // Local metadata, negotiated by the authenticated CONNECT response, never a wire field.
  bool ownerConfirmed = false;
  // The session had failed before this page was asked for. Nothing was sent, and another session can be asked.
  bool sessionGone = false;
};
// What this node holds itself. A page from its disk keeps the reservation of the staging through its consumption.
struct DurableHeldTail: DurableTailAnswer { std::shared_ptr<void> staging; };

// A recovery destination may have expired out of live membership. Its old epoch
// is still addressed: lease expiry alone does not destroy a process's tail.
struct DurableTailTarget {
  std::string nodeId, address, destinationEpoch, instance;
  // Store-clock observations for this recovery attempt, never wire fields.
  uint64_t heartbeatUnixMs = 0, registeredUnixMs = 0, successorRegisteredUnixMs = 0;
  uint32_t durableProcesses = 1;
  bool timeVerified = false;
  std::string key() const { return nodeId + "/" + destinationEpoch + "@" + address; }
};

struct DurableTailConnection {
  DurableTailTarget target;
  uint64_t generation = 0;
  std::function<kj::Promise<DurableTailAnswer>(DurableTailAsk)> page;
  std::function<void()> failed;
  // For whoever keeps the connection for the next caller. A page finds it out by itself (DurableTailAnswer::sessionGone).
  std::function<bool()> usable;
};

template <typename Transport, typename Fetch, typename Report>
std::shared_ptr<DurableTailConnection> bindDurableTailConnection(DurableTailTarget target, kj::Rc<Transport> connection,
    Fetch fetch, Report reportFailure) {
  auto transport = std::make_shared<kj::Rc<Transport>>(kj::mv(connection));
  auto handle = std::make_shared<DurableTailConnection>();
  const auto epoch = target.destinationEpoch;
  const auto generation = (*transport)->getGeneration();
  handle->target = std::move(target);
  handle->generation = generation;
  handle->page = [transport, epoch, fetch = std::move(fetch)](DurableTailAsk ask) -> kj::Promise<DurableTailAnswer> {
    if (!(*transport)->canFetchTails()) {
      DurableTailAnswer answer;
      answer.sessionGone = true;
      return kj::mv(answer);
    }
    return fetch(transport, std::move(ask), epoch);
  };
  handle->failed = [transport, generation, report = std::move(reportFailure)]() {
    if ((*transport)->markTailFailed()) report(generation);
  };
  handle->usable = [transport]() { return (*transport)->canFetchTails(); };
  return handle;
}

struct DurableTailRound {
  uint64_t tick;
  bool final;
};

// One node's replicator: the channels to its durable processes, its log, its peers, its segments, the manifests of
// its objects, their snapshots, and the rebuild of an object from all of it.
class DurableLog final: private kj::TaskSet::ErrorHandler {
public:
  // One peer's end of a log stream (DurableLogPeers carries the calls over a signed session of the log's own).
  class PeerSink {
  public:
    virtual ~PeerSink() noexcept(false) = default;
    virtual bool usesPersistentAppend() const { return false; }
    virtual bool supportsMultipartAppend() const { return false; }
    // The records, each behind its length: the answer is the highest sequence the peer holds of this stream, or a
    // refusal (its buffer is full, or this owner has been fenced).
    struct Accepted {
      uint64_t sequence = 0;
      std::string refusal;
    };
    // `partial` marks a piece whose record continues in a later call. `recordOffset` is measured from the length
    // prefix and is used by protected streams. The peer takes the record whole at the call that is not partial.
    virtual kj::Promise<Accepted> append(std::string records, bool partial, uint32_t recordOffset) = 0;
    virtual kj::Promise<void> trim(uint64_t upTo) = 0;
    virtual kj::Promise<void> drop(std::vector<uint64_t> sequences) = 0;
  };

  struct Settings {
    std::string nodeId, instance;
    std::filesystem::path stackDirectory;
    DurableLogConfig config;
    bool objectStore = true;
    uint32_t tailWaitMs = 25000, peerTimeoutMs = 2000;
  };
  // `openStream` opens a log stream to one peer; `fetchTail` asks a node for what it holds of a previous owner's log
  // for a shard; `closeObjects` closes every object of this node's durable processes, which is how an object whose
  // write was not confirmed stops being served before its files are thrown away.
  struct Hooks {
    std::function<kj::Promise<kj::Own<PeerSink>>(std::string nodeId, uint64_t ownerEpoch, uint64_t firstSeq)> openStream;
    std::function<kj::Promise<DurableTailAnswer>(std::string nodeId, DurableTailAsk ask)> fetchTail;
    std::function<kj::Promise<void>(std::string reason)> closeObjects;
    std::function<kj::Promise<std::shared_ptr<DurableTailConnection>>(DurableTailTarget, DurableTailRound)> connectTail;
    // The shipping startup leaves this empty until recovery and durable
    // retirement are available. File operations then go through the worker.
    std::shared_ptr<PeerJournalWorker> peerJournal;
    // Component fixture for testing append receipts independently of the worker.
    std::function<kj::Promise<PeerJournalFile::Position>(PeerJournalSource, std::shared_ptr<const std::string>)>
        appendPeerJournal;
    // Takes the log's lines. Without it they go to the standard output.
    std::function<void(std::string line)> line;
    // The existing channel-loss fixture names one exact process generation.
    std::function<std::optional<uint32_t>(const std::string&)> cutWriterForTest;
  };
  DurableLog(Settings settings, const ObjectStoreConfig& store, kj::Network& network, kj::Timer& timer,
      kj::LowLevelAsyncIoProvider& lowLevel, MemberTable membership, Hooks hooks);
  ~DurableLog() noexcept(false);

  // The members as the node knows them now. A pass that waits for something must not keep a reference into the old ones.
  void setMembers(MemberTable members) { membership = std::move(members); }
  const MemberTable& members() const { return membership; }

  // The node's membership epoch, as its records carry it; set at registration and at every new epoch. Once it is
  // called no object opens under an earlier one. Resolves when the log writes under it, or under a still newer one.
  kj::Promise<void> setNodeEpoch(uint64_t nodeEpoch);
  // The store's format marker as the node accepted it. It is read again before each manifest that a takeover or a
  // recovery writes; once it is another one none is written any more, and `changed` is called.
  void guardRoot(ObjectResponse accepted, std::function<void()> changed);
  // What the log needs of the desired state this node has applied. The maps are shared and never change. Without one
  // (tests that build the log alone) every namespace is active, and no tenant has a quota.
  struct Catalog {
    std::shared_ptr<const DeploymentState::NamespaceOwners> namespaces;
    std::shared_ptr<const TenantView::StorageQuotas> storageQuotas;

    // Whether the namespace is still a tenant's active one: a deleted class's or a deleted database's objects are
    // not served and stop counting against the tenant's storage.
    bool active(const std::string& namespaceId) const;
    // The tenant's durableObjectBytes quota (0: none).
    uint64_t quotaBytes(const std::string& tenant) const;
  };
  void setCatalog(Catalog applied);
  // The shard is owned at this epoch, by whichever node. As a peer the log refuses the records of every earlier one.
  // `predecessor`, if this node has taken it: the object of the epoch before, which a recovery need not read again.
  void shardEpochLearned(const std::string& namespaceId, uint32_t shard, uint64_t shardEpoch,
      std::shared_ptr<const ObjectResponse> predecessor = {});
  // Called with every epoch this node's records carry from then on.
  void setNodeEpochHook(std::function<void(uint64_t nodeEpoch)> hook) { nodeEpochHook = std::move(hook); }
  void setOwnerFenceHook(std::function<void(const std::string&, uint32_t, uint64_t)> hook) {
    ownerFenceHook = std::move(hook);
  }
  // The membership lease of this log's epoch. Every record is judged as it is taken and again just before its
  // confirmation is answered, after any local flush, with nothing that waits in between. `ended` is called once for an
  // epoch whose lease ended, after the refused records were answered and excluded; it must not call the log back. None
  // (the file membership, and tests that build the log alone): the lease is held.
  void setLease(std::shared_ptr<NodeLease> nodeLease, std::function<void(uint64_t epoch)> ended) {
    lease = std::move(nodeLease);
    leaseEnded = std::move(ended);
  }
  // A heartbeat of the current epoch settled: confirmations that waited for it are judged again.
  void leaseSettled();
  // Stage only. The requesting loop checks the winning term and
  // namespace again before it can publish the worker's private file.
  kj::Promise<std::shared_ptr<const data::ReplayReply>> stageDatabase(
      std::shared_ptr<const data::ReplayJob> job,
      std::shared_ptr<const data::WriterOpening> publisher = {});
  kj::Promise<std::shared_ptr<const data::OwnerInventory>> restoreJournals();
  bool holdsDataEpoch(uint64_t epoch) const;
  data::PartnerQueue partnerQueue();
  kj::Promise<std::shared_ptr<const data::OwnerFileReply>> ownerFiles(std::shared_ptr<const data::OwnerFileJob>);
  kj::Promise<std::shared_ptr<const data::OwnerIndexReply>> ownerIndex(std::shared_ptr<const data::OwnerIndexJob>);
  // Reads this machine's Durable Object directory: the files are reused when the machine did not restart unclean
  // (the boot id beside them, and the marker a clean exit writes), and otherwise thrown away. Then this node's own
  // log files are read and the records no segment covers are replayed into the files they belong to, so that what a
  // durable process committed without getting it confirmed before it died is gone and what it did get confirmed is
  // there.
  kj::Promise<void> start();
  // The segments, the snapshots, the uploads and the idle checkpoints.
  kj::Promise<void> run();
  // A clean exit: the segment in hand is sealed and uploaded (bounded by `deadlineMonotonicMs`) and the marker
  // written, so the next start reuses this machine's files.
  kj::Promise<void> stop(double deadlineMonotonicMs);

  // ---- The durable processes ----
  // The node's end of a durable process's channel. It is kept and read until processEnded().
  void openChannel(const std::string& processId, uint64_t threadedGeneration, kj::OwnFd nodeEnd);
  // The process is gone. Resolves when everything that it wrote has been handled and the objects
  // it left open are marked for repair: only then may their files be replaced.
  kj::Promise<void> processEnded(const std::string& processId);
  // No request is given to the process any more. Resolves when it has closed its files and no request that was given to
  // it is left to open any, and also when it ends.
  kj::Promise<void> drainChannel(const std::string& processId);

  // ---- The objects ----
  struct ObjectIdentity {
    std::string namespaceId, objectId, tenant;
    uint64_t dataEpoch = 0, shardEpoch = 0;
    uint32_t shard = 0;
  };
  void setActorResetHook(std::function<void(const ObjectIdentity&, std::string_view)> hook) {
    actorResetHook = std::move(hook);
  }
  // An object's durable process has reported the alarm its database holds (0: none), at the report's own place in the
  // process's stream.
  void setAlarmReportedHook(std::function<void(const ObjectIdentity&, uint64_t atUnixMs)> hook) {
    alarmReportedHook = std::move(hook);
  }
  // Whether the object's files on this machine are ready: with every report of its alarm, and when it changes while
  // the node holds the shard.
  void setObjectLocalHook(std::function<void(const ObjectIdentity&, bool local)> hook) {
    objectLocalHook = std::move(hook);
  }
  void setFacetDeletedHook(std::function<void(const ObjectIdentity&, uint32_t)> hook) {
    facetDeletedHook = std::move(hook);
  }
  struct ObjectReady {
    bool ready = true;
    uint status = 503;
    std::string code, reason;
    double elapsedMs = 0;
    bool rebuilt = false;
    bool channelMissing = false;
    bool generationMustClose = false;
    // Of reserveObject(): nothing speaks against the request, but what openObject() had made ready is so no longer, or
    // the process is only beginning or ending. The caller starts again with openObject(), once.
    bool notReady = false;
  };
  // Before a request reaches a durable process: the object's files are brought up to date with its replicated
  // history when this node has not served it at this data epoch (a shard taken over, or a repair), and the answer
  // says what to tell the caller when they cannot be.
  // A dispatch caller may defer the open marker to reserveObject(), after catalog/admission checks.
  kj::Promise<ObjectReady> openObject(ObjectIdentity identity, bool prepareDispatch = true,
      bool background = false, bool waitForRebuild = true);
  // Whether the node is still registered with `epoch`, as far as the log was told.
  bool registeredAt(uint64_t epoch) const { return !enabled() || registeredEpoch == epoch; }
  // Done when the rebuild of the object that is under way has ended, and at once when there is none.
  kj::Promise<void> waitForAlarmRebuild(const ObjectIdentity&);
  // One request's place in the registration of its object. While it exists the object stays with the generation it
  // was reserved for. It belongs to the event loop of this log.
  class ObjectHold {
  public:
    ObjectHold() = default;
    ObjectHold(ObjectHold&& other) noexcept;
    ObjectHold& operator=(ObjectHold&& other) noexcept;
    ~ObjectHold() { finish(); }
    KJ_DISALLOW_COPY(ObjectHold);
    // The request goes to whoever sends it, so from here on it may reach the process. Called in the same turn as the
    // reservation, before the request is handed over: nobody else ever sees an object with a hold that was not sent.
    void sent();
    // Proof that the request did not leave and never will. Ends the hold, and the object is as if it had never been
    // there, whatever other requests registered.
    void neverSent();
    // Ends the hold. After sent() the process may still open the object's files for the request; before it this is the
    // same as neverSent(). Nothing happens after the hold's end, or for an empty hold.
    void finish();

  private:
    friend class DurableLog;
    ObjectHold(DurableLog& log, std::string objectName, std::string channel, std::optional<uint64_t> expectedOpen)
        : log(log.present), objectName(std::move(objectName)), channel(std::move(channel)), expectedOpen(expectedOpen) {}
    std::shared_ptr<DurableLog*> log;
    std::string objectName, channel;
    // Object::opens at a reservation that counts in Object::dispatchPending.
    std::optional<uint64_t> expectedOpen;
    bool unsent = true;
  };
  // A refusal (`ready` is false) comes with an empty hold, and so does the answer of a log that is off.
  struct ObjectReservation: ObjectReady { ObjectHold hold; };
  // After selecting a durable generation, before the request is handed over: the check and the registration are one
  // step, so that another request cannot prepare these files for another generation in between.
  ObjectReservation reserveObject(const ObjectIdentity& identity, const std::string& processId,
      uint64_t generation, std::string_view definition = {});
  static uint64_t recordLimitBytes(const DurableLogConfig& config);
  // The most that the frames of one record may take of a database's WAL.
  static uint64_t sqlWalFrameLimitBytes(const DurableLogConfig& config, const RootStorageRef& storage);
  // What became of the process's attempts to give the node an object's sockets and to take them back. It lasts as long
  // as the object's files stay open. The socket control owns the replay records.
  struct SocketTransitions {
    struct Attempt {
      uint64_t attempt = 0;
      bool accepted = false;
    };
    Attempt park, adopt;
    // An accepted park commits the Home to retirement. LOG checks the exact
    // open when it reserves the writer for a subsequent event.
    std::atomic<uint64_t> parkedOpen{0};
  };
  struct SocketOpenAuthority {
    std::string process;
    std::shared_ptr<SocketTransitions> transitions;
  };
  // Nothing if `openId` is not the object's present open in a process that still takes work.
  std::optional<SocketOpenAuthority> authorizeSocketOpen(const ObjectIdentity&, uint64_t generation,
      uint64_t openId);
  std::vector<std::string> drainThreadedNamespaces(const std::vector<std::string>& namespaces);
  // Keeps the object with the process that serves one of its WebSockets, until the answer is dropped.
  kj::Own<void> holdConnection(const ObjectIdentity& identity, const std::string& processId, uint64_t generation);
  // The shard is this node's no longer (released, lost or dropped): its objects' records stop going out. `shardEpoch`
  // is the epoch that ended; an object this node serves at a later one is not touched. `droppedAlarms` is what the
  // alarm schedule dropped with it, for the same line.
  void shardGone(const std::string& namespaceId, uint32_t shard, uint64_t shardEpoch, const std::string& reason,
      uint32_t droppedAlarms);

  // ---- Durable Object storage per tenant (the durableObjectBytes quota) ----
  // What the tenant's objects hold in the whole cluster, as the nodes last published it.
  uint64_t tenantBytes(const std::string& tenant) const;

  // ---- As a peer ----
  // A log stream another node opens here: "" and a stream id, or the refusal.
  std::string openIncoming(const std::string& nodeId, uint64_t nodeEpoch, const std::string& instance,
      const std::string& destinationEpoch, uint64_t firstSeq, uint64_t& streamId, bool persistent = false, bool multipart = false);
  struct AppendResult {
    uint64_t accepted = 0;
    std::string refusal;
  };
  AppendResult appendIncoming(uint64_t streamId, std::string_view records, bool partial = false);
  // A piece was refused before it came here: what the pieces before it have begun cannot be completed any more.
  void incomingGap(uint64_t streamId);
  kj::Promise<AppendResult> appendPersistentIncoming(
      uint64_t streamId, std::string_view records, bool partial, uint32_t recordOffset);
  bool peerAckGateClosedForTest() const;
  kj::Promise<void> waitForPeerAckGateForTest();
  void trimIncoming(uint64_t streamId, uint64_t upTo);
  void dropIncoming(uint64_t streamId, const std::vector<uint64_t>& sequences);
  // Only protected sinks on an authenticated peer CONNECT may enter this path.
  kj::Promise<void> trimPersistentIncoming(uint64_t streamId, uint64_t through);
  // The reader is used synchronously after validating authority and reserving space.
  kj::Promise<void> dropPersistentIncoming(uint64_t streamId, size_t positions,
      kj::FunctionParam<uint64_t(size_t)> readPosition);
  bool persistentPeerControlsEnabled() const;
  kj::Promise<DurableHeldTail> readRemoteTail(DurableTailAsk ask);
  // A node may serialize one disk-backed holder reply into the transport at
  // a time. The returned reservation is independent of disk read staging.
  kj::Own<void> tryReservePeerTailReply();
  // Before a tail is answered, a newer epoch of the shard than this node knows raises the node's floor for the
  // shard -- only once the object store shows that epoch (an epoch object is created by its owner alone, and only if
  // absent). Nothing this node holds is dropped; appends of older epochs are refused from then on. A number the store
  // does not show raises nothing; an older one lowers nothing. In memory only: a restart forgets it.
  kj::Promise<void> raisePeerFence(DurableTailAsk ask);
  static constexpr uint32_t FULL_RETRY_FIRST_MS = 100, FULL_RETRIES = 5;
  // A check of a shard epoch that failed is read again in the background, OWNER_REREAD_MS doubled each time, at
  // most this many times, while the epoch is still not known.
  static constexpr uint32_t FENCE_REREADS = 5;
  bool canAnswerRestoredTail(const DurableTailAsk& ask, const std::string& destinationEpoch,
      std::string* refusal = nullptr);
  // Whether the node holds the epoch that a peer addresses, as far as the log knows.
  bool holdsEpoch(const std::string& epoch) const { return membership.heldEpochs.contains(epoch); }
  void objectFailed(const std::string& namespaceId, const std::string& objectId, uint64_t shardEpoch,
      const std::string& step, const std::string& reason);

  // The state endpoint's "durableLog" section. The alarm schedule's part of it is shown there too: `alarms`, and the
  // two counts of its tables among the memory's.
  std::string json(const std::string& alarms, uint64_t unconfirmed = 0, uint64_t unconfirmedBytes = 0) const;
  std::string memoryJson(size_t reportedAlarms, size_t scheduledAlarms) const;
  bool enabled() const { return store.has_value(); }
  // The same, before there is a log.
  static bool enabled(const Settings& settings, const ObjectStoreConfig& store) {
    return settings.objectStore && !store.endpoint.empty();
  }

  // ---- What the seed of a database needs (DatabaseSeed), on the event loop of this log ----
  // Whether this node may write for the shard that it took at this epoch, as far as the log knows.
  bool ownsShard(const std::string& namespaceId, uint32_t shard, uint64_t shardEpoch, uint64_t nodeEpoch) const;
  // Whether a class or a database of the applied catalog has the namespace, deleted or not.
  bool namespaceRegistered(const std::string& namespaceId) const;
  const std::filesystem::path& directory() const { return settings.stackDirectory; }
  kj::Promise<ObjectResponse> readStore(std::string key) { return store->get(std::move(key)); }
  uint64_t diskLimit() const { return diskLimitBytes; }
  // Drops cold files until `bytes` fit under the disk limit, if that is possible. What the disk still holds.
  kj::Promise<uint64_t> makeRoom(uint64_t bytes);
  // Cold files are dropped until `bytes` fit, whenever the disk is looked at and until the answer is dropped.
  kj::Own<void> reserveRoom(uint64_t bytes);
  // Writes the records of another object's history into the staging file of `destination`.
  kj::Promise<void> replaySeed(RootStorageRef destination, std::string historyName, const ObjectManifest& source,
      std::string staging, std::vector<TransactionRecord> history, std::function<void()> check,
      std::function<void(double)> observeFsync);
  // Publishes the staging file of `bytes` as the first manifest of an object that this node does not have. `check`
  // runs around each write to the store.
  kj::Promise<void> publishSeed(const RootStorageRef& destination, std::string tenant, uint64_t shardEpoch,
      uint64_t bytes, std::string staging, std::function<void()> check);

private:
  // What this node's own objects of the tenant hold.
  uint64_t tenantBytesHere(const std::string& tenant) const;
  // Only the tests call these two: the end of a stream, and a tail from the buffers alone, without disk I/O.
  void closeIncoming(uint64_t streamId);
  DurableTailAnswer tailFor(const DurableTailAsk& ask, bool remote = true);
  // The floor of one shard raised to `epoch` once the object store shows that epoch (shared with raisePeerFence:
  // one read at a time per epoch, failures kept and read again in the background). `reason` names what asked.
  kj::Promise<void> raiseFloor(std::string namespaceId, uint32_t shard, uint64_t epoch, std::string reason);

  // One database of one object as this node's log knows it.
  struct Facet {
    uint32_t facetId = 0, parentFacetId = 0;
    std::string facetName;
    uint64_t txn = 0;              // transactions shipped
    uint64_t generation = 0, lastSeq = 0;
    // The last frame of the WAL generation this node has a record of, and the generation's salts: a database that
    // holds more than this when it is opened again holds frames nobody confirmed.
    uint32_t lastFrame = 0, salt1 = 0, salt2 = 0;
    // The record whose frames the last checkpoint moved into the database file: a snapshot taken after it needs only
    // the records that follow.
    uint64_t checkpointedSeq = 0;
    uint64_t databaseBytes = 0;
    bool deleted = false;         // latest local log record explicitly deleted this facet
    bool open = false;             // a durable process has it open
    std::string processId;
    uint64_t openEpoch = 0, openGeneration = 0;
    uint64_t loggedNodeEpoch = 0, loggedGeneration = 0, loggedSeq = 0;
    uint32_t loggedFrame = 0, loggedSalt1 = 0, loggedSalt2 = 0;
    uint32_t loggedPageSize = 0;
    uint64_t checkpointGeneration = 0;
    uint32_t checkpointFrames = 0, checkpointSalt1 = 0, checkpointSalt2 = 0;
    bool checkpointSafe = true;
    bool loggedCheckpointCovered = false;
  };
  enum class ObjectState { UNKNOWN, REBUILDING, LOCAL, REPAIR, GONE };
  struct Object: RootStorageRef {
    std::string objectName, tenant;
    uint64_t shardEpoch = 0;
    uint32_t shard = 0;
    ObjectState state = ObjectState::UNKNOWN;
    std::map<uint32_t, Facet> facets;
    uint64_t manifestRevision = 0, snapshotSequence = 0, snapshotParts = 0, snapshotBytes = 0;
    uint64_t sinceSnapshotBytes = 0, snapshotAtUnixMs = 0;
    std::vector<ManifestFacet> snapshotFacets;
    std::vector<ManifestSegment> segments;   // sealed here and not yet in a manifest revision
    std::vector<std::pair<uint64_t, uint64_t>> isolatedRecords;
    bool snapshotting = false;
    uint64_t snapshotVersion = 0;  // changed content, checkpoint, isolation or rebuild invalidates a local image
    uint64_t ownershipLossGeneration = 0;  // Distinguishes a new transition to GONE after reopening.
    uint64_t bytes = 0;            // the databases together, as the last checkpoint reported
    bool overLimit = false;
    double lastAccessMs = 0, lastCheckpointAskMs = 0;
    double checkpointDueMs = 0;
    uint64_t cachedDiskBytes = 0;
    // Files that may survive an interrupted replacement, even without live facet metadata.
    std::set<uint32_t> replacementDiskFacets;
    bool manifestDirty = false;
    std::string repairReason;
    std::pair<uint64_t, uint64_t> repairGeneration, rebuildGeneration, imageRepairGeneration;
    uint64_t openEpoch = 0, openGeneration = 0, positionNodeEpoch = 0;
    // Memory only: the last process generation given these files, including before FROM_OPEN arrives.
    std::string dispatchedChannel;
    // Whether a request may have reached it. Until then nothing but the holds that name it keeps the object there.
    bool dispatchSent = false;
    std::string threadedDefinition;
    kj::Maybe<kj::TimePoint> definitionDrainDeadline;
    struct Holders { uint64_t requests = 0, connections = 0; };
    std::map<std::string, Holders> holders;
    // The requests that found the files closed, since the generation opened them last: it may still open them for each.
    uint64_t dispatchPending = 0;
    // Memory only: how many times a generation opened one of the files.
    uint64_t opens = 0;
    bool cacheOpen = false, recoveryPublished = false;
    uint64_t rebuilds = 0, repairs = 0;
    double lastRebuildMs = 0;
    // Request timeouts and storage retries share one tail deadline at this ownership epoch.
    double recoveryStartedMs = 0;
    uint64_t recoveryShardEpoch = 0;
    std::set<std::pair<uint64_t, uint64_t>> lateTails;
    // Verified bytes survive failed publication and retries; they are released only after publication.
    struct RetainedTail { LogRecord record; uint64_t ownerProof = 0; };
    std::map<std::pair<uint64_t, uint64_t>, RetainedTail> recoveryTails;
    std::optional<uint64_t> recoveryManifestRevision;
    bool recoveryRevisionChanged = false;
  };
  // A record this node sent and is waiting for its peers on.
  struct InFlight {
    uint64_t nodeSeq = 0, request = 0;
    std::string processId, objectKey, shipperKey;
    std::vector<std::string> peers;
    double sentAtMs = 0;
    size_t bytes = 0;
    uint32_t endsAtFrame = 0;
    uint64_t generation = 0;
    std::optional<TransactionPart> part;
  };
  // A durable process's channel.
  struct Channel {
    struct Open {
      std::pair<uint64_t, uint64_t> position;
      uint64_t id = 0;
      bool codeUpdateAsked = false;
      std::shared_ptr<SocketTransitions> sockets;  // from the first question about them
    };
    std::string processId;
    kj::Own<kj::AsyncIoStream> stream;
    std::string inbox;
    uint64_t pid = 0, messages = 0, frames = 0, bytes = 0;
    uint64_t threadedGeneration = 0;
    bool draining = false;
    bool open = false;
    bool failed = false;  // a message could not be handled, and nothing that came after it counts
    std::map<std::string, Open, std::less<>> openFacets;
    uint32_t requests = 0;  // the requests that hold an object for this process
    std::vector<kj::Own<kj::PromiseFulfiller<void>>> drainWaiters;
    std::set<uint64_t> closeAsked;
    kj::Promise<void> writeChain = nullptr;
    kj::Promise<void> reader = nullptr;
  };
  // A stream to one peer. One record can be larger than a message may carry, so it goes in pieces, and at most
  // APPEND_WINDOW_BYTES are in flight at a time: the pieces queued here wait for the answers of the ones before them
  // (an operating system refuses one write of many tens of megabytes).
  struct Queued {
    uint64_t sequence = 0;
    std::string bytes;
    bool partial = false;
    uint32_t recordOffset = 0;
    bool multipart = false;
    bool readFromOwnerLog = false;
  };
  struct PeerStream {
    // Requests retain their sink until they settle, even after this session has been retired.
    struct Sink: kj::Refcounted {
      explicit Sink(kj::Own<PeerSink> value): value(kj::mv(value)) {}
      kj::Own<PeerSink> value;
    };
    std::string nodeId, identity;
    uint64_t session = 0, ownerEpoch = 0;
    kj::Maybe<kj::Rc<Sink>> sink;
    bool connecting = false, broken = false, readingOwnerLog = false;
    uint64_t firstSeq = 0, ackedSeq = 0, sentSeq = 0, appends = 0, refusals = 0;
    std::string lastRefusal;
    double openedAtMs = 0, lastAckMs = 0, attemptedAtMs = 0;
    std::deque<Queued> queue;
    std::optional<kj::ForkedPromise<void>> appendReplyTail;
    uint64_t inFlightBytes = 0, queuedBytes = 0;
    // The records this session's peer refused, for any reason, and has not taken since. An answer to a later
    // append carries the peer's highest sequence, which can be above them: a record counts as held by a peer only
    // when the peer took it -- the answer to its last (or only) piece.
    std::set<uint64_t> refusedSeqs;
    // Exact durable end-of-record receipts for this session, never inferred
    // from the cumulative highest sequence or borrowed from a retired session.
    std::set<uint64_t> multipartReceipts;
    // A record refused because the peer's buffer was full is sent again on the same session after a growing
    // wait (FULL_RETRY_FIRST_MS, doubled, at most FULL_RETRIES times) until it is taken or no longer waits.
    struct Retry { uint32_t attempts = 0; bool pending = false; };
    std::map<uint64_t, Retry> fullRetries;
  };
  // One reservation per holder for peer journal recovery staging. A pipelined
  // retry may share it across pieces of the same record, within the send window.
  struct PeerRecoveryStaging { uint64_t retryBytes = 0; };
  struct PeerTailReplyReservation {};
  struct JournalRetry {
    uint64_t sequence, receiverEpoch;
    PeerJournalDataLocation location;
  };
  struct FragmentedJournalRetry {
    JournalRetry receipt;
    uint32_t framedLength;
    uint32_t admittedThrough = 0, verifiedThrough = 0;
    bool failed = false;
    std::weak_ptr<PeerRecoveryStaging> staging;
  };
  // What this node buffers for one owner it is a peer of.
  struct PeerBuffer {
    std::string nodeId, instance;
    uint64_t nodeEpoch = 0, streamId = 0;
    uint64_t receiverEpoch = 0;  // Receiver epoch negotiated by the current protected stream.
    bool multipart = false;
    std::optional<kj::ForkedPromise<void>> appendTail;
    // An uncompleted retry is compared at admission so pipelined calls can
    // release their payloads before the ordered completion runs.
    struct HeldRetry { uint64_t sequence; size_t nextOffset; };
    struct HeldMatch { uint64_t sequence; bool diskOnly; uint32_t declaredRecordBytes = 0; };
    std::optional<HeldRetry> heldRetry;
    std::shared_ptr<FragmentedJournalRetry> fragmentedJournalRetry;
    bool needsAppendStart = false;
    std::optional<HeldMatch> matchHeldAppend(std::string_view chunk, bool partial, uint32_t recordOffset);
    uint64_t acceptedSeq = 0, droppedTo = 0, bytes = 0, records = 0, refusedRecords = 0;
    double openedAtMs = 0, lastAppendMs = 0;
    std::string fragment;                  // the pieces of a record whose last call has not come yet
    // An empty payload with a journal receipt denotes a disk-only record.
    std::map<uint64_t, std::string> held;  // nodeSeq -> the encoded record
    struct HeldPosition {
      LogRecord record;  // validated metadata without frame/header bytes
      uint64_t receiverEpoch;  // epoch in the append receipt, zero for legacy RAM admission
      std::optional<TransactionPart> part;
      std::optional<PeerJournalDataLocation> journalLocation;
      std::vector<uint32_t> retryChunkChecksums;
      uint32_t encodedLength;
      uint64_t indexCharge;
    };
    std::map<uint64_t, HeldPosition> positions;
    // Appended records awaiting a successful credit check. Keep their bytes
    // for exact retry matching and leave them out of the live recovery tail.
    std::set<uint64_t> uncredited;
    std::map<std::string, std::set<uint64_t>, std::less<>> byObject;
    uint64_t forgetPosition(uint64_t sequence);
    std::set<uint64_t> isolated;          // a late append cannot undo DROP on a replacement stream
    // Records refused as fenced that no drop or trim has covered. The sequence answered stays below the lowest of
    // them, so no later record makes the refused one count as held at an owner that reads the answers cumulatively
    // (an older implementation). Only the fence holds answers back: a full buffer does not, or one refusal would stall
    // every later record of the stream until the owner gives the refused one up.
    std::set<uint64_t> fencedSeqs;
    size_t pendingControls = 0;
    bool controlFailed = false;
    bool controlBlocksCredit() const { return pendingControls != 0 || controlFailed; }
    bool holdsFramed(std::string_view framed) const;
    uint64_t answeredSeq() const {
      if (controlBlocksCredit()) return 0;
      return fencedSeqs.empty() ? acceptedSeq : std::min(acceptedSeq, *fencedSeqs.begin() - 1);
    }
  };

  bool incomingRoom(uint64_t bytes) const;
  void clearIncomingFragment(PeerBuffer& buffer);
  AppendResult prepareIncoming(PeerBuffer& buffer, std::string_view& bytes, bool partial, std::string& reassembled);
  bool holdIncoming(PeerBuffer& buffer, LogRecord&& record, const std::string& encoded,
      uint64_t receiptEpoch = 0, std::optional<TransactionPart> part = std::nullopt,
      std::optional<PeerJournalDataLocation> journalLocation = std::nullopt,
      std::vector<uint32_t> retryChunkChecksums = {}, uint64_t indexCharge = 0);
  uint64_t peerJournalIndexLimit() const;
  static uint64_t peerJournalRecordCharge(const LogRecord& record, size_t retryChecksumCapacity);
  PeerBuffer* currentPersistentIncoming(uint64_t streamId);
  bool persistentControlOwner(const PeerBuffer& buffer) const;
  kj::Promise<void> controlPersistentIncoming(uint64_t streamId, size_t positions,
      bool fenceOnRefusal,
      kj::FunctionParam<PeerJournalControl::Operation(const PeerBuffer&)> materialize);
  std::string persistentRecordRefusal(PeerBuffer& buffer, const LogRecord& record);
  AppendResult creditPersistentRecord(PeerBuffer& buffer, uint64_t sequence, bool partial);
  kj::Promise<AppendResult> appendPersistentRecord(
      uint64_t streamId, std::string bytes, bool partial, uint32_t recordOffset,
      std::chrono::steady_clock::time_point admittedAt);
  static bool holdsJournalReceipt(const PeerBuffer& buffer, const JournalRetry& retry);
  kj::Promise<AppendResult> retryPersistentJournal(uint64_t streamId, JournalRetry retry, std::string encoded);
  std::string admitFragmentedJournalRetry(PeerBuffer& buffer, FragmentedJournalRetry& retry, uint32_t recordOffset,
      size_t bytes, bool partial, std::shared_ptr<PeerRecoveryStaging>& staging, uint32_t& checksum);
  kj::Promise<AppendResult> retryPersistentJournalPiece(uint64_t streamId, std::shared_ptr<FragmentedJournalRetry> retry,
      uint32_t recordOffset, uint32_t endOffset, uint32_t checksum, std::string encoded);

  void taskFailed(kj::Exception&& error) override;
  void log(const std::string& event, const std::string& fields) const;
  kj::Promise<std::vector<std::filesystem::path>> objectDirectories(std::error_code& code, bool slice);
  std::filesystem::path logDirectory() const;       // <stack>/do/log
  std::filesystem::path databasePath(const RootStorageRef& ref, uint32_t facetId,
      const char* suffix = "", const std::string& staging = "") const;
  void locate(Object& object, const std::string& namespaceId, const std::string& objectId, uint64_t dataEpoch);
  // The boot id of this machine ("" where it cannot be read) and the marker a clean exit leaves.
  std::string bootId() const;
  bool readCacheMarker(std::string& reason);
  bool writeCacheMarker(bool clean);
  enum class RecoveryKind : uint8_t {
    HEADER, REPAIR_BEGIN, ISOLATED, REPAIR_DONE, REBUILD_BEGIN, REBUILD_DONE,
    PUBLISHED, HEAL_BEGIN, HEAL_DONE, ISOLATED_GROUP
  };
  using RecoveryGeneration = std::pair<uint64_t, uint64_t>;
  // The journal header identifies the local node. Its registered owner epoch
  // identifies the originating process instance even after a restart.
  using RecoveryGroupKey = std::pair<uint64_t, uint64_t>;  // owner epoch and first owner sequence
  struct RecoveryGroup {
    RecoveryGroupKey key;
    uint64_t sourceDataEpoch = 0, txn = 0;
    uint32_t facet = 0;
    std::vector<std::pair<uint64_t, uint64_t>> ranges;  // inclusive, sorted and coalesced
  };
  struct RecoveryEvent {
    RecoveryKind kind = RecoveryKind::HEADER;
    std::string objectName;
    RecoveryGeneration generation;
    uint64_t shardEpoch = 0, nodeSeq = 0, dataEpoch = 0;
    uint32_t shard = 0;
    std::optional<RecoveryGroup> group;
  };
  struct RecoveryExclusion {
    RecoveryGeneration generation;
    std::optional<RecoveryGroupKey> group;
  };
  struct RecoveryState {
    RecoveryGeneration repair, rebuild, repaired;
    bool repairPending = false, rebuildPending = false, published = false, healing = false;
    std::map<std::pair<uint64_t, uint64_t>, RecoveryExclusion> exclusions;
    std::map<RecoveryGroupKey, RecoveryEvent> groupExclusions;
  };
  struct RecoveryEpoch {
    bool modern = false, complete = false, crossedBoot = false, present = false;
  };
  bool initializeRecovery();
  kj::Promise<void> readRecovery(bool slice);
  void applyRecovery(const RecoveryEvent& event);
  bool appendRecovery(const std::vector<RecoveryEvent>& events, bool sync);
  bool beginRepair(Object& object);
  RecoveryEvent recoveryEvent(RecoveryKind kind, const Object& object, RecoveryGeneration generation) const;
  bool recoveryExcluded(const LogRecord& record, std::optional<TransactionPart> part) const;
  static bool validRecoveryGroup(const RecoveryGroup& group);
  static bool matchesRecoveryGroup(const RecoveryEvent& event, const LogRecord& record, TransactionPart part);
  RecoveryEvent recoveryGroupEvent(const Object& object, RecoveryGeneration generation,
      const LogRecord& record, TransactionPart part) const;
  static void addRecoveryGroupSequence(RecoveryEvent& event, const LogRecord& record, TransactionPart part);
  static std::string recoveryGroupSource(const RecoveryEvent& event);
  void failRecovery(const std::string& reason);
  bool markCrossedBoot(uint64_t epoch);
  // The records this node's own log files hold, and each database cut back to the position they name.
  kj::Promise<void> readOwnLog(bool slice);
  kj::Promise<void> classifyEarlier(bool slice);
  std::optional<std::string> cutBackWal(const Object& object, uint32_t facetId, uint32_t salt1, uint32_t salt2, uint32_t pageSize,
      uint32_t lastFrame);

  // ---- the channel to a durable process ----
  friend class data::LocalPartner;
  friend class data::WriterHost;
  kj::Promise<void> prepareWriterImage(std::shared_ptr<const data::WriterOpening> opening,
      std::weak_ptr<const data::IdleClose> idle = {});
  friend struct DurableLogChannelTest;
  friend struct DurableTailTest;
  friend void runPeerJournalCreditTests();
  friend void runPeerJournalReceiverEpochTests();
  friend void runProtectedPeerControlTests();
  kj::Promise<void> readChannel(Channel& channel);
  void closeChannel(const std::string& processId);
  void channelRequestEnded(const std::string& processId);
  void checkDrained(Channel& channel);
  bool consumeChannelInbox(Channel& channel, bool sliced);
  void onMessage(Channel& channel, std::string_view message);
  void sendToChannel(Channel& channel, std::string message);
  void sendToOpenChannels(uint8_t type, const std::string& key, const std::string& payload);
  kj::Promise<bool> closeThreadedObject(const std::string& objectName);
  void askClose(Channel& channel, uint64_t openId);
  void askCodeUpdateClose(Channel& channel, Channel::Open& root, const Object& object);
  kj::Promise<void> endDefinitionDrain(std::string objectName, std::string channelId, kj::TimePoint deadline);
  void answer(Channel& channel, uint64_t request, uint8_t status);
  void tellSealed(const std::string& key, uint32_t salt1, uint32_t salt2, uint32_t upToFrame);
  void tellBreak(const std::string& key, const std::string& reason);
  void askCheckpoint(const std::string& key);

  // ---- the log ----
  Object* objectOf(const std::string& objectName);
  static ObjectIdentity identityOf(const Object& object);
  void setState(Object& object, ObjectState state);
  // A complete proof of a newer owner has ended this epoch of the shard here.
  bool ownerFenced(const std::string& namespaceId, uint32_t shard, uint64_t epoch) const;
  class FileWorker;
  class RebuildFileWorkers;
  struct OwnerWalPart {
    TransactionPart part;
    uint64_t offset, device, inode;
    uint32_t size;
    std::string digest;
    // Checksums of payload bytes covered by each framed RPC chunk.
    std::vector<uint32_t> chunks;
  };
  struct OwnerTailRead {
    std::tuple<uint64_t, uint64_t, uint64_t> position;  // node epoch, sequence, shard epoch
    std::tuple<uint64_t, uint64_t, ObjectState> owner;  // live shard epoch, ownership loss generation, state
    size_t slot;
    OwnerWalPart part;
  };
  struct PeerTailRead {
    std::tuple<uint64_t, uint64_t, uint64_t> position;
    PeerJournalSource source;
    PeerJournalDataLocation location;
    uint64_t stream, liveReceiverEpoch;
    uint32_t size, shard, facet;
    uint64_t dataEpoch, txn;
    LogRecordKind kind;
    std::string objectName;
    std::optional<TransactionPart> part;
    size_t slot;
    bool operator==(const PeerTailRead&) const = default;
  };
  struct TailDiskPage {
    std::chrono::steady_clock::time_point started = std::chrono::steady_clock::now();
    std::shared_ptr<PeerRecoveryStaging> holderPermit;
    std::vector<OwnerTailRead> reads;
    std::vector<TransactionRecord> loaded;
    std::vector<PeerTailRead> peerReads;
    std::vector<TransactionRecord> peerLoaded;
    bool revalidated = false;
  };
  DurableTailAnswer tailForPage(const DurableTailAsk& ask, bool remote, size_t pageBytes,
      TailDiskPage* disk = nullptr);
  kj::Promise<DurableHeldTail> readRemoteTailPage(DurableTailAsk ask, size_t pageBytes);
  kj::Promise<DurableHeldTail> readTailPage(DurableTailAsk ask, bool remote, size_t pageBytes);
  kj::Promise<DurableHeldTail> readSelectedTailPage(DurableTailAsk ask, bool remote, size_t pageBytes, TailDiskPage disk);
  kj::Promise<TransactionRecord> pageOwnerTailRecord(OwnerTailRead read);
  void noteOwnerWalRead(size_t bytes);
  static OwnerWalPart locateOwnerWalPart(TransactionPart part, uint64_t offset, uint64_t device, uint64_t inode,
      std::string_view bytes);
  static std::string readOwnerWalPart(const std::filesystem::path& path, const OwnerWalPart& part,
      std::optional<uint32_t> chunkOffset);
  std::filesystem::path ownerWalPath(uint64_t epoch) const;
  kj::Promise<std::string> pageOwnerWalPart(uint64_t epoch, OwnerWalPart part, std::optional<uint32_t> chunkOffset = {});
  struct LogAppend {
    std::shared_ptr<const std::string> encoded;
    uint64_t sequence;  // Zero for a seal marker, which does not advance the record watermark.
    bool flush;
  };
  kj::Promise<void> rotateNodeEpoch(uint64_t epoch);
  kj::Promise<void> waitForLogWrites();
  void driveLogWrites();
  kj::Promise<void> writeLogBatch(std::vector<LogAppend>, bool flush);
  void failLogWrites(const std::string& reason);
  void sendAppendedRecords(uint64_t from, uint64_t through);
  void takeRecord(Channel& channel, LogRecord&& record, uint64_t request);
  void sendOne(PeerStream& peer, uint64_t sequence, const std::string& encoded);
  void sendRecord(PeerStream& peer, uint64_t sequence, const std::shared_ptr<const std::string>& encoded);
  kj::Promise<void> sendOwnerWalChunk(std::string nodeId, uint64_t session, uint64_t sequence, uint32_t offset);
  void pumpPeer(PeerStream& peer);
  std::string peerIdentity(const std::string& nodeId) const;
  PeerStream* currentPeer(const std::string& nodeId, uint64_t session);
  void retirePeer(PeerStream& peer);
  void drivePeers();
  kj::Promise<void> peerLoop();
  std::vector<std::string> peersOf(const std::string& namespaceId, uint32_t shard) const;
  uint32_t peerCount() const;
  void onPeerAck(const std::string& nodeId, uint64_t accepted);
  void checkConfirmations();
  NodeLease::Judgment judgeLease() const;
  void loseLease(const NodeLease::Judgment& judgment);
  void wakeForLease(double untilMs);
  // COWORKERD_SLOW_FLUSH_FOR_TEST names a file; a confirmation flush that finds it sleeps the milliseconds it holds,
  // once, and removes it. Without the variable nothing is read.

  // Before a cut without a complete owner proof, recoveries share observations of each silent holder's heartbeat.
  enum class OwnerHeartbeat : uint8_t { GONE, LIVE, UNKNOWN };
  struct RebuildRun;
  static constexpr double OWNER_REREAD_MS = 1000;
  static constexpr auto RECOVERY_WAKE_INTERVAL = 200 * kj::MILLISECONDS;
  struct CutHold {
    bool holding = false;
    double sinceMs = 0;
  };
  kj::Promise<bool> previousOwnersMayBeCut(std::string objectName, std::vector<std::pair<std::string, uint64_t>> owners,
      CutHold& hold, RebuildRun& run);
  kj::Promise<OwnerHeartbeat> readOwnerHeartbeat(std::string nodeId, uint64_t epoch, double& probeAtMs);
  void isolate(const std::string& objectKey, uint64_t fromSeq, const std::string& reason);
  void isolateRecords(const std::vector<uint64_t>& dropped, const std::string& key, const std::string& reason,
      Object* recoveryTarget = nullptr);
  void isolateObjectPending(Object& object, const std::string& reason);
  void markRepair(Object& object, const std::string& reason);
  // The newest epoch of the shard this node knows: what the shards learned, and this log's own fence. An epoch never
  // goes back, so what was once learned stays.
  uint64_t knownEpoch(const std::string& namespaceId, uint32_t shard) const;
  // Nothing of the shard's epochs up to `through` is confirmed from here on. Returns how many objects that covers.
  uint32_t fenceOwner(const std::string& namespaceId, uint32_t shard, uint64_t through,
      const std::string& reason, bool notifyShard);
  kj::Promise<void> openPeer(std::string nodeId);
  void retryRefused(const std::string& nodeId, uint64_t session, uint64_t sequence);
  // One read of a shard epoch's object at a time for each (namespace, shard, epoch); a failure is kept for
  // OWNER_REREAD_MS (the tail is answered at once meanwhile) and read once more in the background.
  struct FenceCheck {
    kj::ForkedPromise<void> done;
    kj::TimePoint at;
    bool settled = false;
  };
  std::map<std::tuple<std::string, uint32_t, uint64_t>, FenceCheck> fenceChecks;
  // The epochs with background rereads under way: one chain each, however many requests failed meanwhile.
  std::set<std::tuple<std::string, uint32_t, uint64_t>> fenceRereading;
  // `reread`: 0 for the read requests wait for; 1.. for the background ones after a failure.
  kj::Promise<void> checkPeerFence(std::string namespaceId, uint32_t shard, uint64_t epoch, uint32_t reread,
      std::string reason);
  // A peer refused one of this node's records as fenced -- check whether the record's shard is lost.
  void checkFencedShard(uint64_t sequence);
  // The shards such a refusal is being checked for, (namespace, shard) -> the refused record's epoch.
  std::map<std::pair<std::string, uint32_t>, uint64_t> lostShardChecks;

  // ---- segments, manifests, snapshots ----
  struct SnapshotImage {
    uint64_t sequence = 0, parts = 0, bytes = 0, atUnixMs = 0;
    uint64_t nodeEpoch = 0, shardEpoch = 0, dataEpoch = 0, version = 0;
    ObjectState state = ObjectState::REBUILDING;
    std::vector<ManifestFacet> facets;
  };
  kj::Promise<void> sealLoop();
  kj::Promise<void> sealNow(std::string reason);
  using SealedFrames = std::map<std::string, std::tuple<uint32_t, uint32_t, uint32_t>>;
  kj::Promise<void> sealMultipart(std::string reason, uint64_t selectionEnd);
  kj::Promise<void> finishSeal(uint64_t first, uint64_t last, uint64_t segment, uint64_t epoch,
      const std::set<std::string>& touched, const SealedFrames& frames);
  bool sealSelectionCurrent(uint64_t epoch, uint64_t revision) const;
  bool multipartSealSelectionCurrent(uint64_t epoch, uint64_t revision) const;
  bool sealEpochCurrent(uint64_t epoch) const;
  void changedSealPosition(uint64_t sequence);
  void confirmSealPosition(uint64_t sequence);
  void queueMultipartSeal(const LogRecord& record);
  void invalidateMultipartProof(const LogRecord& record);
  void clearMultipartPublication(const Object& object);
  void trackMultipartSuccessor(const Object& object);
  void advanceMultipartSealOwner(const Object& object);
  void markObjectGone(Object& object);
  kj::Promise<void> pollMultipartSuccessor();
  bool sealDrainExpired() const;
  // With `offLoop` (holding `body`), the store requests run on a worker thread with a client of their own.
  kj::Promise<bool> uploadSegment(const SegmentHeader& header, const std::string& body,
      std::string payloadSha256 = {}, bool observeDrainDeadline = false,
      std::shared_ptr<const std::string> offLoop = nullptr);
  struct SealPublication {
    uint64_t epoch, revision, shardEpoch;
    std::vector<ManifestSegment> segments;
    std::vector<uint64_t> positions;
  };
  struct MultipartSeal {
    uint64_t epoch, revision;
    std::map<std::string, SealPublication> remaining;
  };
  kj::Promise<void> publishMultipartSeal();
  kj::Promise<void> finishMultipartSealPrefix();
  kj::Promise<bool> writeManifest(Object& object, bool withSnapshot,
      std::optional<uint64_t> expectedRevision = std::nullopt, const SnapshotImage* image = nullptr,
      const SealPublication* publication = nullptr);
  kj::Promise<void> snapshotIfDue(std::string objectName);
  kj::Promise<void> uploadSnapshotPart(std::string namespaceId, std::string objectId, uint64_t sequence,
      uint32_t facetId, uint64_t part, std::string bytes);
  kj::Promise<void> housekeeping();
  kj::Promise<void> forgetNamespaces(std::shared_ptr<const DeploymentState::NamespaceOwners> before);
  void scheduleIdleCheckpoint(Object& object);
  kj::Promise<void> checkpointIdleObjects(double now);
  kj::Promise<void> resealEarlier();
  // The next segment of an earlier epoch, chosen on the event loop in slices without encoding a record (or, for
  // an uploaded segment being published again, the objects it still names).
  struct EarlierSelection {
    EarlierSegmentInput input;
    uint64_t records = 0, firstSeq = 0, lastSeq = 0;
    bool aborted = false;  // the epoch went away or the recovery log failed while selecting
    std::set<std::string> touched;
    std::map<std::string, uint64_t> sourceEpochs;
  };
  kj::Promise<EarlierSelection> selectEarlier(uint64_t epoch, std::optional<ManifestSegment> cached);
  // The manifests naming one uploaded earlier segment, EARLIER_PUBLISH_CONCURRENCY objects at a time.
  kj::Promise<void> publishEarlierObjects(uint64_t epoch, const SegmentHeader& header, std::vector<std::string> names,
      const std::map<std::string, uint64_t>& sourceEpochs);
  kj::Promise<void> publishEarlierObject(uint64_t epoch, const SegmentHeader& header, std::string hostName,
      uint64_t sourceEpoch);
  // Drops the records of one object (its host name) in [firstSeq, lastSeq] of an earlier epoch once a manifest names
  // them, through the per-object index.
  void retireEarlierObject(uint64_t epoch, const std::string& hostName, uint64_t firstSeq, uint64_t lastSeq);
  void noteEarlierRetired(uint64_t epoch, const LogRecord& record);
  // Append and synchronize seal markers in predecessor logs.
  kj::Promise<void> persistEarlierSealsAsync();
  kj::Promise<void> cleanupClosedEpoch();
  kj::Promise<void> dropColdFiles(uint64_t reservedBytes = 0);
  void accountCacheSize(Object& object);
  std::set<std::pair<double, std::string>> idleCheckpoints;
  std::set<std::string> dirtyCacheSizes;
  uint64_t cachedObjectDiskBytes = 0;
  double nextDiskReconciliationMs = 0;
  bool scanningColdFiles = false;
  uint64_t seedReservedBytes = 0;

  // The object's size from its databases, and the single-object limit judged on it.
  void sized(Object& object);

  void alarmReported(const std::string& objectName, uint32_t facetId, uint64_t atUnixMs);

  // ---- what this machine's files are at, so the same boot reuses them ----
  std::string encodePosition(const Object& object) const;
  bool writePosition(const Object& object);
  kj::Promise<void> readPositions(bool slice);
  std::optional<std::string> prepareOpen(Object& object, const std::string* targetChannel = nullptr);
  bool hasLiveOpenFacets(const Object& object) const;
  bool channelHasOpenObject(const Channel& channel, const Object& object) const;
  bool hasLiveHolders(const Object& object) const;
  ObjectReady prepareObjectDispatch(Object* object, const ObjectIdentity& identity, const std::string& target,
      std::string_view definition);
  void objectNeverSent(const std::string& objectName, const std::string& channel, std::optional<uint64_t> expectedOpen);
  void objectRequestFinished(const std::string& objectName, const std::string& channel);
  static void finishObjectHolder(Object& object, const std::string& channel, bool connection);
  bool hasLiveDispatch(const Object& object) const;
  void channelEnded(Channel& channel, const std::string& reason);
  void maybeCloseMarker(Object& object);

  // ---- Durable Object storage per tenant ----
  kj::Promise<void> usageLoop();
  kj::Promise<void> publishUsage();
  kj::Promise<void> readUsage();

  // ---- rebuilding an object ----
  enum class RebuildPhase { QUEUED, PREPARING, TAILS, DEADLINE, OWNER, FINAL_TAILS, RESUMING, REPLAY };
  struct RebuildRun {
    bool background = false, reserved = false, reservedBackground = false;
    RebuildPhase phase = RebuildPhase::QUEUED;
    double phaseAtMs = 0, parkedAtMs = 0, queuedMs = 0;
    size_t metadataBytes = 0;
    std::string owner;
    uint64_t ownerEpoch = 0;
    double probeAtMs = 0;
  };
  static constexpr size_t REBUILD_METADATA_LIMIT = 16u << 20;
  static constexpr size_t REBUILD_ENTRY_BYTES = 4096;
  static constexpr kj::Exception::DetailTypeId REBUILD_METADATA_FULL = 0x636f777265636d65ull;
  bool rebuildMetadataFits(size_t bytes, bool background) const;
  void chargeRebuildMetadata(RebuildRun&, size_t);
  void setRebuildPhase(RebuildRun&, RebuildPhase);
  static const char* rebuildPhaseName(RebuildPhase);
  std::string recoverySchedulerJson(double now) const;
  kj::Promise<void> acquireRebuildSlot(const std::string&, RebuildRun&);
  void releaseRebuildSlot(RebuildRun&);
  void forgetSettledRebuild(const std::string&);
  kj::Promise<void> rebuild(std::string objectName, std::string reason, bool background);
  void pumpRebuilds();
  void promoteRebuild(const std::string&);
  kj::Promise<void> rebuildAttempt(std::string objectName, std::string reason, RebuildRun&);
  kj::Promise<std::optional<ObjectManifest>> readManifest(std::string namespaceId, std::string objectId);
  kj::Promise<ObjectManifest> readManifestRevision(std::string namespaceId, std::string objectId, uint64_t revision);
  kj::Promise<uint64_t> recoveryLowerBound(const ObjectIdentity&, const std::optional<ObjectManifest>&,
      bool preparingLocally);
  kj::Promise<void> downloadSnapshot(const std::string& objectName, const ObjectManifest& manifest,
      const RootStorageRef& ref, const std::string& staging, std::function<void()> check,
      std::function<void(double)> observeFsync = {});
  kj::Promise<std::vector<LogRecord>> readSegments(const ObjectManifest& manifest, const std::string& objectName,
      SegmentReadStats* stats = nullptr);
  kj::Promise<std::vector<TransactionRecord>> readTransactionSegments(
      const ObjectManifest& manifest, const std::string& objectName, SegmentReadStats* stats);
  struct TailRecovery {
    struct Source { uint64_t shardEpoch, nodeEpoch; bool ownerComplete; };
    std::vector<Source> sources;
    bool cut = false, ownerSilent = false, sourceLogUnavailable = false;
    double collectionMs = 0;
  };
  struct TailDiscovery {
    std::map<std::string, DurableTailTarget> addresses;
    std::set<std::string> unresolved;
    bool complete = false;
  };
  kj::Promise<std::shared_ptr<const TailDiscovery>> discoverTailTargets();
  kj::Promise<std::shared_ptr<const TailDiscovery>> tailTargets();
  kj::Promise<std::shared_ptr<const ObjectResponse>> readRecoveryEpoch(std::string key, bool preparingLocally = false);
  kj::Promise<std::shared_ptr<const ObjectResponse>> readSourceEpoch(const ObjectIdentity&, uint64_t epoch,
      bool preparingLocally);
  kj::Promise<ObjectResponse> readRecoveryMetadata(std::string key, uint32_t timeoutMs);
  kj::Promise<void> recoveryWake();
  kj::Promise<void> waitForLocalTailSlice();
  kj::Promise<TailRecovery> fetchTails(ObjectIdentity identity, const std::optional<ObjectManifest>& manifest,
      double startedMs, RebuildRun&, kj::Own<kj::PromiseFulfiller<bool>> localPreparation = {});
  void noteLateTail(const std::string& objectName, const LogRecord& record, uint64_t cutEpoch);
  kj::Promise<void> publishRecovery(std::string objectName, const std::vector<LogRecord>& records);
  kj::Promise<void> forceRecoverySnapshot(std::string objectName, bool healing = false, bool local = false,
      std::string staging = {}, std::function<void()> validate = {});
  kj::Promise<void> healLoop();
  kj::Promise<void> retireFencedTails(Object& object, const ObjectManifest& manifest, bool reportReadFailure = false);
  class ReplayState;
  kj::Promise<std::map<uint32_t, Facet>> replayToAsync(RootStorageRef destination, std::string historyName,
      uint64_t bookkeepingEpoch, std::string staging, std::vector<TransactionRecord> history,
      std::vector<ManifestFacet> facets, uint64_t snapshotShardEpoch,
      std::set<std::pair<uint64_t, uint64_t>> drop, std::function<void(const LogRecord&)> beforeWrite,
      std::function<void()> check, std::function<void(double)> observeFsync = {});
  struct RebuildReplay {
    std::map<uint32_t, Facet> facets;
    std::vector<std::pair<uint64_t, uint64_t>> discardedLocalParts;  // node epoch and sequence
    std::set<std::pair<uint64_t, uint64_t>> completeParts;            // shard epoch and sequence
  };
  kj::Promise<RebuildReplay> replayRebuildFiles(const std::string& objectName, RootStorageRef storage,
      uint64_t targetEpoch, std::string staging, std::vector<LogRecord> history, std::vector<ManifestFacet> facets,
      uint64_t snapshotShardEpoch, std::set<std::pair<uint64_t, uint64_t>> drop, std::function<void()> check,
      std::function<void(double)> observeFsync, std::vector<TransactionRecord> localParts,
      std::vector<TransactionRecord> publishedParts);
  void excludeUnfinishedParts(Object& object, const RebuildReplay& replay);
  kj::Promise<void> measureRecoveryLoop();
  kj::Promise<void> sweepSegmentCache();
  kj::Promise<std::optional<uint32_t>> replaceRebuiltFiles(const std::string& objectName, RootStorageRef storage,
      std::string staging, std::set<uint32_t>& stagingFacets, const std::map<uint32_t, Facet>& rebuilt);
  enum class RebuildFileStep { WAL_REMOVED, SHM_REMOVED, DATABASE_INSTALLED,
    OBSOLETE_DATABASE_REMOVED, INDEX_OPENED, INDEX_WRITTEN };
  using RebuildFileObserver = std::function<void(RebuildFileStep, uint32_t)>;
  RebuildFileObserver observeRebuildFileStep;  // Test checkpoints within the real file sequence.
  static std::optional<uint32_t> writeFacetIndex(const std::filesystem::path& path,
      const std::vector<ManifestFacet>& facets, const RebuildFileObserver& observe);
  template <typename Function>
  auto runRebuildFileJob(const std::string& objectName, Function work, bool measureInstalledFiles = false);

  Settings settings;
  std::optional<ObjectStore> store;
  kj::Own<DurableRootGuard> rootGuard;
  // The store's configuration, for the clients of worker threads.
  ObjectStoreConfig workerStoreConfig;
  bool persistingSeals = false, cleaningEpoch = false;
  kj::Network& network;
  kj::Timer& timer;
  kj::LowLevelAsyncIoProvider& lowLevel;
  MemberTable membership;
  Catalog catalog;
  std::unique_ptr<data::GrowthAccount> growth;
  Hooks hooks;

  // The epoch the log writes under, and the newest one it was told of, which it is changing to when they differ.
  uint64_t nodeEpoch = 0, registeredEpoch = 0;
  uint64_t nextSeq = 0;             // the node sequence of the next record
  uint64_t sealedSeq = 0;           // every record up to here is in a segment
  uint64_t segmentNumber = 0;
  std::unique_ptr<FileWorker> logWorker;
  std::unique_ptr<FileWorker> ownerWalReader;
  std::unique_ptr<RebuildFileWorkers> rebuildFileWorkers;
  bool epochChanging = false, logWriting = false, logFlushRequested = false;
  bool logAppendFailed = false;     // no more appends after a possibly partial record
  uint64_t appendedSeq = 0, flushedSeq = 0;
  std::vector<LogAppend> pendingLogAppends;
  std::optional<kj::ForkedPromise<void>> epochChange, logDrained;
  kj::Own<kj::PromiseFulfiller<void>> logDrainFulfiller;
  int recoveryFd = -1;
  bool recoveryWriteFailed = false;
  uint64_t recoverySerial = 0, recoveryWriteFailures = 0;
  std::map<uint64_t, RecoveryEpoch> recoveryEpochs;
  std::map<std::string, RecoveryState> recoveryStates;
  std::filesystem::path logPath;
  // The records this node holds: those not yet in a segment (by sequence), and how many bytes they take.
  // A null payload has an indexed, fully appended multipart frame in ownerWalParts.
  std::map<uint64_t, std::shared_ptr<const std::string>> records;
  std::map<std::pair<uint64_t, uint64_t>, OwnerWalPart> ownerWalParts;
  uint64_t ownerWalReads = 0, ownerWalReadBytes = 0, largestOwnerWalRead = 0;
  std::function<void()> ownerTailReadHookForTest;
  // Changes that invalidate a pending normal-seal selection; appends are outside its fixed prefix.
  uint64_t sealSelectionRevision = 0;
  uint64_t multipartSealScanThrough = 0, multipartSealSelectionRevision = 0;
  std::set<uint64_t> multipartSealSelected;
  bool multipartSealActive = false;
  // Dirty hosts select from the existing per-object WAL index. A manifest can
  // cover an object's prefix while another object still pins the node-wide WAL.
  std::set<std::string> multipartSealDirty;
  std::map<std::string, uint64_t> multipartSealPublishedThrough;
  struct MultipartSuccessor {
    // This proof can retire WAL from this ownership epoch and earlier.
    uint64_t sourceOwnership = 0;
    uint64_t checkedRevision = 0, inputRevision = 0;
    // Listing progress survives failed GETs. Only a successful proof check can
    // advance checkedRevision and suppress the next read of this manifest.
    uint64_t listedRevision = 0;
    std::string listingToken;
    uint64_t proofRetryRevision = 0;
    kj::TimePoint proofRetryAt = kj::origin<kj::TimePoint>();
  };
  std::map<std::string, MultipartSuccessor> multipartSuccessors;
  uint64_t multipartProofToken = 0;
  std::string multipartSuccessorCursor;
  struct MultipartSealWork {
    uint64_t positions = 0, metadataDecodes = 0, successorPolls = 0, proofPasses = 0, proofDecodes = 0, proofFailures = 0;
  } multipartSealWork;
  // Keep only references once every segment is uploaded. A partial publication
  // can resume with the same immutable keys after an object-store failure.
  std::optional<MultipartSeal> multipartSeal;
  // A manifest can cover these positions before an earlier, unresolved object
  // lets us retire the node-wide WAL prefix.
  std::set<uint64_t> multipartPublished;
  std::map<uint64_t, LogRecord> parsed;
  // Sequences in `parsed`, ordered within the logical object (including its facets).
  std::map<std::string, std::set<uint64_t>, std::less<>> unsealedByObject;
  void rememberParsedRecord(const LogRecord& record);
  void forgetParsedRecord(uint64_t sequence);
  uint64_t recordBytes = 0, pagedRecordBytes = 0;  // Logical active-epoch bytes and their disk-backed subset.
  // Records confirmed by the peers, and records isolated: never confirmed, never sealed.
  std::set<uint64_t> confirmed;
  std::set<uint64_t> isolated;
  // The records of earlier epochs of this node that no segment covers (read at startup), by epoch.
  // Same order as earlier (node epoch, then node sequence) within each object.
  using EarlierPosition = std::pair<uint64_t, uint64_t>;
  std::map<std::string, std::set<EarlierPosition>, std::less<>> earlierByObject;
  // Only indexed, unsealed predecessor records can have a part descriptor.
  std::map<EarlierPosition, TransactionPart> earlierParts;
  void indexEarlierRecord(EarlierPosition position, const LogRecord& record);
  void unindexEarlierRecord(EarlierPosition position, const LogRecord& record);
  std::map<uint64_t, std::map<uint64_t, LogRecord>> earlier;
  std::map<uint64_t, std::map<uint64_t, LogRecord>> earlierExcluded;
  // Startup's old log has no per-record confirmation marker. It cannot certify
  // a complete answer on behalf of the predecessor process (design (a')).
  std::set<uint64_t> restoredEpochs;
  struct PredecessorLog {
    bool complete = false;
    uint64_t sealedTo = 0, retiredTo = 0, maxSeq = 0;
    bool closed = false;
    std::set<std::string> objects;
    std::map<std::string, uint64_t> objectEpochs;
    std::set<std::pair<std::string, uint32_t>> shards;
    uint32_t sealFailures = 0;
    // Immutable startup observation, including records subsequently published.
    std::set<std::pair<std::string, uint64_t>> startupUnsealed;
    // Publication is tracked per shard, independently of the current batch.
    std::map<std::pair<std::string, uint32_t>, uint64_t> unpublishedShards;
    // The same count per object (a record's objectName: namespace/object id), for tail requests naming it,
    // and per shard the part of unpublishedShards that these per-object counts account for (always all of it in a
    // running node; a request naming an object is answered for the shard when it is not).
    std::map<std::string, uint64_t> unpublishedObjects;
    std::map<std::pair<std::string, uint32_t>, uint64_t> unpublishedTracked;
  };
  std::map<uint64_t, PredecessorLog> predecessorLogs;
  void noteEarlierUnpublished(PredecessorLog& info, const LogRecord& record);
  // Whether a restored epoch still holds a record of one object that no manifest names: its count, its indexed
  // records and its excluded ones (any of them is enough).
  bool restoredObjectPending(const PredecessorLog& info, uint64_t epoch, const std::string& objectName) const;
  std::map<std::string, std::pair<uint64_t, uint32_t>> fencedTailReadAttempts;
  std::map<uint64_t, ManifestSegment> earlierUploads;
  std::map<uint64_t, std::map<std::string, uint32_t>> earlierPublishAttempts;
  std::map<uint64_t, double> earlierRetryAfter;
  uint64_t earlierCursor = 0;
  std::deque<uint64_t> earlierPriority;
  // The objects (namespace/object id) whose earlier-epoch manifest a reseal is writing right now, one entry per
  // write (two data epochs of one object may be written at once).
  std::multiset<std::string> earlierPublishing;
  // The reseal's selection yields after this many bytes of records (tests make it small).
  uint64_t earlierSliceBytes = 256 * 1024;
  // Tests only: deliberately wrong per-object tail decisions, for the negative controls.
  enum class RestoredTailControl : uint8_t { NONE, SHARD_ONLY, IGNORE_PUBLISHING };
  RestoredTailControl restoredTailControlForTest = RestoredTailControl::NONE;
  std::set<std::string> carriedRecoveryObjects;

  // For what may be given back after the log has gone: null from then on.
  const std::shared_ptr<DurableLog*> present = std::make_shared<DurableLog*>(this);
  std::map<std::string, Object> objects;         // objectName -> object
  // A complete remote owner proof freezes every earlier ownership in this
  // process. Keep the boundary even when no object of an epoch is resident.
  std::map<std::pair<std::string, uint32_t>, uint64_t> ownerFenceThrough;
  // Not forgotten when the node's map of the shards drops an entry: what this log refuses as a peer, after it has given
  // a newer owner the tail, may rest on it (raiseFloor). It has one entry for each shard at most, and those of a
  // namespace go with it (forgetNamespaces).
  std::map<std::pair<std::string, uint32_t>, uint64_t> learnedShardEpochs;
  // For a shard that this node holds: the epoch at which it took it, and what it read of the one before.
  struct PredecessorEpoch {
    uint64_t heldEpoch = 0;
    std::shared_ptr<const ObjectResponse> response;
  };
  std::map<std::pair<std::string, uint32_t>, PredecessorEpoch> predecessorEpochs;
  std::function<void(const std::string&, uint32_t, uint64_t)> ownerFenceHook;
  std::function<void(const ObjectIdentity&, uint64_t)> alarmReportedHook;
  std::function<void(const ObjectIdentity&, bool)> objectLocalHook;
  std::function<void(uint64_t)> nodeEpochHook;
  std::function<void(const ObjectIdentity&, std::string_view)> actorResetHook;
  std::function<void(const ObjectIdentity&, uint32_t)> facetDeletedHook;
  uint64_t ownerFenceEvents = 0;
  std::shared_ptr<NodeLease> lease;
  std::function<void(uint64_t epoch)> leaseEnded;
  // The log epoch whose lease was lost (its records are refused), and the pending wake of a WAIT.
  uint64_t leaseLostEpoch = 0, leaseWakeGeneration = 0;
  double leaseWakeAtMs = 0;
  std::string slowFlushForTest;
  std::filesystem::path peerAckGateForTest;
  std::filesystem::path cutChannelForTest;
  uint32_t heldPeerAcksForTest = 0;
  uint64_t threadedHomeOpenSamples = 0, threadedHomeOpenMaxNs = 0;
  uint64_t threadedHomeCheckpointSamples = 0, threadedHomeCheckpointMaxNs = 0;
  uint64_t threadedHomeCheckpointMaxWalBytes = 0;
  RecoveryGate recoveryMetadata{timer, 2, 16, 4};
  RecoveryGate waitingRecoveryPublication{timer, 1, 64, 4};
  uint64_t reusedPredecessorEpochs = 0;
  RecoveryGate tailPages{timer, settings.config.recoverParallelism};
  // Disk-backed inbound RPC replies stage at most one page on this node.
  RecoveryGate ownerTailPages{timer, 1};
  double localTailSliceEndMs = 0;
  std::optional<kj::ForkedPromise<void>> nextLocalTailSlice;
  struct OwnerRead {
    kj::ForkedPromise<OwnerHeartbeat> answer;
    std::shared_ptr<double> settledAtMs;
    double startedMs;
  };
  std::map<std::pair<std::string, uint64_t>, OwnerRead> ownerReads;
  struct EpochRead {
    kj::ForkedPromise<std::shared_ptr<const ObjectResponse>> answer;
    std::shared_ptr<double> freshUntilMs;
  };
  std::map<std::string, EpochRead> recoveryEpochReads;
  std::optional<kj::ForkedPromise<std::shared_ptr<const TailDiscovery>>> recoveryDiscovery;
  std::shared_ptr<const TailDiscovery> lastTailDiscovery;
  double recoveryDiscoveryAtMs = 0;
  bool recoveryDiscovering = false;
  std::optional<kj::ForkedPromise<void>> recoveryWakeTick;
  kj::TimePoint recoveryWakeAt = kj::origin<kj::TimePoint>();
  uint64_t recoveryRound = 0;
  // What each node published of its tenants' Durable Object bytes, and what this node published last.
  std::map<std::string, std::map<std::string, uint64_t>> publishedBytes;  // nodeId -> tenant -> bytes
  double lastUsagePublishMs = 0, lastUsageReadMs = 0;
  uint64_t usagePublishes = 0, usagePublishFailures = 0, usageReads = 0;
  std::map<std::string, Channel> channels;       // processId -> channel
  std::map<std::string, PeerStream> peers;       // nodeId -> stream
  uint64_t nextPeerSession = 0;
  bool stopped = false;
  std::map<uint64_t, InFlight> inFlight;         // nodeSeq -> what waits for its peers
  uint64_t nextStreamId = 0, incomingBytes = 0, pendingPeerAppendBytes = 0;
  uint64_t peerJournalIndexBytes = 0;  // Protected record reservations and retained index entries.
  std::weak_ptr<PeerRecoveryStaging> peerRecoveryStaging;
  std::weak_ptr<PeerTailReplyReservation> peerTailReply;
  static constexpr size_t MAX_PENDING_PEER_APPEND_CALLS = 4096;
  static constexpr size_t MAX_PENDING_PEER_APPEND_CALLS_PER_OWNER = MAX_PENDING_PEER_APPEND_CALLS / 4;
  size_t pendingPeerAppendCalls = 0;
  std::map<std::string, size_t, std::less<>> pendingPeerAppendCallsByOwner;
  std::map<uint64_t, PeerBuffer> incoming;       // streamId -> what this node buffers as a peer
  // Healing pins this logical object's manifest revision. Existing local
  // background writes finish first; new ones keep their records for resealing.
  struct ManifestGate {
    uint32_t writers = 0, healers = 0;
    std::vector<kj::Own<kj::PromiseFulfiller<void>>> drained;
  };
  std::map<std::pair<std::string, std::string>, ManifestGate> manifestGates;
  bool healingManifest(const Object& object) const;

  // What the guards of the coroutines in `rebuilding` use must outlive them.
  std::set<std::shared_ptr<double>> recoveryLoopObservers;
  uint32_t activeRebuilds = 0;
  uint32_t activeBackgroundRebuilds = 0;
  size_t rebuildMetadataLimit = REBUILD_METADATA_LIMIT;
  size_t rebuildMetadataBytes = 0, peakRebuildMetadataBytes = 0, backgroundRebuildMetadataBytes = 0;
  uint64_t rebuildMetadataRefusals = 0;
  std::map<std::string, RebuildRun*> rebuildRuns;
  bool nextBackgroundRebuild = true;
  uint64_t foregroundRebuilds = 0, backgroundRebuilds = 0;
  uint64_t rebuildPromotions = 0, rebuildWaitSerial = 0;
  struct RebuildWaiter {
    kj::Own<kj::PromiseFulfiller<void>> ready;
    RebuildRun* run = nullptr;  // Valid while ready has a waiting observer.
    std::string objectName;uint64_t ticket = 0;
  };
  // KJ exposes the observer check isWaiting() through a non-const interface.
  mutable std::list<RebuildWaiter> rebuildWaiters, backgroundRebuildWaiters;
  struct QueuedRebuild { bool background;uint64_t ticket;std::list<RebuildWaiter>::iterator row; };
  std::map<std::string, QueuedRebuild> queuedRebuildIndex;

  // The promises' cancellation callbacks use the gate and settled maps: both
  // must outlive the last pending operation during process shutdown.
  std::map<std::string, kj::ForkedPromise<void>> pendingRebuildFiles;
  std::set<std::string> settledRebuilds;
  std::map<std::string, kj::ForkedPromise<void>> rebuilding;
  std::map<std::string, std::unique_ptr<kj::Canceler>> rebuildCancelers;

  // Counters for the state endpoint.
  uint64_t confirmations = 0, confirmFailures = 0, refusals = 0, isolations = 0, segments = 0, segmentBytes = 0;
  uint64_t uploads = 0, uploadFailures = 0, manifestWrites = 0, manifestConflicts = 0, manifestFailures = 0;
  uint64_t snapshots = 0, snapshotFailures = 0, snapshotBytesWritten = 0, checkpoints = 0, checkpointAsks = 0;
  uint64_t rebuilds = 0, rebuildFailures = 0, repairs = 0, filesDropped = 0, peerSwitches = 0, tailFetches = 0;
  uint64_t recordsTaken = 0, framesTaken = 0, bytesTaken = 0, overLimitAnswers = 0, recoverTimeouts = 0;
  uint64_t tailRecoveryBounded = 0, ownerSilentRecoveries = 0, lateTailRecords = 0;
  // Records refused by the lease, confirmations that waited for a heartbeat in flight, epochs whose lease was
  // lost here; cuts held back because a silent previous owner's heartbeat was still live or could not be judged.
  uint64_t leaseRefusals = 0, leaseWaits = 0, leaseLosses = 0;
  uint64_t cutsHeldOwnerLive = 0, cutsHeldOwnerUnknown = 0, ownerHeartbeatReads = 0;
  uint64_t transferredTailRecords = 0, unaccountedTailRecords = 0, unaccountedTailBytes = 0;
  uint64_t restoredUnaccountedRecords = 0, restoredUnaccountedBytes = 0;
  uint64_t restoredEmptyAnswers = 0, restoredLogUnavailableAnswers = 0, localLogEmptyClosures = 0;
  uint64_t restoredObjectAnswers = 0, earlierSegmentBuilds = 0, earlierManifests = 0;
  uint64_t ownerLogUnavailableRecoveries = 0;
  uint64_t objectFailures = 0;
  uint64_t tailAnswers = 0, tailRefusals = 0, fencedRecords = 0, bufferRefusals = 0, recordLimitRefusals = 0;
  uint64_t peerFenceChecks = 0, peerFenceRaises = 0, peerFenceUnverified = 0, fullRetriesSent = 0;
  uint64_t fencedShardChecks = 0, fencedShardsLost = 0;
  uint64_t walCutBacks = 0, walCutBackFailures = 0, positionMismatches = 0, manifestFences = 0, replayStops = 0, diskUsedBytes = 0;
  uint64_t positionWrites = 0, quotaRefusals = 0;
  std::optional<double> sealDrainDeadlineMs;
  bool sealing = false, noPeerWarned = false;
  bool sealingForRecovery = false;
  uint32_t recoveryPublishWaiters = 0;
  kj::Canceler uploadRetryCanceler;
  double confirmMsTotal = 0, lastSegmentAtMs = 0, lastUploadAtMs = 0, lastRebuildMs = 0;
  double lastRebuildLoopDelayMs = 0;
  bool measuringRecovery = false;
  std::vector<double> confirmSamples;
  std::string lastUploadError, lastManifestError, lastRebuildError, startupNote;
  bool diskTrusted = true;
  bool sameBootCache = false;
  std::string previousCacheBootId;
  std::optional<std::string> cacheMarkerBootOverride;
  bool startupAttempted = false, startupReady = false, startupMarkerRead = false, startupInitializing = false;
  bool recoveryReadIncomplete = false;
  uint64_t startupMarkerFailures = 0;
  uint64_t startupCleanupFailures = 0;
  uint64_t startupHistoryRecords = 0, startupFencedRecords = 0, startupAdoptRecords = 0, startupReadFallbackRecords = 0;
  uint64_t startupSegmentReads = 0, startupOldManifestReads = 0;
  double startupClassificationMs = 0;
  double startupLogReadMs = 0;
  uint64_t startupLogPeakRssBytes = 0, startupPeakRssBytes = 0;
  double startupRetryAfterMs = 0;
  uint64_t diskLimitBytes = 0;
  uint64_t coldFilesSkippedLive = 0;
  double lastColdFilesSkippedLogMs = 0;
  // The segments this node's rebuilds read, decoded once each (node/recovery-history.h): after `store`, before
  // `tasks`, so that it goes before the store and after the tasks that use it.
  std::unique_ptr<SegmentDecodeCache> segmentCache;
  bool sweepingSegments = false;
  kj::TaskSet tasks{*this};
};

}  // namespace coworkerd
