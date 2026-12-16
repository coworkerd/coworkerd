#pragma once

#include "config.h"
#include "coworkerd.capnp.h"
#include "deployment.h"
#include "membership.h"
#include "object-store.h"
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

// The log loop owns local files, process channels and partner sessions.
// Registered writers confirm through data::OwnerStream and publish per-database
// LTX history. See docs/cluster-state.md sections 11 and 12.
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

namespace data { struct PartnerQueue; class LocalPartner; class WriterHost; class GrowthAccount; }
struct TransactionPart {
  uint64_t firstSequence;  // owner sequence of part zero in this source epoch, object and facet
  uint32_t number;         // zero-based within the transaction
  bool final;
  bool operator==(const TransactionPart&) const = default;
};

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

// encodeLogRecord(record).size(), without encoding the record.
uint64_t encodedLogRecordSize(const LogRecord& record);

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
class DurableLog final: private kj::TaskSet::ErrorHandler {
public:
  // Local record-stream fixture. Network sessions are owned by data::NodeSessions.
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
    uint32_t peerTimeoutMs = 2000;
  };
  struct Hooks {
    std::function<kj::Promise<kj::Own<PeerSink>>(std::string nodeId, uint64_t ownerEpoch, uint64_t firstSeq)> openStream;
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
  // Establish local disk and log state before admission.
  kj::Promise<void> start();
  // Start background work on the log loop.
  kj::Promise<void> run();
  // Stop admission and complete outstanding writes before syncing retained logs.
  // The port bounds its own wait. Timing out never cancels this work.
  kj::Promise<void> stop();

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
  // Whether the node is still registered with `epoch`, as far as the log was told.
  bool registeredAt(uint64_t epoch) const { return !enabled() || registeredEpoch == epoch; }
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

  // The registered receiver waits here after a durable partner append.
  bool peerAckGateClosedForTest() const;
  kj::Promise<void> waitForPeerAckGateForTest();
  static constexpr uint32_t FULL_RETRY_FIRST_MS = 100, FULL_RETRIES = 5;
  // A check of a shard epoch that failed is read again in the background, OWNER_REREAD_MS doubled each time, at
  // most this many times, while the epoch is still not known.
  static constexpr double OWNER_REREAD_MS = 1000;
  static constexpr uint32_t FENCE_REREADS = 5;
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

private:
  bool namespaceRegistered(const std::string& namespaceId) const;
  // What this node's own objects of the tenant hold.
  uint64_t tenantBytesHere(const std::string& tenant) const;
  // Recheck an owner epoch after a fenced refusal.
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
    std::vector<std::pair<uint64_t, uint64_t>> isolatedRecords;
    uint64_t ownershipLossGeneration = 0;  // Distinguishes a new transition to GONE after reopening.
    uint64_t bytes = 0;            // the databases together, as the last checkpoint reported
    bool overLimit = false;
    double lastAccessMs = 0, lastCheckpointAskMs = 0;
    double checkpointDueMs = 0;
    uint64_t cachedDiskBytes = 0;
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
    uint64_t repairs = 0;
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
  void taskFailed(kj::Exception&& error) override;
  void recordConfirmations(uint64_t commits, double elapsedMs);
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
  std::optional<std::string> cutBackWal(const Object& object, uint32_t facetId, uint32_t salt1, uint32_t salt2, uint32_t pageSize,
      uint32_t lastFrame);

  // ---- the channel to a durable process ----
  friend class data::LocalPartner;
  friend class data::WriterHost;
  kj::Promise<void> prepareWriterImage(std::shared_ptr<const data::WriterOpening> opening,
      std::weak_ptr<const data::IdleClose> idle = {});
  friend struct DurableLogChannelTest;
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

  void isolate(const std::string& objectKey, uint64_t fromSeq, const std::string& reason);
  void isolateRecords(const std::vector<uint64_t>& dropped, const std::string& key, const std::string& reason);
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
  // OWNER_REREAD_MS and retried in the background.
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

  void markObjectGone(Object& object);
  kj::Promise<void> housekeeping();
  kj::Promise<void> forgetNamespaces(std::shared_ptr<const DeploymentState::NamespaceOwners> before);
  void scheduleIdleCheckpoint(Object& object);
  kj::Promise<void> checkpointIdleObjects(double now);
  // Append and synchronize seal markers in predecessor logs.
  kj::Promise<void> cleanupClosedEpoch();
  kj::Promise<void> dropColdFiles();
  void accountCacheSize(Object& object);
  std::set<std::pair<double, std::string>> idleCheckpoints;
  std::set<std::string> dirtyCacheSizes;
  uint64_t cachedObjectDiskBytes = 0;
  double nextDiskReconciliationMs = 0;
  bool scanningColdFiles = false;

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
  template <typename Function>
  auto runRebuildFileJob(const std::string& objectName, Function work);

  Settings settings;
  std::optional<ObjectStore> store;
  kj::Own<DurableRootGuard> rootGuard;
  // The store's configuration, for the clients of worker threads.
  ObjectStoreConfig workerStoreConfig;
  bool cleaningEpoch = false;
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
    uint64_t sealedTo = 0, maxSeq = 0;
    bool closed = false;
    std::set<std::string> objects;
    std::map<std::string, uint64_t> objectEpochs;
    std::set<std::pair<std::string, uint32_t>> shards;
    // Immutable startup observation, including records subsequently published.
    std::set<std::pair<std::string, uint64_t>> startupUnsealed;
    // Publication is tracked per shard, independently of the current batch.
    std::map<std::pair<std::string, uint32_t>, uint64_t> unpublishedShards;
  };
  std::map<uint64_t, PredecessorLog> predecessorLogs;
  void noteEarlierUnpublished(PredecessorLog& info, const LogRecord& record);
  std::set<std::string> carriedRecoveryObjects;

  // For what may be given back after the log has gone: null from then on.
  const std::shared_ptr<DurableLog*> present = std::make_shared<DurableLog*>(this);
  std::map<std::string, Object> objects;         // objectName -> object
  // A complete remote owner proof freezes every earlier ownership in this
  // process. Keep the boundary even when no object of an epoch is resident.
  std::map<std::pair<std::string, uint32_t>, uint64_t> ownerFenceThrough;
  // Retain the highest observed epoch per shard until the namespace goes away.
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
  // What each node published of its tenants' Durable Object bytes, and what this node published last.
  std::map<std::string, std::map<std::string, uint64_t>> publishedBytes;  // nodeId -> tenant -> bytes
  double lastUsagePublishMs = 0, lastUsageReadMs = 0;
  uint64_t usagePublishes = 0, usagePublishFailures = 0, usageReads = 0;
  std::map<std::string, Channel> channels;       // processId -> channel
  std::map<std::string, PeerStream> peers;       // nodeId -> stream
  uint64_t nextPeerSession = 0;
  bool stopped = false;
  std::map<uint64_t, InFlight> inFlight;         // nodeSeq -> what waits for its peers
  std::set<std::string> pendingRebuildFiles;

  // Counters for the state endpoint.
  uint64_t confirmations = 0, confirmFailures = 0, refusals = 0, isolations = 0;
  uint64_t checkpoints = 0, checkpointAsks = 0, rootInstalls = 0;
  uint64_t repairs = 0, filesDropped = 0, peerSwitches = 0;
  uint64_t recordsTaken = 0, framesTaken = 0, bytesTaken = 0, overLimitAnswers = 0;
  uint64_t leaseRefusals = 0, leaseWaits = 0, leaseLosses = 0;
  uint64_t restoredUnaccountedRecords = 0, restoredUnaccountedBytes = 0;
  uint64_t objectFailures = 0;
  uint64_t fencedRecords = 0, recordLimitRefusals = 0;
  uint64_t peerFenceChecks = 0, peerFenceRaises = 0, peerFenceUnverified = 0, fullRetriesSent = 0;
  uint64_t fencedShardChecks = 0, fencedShardsLost = 0;
  uint64_t walCutBacks = 0, walCutBackFailures = 0, positionMismatches = 0, diskUsedBytes = 0;
  uint64_t positionWrites = 0, quotaRefusals = 0;
  bool noPeerWarned = false;
  double confirmMsTotal = 0;
  std::vector<double> confirmSamples;
  std::string startupNote;
  bool diskTrusted = true;
  bool sameBootCache = false;
  std::string previousCacheBootId;
  std::optional<std::string> cacheMarkerBootOverride;
  bool startupAttempted = false, startupReady = false, startupMarkerRead = false, startupInitializing = false;
  bool recoveryReadIncomplete = false;
  uint64_t startupMarkerFailures = 0;
  uint64_t startupCleanupFailures = 0;
  double startupLogReadMs = 0;
  uint64_t startupLogPeakRssBytes = 0, startupPeakRssBytes = 0;
  double startupRetryAfterMs = 0;
  uint64_t diskLimitBytes = 0;
  uint64_t coldFilesSkippedLive = 0;
  double lastColdFilesSkippedLogMs = 0;
  kj::TaskSet tasks{*this};
};

}  // namespace coworkerd
