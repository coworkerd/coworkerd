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

// WAL validation and transaction boundary tests share the replay record types.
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

class DurableLog final: private kj::TaskSet::ErrorHandler {
public:
  struct Settings {
    std::string nodeId, instance;
    std::filesystem::path stackDirectory;
    DurableLogConfig config;
    bool objectStore = true;
    uint32_t peerTimeoutMs = 2000;
  };
  struct Hooks {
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
  // The accepted bucket identity fences access when the root changes.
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
  // Retain the highest epoch observed by the shard authority.
  void shardEpochLearned(const std::string& namespaceId, uint32_t shard, uint64_t shardEpoch,
      std::shared_ptr<const ObjectResponse> predecessor = {});
  // Called with every epoch this node's records carry from then on.
  void setNodeEpochHook(std::function<void(uint64_t nodeEpoch)> hook) { nodeEpochHook = std::move(hook); }
  void setOwnerFenceHook(std::function<void(const std::string&, uint32_t, uint64_t)> hook) {
    ownerFenceHook = std::move(hook);
  }
  // The registered writer and the file worker judge this same lease.
  void setLease(std::shared_ptr<NodeLease> nodeLease, std::function<void(uint64_t epoch)> ended) {
    lease = std::move(nodeLease);
    leaseEnded = std::move(ended);
  }
  // Notify CONTROL once when a settled heartbeat proves loss of the current epoch.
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
  // Stop admission and drain the serialized journal worker.
  // The port bounds its own wait. Timing out never cancels this work.
  kj::Promise<void> stop();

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
  // The process needs a fresh, verified installation before dispatch.
    bool notReady = false;
  };
  // Whether the node is still registered with `epoch`, as far as the log was told.
  bool registeredAt(uint64_t epoch) const { return !enabled() || registeredEpoch == epoch; }
  static uint64_t recordLimitBytes(const DurableLogConfig& config);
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

  void taskFailed(kj::Exception&& error) override;
  void recordConfirmations(uint64_t commits, double elapsedMs);
  void log(const std::string& event, const std::string& fields) const;
  kj::Promise<std::vector<std::filesystem::path>> objectDirectories(std::error_code& code);
  // Only a matching kernel boot permits local cache reuse.
  std::string bootId() const;
  bool readCacheMarker(std::string& previousBoot, std::string& reason);
  bool writeCacheMarker(const std::string& boot);

  friend class data::LocalPartner;
  friend class data::WriterHost;
  kj::Promise<void> prepareWriterImage(std::shared_ptr<const data::WriterOpening> opening,
      std::weak_ptr<const data::IdleClose> idle = {});
  friend struct DurableLogChannelTest;
  // A complete proof of a newer owner has ended this epoch of the shard here.
  bool ownerFenced(const std::string& namespaceId, uint32_t shard, uint64_t epoch) const;
  class FileWorker;
  class RebuildFileWorkers;
  kj::Promise<void> rotateNodeEpoch(uint64_t epoch);
  kj::Promise<void> watchWriterCutForTest();
  kj::Promise<void> sampleDiskUsage();
  kj::Promise<void> diskUsageLoop();
  uint32_t peerCount() const;
  uint64_t knownEpoch(const std::string& namespaceId, uint32_t shard) const;
  void fenceOwner(const std::string& namespaceId, uint32_t shard, uint64_t through,
      const std::string& reason, bool notifyShard);
  kj::Promise<void> forgetNamespaces(std::shared_ptr<const DeploymentState::NamespaceOwners> before);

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
  kj::Network& network;
  kj::Timer& timer;
  kj::LowLevelAsyncIoProvider& lowLevel;
  MemberTable membership;
  Catalog catalog;
  std::unique_ptr<data::GrowthAccount> growth;
  Hooks hooks;

  // The epoch the log writes under, and the newest one it was told of, which it is changing to when they differ.
  uint64_t nodeEpoch = 0, registeredEpoch = 0;
  std::unique_ptr<FileWorker> logWorker;
  std::unique_ptr<RebuildFileWorkers> rebuildFileWorkers;
  bool epochChanging = false;
  std::optional<kj::ForkedPromise<void>> epochChange;

  // A complete remote owner proof freezes every earlier ownership in this
  // process. Keep the boundary even when no object of an epoch is resident.
  std::map<std::pair<std::string, uint32_t>, uint64_t> ownerFenceThrough;
  // Retain the highest observed epoch per shard until the namespace goes away.
  std::map<std::pair<std::string, uint32_t>, uint64_t> learnedShardEpochs;
  std::function<void(const std::string&, uint32_t, uint64_t)> ownerFenceHook;
  std::function<void(const ObjectIdentity&, uint64_t)> alarmReportedHook;
  std::function<void(const ObjectIdentity&, bool)> objectLocalHook;
  std::function<void(uint64_t)> nodeEpochHook;
  std::function<void(const ObjectIdentity&, std::string_view)> actorResetHook;
  std::function<void(const ObjectIdentity&, uint32_t)> facetDeletedHook;
  uint64_t ownerFenceEvents = 0;
  std::shared_ptr<NodeLease> lease;
  std::function<void(uint64_t epoch)> leaseEnded;
  uint64_t leaseLostEpoch = 0;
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
  bool stopped = false;
  std::set<std::string> pendingRebuildFiles;

  // Counters for the state endpoint.
  uint64_t confirmations = 0, confirmFailures = 0, recordLimitRefusals = 0;
  uint64_t checkpoints = 0, rootInstalls = 0;
  uint64_t recordsTaken = 0, framesTaken = 0, bytesTaken = 0;
  uint64_t objectFailures = 0, quotaRefusals = 0, leaseLosses = 0;
  uint64_t diskUsedBytes = 0, filesDropped = 0;
  double confirmMsTotal = 0;
  std::vector<double> confirmSamples;
  std::string startupNote;
  bool diskTrusted = true;
  bool startupReady = false, startupInitializing = false;
  uint64_t startupMarkerFailures = 0;
  uint64_t startupCleanupFailures = 0;
  uint64_t startupPeakRssBytes = 0;
  uint64_t diskLimitBytes = 0;
  kj::TaskSet tasks{*this};
};

}  // namespace coworkerd
