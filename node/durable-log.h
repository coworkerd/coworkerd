#pragma once

#include "config.h"
#include "coworkerd.capnp.h"
#include "deployment.h"
#include "membership.h"
#include "object-store.h"
#include "recovery-gate.h"
#include "root-objects.h"
#include "tenants.h"

#include <kj/debug.h>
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
struct PartnerPosition;
struct IdleClose;
struct ReplayJob;
struct ReplayReply;
struct OwnerFileJob;
struct OwnerFileReply;
struct OwnerInventory;
class NodeUploadBudget;
struct OwnerIndexJob;
struct OwnerIndexReply;
struct SessionStart;
struct DepartureInventory;
enum class DeletionBasis;
}
class DurableRootGuard;

namespace data { struct PartnerQueue; class LocalPartner; class WriterHost; class GrowthAccount; }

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
    // optional: a standalone log writes to standard output. The port must forward lines.
    std::function<void(std::string line)> line;
    // optional: a standalone log has no writer inventory. The port supplies it even when empty.

    void requireComplete() const {
      KJ_REQUIRE(bool(line), "missing DurableLog::Hooks.line");
    }
  };
  DurableLog(Settings settings, const ObjectStoreConfig& store, kj::Network& network, kj::Timer& timer,
      kj::LowLevelAsyncIoProvider& lowLevel, MemberTable membership, Hooks hooks);
  ~DurableLog() noexcept(false);

  // The members as the node knows them now. A pass that waits for something must not keep a reference into the old ones.
  void setMembers(MemberTable members);
  bool compactionAllowed();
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
  // The same owner scan for a later registration of this daemon, queued
  // behind every file job the earlier registration admitted.
  kj::Promise<std::shared_ptr<const data::OwnerInventory>> rescanOwners();
  bool holdsDataEpoch(uint64_t epoch) const;
  // Enough to go on with what the node has under the epoch (NodeLease::mine()).
  bool keepsDataEpoch(uint64_t epoch) const;
  data::PartnerQueue partnerQueue();
  void reportPartnerSettlement(const data::PartnerPosition&, uint64_t first, const char* proof,
      bool conflict, const std::string& directory = {});
  kj::Promise<std::shared_ptr<const data::OwnerFileReply>> ownerFiles(std::shared_ptr<const data::OwnerFileJob>);
  kj::Promise<std::shared_ptr<const data::OwnerIndexReply>> ownerIndex(std::shared_ptr<const data::OwnerIndexJob>);
  kj::Promise<data::DepartureInventory> departureInventory(data::SessionStart);
  kj::Promise<void> reclaimOwners(data::SessionStart, std::string, data::DeletionBasis,
      std::shared_ptr<data::NodeUploadBudget> uploads = {});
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
  // The database files of all namespaces or of one. Only while no object of
  // them is open here.
  void dropDatabases(const std::optional<std::string>& namespaceId = {});
  // This node or a partner could not store a write for lack of room.
  void reportFullDisk(const std::string& node);
  // Writes are refused until more of what this node has written is in the bucket.
  void reportUploadsBehind(uint64_t bytes);

private:
  // What this node's own objects of the tenant hold.
  uint64_t tenantBytesHere(const std::string& tenant) const;

  void taskFailed(kj::Exception&& error) override;
  void recordConfirmations(uint64_t commits, double elapsedMs);
  void log(const std::string& event, const std::string& fields) const;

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
  kj::Promise<void> dropReplaced();
  uint32_t peerCount() const;
  void fenceOwner(const std::string& namespaceId, uint32_t shard, uint64_t through,
      const std::string& reason, bool notifyShard);

  // ---- Durable Object storage per tenant ----
  kj::Promise<void> usageLoop();
  kj::Own<kj::PromiseFulfiller<void>> usageWake;
  kj::Promise<void> publishUsage(bool afterRelease);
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
  struct CompactionWait {
    std::string reason;
    bool older = false;
  };
  CompactionWait compactionWait(double now) const;
  enum class CompactionNotice { OPEN, GRACE, LIST, OLDER };
  CompactionNotice compactionNotice = CompactionNotice::OPEN;
  std::optional<kj::TimePoint> olderOwnerUntil;
  void warnCompaction(const CompactionWait& wait);
  void resumeCompaction();
  kj::Promise<void> repeatCompactionWarning();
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
  std::function<void(const std::string&, uint32_t, uint64_t)> ownerFenceHook;
  std::function<void(const ObjectIdentity&, uint64_t)> alarmReportedHook;
  std::function<void(const ObjectIdentity&, bool)> objectLocalHook;
  std::function<void(uint64_t)> nodeEpochHook;
  std::function<void(const ObjectIdentity&, std::string_view)> actorResetHook;
  std::function<void(const ObjectIdentity&, uint32_t)> facetDeletedHook;
  uint64_t ownerFenceEvents = 0;
  struct {
    uint64_t original = 0, cut = 0, snapshot = 0, merge = 0, conflicts = 0;
  } partnerSettlements;
  std::shared_ptr<NodeLease> lease;
  std::function<void(uint64_t epoch)> leaseEnded;
  uint64_t leaseLostEpoch = 0;
  std::filesystem::path peerAckGateForTest;
  uint32_t heldPeerAcksForTest = 0;
  uint64_t threadedHomeOpenSamples = 0, threadedHomeOpenMaxNs = 0;
  uint64_t threadedHomeCheckpointSamples = 0, threadedHomeCheckpointMaxNs = 0;
  uint64_t threadedHomeCheckpointMaxWalBytes = 0;
  // What each node published of its tenants' Durable Object bytes, and what this node published last.
  std::map<std::string, std::map<std::string, uint64_t>> publishedBytes;  // nodeId -> tenant -> bytes
  double lastUsagePublishMs = 0, lastUsageReadMs = 0;
  uint64_t usagePublishes = 0, usagePublishFailures = 0, usageReads = 0;
  uint64_t releasePublishes = 0;
  bool stopped = false;
  std::set<std::string> pendingRebuildFiles;

  // Counters for the state endpoint.
  uint64_t confirmations = 0, confirmFailures = 0, recordLimitRefusals = 0;
  uint64_t checkpoints = 0, rootInstalls = 0;
  uint64_t recordsTaken = 0, framesTaken = 0, bytesTaken = 0;
  uint64_t objectFailures = 0, quotaRefusals = 0, leaseLosses = 0;
  uint64_t filesDropped = 0;
  // At most one line a minute for each subject. It carries the number of those
  // that were left out before it.
  void logRarely(const std::string& event, const std::string& subject, std::function<std::string()> fields);
  struct Repeated {
    std::optional<kj::TimePoint> logged;
    uint64_t more = 0;
  };
  std::map<std::pair<std::string, std::string>, Repeated> repeated;
  double confirmMsTotal = 0;
  std::vector<double> confirmSamples;
  std::shared_ptr<std::atomic<bool>> dropping = std::make_shared<std::atomic<bool>>(false);  // set: leave the rest
  bool startupReady = false, startupInitializing = false;
  uint64_t startupPeakRssBytes = 0;
  kj::Promise<void> compactionReminder = nullptr;
  kj::TaskSet tasks{*this};
};

}  // namespace coworkerd
