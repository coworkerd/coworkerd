#pragma once

#include "alarm-discovery.h"
#include "alarm-publication.h"
#include "durable-log.h"

#include <array>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

namespace coworkerd {

// ---- Alarms ----
//   do/<ns>/shards/<s>/alarms/<objectId>   a hint: the next alarm of that object, so the node that takes the shard
//                                          over knows which objects to wake. The time itself is in the object's own
//                                          database (SQLite's _cf_METADATA), replicated and recovered with it, so
//                                          this object is only ever a hint -- it is never read for correctness.

// One database's alarm, as the durable process reports it.
struct DurableAlarm {
  std::string namespaceId, objectId, tenant;
  uint32_t shard = 0, facetId = 0;
  uint64_t dataEpoch = 0, shardEpoch = 0, atUnixMs = 0;
  // How many times the handler has already been tried, for alarmInfo.retryCount.
  uint32_t retryCount = 0;
  uint64_t fireToken = 0;
  bool clear = false;
};
// What firing one came to. FIRED: the handler ran and the object cleared its own alarm. NOT_DUE: the object's own
// database holds another time (`atUnixMs`), which is the truth. FAILED: the handler threw or the Worker's code cannot
// be loaded, so it is tried again with Cloudflare's backoff. UNAVAILABLE: the object could not be reached at all (this
// node no longer owns the shard, the store is down), so nothing is counted against the retry limit. DEFERRED is
// ordinary admission capacity, rechecked through a destination gate without changing retry state. STOP requests a
// conditional clear.
enum class AlarmOutcome : uint8_t { FIRED, NOT_DUE, FAILED, UNAVAILABLE, DEFERRED, DELETED, NAMESPACE_WAIT, REBUILDING, CLEARED, STOP };
struct AlarmResult {
  AlarmOutcome outcome = AlarmOutcome::FIRED;
  uint64_t atUnixMs = 0;
  std::string reason;
  std::string capacityKey;
  double capacityObservedMs = 0;
  kj::Maybe<kj::Promise<void>> resume = kj::none;
};
struct AlarmNamespace {
  enum class Status { ACTIVE, UNKNOWN, PAUSED, DELETED };
  Status status = Status::ACTIVE;
  std::string tenant;
};

// The alarms of the objects whose shards this node holds: when each is due, which are fired now, their retries, and
// their hints in the object store. The node's log reports what the objects' databases hold (node/durable-log.h).
class AlarmSchedule final: private kj::TaskSet::ErrorHandler {
public:
  using ObjectIdentity = DurableLog::ObjectIdentity;
  struct Settings {
    std::string nodeId;
    std::filesystem::path stackDirectory;
    DurableLogConfig config;
    bool objectStore = true;
  };
  // `knownShardEpoch` is this node's view of who owns a shard (0: it does not know).
  struct Hooks {
    std::function<uint64_t(const std::string& namespaceId, uint32_t shard)> knownShardEpoch;
    // Runs one object's alarm handler as an event of its Worker (its CPU topped up, its lease renewed, its lines
    // kept): the firing of an alarm is a request to the object like any other, so only the node can do it.
    std::function<kj::Promise<AlarmResult>(DurableAlarm alarm)> fireAlarm;
  };
  AlarmSchedule(Settings settings, const ObjectStoreConfig& store, kj::Network& network, kj::Timer& timer,
      const MembershipView& membership, Hooks hooks);
  ~AlarmSchedule() noexcept(false);

  void setAlarmHook(std::function<kj::Promise<AlarmResult>(DurableAlarm alarm)> hook) {
    hooks.fireAlarm = std::move(hook);
  }
  void setAlarmTakeoverHook(AlarmDiscovery::Take take, AlarmDiscovery::Tenant tenant, AlarmDiscovery::Rank rank, AlarmDiscovery::Valid valid, AlarmDiscovery::Held held) {
    alarmTake = std::move(take);alarmTenant = std::move(tenant);alarmRank = std::move(rank);alarmValid = std::move(valid);alarmHeld = std::move(held);
  }
  void setAlarmSchedulingHooks(std::function<AlarmNamespace(const std::string&)> ns,
      std::function<std::string(const DurableAlarm&)> destination) {
    alarmNamespace = std::move(ns);alarmDestination = std::move(destination);
  }
  void alarmCapacityAvailable(const std::string& destination);

  // This node has taken the shard: the alarm hints of its objects are read, so the alarms the node before it had
  // scheduled go on being fired here. Each one is checked against the object's own database when it fires.
  void shardTaken(const std::string& namespaceId, uint32_t shard, uint64_t shardEpoch, const std::string& tenant);
  using Discover = std::function<kj::Promise<void>(uint32_t concurrency)>;
  using Scan = std::function<kj::Promise<void>(std::string, uint32_t, uint64_t)>;
  void useRegisteredAlarms(Discover discover, Scan scan);
  void requestDiscovery() { discoveryRequested = true; }
  void adoptHint(const std::string& ns, const std::string& object, uint32_t shard, uint64_t epoch,
      const std::string& tenant, uint64_t at);
  // An object's durable process has reported the alarm its database holds (0: none). The word may come when the shard
  // has left this node already; its alarms are then the next owner's.
  void alarmReported(const ObjectIdentity& object, uint32_t facetId, uint64_t atUnixMs);
  // Whether the object's files on this node are ready. An alarm of an object that has to be rebuilt first waits for one
  // of the few places that such alarms have.
  void objectLocal(const ObjectIdentity& object, bool local);
  // The node's log writes under this epoch from here on.
  void setNodeEpoch(uint64_t epoch);
  bool alarmFireIsCurrent(const DurableAlarm& alarm) const;
  // The object whose alarm is being fired is about to be opened here at this data epoch, which a hint does not name.
  void alarmOpening(const ObjectIdentity& identity);
  // The shard is this node's no longer: its alarms are no longer fired here. Returns how many there were.
  uint32_t shardGone(const std::string& namespaceId, uint32_t shard);

  // Called once the log has read what is on this node.
  kj::Promise<void> run();
  // The node gives up its shards: nothing is fired or published any more.
  void stop() { stopped = true; }

  // The "alarms" object of the state endpoint's "durableLog" section, and the sizes of the two tables.
  std::string json() const;
  size_t reportedCount() const { return reportedAlarms.size(); }
  size_t scheduledCount() const { return alarms.size(); }

private:
  friend struct DurableLogChannelTest;
  // One alarm this node has to fire, with its retries. Cloudflare's backoff: the first retry two seconds later,
  // doubling, a quarter of jitter, and once the counted retries run out the delay doubles to about seventeen
  // minutes. The time itself is the object's; this is only the schedule.
  struct AlarmState {
    std::string objectName, namespaceId, objectId, tenant;
    uint32_t shard = 0, facetId = 0;
    uint64_t dataEpoch = 0, shardEpoch = 0, atUnixMs = 0;
    double notBeforeMs = 0;   // monotonic: a retry waits for it
    uint32_t retries = 0;
    bool firing = false;
    bool clearing = false;
    // Read from the hint in the store rather than reported by the object: the object's own database decides when it
    // is opened, and a hint that turns out to be stale is dropped.
    bool fromHint = false;
    bool local = false;       // what objectLocal() said last
    bool indexed = false;
    bool retryIndexed = false, dueObserved = false, namespaceWaiting = false;
    bool preparationWaiting = false, rebuildWaiting = false;
    uint64_t wakeUnixMs = 0, fireToken = 0;
    std::string destination;
  };

  void writeAlarmHint(std::string namespaceId, std::string objectId, uint32_t shard, uint64_t atUnixMs,
      uint32_t facetId, uint64_t shardEpoch, std::string tenant);
  kj::Promise<void> readAlarmHints(std::string namespaceId, uint32_t shard, uint64_t shardEpoch, std::string tenant);
  kj::Promise<void> alarmLoop();
  kj::Promise<void> fireAlarm(std::string key, uint64_t token);
  void unindexAlarm(const std::string&, AlarmState&);
  void indexAlarm(const std::string&, AlarmState&);
  void discardEarlierAlarm(const std::string& key, uint64_t epoch);
  bool eraseAlarm(const std::string&);
  using AlarmBucketKey = std::pair<std::string, std::string>; // tenant, durable process
  void refreshAlarmBucket(const AlarmBucketKey&);
  void suspendAlarmBucket(const AlarmBucketKey&);
  void armAlarmTimer(double atMs);
  void probeAlarmNamespace(const std::string&);
  void closeAlarmCapacity(const std::string&, double observedMs);
  void openAlarmCapacity(const std::string&);
  void wakeAlarmPreparations();
  bool alarmLocallyReady(const AlarmState&) const;
  kj::Promise<void> alarmRebuilt(std::string key, uint64_t token, kj::Promise<void>);
  void pumpAlarmFires();
  double alarmMonotonicMs() const;
  uint64_t alarmWallMs() const;
  void scheduleAlarmPump();
  struct AlarmCpuScope { AlarmSchedule& owner;uint64_t started = 0;explicit AlarmCpuScope(AlarmSchedule&);~AlarmCpuScope(); };
  struct AlarmDispatchLease {
    AlarmSchedule& owner;std::string key, process;uint64_t token;bool cold;
    std::vector<std::string> probes;
    AlarmDispatchLease(AlarmSchedule&, std::string key, std::string process, uint64_t token, bool cold, std::vector<std::string> probes);
    ~AlarmDispatchLease() noexcept(false);
  };
  bool enabled() const { return settings.objectStore && store.has_value(); }
  void taskFailed(kj::Exception&& error) override;
  void log(const std::string& event, const std::string& fields) const;

  Settings settings;
  kj::Timer& timer;
  const MembershipView& membership;
  Hooks hooks;
  std::optional<ObjectStore> store;
  uint64_t nodeEpoch = 0;
  bool running = false, stopped = false;

  std::map<std::string, AlarmState> alarms;      // "<objectName>/<facetId>" -> the alarm to fire
  // objectName -> the alarm the object's database holds, as its durable process last reported it; none: no entry.
  std::map<std::string, uint64_t> reportedAlarms;
  std::set<std::string> activeThreadedAlarms;     // held even if the running handler deletes its schedule
  using AlarmOrder = std::tuple<uint64_t, uint64_t, std::string>; // eligible time, due time, key
  struct AlarmBucket {
    std::set<AlarmOrder> queue, retryReady;AlarmOrder head;bool ready = false, timed = false;
    uint64_t futureWake = 0;
    std::string gate;
  };
  using AlarmHead = std::tuple<uint64_t, std::string, std::string>; // due time, key, destination
  std::map<AlarmBucketKey, AlarmBucket> alarmBuckets;
  std::map<std::string, std::set<AlarmHead>> alarmReadyTenants;
  std::set<std::tuple<uint64_t, std::string, std::string>> alarmDeadlines;
  std::set<std::pair<double, std::string>> alarmRetryDeadlines, alarmNamespaceDeadlines;
  struct AlarmGate { bool open = true, probing = false;uint64_t probeToken = 0;double next = 0, opened = 0;std::set<AlarmBucketKey> blocked; };
  std::map<std::string, AlarmGate> alarmCapacityGates;
  struct AlarmPausedNamespace { std::set<std::string> keys;uint32_t misses = 0;double next = 0;bool draining = false; };
  std::map<std::string, AlarmPausedNamespace> alarmPausedNamespaces;
  std::deque<std::string> alarmActiveNamespaces;
  double alarmNamespaceBatchAt = 0;
  std::map<std::string, std::set<std::pair<uint64_t, std::string>>> alarmPreparationQueue;
  uint64_t alarmPreparationCount = 0;
  static constexpr uint32_t ALARM_REBUILD_WAIT_LIMIT = 256;
  uint32_t alarmRebuildWaiting = 0, peakAlarmRebuildWaiting = 0;
  uint64_t alarmAttempts = 0, alarmPumpCpuNs = 0;
  unsigned alarmCpuDepth = 0;bool measureAlarmCpu = false;
  std::function<AlarmNamespace(const std::string&)> alarmNamespace;
  std::function<std::string(const DurableAlarm&)> alarmDestination;
  kj::Promise<void> alarmTimer = nullptr;double alarmTimerAt = 0;
  std::string lastAlarmTenant, lastAlarmPreparationTenant;
  uint32_t activeAlarmFires = 0, peakAlarmFires = 0, activeAlarmPreparations = 0, alarmReadyBucketCount = 0;
  std::map<std::string, std::pair<uint32_t, uint32_t>> alarmProcessFires; // active, peak by durable process
  uint64_t alarmFireSerial = 0, alarmDeferred = 0, alarmInactive = 0;
  bool alarmPumpScheduled = false;
  std::function<double()> alarmMonotonicForTest;
  std::function<uint64_t()> alarmWallForTest;
  uint64_t alarmTickSamples = 0, alarmTickMaxNs = 0, alarmTickCpuNs = 0;
  std::array<uint64_t, 1024> alarmTickUs{};
  double alarmLoopMaxLagMs = 0;
  uint64_t alarmsSet = 0, alarmsCleared = 0, alarmsFired = 0, alarmFailures = 0, alarmRetries = 0;
  uint64_t alarmsNotDue = 0, alarmsAdopted = 0, alarmHintWrites = 0, alarmHintFailures = 0, alarmsDropped = 0;
  Discover discover;
  bool discoveryRequested = false;
  Scan scan;
  kj::Promise<void> discoverAlarms();
  std::unique_ptr<AlarmPublication> alarmPublication;
  AlarmPublication::ReadBudget alarmReads;
  std::unique_ptr<AlarmDiscovery> alarmDiscovery;
  AlarmDiscovery::Take alarmTake;
  AlarmDiscovery::Tenant alarmTenant;
  AlarmDiscovery::Rank alarmRank;
  AlarmDiscovery::Valid alarmValid;
  AlarmDiscovery::Held alarmHeld;
  kj::TaskSet tasks{*this};
};

}  // namespace coworkerd
