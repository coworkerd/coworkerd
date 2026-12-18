#include "alarm-schedule.h"

#include "json.h"
#include "object-state.h"
#include "support.h"

#include <kj/debug.h>
#include <time.h>

#include <algorithm>
#include <cstdlib>
#include <iostream>
#include <random>
#include <sstream>
#include <string_view>

namespace coworkerd {
namespace {
using json::quote;

// Cloudflare's alarm retries: the first two seconds later, doubling, a quarter of jitter; six counted tries, and
// past them the delay doubles to about seventeen minutes (src/workerd/server/alarm-scheduler.h).
constexpr uint32_t ALARM_RETRY_START_SECONDS = 2, ALARM_RETRY_MAX_TRIES = 6;

// A value below `bound`, for the jitter of an alarm retry.
uint64_t randomBelow(uint64_t bound) {
  if (bound == 0) return 0;
  static std::random_device device;
  static std::mt19937_64 engine(device());
  return engine() % bound;
}

}  // namespace

AlarmSchedule::AlarmSchedule(Settings settingsParam, const ObjectStoreConfig& storeConfig, kj::Network& network,
    kj::Timer& timerParam, const MembershipView& membershipParam, Hooks hooksParam)
    : settings(std::move(settingsParam)),
      timer(timerParam),
      membership(membershipParam),
      hooks(std::move(hooksParam)) {
  if (const auto* v = std::getenv("COWORKERD_ALARM_THREAD_CPU_FOR_TEST")) measureAlarmCpu = std::string_view(v) == "1";
  if (settings.objectStore && !storeConfig.endpoint.empty()) {
    store.emplace(storeConfig, network, timer);
    alarmPublication = std::make_unique<AlarmPublication>(*store, timer, this->settings.nodeId,
        [this](const std::string& ns, uint32_t shard, uint64_t epoch, uint64_t memberEpoch) {
          if (stopped || memberEpoch != nodeEpoch || membership.selfExpired || membership.identityTaken) return false;
          if (epoch && alarmHeld && alarmHeld(ns, shard) != epoch) return false;
          const auto known = hooks.knownShardEpoch ? hooks.knownShardEpoch(ns, shard) : 0;
          return !epoch || !known || known == epoch;
        },
        [this](const std::string& ns, const std::string& object, uint32_t shard, uint64_t epoch,
            const std::string& tenant, uint64_t at) {
          adoptHint(ns, object, shard, epoch, tenant, at);
        }, [this](const std::string& event, const std::string& fields) { log(event, fields); });
    const auto pendingDirectory = this->settings.stackDirectory / "alarm-pending";
    alarmPublication->setPendingDirectory(pendingDirectory);
    alarmPublication->setReadBudget(alarmReads);
    alarmDiscovery = std::make_unique<AlarmDiscovery>(AlarmDiscovery::Settings{this->settings.nodeId,
        pendingDirectory, this->settings.config.alarmDiscoveryIntervalMs,
        this->settings.config.alarmTakeoverConcurrency},
        *store, timer, membership, alarmReads,
        [this]() { return running && !stopped && alarmTake && alarmValid && nodeEpoch && membership.epoch == std::to_string(nodeEpoch) && membership.durableProcesses; },
        [this](std::string ns, uint32_t shard, uint32_t waited) { return alarmTake(std::move(ns), shard, waited); },
        [this](const std::string& ns) { return alarmTenant ? alarmTenant(ns) : ns; },
        [this](const std::string& ns, uint32_t shard, const std::string& exclude) { return alarmRank ? alarmRank(ns, shard, exclude) : 0; },
        [this](const std::string& ns, uint32_t shard) { return alarmValid(ns, shard); },
        [this](const std::string& ns, uint32_t shard, uint64_t epoch) {
          alarmPublication->ensureTake(ns, shard, epoch, alarmTenant ? alarmTenant(ns) : ns);
        }, [this](const std::string& ns, uint32_t shard) { return alarmPublication->forgetPending(ns, shard); },
        [this](const std::string& ns, uint32_t shard) { return alarmHeld ? alarmHeld(ns, shard) : uint64_t(0); },
        [this](const std::string& ns, uint32_t shard, uint64_t epoch) { return alarmPublication->publicationState(ns, shard, epoch); },
        [this](const std::string& ns, uint32_t shard, uint64_t epoch, bool adoptionOnly) { return alarmPublication->waitPublished(ns, shard, epoch, adoptionOnly); },
        [this](const std::string& ns, uint32_t shard, uint64_t epoch) { return alarmPublication->hintsReady(ns, shard, epoch); },
        [this](const std::string& ns, uint32_t shard, uint64_t epoch, const std::string& marker) { return alarmPublication->claimRetirement(ns, shard, epoch, marker); });
  }
}

void AlarmSchedule::useRegisteredAlarms(Discover discover, Scan scan) {
  KJ_REQUIRE(!running && !this->discover && discover && scan);
  alarmDiscovery.reset();
  alarmPublication.reset();
  this->discover = std::move(discover);
  this->scan = std::move(scan);
}

kj::Promise<void> AlarmSchedule::discoverAlarms() {
  uint64_t lastEpoch = 0;
  double next = 0;
  while (!stopped) {
    if (nodeEpoch && membership.epoch == std::to_string(nodeEpoch) && membership.durableProcesses &&
        !membership.selfExpired && !membership.identityTaken &&
        (discoveryRequested || lastEpoch != nodeEpoch || alarmMonotonicMs() >= next)) {
      discoveryRequested = false;
      lastEpoch = nodeEpoch;
      try {
        co_await discover(settings.config.alarmTakeoverConcurrency);
        next = alarmMonotonicMs() + settings.config.alarmDiscoveryIntervalMs;
      } catch (kj::Exception& error) {
        taskFailed(kj::mv(error));
        next = alarmMonotonicMs() + 1000;
      }
    }
    co_await timer.afterDelay(200 * kj::MILLISECONDS);
  }
}

// Changing partners can advance the term without moving this shard.
// The previous SQL report (or an old delivery in flight) must not mask
// the new OPEN's hint. Reopen under the new term and ask SQL again.
void AlarmSchedule::discardEarlierAlarm(const std::string& key, uint64_t epoch) {
  auto it = alarms.find(key);
  if (it == alarms.end() || it->second.shardEpoch >= epoch) return;
  if (!it->second.objectName.empty()) reportedAlarms.erase(it->second.objectName);
  eraseAlarm(key);
}

void AlarmSchedule::adoptHint(const std::string& ns, const std::string& object, uint32_t shard,
    uint64_t epoch, const std::string& tenant, uint64_t at) {
  if (stopped || (alarmHeld && alarmHeld(ns, shard) != epoch)) return;
  const auto key = ns + "/" + object + "/0";
  discardEarlierAlarm(key, epoch);
  auto found = alarms.find(key);
  if (found != alarms.end()) {
    if (!found->second.fromHint || found->second.firing) return;
    unindexAlarm(key, found->second);
  } else {
    ++alarmsAdopted;
  }
  auto& state = alarms[key];
  state.namespaceId = ns;
  state.objectId = object;
  state.tenant = tenant;
  state.shard = shard;
  state.shardEpoch = epoch;
  // A partner can publish a wake without a time. Ask SQL now. Only
  // the object's confirmed alarm can authorize the handler.
  state.atUnixMs = at ? at : alarmWallMs();
  state.fromHint = true;
  state.dueObserved = state.local = false;
  state.objectName.clear();
  state.dataEpoch = 0;
  indexAlarm(key, state);
}

AlarmSchedule::~AlarmSchedule() noexcept(false) {
  stopped = true;
  alarmDiscovery.reset();
  alarmPublication.reset();
}

void AlarmSchedule::setNodeEpoch(uint64_t epoch) {
  nodeEpoch = epoch;
  if (alarmPublication) alarmPublication->setNodeEpoch(epoch);
}

void AlarmSchedule::taskFailed(kj::Exception&& error) {
  log("task-failed", "\"error\":" + quote(std::string(error.getDescription().cStr())));
}

void AlarmSchedule::log(const std::string& event, const std::string& fields) const {
  std::cout << "[do-log] {\"event\":" << quote(event) << ",\"nodeId\":" << quote(settings.nodeId) << ",\"nodeEpoch\":\""
            << nodeEpoch << "\"" << (fields.empty() ? "" : "," + fields) << "}" << std::endl;
}

kj::Promise<void> AlarmSchedule::run() {
  if (!enabled()) co_await kj::Promise<void>(kj::NEVER_DONE);
  running = true;
  tasks.add(alarmLoop());
  if (discover) tasks.add(discoverAlarms());
  co_await kj::Promise<void>(kj::NEVER_DONE);
}

// ---- Alarms ----
// An object's alarm lives in its own database (SQLite's _cf_METADATA), so it is replicated and recovered with the
// object; the durable process reports every change and every open, and this node keeps the schedule. Firing is a
// request to the object like any other -- only the node can make one, which is why the schedule is here and not in
// the process: the object's class comes from the Worker version the node names, the CPU is topped up for the event,
// the lease is renewed and the lines are kept. A hint beside the shard's epochs names each object's next alarm, so
// the node that takes the shard over knows which objects to wake; the object's own database then decides.
void AlarmSchedule::alarmReported(const ObjectIdentity& object, uint32_t facetId, uint64_t atUnixMs) {
  if (alarmHeld && alarmHeld(object.namespaceId, object.shard) != object.shardEpoch) return;
  const auto objectName = durableHostName(object.namespaceId, object.objectId, object.dataEpoch);
  const auto key = object.namespaceId + "/" + object.objectId + "/" + std::to_string(facetId);
  discardEarlierAlarm(key, object.shardEpoch);
  const auto found = reportedAlarms.find(objectName);
  const uint64_t previous = found == reportedAlarms.end() ? 0 : found->second;
  if (atUnixMs) reportedAlarms[objectName] = atUnixMs;
  else if (previous) reportedAlarms.erase(found);
  if (atUnixMs == 0) {
    if (previous) ++alarmsCleared;
    const bool had = eraseAlarm(key);
    if (previous || had) {
      log("alarm-cleared", "\"object\":" + quote(objectName) + ",\"facet\":" + std::to_string(facetId) +
              ",\"was\":" + std::to_string(previous));
      writeAlarmHint(object.namespaceId, object.objectId, object.shard, 0, facetId, object.shardEpoch, object.tenant);
    }
    return;
  }
  auto& state = alarms[key];
  unindexAlarm(key, state);
  if (state.atUnixMs != atUnixMs) state.dueObserved = false;
  const bool fresh = state.atUnixMs != atUnixMs || state.fromHint;
  state.objectName = objectName;
  state.namespaceId = object.namespaceId;
  state.objectId = object.objectId;
  state.tenant = object.tenant;
  state.shard = object.shard;
  state.facetId = facetId;
  state.dataEpoch = object.dataEpoch;
  state.shardEpoch = object.shardEpoch;
  state.atUnixMs = atUnixMs;
  state.fromHint = false;
  if (fresh) {
    ++alarmsSet;
    if (previous && previous != atUnixMs) {
      state.fireToken = 0;
      state.firing = false;
      state.rebuildWaiting = false;
    }
    state.retries = 0;
    state.clearing = false;
    state.notBeforeMs = 0;
    log("alarm-set", "\"object\":" + quote(objectName) + ",\"facet\":" + std::to_string(facetId) +
            ",\"atUnixMs\":" + std::to_string(atUnixMs));
    writeAlarmHint(object.namespaceId, object.objectId, object.shard, atUnixMs, facetId, object.shardEpoch, object.tenant);
  }
  indexAlarm(key, state);
}

// Publication is auxiliary and never joins a storage confirmation. The latest desired state is coalesced.
void AlarmSchedule::writeAlarmHint(std::string namespaceId, std::string objectId, uint32_t shard,
    uint64_t atUnixMs, uint32_t facetId, uint64_t shardEpoch, std::string tenant) {
  if (!enabled() || facetId != 0 || !alarmPublication) return;
  alarmPublication->report(std::move(namespaceId), std::move(objectId), shard, shardEpoch, std::move(tenant), atUnixMs);
}

kj::Promise<void> AlarmSchedule::readAlarmHints(std::string namespaceId, uint32_t shard, uint64_t shardEpoch,
    std::string tenant) {
  if (alarmPublication) alarmPublication->take(std::move(namespaceId), shard, shardEpoch, std::move(tenant));
  while (scan && !stopped && alarmHeld && alarmHeld(namespaceId, shard) == shardEpoch) {
    try {
      co_await scan(namespaceId, shard, shardEpoch);
      co_return;
    } catch (kj::Exception& error) {
      taskFailed(kj::mv(error));
    }
    co_await timer.afterDelay(kj::SECONDS);
  }
}

namespace {
uint64_t alarmThreadTime() { timespec t{};clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t);return uint64_t(t.tv_sec) * 1000000000ull + t.tv_nsec; }
}
AlarmSchedule::AlarmCpuScope::AlarmCpuScope(AlarmSchedule& owner): owner(owner) {
  if (owner.measureAlarmCpu && !owner.alarmCpuDepth++) started = alarmThreadTime();
}
AlarmSchedule::AlarmCpuScope::~AlarmCpuScope() {
  if (owner.measureAlarmCpu && !--owner.alarmCpuDepth) owner.alarmPumpCpuNs += alarmThreadTime() - started;
}
AlarmSchedule::AlarmDispatchLease::AlarmDispatchLease(AlarmSchedule& owner, std::string key,
    std::string process, uint64_t token, bool cold, std::vector<std::string> probes)
    : owner(owner), key(std::move(key)), process(std::move(process)), token(token), cold(cold), probes(std::move(probes)) {
  ++owner.activeAlarmFires;owner.peakAlarmFires = std::max(owner.peakAlarmFires, owner.activeAlarmFires);
  if (cold) ++owner.activeAlarmPreparations;
  KJ_ASSERT(owner.activeThreadedAlarms.insert(this->key).second);
  auto& count = owner.alarmProcessFires[this->process];++count.first;count.second = std::max(count.second, count.first);
}
double AlarmSchedule::alarmMonotonicMs() const {
  return alarmMonotonicForTest ? alarmMonotonicForTest() : monotonicTimeMs();
}

uint64_t AlarmSchedule::alarmWallMs() const {
  return alarmWallForTest ? alarmWallForTest() : realClockUnixMs();
}

AlarmSchedule::AlarmDispatchLease::~AlarmDispatchLease() noexcept(false) {
  AlarmCpuScope measured(owner);--owner.activeAlarmFires;
  if (cold) --owner.activeAlarmPreparations;
  --owner.alarmProcessFires.at(process).first;
  owner.activeThreadedAlarms.erase(key);
  const auto now = owner.alarmMonotonicMs();
  // This lease exists before evalLater: even a dispatch that never starts or loses its entry releases its probe.
  for (const auto& probe: probes) {
    auto gate = owner.alarmCapacityGates.find(probe);
    if (gate != owner.alarmCapacityGates.end() && !gate->second.open && gate->second.probeToken == token) {
      gate->second.probing = false;gate->second.probeToken = 0;gate->second.next = now + 200;
    }
  }
  if (owner.stopped) return;
  auto alarm = owner.alarms.find(key);
  if (alarm != owner.alarms.end() && alarm->second.fireToken == token && alarm->second.firing) {
    alarm->second.firing = false;alarm->second.notBeforeMs = std::max(alarm->second.notBeforeMs, now + 1000);
    owner.indexAlarm(key, alarm->second);
  } else if (alarm != owner.alarms.end()) {
    owner.indexAlarm(key, alarm->second);
  }
  owner.wakeAlarmPreparations();owner.scheduleAlarmPump();
}
void AlarmSchedule::suspendAlarmBucket(const AlarmBucketKey& key) {
  auto it = alarmBuckets.find(key);if (it == alarmBuckets.end()) return;auto& b = it->second;
  if (b.ready) {
    auto t = alarmReadyTenants.find(key.first);
    if (t != alarmReadyTenants.end()) { if (t->second.erase({std::get<1>(b.head), std::get<2>(b.head), key.second})) --alarmReadyBucketCount;if (t->second.empty()) alarmReadyTenants.erase(t); }
    b.ready = false;
  }
  if (b.timed) { alarmDeadlines.erase({b.futureWake, key.first, key.second});b.timed = false; }
  if (!b.gate.empty()) { alarmCapacityGates[b.gate].blocked.erase(key);b.gate.clear(); }
}
void AlarmSchedule::refreshAlarmBucket(const AlarmBucketKey& key) {
  auto it = alarmBuckets.find(key);if (it == alarmBuckets.end()) return;suspendAlarmBucket(key);auto& b = it->second;
  if (b.queue.empty() && b.retryReady.empty()) { alarmBuckets.erase(it);return; }
  const auto now = alarmMonotonicMs();const auto wall = alarmWallMs();
  const bool ordinaryDue = !b.queue.empty() && std::get<0>(*b.queue.begin()) <= wall;
  if (!b.queue.empty() && !ordinaryDue) {
    b.futureWake = std::get<0>(*b.queue.begin());b.timed = true;alarmDeadlines.emplace(b.futureWake, key.first, key.second);
  }
  if (!ordinaryDue && b.retryReady.empty()) return;
  b.head = !ordinaryDue ? *b.retryReady.begin() : b.retryReady.empty() ? *b.queue.begin() : std::min(*b.queue.begin(), *b.retryReady.begin());
  for (const auto& gateKey: {std::string("node"), std::string("process:") + key.second}) {
    auto gate = alarmCapacityGates.find(gateKey);
    if (gate != alarmCapacityGates.end() && !gate->second.open && (gate->second.probing || gate->second.next > now)) {
      b.gate = gateKey;gate->second.blocked.insert(key);return;
    }
  }
  b.ready = true;if (alarmReadyTenants[key.first].emplace(std::get<1>(b.head), std::get<2>(b.head), key.second).second) ++alarmReadyBucketCount;
}
void AlarmSchedule::unindexAlarm(const std::string& key, AlarmState& state) {
  AlarmCpuScope measured(*this);
  if (state.retryIndexed) { alarmRetryDeadlines.erase({state.notBeforeMs, key});state.retryIndexed = false; }
  if (state.namespaceWaiting) { alarmPausedNamespaces[state.namespaceId].keys.erase(key);state.namespaceWaiting = false; }
  if (state.preparationWaiting) {
    auto tenant = alarmPreparationQueue.find(state.tenant);
    if (tenant != alarmPreparationQueue.end()) { if (tenant->second.erase({state.atUnixMs, key})) --alarmPreparationCount;if (tenant->second.empty()) alarmPreparationQueue.erase(tenant); }
    state.preparationWaiting = false;
  }
  if (!state.indexed) return;state.indexed = false;
  const AlarmBucketKey bucket{state.tenant, state.destination};auto it = alarmBuckets.find(bucket);KJ_REQUIRE(it != alarmBuckets.end());
  (state.dueObserved ? it->second.retryReady : it->second.queue).erase({state.wakeUnixMs, state.atUnixMs, key});refreshAlarmBucket(bucket);
}
void AlarmSchedule::indexAlarm(const std::string& key, AlarmState& state) {
  AlarmCpuScope measured(*this);unindexAlarm(key, state);
  if (state.firing || state.rebuildWaiting || !state.atUnixMs || activeThreadedAlarms.contains(key)) return;
  if (alarmNamespace) {
    auto space = alarmNamespace(state.namespaceId);
    if (space.status == AlarmNamespace::Status::DELETED) { ++alarmInactive;alarms.erase(key);return; }
    if (space.status != AlarmNamespace::Status::ACTIVE) {
      state.namespaceWaiting = true;auto [it, inserted] = alarmPausedNamespaces.try_emplace(state.namespaceId);
      it->second.keys.insert(key);
      if (inserted) { it->second.next = alarmMonotonicMs() + 500;alarmNamespaceDeadlines.emplace(it->second.next, state.namespaceId); }
      return;
    }
    state.tenant = std::move(space.tenant);
  }
  if (state.notBeforeMs > alarmMonotonicMs()) {
    state.retryIndexed = true;alarmRetryDeadlines.emplace(state.notBeforeMs, key);return;
  }
  DurableAlarm ask{state.namespaceId, state.objectId, state.tenant, state.shard, state.facetId, state.dataEpoch,
      state.shardEpoch, state.atUnixMs, state.retries};
  state.destination = alarmDestination ? alarmDestination(ask) : std::string();
  state.wakeUnixMs = state.atUnixMs;state.indexed = true;
  const AlarmBucketKey bucket{state.tenant, state.destination};auto& b = alarmBuckets[bucket];
  (state.dueObserved ? b.retryReady : b.queue).emplace(state.wakeUnixMs, state.atUnixMs, key);
  refreshAlarmBucket(bucket);
}
bool AlarmSchedule::eraseAlarm(const std::string& key) {
  auto it = alarms.find(key);if (it == alarms.end()) return false;
  unindexAlarm(key, it->second);alarms.erase(it);return true;
}
bool AlarmSchedule::alarmLocallyReady(const AlarmState& state) const { return !state.objectName.empty() && state.local; }
void AlarmSchedule::objectLocal(const ObjectIdentity& identity, bool local) {
  auto alarm = alarms.find(identity.namespaceId + "/" + identity.objectId + "/0");
  if (alarm == alarms.end() || alarm->second.shardEpoch != identity.shardEpoch ||
      (alarm->second.dataEpoch && alarm->second.dataEpoch != identity.dataEpoch)) return;
  alarm->second.local = local;
}
void AlarmSchedule::alarmOpening(const ObjectIdentity& identity) {
  auto alarm = alarms.find(identity.namespaceId + "/" + identity.objectId + "/0");
  if (alarm == alarms.end()) return;
  alarm->second.objectName = durableHostName(identity.namespaceId, identity.objectId, identity.dataEpoch);
  alarm->second.dataEpoch = identity.dataEpoch;
}
void AlarmSchedule::probeAlarmNamespace(const std::string& ns) {
  auto it = alarmPausedNamespaces.find(ns);if (it == alarmPausedNamespaces.end()) return;
  const auto status = alarmNamespace ? alarmNamespace(ns).status : AlarmNamespace::Status::ACTIVE;
  if (!it->second.draining) alarmNamespaceDeadlines.erase({it->second.next, ns});
  if (status == AlarmNamespace::Status::UNKNOWN || status == AlarmNamespace::Status::PAUSED) {
    if (it->second.keys.empty()) { alarmPausedNamespaces.erase(it);return; }
    it->second.draining = false;
    it->second.misses = std::min(7u, it->second.misses + 1);
    it->second.next = alarmMonotonicMs() + std::min<uint64_t>(60000, uint64_t(500) << it->second.misses);
    alarmNamespaceDeadlines.emplace(it->second.next, ns);return;
  }
  it->second.misses = 0;it->second.draining = true;
  for (unsigned n = 0;n < 64 && !it->second.keys.empty();++n) {
    const auto key = *it->second.keys.begin();it->second.keys.erase(it->second.keys.begin());auto alarm = alarms.find(key);
    if (alarm != alarms.end()) { alarm->second.namespaceWaiting = false;indexAlarm(key, alarm->second); }
  }
  if (it->second.keys.empty()) alarmPausedNamespaces.erase(it);
  else alarmActiveNamespaces.push_back(ns);
}
void AlarmSchedule::closeAlarmCapacity(const std::string& key, double observedMs) {
  auto& gate = alarmCapacityGates[key];const auto now = alarmMonotonicMs();
  if (observedMs && observedMs < gate.opened) return;
  gate.open = false;gate.probing = false;gate.probeToken = 0;gate.next = now + 200;
}
void AlarmSchedule::openAlarmCapacity(const std::string& key) {
  auto it = alarmCapacityGates.find(key);if (it == alarmCapacityGates.end()) return;
  it->second.open = true;it->second.probing = false;it->second.probeToken = 0;it->second.next = 0;it->second.opened = alarmMonotonicMs();
}
void AlarmSchedule::alarmCapacityAvailable(const std::string& destination) {
  AlarmCpuScope measured(*this);openAlarmCapacity("node");openAlarmCapacity("process:" + destination);scheduleAlarmPump();
}
void AlarmSchedule::wakeAlarmPreparations() {
  if (!alarmPreparationQueue.empty() && activeAlarmPreparations < ALARM_REBUILD_WAIT_LIMIT) scheduleAlarmPump();
}
kj::Promise<void> AlarmSchedule::alarmRebuilt(std::string key, uint64_t token, kj::Promise<void> promise) {
  bool failed = false;
  try { co_await kj::mv(promise); } catch (const kj::Exception&) { failed = true; }
  AlarmCpuScope measured(*this);--alarmRebuildWaiting;
  if (stopped) co_return;
  auto it = alarms.find(key);
  if (it != alarms.end() && it->second.fireToken == token) {
    it->second.rebuildWaiting = false;if (failed) it->second.notBeforeMs = std::max(it->second.notBeforeMs, alarmMonotonicMs() + 1000);
    indexAlarm(key, it->second);
  }
  wakeAlarmPreparations();scheduleAlarmPump();
}
void AlarmSchedule::armAlarmTimer(double at) {
  if (stopped || (alarmTimerAt && alarmTimerAt <= at)) return;
  alarmTimerAt = at;
  alarmTimer = timer.afterDelay(int64_t(std::max(0.0, at - alarmMonotonicMs()) * 1000) * kj::MICROSECONDS).then([this, at]() {
    if (alarmTimerAt == at) { alarmTimerAt = 0;scheduleAlarmPump(); }
  }).eagerlyEvaluate([](kj::Exception&&) {});
}
void AlarmSchedule::scheduleAlarmPump() {
  if (stopped || alarmPumpScheduled) return;alarmPumpScheduled = true;
  tasks.add(kj::evalLater([this]() { alarmPumpScheduled = false;pumpAlarmFires(); }));
}
void AlarmSchedule::pumpAlarmFires() {
  AlarmCpuScope measured(*this);if (stopped || !hooks.fireAlarm) return;
  const auto wall = alarmWallMs();const auto now = alarmMonotonicMs();unsigned promoted = 0;
  while (promoted++ < 64 && !alarmDeadlines.empty() && std::get<0>(*alarmDeadlines.begin()) <= wall) {
    const auto row = *alarmDeadlines.begin();alarmDeadlines.erase(alarmDeadlines.begin());refreshAlarmBucket({std::get<1>(row), std::get<2>(row)});
  }
  promoted = 0;
  while (promoted++ < 64 && !alarmRetryDeadlines.empty() && alarmRetryDeadlines.begin()->first <= now) {
    const auto key = alarmRetryDeadlines.begin()->second;alarmRetryDeadlines.erase(alarmRetryDeadlines.begin());auto it = alarms.find(key);
    if (it != alarms.end()) { it->second.retryIndexed = false;indexAlarm(key, it->second); }
  }
  if (!alarmActiveNamespaces.empty()) {
    const auto ns = alarmActiveNamespaces.front();alarmActiveNamespaces.pop_front();probeAlarmNamespace(ns);
  }
  if (now >= alarmNamespaceBatchAt && !alarmNamespaceDeadlines.empty() && alarmNamespaceDeadlines.begin()->first <= now) {
    alarmNamespaceBatchAt = now + 500;
    for (unsigned n = 0;n < 8 && !alarmNamespaceDeadlines.empty() && alarmNamespaceDeadlines.begin()->first <= now;++n) {
      const auto ns = alarmNamespaceDeadlines.begin()->second;probeAlarmNamespace(ns);
    }
  }
  unsigned gateWork = 0;
  for (auto& [key, gate]: alarmCapacityGates) {
    if (gate.probing || (!gate.open && gate.next > now)) continue;
    while (gateWork++ < 8 && !gate.blocked.empty()) {
      const auto bucket = *gate.blocked.begin();gate.blocked.erase(gate.blocked.begin());refreshAlarmBucket(bucket);
      if (!gate.open) break; // Only one bucket can offer the next probe.
    }
  }
  for (unsigned n = 0;n < 8;++n) {
    const bool coldRoom = activeAlarmPreparations < ALARM_REBUILD_WAIT_LIMIT;
    auto preparation = alarmPreparationQueue.end();
    if (coldRoom && !alarmPreparationQueue.empty()) {
      preparation = alarmPreparationQueue.upper_bound(lastAlarmPreparationTenant);
      if (preparation == alarmPreparationQueue.end()) preparation = alarmPreparationQueue.begin();
    }
    bool takePreparation = preparation != alarmPreparationQueue.end();AlarmBucketKey bucket;
    if (takePreparation) {
      const auto tenantName = preparation->first;
      lastAlarmPreparationTenant = tenantName;
      const auto key = preparation->second.begin()->second;auto entry = alarms.find(key);
      KJ_REQUIRE(entry != alarms.end());indexAlarm(key, entry->second);
      entry = alarms.find(key);if (entry == alarms.end() || !entry->second.indexed) continue;
      bucket = {entry->second.tenant, entry->second.destination};
      // Earlier hot work in this tenant stays in the ordinary ready rotation. Keep this cold entry queued.
      auto b = alarmBuckets.find(bucket);
      if (b != alarmBuckets.end() && b->second.ready && std::get<2>(b->second.head) != key &&
          alarmLocallyReady(alarms.at(std::get<2>(b->second.head)))) {
        unindexAlarm(key, entry->second);entry->second.preparationWaiting = true;
        if (alarmPreparationQueue[entry->second.tenant].emplace(entry->second.atUnixMs, key).second) ++alarmPreparationCount;
        takePreparation = false;
      }
    }
    if (!takePreparation) {
      if (alarmReadyTenants.empty()) break;
      auto tenant = alarmReadyTenants.upper_bound(lastAlarmTenant);if (tenant == alarmReadyTenants.end()) tenant = alarmReadyTenants.begin();
      lastAlarmTenant = tenant->first;bucket = {tenant->first, std::get<2>(*tenant->second.begin())};
    }
    refreshAlarmBucket(bucket);auto b = alarmBuckets.find(bucket);if (b == alarmBuckets.end() || !b->second.ready) continue;
    const auto key = std::get<2>(b->second.head);auto& state = alarms.at(key);
    const bool locallyReady = alarmLocallyReady(state);
    if (!locallyReady && (!coldRoom || (!takePreparation && !alarmPreparationQueue.empty()))) {
      unindexAlarm(key, state);state.dueObserved = true;state.preparationWaiting = true;
      if (alarmPreparationQueue[state.tenant].emplace(state.atUnixMs, key).second) ++alarmPreparationCount;continue;
    }
    const auto token = state.fireToken = ++alarmFireSerial;std::vector<std::string> probes;
    for (const auto& gateKey: {std::string("node"), std::string("process:") + state.destination}) {
      auto gate = alarmCapacityGates.find(gateKey);
      if (gate != alarmCapacityGates.end() && !gate->second.open) {
        gate->second.probing = true;gate->second.probeToken = token;probes.push_back(gateKey);
      }
    }
    unindexAlarm(key, state);
    state.dueObserved = true;state.firing = true;
    auto lease = kj::heap<AlarmDispatchLease>(*this, key, state.destination, token, !locallyReady, std::move(probes));
    tasks.add(kj::evalLater([this, key, token, lease = kj::mv(lease)]() mutable {
      return fireAlarm(key, token).attach(kj::mv(lease));
    }));
  }
  if (!alarmActiveNamespaces.empty() || !alarmReadyTenants.empty() ||
      (!alarmPreparationQueue.empty() && activeAlarmPreparations < ALARM_REBUILD_WAIT_LIMIT)) scheduleAlarmPump();
  double next = 0;auto deadline = [&next](double at) { if (!next || at < next) next = at; };
  if (!alarmRetryDeadlines.empty()) deadline(alarmRetryDeadlines.begin()->first);
  if (!alarmNamespaceDeadlines.empty()) deadline(std::max(alarmNamespaceDeadlines.begin()->first, alarmNamespaceBatchAt));
  for (const auto& [key, gate]: alarmCapacityGates) if (!gate.open && !gate.probing && !gate.blocked.empty()) deadline(gate.next);
  if (next) armAlarmTimer(next);
}

bool AlarmSchedule::alarmFireIsCurrent(const DurableAlarm& alarm) const {
  const auto key = alarm.namespaceId + "/" + alarm.objectId + "/" + std::to_string(alarm.facetId);
  const auto found = alarms.find(key);
  if (found == alarms.end()) return false;
  const auto& state = found->second;
  return state.firing && state.fireToken == alarm.fireToken && state.atUnixMs == alarm.atUnixMs &&
      state.shardEpoch == alarm.shardEpoch && (!state.dataEpoch || !alarm.dataEpoch || state.dataEpoch == alarm.dataEpoch);
}

kj::Promise<void> AlarmSchedule::alarmLoop() {
  const bool measureCpu = std::getenv("COWORKERD_ALARM_THREAD_CPU_FOR_TEST") != nullptr;
  auto cpu = []() { timespec t{};clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t);return uint64_t(t.tv_sec) * 1000000000ull + t.tv_nsec; };
  for (;;) {
    const auto expected = monotonicTimeMs() + 200;
    co_await timer.afterDelay(200 * kj::MILLISECONDS);
    const auto started = monotonicTimeMs();const auto thread = measureCpu ? cpu() : 0;
    alarmLoopMaxLagMs = std::max(alarmLoopMaxLagMs, started - expected);
    if (alarmPublication) alarmPublication->tick();
    pumpAlarmFires();
    const auto ns = uint64_t((monotonicTimeMs() - started) * 1000000);
    ++alarmTickSamples;++alarmTickUs[std::min<uint64_t>(1023, ns / 1000)];alarmTickMaxNs = std::max(alarmTickMaxNs, ns);
    if (measureCpu) alarmTickCpuNs += cpu() - thread;
  }
}

kj::Promise<void> AlarmSchedule::fireAlarm(std::string key, uint64_t token) {
  auto found = alarms.find(key);
  if (found == alarms.end() || found->second.fireToken != token) co_return;
  DurableAlarm ask{found->second.namespaceId, found->second.objectId, found->second.tenant, found->second.shard,
      found->second.facetId, found->second.dataEpoch, found->second.shardEpoch, found->second.atUnixMs,
      found->second.retries, token,
      found->second.clearing};
  const auto started = alarmMonotonicMs();
  AlarmResult result;
  try {
    kj::Promise<AlarmResult> operation = nullptr;
    { AlarmCpuScope measured(*this);++alarmAttempts;operation = hooks.fireAlarm(ask); }
    result = co_await kj::mv(operation);
  } catch (const kj::Exception& error) {
    result = AlarmResult{AlarmOutcome::UNAVAILABLE, 0, std::string(error.getDescription().cStr())};
  }
  AlarmCpuScope measured(*this);
  if (result.outcome == AlarmOutcome::DEFERRED) closeAlarmCapacity(result.capacityKey.empty() ? "node" : result.capacityKey, result.capacityObservedMs);
  // Counted from the outcome, before the schedule is looked at again: the object's own clearing of its alarm is
  // reported as soon as the handler's transaction is confirmed, which is usually before this answer arrives.
  switch (result.outcome) {
    case AlarmOutcome::FIRED: ++alarmsFired; break;
    case AlarmOutcome::NOT_DUE: ++alarmsNotDue; break;
    case AlarmOutcome::FAILED: ++alarmFailures; break;
    case AlarmOutcome::UNAVAILABLE: break;
    case AlarmOutcome::DEFERRED: ++alarmDeferred;break;
    case AlarmOutcome::DELETED: ++alarmInactive;break;
    case AlarmOutcome::NAMESPACE_WAIT: break;
    case AlarmOutcome::REBUILDING: break;
    case AlarmOutcome::CLEARED: break;
    case AlarmOutcome::STOP: break;
  }
  auto again = alarms.find(key);
  const auto gone = again == alarms.end();
  const auto fields = "\"namespaceId\":" + quote(ask.namespaceId) + ",\"objectId\":" + quote(ask.objectId.substr(0, 12)) +
      ",\"facet\":" + std::to_string(ask.facetId) + ",\"atUnixMs\":" + std::to_string(ask.atUnixMs) +
      ",\"elapsedMs\":" + std::to_string(alarmMonotonicMs() - started);
  if (gone) {
    // Its schedule is gone (the object reported the clearing, or the shard left this node): the hint goes with it.
    log(result.outcome == AlarmOutcome::FIRED ? "alarm-fired" : "alarm-done", fields + ",\"scheduled\":false");
    co_return;
  }
  auto& state = again->second;
  if (state.fireToken != token) co_return;
  state.firing = false;
  auto requeue = kj::defer([this, &key, token]() {
    auto it = alarms.find(key);if (it != alarms.end() && it->second.fireToken == token) indexAlarm(key, it->second);
  });
  if (state.atUnixMs != ask.atUnixMs || state.shardEpoch != ask.shardEpoch) {
    log("alarm-completion-superseded", fields);
    co_return;
  }
  switch (result.outcome) {
    case AlarmOutcome::FIRED: {
      log("alarm-fired", fields + ",\"retries\":" + std::to_string(state.retries));
      // The WAL channel reports the committed schedule independently of the reply.
      state.retries = 0;
      state.clearing = false;
      state.notBeforeMs = alarmMonotonicMs() + 1000;
      co_return;
    }
    case AlarmOutcome::NOT_DUE: {
      log("alarm-not-due", fields + ",\"holds\":" + std::to_string(result.atUnixMs));
      if (ask.dataEpoch) {
        alarmReported({ask.namespaceId, ask.objectId, ask.tenant, ask.dataEpoch, ask.shardEpoch, ask.shard},
            ask.facetId, result.atUnixMs);
        co_return;
      }
      state.fromHint = false;
      if (result.atUnixMs == 0) {
        eraseAlarm(key);
        writeAlarmHint(ask.namespaceId, ask.objectId, ask.shard, 0, ask.facetId, ask.shardEpoch, ask.tenant);
      } else {
        state.atUnixMs = result.atUnixMs;
        state.dueObserved = false;
        state.retries = 0;
        state.clearing = false;
        state.notBeforeMs = 0;
        writeAlarmHint(ask.namespaceId, ask.objectId, ask.shard, result.atUnixMs, ask.facetId, ask.shardEpoch, ask.tenant);
      }
      co_return;
    }
    case AlarmOutcome::FAILED: {
      // A clear request loads the Worker before it clears. When it fails, the alarm stays clearing and the request
      // is sent again after the last step of the backoff; the retries are not counted again.
      if (!ask.clear) {
        ++state.retries;
        if (state.retries > ALARM_RETRY_MAX_TRIES) {
          state.clearing = true;
          log("alarm-retry-exhausted", fields);
          co_return;  // The next validated dispatch conditionally clears the stored time.
        }
        ++alarmRetries;
      }
      const uint64_t seconds = uint64_t(ALARM_RETRY_START_SECONDS) <<
          ((ask.clear ? ALARM_RETRY_MAX_TRIES : state.retries) - 1);
      // A quarter of jitter, so the retries of many objects do not land together.
      const auto jitter = seconds * 1000 / 4;
      const uint64_t delay = seconds * 1000 - jitter / 2 + (jitter ? (randomBelow(jitter)) : 0);
      state.notBeforeMs = alarmMonotonicMs() + double(delay);
      log("alarm-failed", fields + ",\"retries\":" + std::to_string(state.retries) + ",\"afterMs\":" +
              std::to_string(delay) + ",\"reason\":" + quote(result.reason.substr(0, 200)));
      co_return;
    }
    case AlarmOutcome::CLEARED:
      if (ask.dataEpoch) {
        alarmReported({ask.namespaceId, ask.objectId, ask.tenant, ask.dataEpoch, ask.shardEpoch, ask.shard},
            ask.facetId, 0);
      } else {
        eraseAlarm(key);
        writeAlarmHint(ask.namespaceId, ask.objectId, ask.shard, 0, ask.facetId, ask.shardEpoch, ask.tenant);
      }
      co_return;
    case AlarmOutcome::STOP:
      state.clearing = true;
      state.notBeforeMs = 0;
      log("alarm-no-retry", fields);
      co_return;
    case AlarmOutcome::DEFERRED:
      // The destination gate holds the whole bucket; only one alarm probes it after 200ms.
      co_return;
    case AlarmOutcome::DELETED:
      eraseAlarm(key);
      co_return;
    case AlarmOutcome::NAMESPACE_WAIT:
      state.notBeforeMs = alarmMonotonicMs() + 500;
      co_return;
    case AlarmOutcome::REBUILDING:
      KJ_IF_SOME(resume, result.resume) {
        state.rebuildWaiting = true;++alarmRebuildWaiting;
        peakAlarmRebuildWaiting = std::max(peakAlarmRebuildWaiting, alarmRebuildWaiting);
        tasks.add(alarmRebuilt(key, token, kj::mv(resume)));
      } else state.notBeforeMs = alarmMonotonicMs() + 1000;
      co_return;
    case AlarmOutcome::UNAVAILABLE: {
      // Nothing ran: this node may not own the shard any more, or the object could not be rebuilt. Not counted
      // against the retries; tried again shortly, and the shard's new owner has the hint either way.
      state.notBeforeMs = alarmMonotonicMs() + 1000;
      log("alarm-unavailable", fields + ",\"reason\":" + quote(result.reason.substr(0, 200)));
      co_return;
    }
  }
}

void AlarmSchedule::shardTaken(const std::string& namespaceId, uint32_t shard, uint64_t shardEpoch,
    const std::string& tenant) {
  if (!enabled()) return;
  tasks.add(readAlarmHints(namespaceId, shard, shardEpoch, tenant));
}

uint32_t AlarmSchedule::shardGone(const std::string& namespaceId, uint32_t shard) {
  if (alarmPublication) alarmPublication->gone(namespaceId, shard);
  uint32_t droppedAlarms = 0;
  for (auto it = alarms.begin(); it != alarms.end();) {
    if (it->second.namespaceId == namespaceId && it->second.shard == shard) {
      unindexAlarm(it->first, it->second);
      it = alarms.erase(it);
      ++droppedAlarms;
    } else {
      ++it;
    }
  }
  alarmsDropped += droppedAlarms;
  return droppedAlarms;
}

std::string AlarmSchedule::json() const {
  std::ostringstream out;
  double alarmTickP99Us = 0;uint64_t tickSeen = 0;
  for (size_t i = 0;i < alarmTickUs.size();++i) {
    tickSeen += alarmTickUs[i];
    if (tickSeen && tickSeen >= (alarmTickSamples * 99 + 99) / 100) {
      alarmTickP99Us = i == 1023 ? alarmTickMaxNs / 1000.0 : i + 1;break;
    }
  }
  out << "{\"scheduled\":" << alarms.size() << ",\"set\":" << alarmsSet << ",\"cleared\":"
      << alarmsCleared << ",\"fired\":" << alarmsFired << ",\"failed\":" << alarmFailures << ",\"retries\":"
      << alarmRetries
      << ",\"inFlight\":" << activeAlarmFires << ",\"peakInFlight\":" << peakAlarmFires
      << ",\"capacityDeferred\":" << alarmDeferred << ",\"inactiveDropped\":" << alarmInactive
      << ",\"dispatchAttempts\":" << alarmAttempts << ",\"schedulingThreadCpuNs\":" << alarmPumpCpuNs
      << ",\"waitingRebuilds\":" << alarmRebuildWaiting << ",\"peakWaitingRebuilds\":" << peakAlarmRebuildWaiting
      << ",\"rebuildWaitLimit\":" << ALARM_REBUILD_WAIT_LIMIT << ",\"preparationPending\":" << alarmPreparationCount
      << ",\"activePreparations\":" << activeAlarmPreparations
      << ",\"pausedNamespaces\":" << alarmPausedNamespaces.size() << ",\"readyBuckets\":" << alarmReadyBucketCount
      << ",\"tickSamples\":" << alarmTickSamples << ",\"tickP99Us\":" << alarmTickP99Us
      << ",\"tickMaxUs\":" << alarmTickMaxNs / 1000.0 << ",\"tickThreadCpuNs\":" << alarmTickCpuNs
      << ",\"loopMaxLagMs\":" << alarmLoopMaxLagMs
      << ",\"notDue\":" << alarmsNotDue << ",\"adopted\":" << alarmsAdopted << ",\"dropped\":"
      << alarmsDropped << ",\"hintWrites\":" << (alarmHintWrites + (alarmPublication ? alarmPublication->hintWrites : 0)) << ",\"hintFailures\":" << (alarmHintFailures + (alarmPublication ? alarmPublication->hintFailures : 0))
      << (alarmPublication ? "," + alarmPublication->json() : "")
      << (alarmDiscovery ? ",\"discovery\":" + alarmDiscovery->json() : "")
      << ",\"processInFlight\":[";
  bool first = true;
  for (const auto& [process, counts]: alarmProcessFires) {
    if (!first) out << ",";first = false;
    out << "{\"process\":" << quote(process) << ",\"inFlight\":" << counts.first << ",\"peakInFlight\":" << counts.second << "}";
  }
  out << "],\"next\":[";
  first = true;
  {
    std::vector<const AlarmState*> soonest;
    for (const auto& [key, state] : alarms) soonest.push_back(&state);
    std::sort(soonest.begin(), soonest.end(),
        [](const AlarmState* a, const AlarmState* b) { return a->atUnixMs < b->atUnixMs; });
    if (soonest.size() > 16) soonest.resize(16);
    for (const auto* state : soonest) {
      if (!first) out << ",";
      first = false;
      out << "{\"namespaceId\":" << quote(state->namespaceId.substr(0, 12)) << ",\"objectId\":"
          << quote(state->objectId.substr(0, 12)) << ",\"facet\":" << state->facetId << ",\"shard\":"
          << state->shard << ",\"atUnixMs\":" << state->atUnixMs << ",\"retries\":" << state->retries
          << ",\"fromHint\":" << (state->fromHint ? "true" : "false") << "}";
    }
  }
  out << "],\"storeClient\":" << (store ? store->stats().json() : std::string("null")) << "}";
  return out.str();
}

}  // namespace coworkerd
