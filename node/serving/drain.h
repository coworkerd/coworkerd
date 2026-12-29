#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.

#include "serving/shared-types.h"
#include "serving/websocket-registry.h"
#include "serving/server-core.h"

#include "membership.h"
#include "durable-log-port.h"
#include "alarm-schedule.h"
#include "durable-shards.h"
#include "process-pool.h"
#include "shutdown-signals.h"

#include <kj/async-io.h>
#include <kj/async-unix.h>
#include <kj/async.h>
#include <kj/debug.h>
#include <kj/exception.h>
#include <kj/memory.h>
#include <kj/time.h>
#include <kj/timer.h>

#include <algorithm>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <iomanip>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <utility>

namespace {

template <typename T>
kj::ForkedPromise<T> forkedFulfiller(kj::Own<kj::PromiseFulfiller<T>>& fulfiller) {
  auto paf = kj::newPromiseAndFulfiller<T>();
  fulfiller = kj::mv(paf.fulfiller);
  return paf.promise.fork();
}

// The Server's exit: announce (readiness off, new roots and invocations from other
// Servers refused, member value draining), drain the in-flight call trees,
// close the children without restarting them, revoke the lease and exit.
// The first SIGTERM or SIGINT, or
// POST /__coworkerd/drain, starts it; the next signal exits at once after killing every process
// (exit code 2). A drain period of 0 stops serving, revokes the lease and exits without draining.
// Every step is a [server-drain] line and part of the record the state endpoint shows.
class DrainController final: private kj::TaskSet::ErrorHandler {
public:
  // `drainConnections` closes the ingress's idle connections and resolves once none is open.
  DrainController(ServerCore& server, coworkerd::ProcessPool& runtime, coworkerd::Membership& membership,
      coworkerd::DurableShards& shards, coworkerd::DurableLogPort& durableLog, coworkerd::AlarmSchedule& alarmSchedule,
      kj::Timer& timer, uint32_t announceDelayMs, std::function<kj::Promise<void>()> drainConnections,
      std::function<void()> cutForwardedAssets)
      : server(server), runtime(runtime), membership(membership), shards(shards), durableLog(durableLog),
        alarmSchedule(alarmSchedule), timer(timer),
        timeoutMs(server.drainTimeoutMs()), announceDelayMs(announceDelayMs), drainConnections(std::move(drainConnections)),
        cutForwardedAssets(std::move(cutForwardedAssets)) {
    server.onDrainRequested([this](std::string trigger) { begin(std::move(trigger)); });
  }
  ~DrainController() noexcept(false) { server.onDrainRequested({}); }
  kj::Promise<int> done() { return finished.addBranch(); }
  kj::Promise<void> started() { return start.addBranch(); }
  // The shards are handed over, or the drain period is over. Until then the node goes by what its own
  // rounds read of the bucket: it asks nothing more for a shard whose data is all there.
  kj::Promise<void> shardsReleased() {
    co_await started();
    KJ_IF_SOME(release, shardRelease) co_await release.addBranch();
  }
  // Resolves when the ingress listener is to close (new connections are refused from then on).
  kj::Promise<void> ingressClosed() { return ingress.addBranch(); }

  // The first signal starts the exit (or joins one already started); the next one is the emergency.
  kj::Promise<void> signals(kj::Promise<int> first, coworkerd::ShutdownSignals& received, kj::UnixEventPort& port) {
    begin(signalName(co_await first));
    emergency(signalName(co_await received.next(port)));
    co_await kj::Promise<void>(kj::NEVER_DONE);
  }

  // (objectStore) Another process holds this node's id: the same drain, ending with exit code 3 (the supervisor
  // restarts it, as a new epoch).
  void identityTaken(std::string reason) {
    if (!begun) exitCode = 3;
    server.drainStep("identity-taken", "\"reason\":\"" + jsonEscape(cleanReason(reason)) + "\"");
    begin("identity-taken");
  }

  void rootFormatChanged(std::string reason) {
    if (!begun) exitCode = 3;
    server.drainStep("durable-root-changed", "\"reason\":\"" + jsonEscape(reason) + "\"");
    begin("durable-root-changed");
  }

  void begin(std::string trigger) {
    if (begun) return;
    begun = true;
    // The supervisor still runs while the node closes outbound TCP tunnels,
    // even when the operator disabled the graceful drain.
    runtime.beginShutdown();
    if (timeoutMs == 0) {
      // The drain is off: stop serving, revoke the lease and exit.
      auto& r = server.drainRecord();
      r.trigger = trigger; r.phase = "immediate";
      server.drainStep("immediate", "\"trigger\":\"" + jsonEscape(trigger) + "\"");
      complete(exitCode);
      return;
    }
    startedAt = monotonicTimeMs();
    server.beginDrain(trigger, runtime.drainState(startedAt, timeoutMs).json);
    // A held shard can serve admitted calls, but an alarm would start
    // a new invocation. Fence scheduling and pending dispatches now.
    alarmSchedule.stop();
    startFulfiller->fulfill();
    tasks.add(announce());
    shardRelease = releaseShards().fork();
    tasks.add(sequence());
  }

  void emergency(std::string trigger) {
    if (emergencyBegun || completed) return;
    emergencyBegun = true;
    auto& r = server.drainRecord();
    r.emergency = trigger;
    r.emergencyAtUnixMs = wallTimeMsForTest();
    r.inFlightAtEmergency = server.inFlightJson(runtime.drainState(startedAt, timeoutMs).json);
    // What is in flight is lost with its process (each kill record lists it).
    auto killed = runtime.killAll("server emergency exit");
    r.emergencyKilledCalls = killed.calls; r.emergencyKilledContexts = killed.contexts;
    r.emergencyKilledProcesses = killed.processes;
    server.drainStep("emergency", "\"trigger\":\"" + jsonEscape(trigger) + "\",\"inFlight\":" + r.inFlightAtEmergency +
        ",\"killedCalls\":" + std::to_string(killed.calls) + ",\"killedContexts\":" + std::to_string(killed.contexts) +
        ",\"killedProcesses\":" + std::to_string(killed.processes));
    tasks.add(emergencyExit());
  }

private:
  static std::string signalName(int signal) { return signal == SIGINT ? "SIGINT" : "SIGTERM"; }
  void complete(int code) {
    if (completed) return;
    completed = true;
    finish->fulfill(kj::cp(code));
  }
  void taskFailed(kj::Exception&& error) override {
    server.drainStep("failed", "\"error\":\"" + jsonEscape(cleanReason(error.getDescription().cStr())) + "\"");
    complete(1);
  }

  // The authority learns of the exit; retried while the drain lasts. The Server refuses new
  // work from the announcement on whether or not this has succeeded.
  kj::Promise<void> announce() {
    if (announceDelayMs) co_await timer.afterDelay(announceDelayMs * kj::MILLISECONDS);
    while (!completed && server.drainRecord().phase != "exited") {
      try {
        co_await membership.announceDraining();
        server.drainStep("announced", "\"announcedAtUnixMs\":" + std::to_string(membership.view().drainAnnouncedAtUnixMs));
        co_return;
      } catch (const kj::Exception& error) {
        server.drainStep("announce-failed", "\"error\":\"" + jsonEscape(cleanReason(error.getDescription().cStr())) + "\"");
        const auto& status = membership.view().drainAnnounce;
        if (status.starts_with("failed: no live lease") || status.starts_with("failed: membership stopped")) co_return;
      }
      co_await timer.afterDelay(250 * kj::MILLISECONDS);
    }
  }

  // Let in-flight object requests finish within the drain period, then
  // close the durable processes before handing over registered shards.
  kj::Promise<void> releaseShards() {
    const double deadline = startedAt + timeoutMs;
    try {
      const auto held = shards.heldCount();
      const auto inFlightAtStart = runtime.durableInFlight();
      while (runtime.durableInFlight() > 0 && monotonicTimeMs() < deadline) co_await timer.afterDelay(5 * kj::MILLISECONDS);
      const auto inFlightLeft = runtime.durableInFlight();
      const auto waitedMs = monotonicTimeMs() - startedAt;
      shards.closeLocalRoutes();
      auto closed = co_await runtime.closeDurable(deadline);
      const auto closedMs = monotonicTimeMs() - startedAt;
      // Registered publication needs the original LOG epoch and membership
      // lease. The drain deadline bounds both settlement and release.
      auto registered = shards.registeredOwners();
      coworkerd::DurableShards::Released released;
      if (registered) released = co_await shards.releaseAll(deadline);
      if (!registered) {
        co_await stopLog(deadline);
        released = co_await shards.releaseAll(std::max(deadline, monotonicTimeMs()) + 10000);
      }
      std::ostringstream record;
      record << std::setprecision(17) << "{\"shards\":" << held << ",\"inFlightAtStart\":" << inFlightAtStart << ",\"inFlightLeft\":"
             << inFlightLeft << ",\"waitedMs\":" << waitedMs << ",\"processesClosedMs\":" << closedMs << ",\"close\":" << closed
             << ",\"release\":" << released.json() << ",\"releasedMs\":" << monotonicTimeMs() - startedAt << "}";
      server.drainRecord().durableObjects = record.str();
      server.drainStep("shards-released", "\"durableObjects\":" + record.str());
    } catch (const kj::Exception& error) {
      server.drainStep("shards-release-failed", "\"error\":\"" + jsonEscape(cleanReason(error.getDescription().cStr())) + "\"");
    }
  }

  kj::Promise<void> stopLog(double deadline) {
    const bool stopped = co_await durableLog.stop(std::max(deadline, monotonicTimeMs()) + 10000);
    KJ_REQUIRE(stopped, "the Durable Object log has not stopped in time");
  }

  kj::Promise<void> sequence() {
    auto& r = server.drainRecord();
    const double deadline = startedAt + timeoutMs;
    double lastProgress = 0;
    // 2. Drain: ingress requests (wherever their root executes), executions admitted here (for
    //    this or another Server) and the waitUntil work of every process reach zero.
    while (true) {
      auto state = runtime.drainState(startedAt, timeoutMs);
      const auto now = monotonicTimeMs();
      if (now - lastProgress >= 100) { r.progress = state.json; lastProgress = now; }
      if (server.ingressInFlight() == 0 && server.executionInFlight() == 0 && state.idle) {
        r.outcome = state.contextsVisible ? "drained" : "waited";
        r.progress = state.json;
        break;
      }
      if (now >= deadline) {
        // What is left is lost with its process: RESULT_UNCERTAIN, counted apart.
        r.outcome = "timeout";
        r.inFlightAtDeadline = server.inFlightJson(state.json);
        cutForwardedAssets();
        auto killed = runtime.killBusy(startedAt, timeoutMs, "server drain timeout");
        r.killedCalls = killed.calls; r.killedContexts = killed.contexts; r.killedProcesses = killed.processes;
        server.drainStep("deadline", "\"inFlight\":" + r.inFlightAtDeadline + ",\"killedCalls\":" + std::to_string(killed.calls) +
            ",\"killedContexts\":" + std::to_string(killed.contexts) + ",\"killedProcesses\":" + std::to_string(killed.processes));
        // The calls lost with their processes answer RESULT_UNCERTAIN on their own; then the ingress
        // requests still waiting on another Server are cut. Both waits are bounded: the processes are
        // closed next anyway.
        auto until = monotonicTimeMs() + 2000;
        while (server.executionInFlight() > 0 && monotonicTimeMs() < until) co_await timer.afterDelay(5 * kj::MILLISECONDS);
        if (server.ingressInFlight() > 0) server.cutIngress();
        until = monotonicTimeMs() + 2000;
        while ((server.ingressInFlight() > 0 || server.executionInFlight() > 0) && monotonicTimeMs() < until)
          co_await timer.afterDelay(5 * kj::MILLISECONDS);
        r.progress = runtime.drainState(startedAt, timeoutMs).json;
        break;
      }
      co_await timer.afterDelay(5 * kj::MILLISECONDS);
    }
    r.drainedAtUnixMs = wallTimeMsForTest();
    r.phase = "closing";
    server.drainStep("drained", "\"outcome\":\"" + r.outcome + "\",\"killedCalls\":" + std::to_string(r.killedCalls) +
        ",\"cutIngress\":" + std::to_string(server.cutIngressCount()) + ",\"inFlight\":" + server.inFlightJson(r.progress));
    // 3. Close every slot's processes; nothing new is started.
    r.close = co_await runtime.closeAll();
    r.processesClosedAtUnixMs = wallTimeMsForTest();
    r.phase = "leaving";
    server.drainStep("closed", "\"close\":" + r.close);
    // The shards' release markers are written before the node leaves the membership (releaseShards()).
    KJ_IF_SOME(release, shardRelease) co_await release.addBranch();
    // 4. The last minute of usage: every process is closed, so each execution's row has been read and
    //    counted; this is the last point at which this node may write to its own prefix, and the only one at
    //    which nothing it counted is lost.
    r.usage = co_await server.flushUsage();
    server.drainStep("usage-flushed", "\"usage\":" + r.usage);
    // The registered log also serves finish and keeps the registration
    // for outgoing object calls. Retain it until local work has drained.
    if (shards.registeredOwners()) {
      try {
        co_await stopLog(deadline);
      } catch (const kj::Exception& error) {
        // A failed stop must not strand the lease or the drain waiters.
        server.drainStep("log-stop-failed", "\"error\":\"" + jsonEscape(cleanReason(error.getDescription().cStr())) + "\"");
      }
    }
    // 5. Leave: the lease is revoked and the member key disappears at once.
    co_await membership.stop();
    r.phase = "closing-ingress";
    r.exitCode = exitCode;
    server.drainStep("revoked", "\"revokeStatus\":\"" + jsonEscape(membership.view().revokeStatus) + "\"");
    server.releaseDrainWaiters();
    // 6. The ingress closes while the event loop still runs, so that nothing a client sends is left
    //    unread at the exit: the listener first (a new connection is refused, which a client or front
    //    load balancer can retry elsewhere), then a short grace in which requests still arriving on open
    //    connections get the 503 (each response closes its connection), then the idle connections close.
    ingressFulfiller->fulfill();
    co_await timer.afterDelay(CONNECTION_GRACE_MS * kj::MILLISECONDS);
    co_await drainConnections().exclusiveJoin(timer.afterDelay(1000 * kj::MILLISECONDS));
    // The answers to GET /__coworkerd/drain?wait=1 leave before the process does.
    const auto until = monotonicTimeMs() + 500;
    while (server.pendingDrainResponses > 0 && monotonicTimeMs() < until) co_await timer.afterDelay(5 * kj::MILLISECONDS);
    r.phase = "exited";
    r.exitAtUnixMs = wallTimeMsForTest();
    server.drainStep("connections-closed");
    server.drainStep("exit", "\"record\":" + server.drainJson());
    complete(exitCode);
  }

  kj::Promise<void> emergencyExit() {
    // A short wait for the revocation at most; the member value already says draining.
    co_await membership.stop().exclusiveJoin(timer.afterDelay(250 * kj::MILLISECONDS));
    auto& r = server.drainRecord();
    r.phase = "exited";
    r.exitCode = 2;
    r.exitAtUnixMs = wallTimeMsForTest();
    server.drainStep("exit", "\"record\":" + server.drainJson());
    server.releaseDrainWaiters();
    complete(2);
  }

  ServerCore& server;
  coworkerd::ProcessPool& runtime;
  coworkerd::Membership& membership;
  coworkerd::DurableShards& shards;
  coworkerd::DurableLogPort& durableLog;
  coworkerd::AlarmSchedule& alarmSchedule;
  kj::Timer& timer;
  const uint32_t timeoutMs, announceDelayMs;
  std::function<kj::Promise<void>()> drainConnections;
  std::function<void()> cutForwardedAssets;
  static constexpr uint32_t CONNECTION_GRACE_MS = 100;
  double startedAt = 0;
  bool begun = false, emergencyBegun = false, completed = false;
  // 0, or 3 once another process holds this node's id.
  int exitCode = 0;
  kj::Own<kj::PromiseFulfiller<int>> finish;
  kj::ForkedPromise<int> finished = forkedFulfiller(finish);
  kj::Own<kj::PromiseFulfiller<void>> startFulfiller;
  kj::ForkedPromise<void> start = forkedFulfiller(startFulfiller);
  kj::Own<kj::PromiseFulfiller<void>> ingressFulfiller;
  kj::ForkedPromise<void> ingress = forkedFulfiller(ingressFulfiller);
  kj::Maybe<kj::ForkedPromise<void>> shardRelease;
  kj::TaskSet tasks{*this};
};

// The node's own membership expired (or another process took its id): it no longer owns any Durable Object shard. Every
// shard it held is given up at once (requests to them are refused from that moment on, DO_OWNER_EXPIRED), the objects'
// WebSocket connections are told to go away (1001), the requests in flight get up to a second, and the durable processes
// start again, empty -- every facet closed --, before another node can take a shard over (a TTL plus the grace after this
// node's last heartbeat by the store's clock). Stateless calls go on as before.
// `leaseDropped`: shards already given up synchronously when the lease ended at a confirmation or a heartbeat;
// their objects' facets are closed here the same way. Every lost lease closes them, also with no shard held at that
// moment: the next registration of this process waits until no durable process or WebSocket of the earlier one is left.
kj::Promise<void> watchShardOwnership(ServerCore& server, coworkerd::ProcessPool& runtime, coworkerd::DurableShards& shards,
    coworkerd::Membership& membership, kj::Timer& timer, uint32_t& leaseDropped) {
  bool expired = false;
  while (true) {
    co_await timer.afterDelay(50 * kj::MILLISECONDS);
    const auto& view = membership.view();
    const bool now = view.selfExpired || view.identityTaken;
    const auto started = monotonicTimeMs();
    uint32_t held = 0;
    bool lost = false;
    if (!now) {
      expired = false;
    } else if (!expired) {
      expired = lost = true;
      held = shards.dropAll(view.identityTaken ? "identity-taken" : "membership-expired");
    }
    held += std::exchange(leaseDropped, 0);
    if (held == 0 && !lost) continue;
    const auto told = server.webSockets().goAwayDurable("owner-expired");
    const auto inFlight = runtime.durableInFlight();
    const auto until = monotonicTimeMs() + 1000;
    while (runtime.durableInFlight() > 0 && monotonicTimeMs() < until) co_await timer.afterDelay(10 * kj::MILLISECONDS);
    const auto left = runtime.durableInFlight();
    const auto killed = runtime.resetDurable("the node's membership expired: it no longer owns the shards of its objects");
    std::cout << std::setprecision(17) << "[do-shard] {\"nodeId\":\"" << jsonEscape(server.placementConfig().serverId)
              << "\",\"event\":\"facets-closed\",\"shards\":" << held << ",\"webSockets\":" << told << ",\"inFlight\":" << inFlight
              << ",\"inFlightLeft\":" << left << ",\"processesReset\":" << killed << ",\"elapsedMs\":" << monotonicTimeMs() - started
              << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
  }
}

kj::Promise<void> sampleNodeCpu(ServerCore& server, kj::Timer& timer) {
  while (true) {
    server.sampleNodeCpu();
    co_await timer.afterDelay(1 * kj::SECONDS);
  }
}

kj::Promise<void> runLeaseReaper(ServerCore& server, kj::Timer& timer) {
  while (true) {
    co_await timer.afterDelay(
        ServerCore::LEASE_REAPER_INTERVAL_MS * kj::MILLISECONDS);
    server.reapExpiredLeases();
  }
}

}  // namespace
