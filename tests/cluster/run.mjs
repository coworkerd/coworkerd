import { membershipGeneration } from './membership-generation.mjs';
import { residentHttp } from './resident-http.mjs';
import { nativeSessionWorkingSet } from './native-session-working-set.mjs';
import assert from 'node:assert/strict';
import {outboundWorkerMeasure, outboundMeasureOptions} from './outbound-worker-measure.mjs';
import {durableBackgroundLifetime, durableBackgroundOptions} from './durable-background-lifetime.mjs';
import { existsSync, realpathSync } from 'node:fs';
import { mkdtemp, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { cases, durableGatedCases, fatalAttribution, webSocketCases, webSocketAdmissionAccounting,
  threadedAlarmRetry, threadedDatabaseRelease, webSocketLocalPlacement } from './cases.mjs';
import { Cluster } from './cluster.mjs';
import { databaseTenantTakeover } from './database-tenant-takeover.mjs';
import { bucketCensus } from './bucket-census.mjs';
import projectSeconds from './project-seconds.mjs';
import { addFaultCases } from './faults/register.mjs';
import { firstSmokeOptions, runFirstSmoke } from './faults/first-smoke.mjs';
import { partitionOptions, runPartition } from './faults/partition.mjs';
import { fixedNodeDescriptors } from './descriptor-budget.mjs';
import { configureControlPlaneAddresses, controlPlaneAddresses } from './control-plane-addresses.mjs';
import { immediateShutdown, immediateShutdownOptions } from './process-shutdown.mjs';
import { configureNodeAddresses, nodeAddresses } from './node-addresses.mjs';
import { configureNodeStateSummary, nodeStateSummary } from './node-state-summary.mjs';
import { configureEgressLimits, egressLimits } from './egress-limits.mjs';
import {outboundWorkerExample, outboundExampleOptions} from './outbound-worker-example.mjs';
import { outboundWorker, outboundWorkerLifetime, outboundWorkerHeldSocket, outboundWorkerHeaders, outboundWorkerOptions, outboundWorkerResources, outboundResourceOptions, outboundWorkerColdCancel, outboundWorkerActor } from './outbound-worker.mjs';
import { ingressPlacementDefault, ingressPlacementEnabled, ingressPlacementHopLimit, ingressPlacementSaturation, ingressPlacementAllBusy,
  ingressPlacementUnrelatedStreams, placementHoldBudget, placementHoldWorker,
  placementHopDescriptorLimit, placementStreamWorker } from './ingress-placement.mjs';
import { preparationAbandonment, preparationAbandonmentWorker } from './preparation-abandonment.mjs';
import { dispatchGeneration, dispatchGenerationWorker } from './dispatch-generation.mjs';
import { statelessCpuGrowth } from './stateless-cpu-growth.mjs';
import { statelessCpuNeighbor } from './stateless-cpu-neighbor.mjs';
import { statelessCpuBilling, billingCpuQuota, billingWorker } from './stateless-cpu-billing.mjs';
import { statelessOrigin, statelessRecovery, statelessWaits, statelessWarmOwner, statelessColdWait, statelessColdCancel,
  statelessCopyGrowth, statelessCopyEviction, statelessStreamingBuffers, statelessTenantWaitingIsolation }
  from './stateless-copy-lifecycle.mjs';
import { statelessPlacementOptions, statelessPlacementReceipt } from './stateless-placement-receipt.mjs';
import { frozenPeerReceiptOptions, statelessFrozenPeerReceipt } from './stateless-frozen-peer-receipt.mjs';
import { remoteObjectAdmission, statelessDaemonAdmission } from './stateless-daemon-admission.mjs';
import { alarmRequestLease, actorRequestLease, boundedChildRequestLeases, connectedRequestLease,
  disconnectedRequestLease, gracefulCloseRequestLease, peerPartitionRequestLease, responseDrainRequestLease,
  silentRequestLease, upgradeRequestLease }
  from './live-request-lease.mjs';
import { liveRequestCapacity } from './live-request-load.mjs';
import { localWebSocketClose } from './local-websocket-close.mjs';
import {heldSocketBindings} from './held-socket-bindings.mjs';
import {heldSocketClose} from './held-socket-close.mjs';
import {heldSocketDrain} from './held-socket-drain.mjs';
import {heldSocketTenantDeletion, socketLingerMs} from './held-socket-tenant-deletion.mjs';
import { webSocketMaximumMessage } from './websocket-maximum-message.mjs';
import { cpuLimitOptimizedLoops, memoryLimitObject, memoryLimitResizable, memoryLimitWorker }
  from './memory-limit.mjs';
import { forwardedWebSocket } from './forwarded-websocket.mjs';
import { admissionCopyLingerMs, durableWebSocketAdmission, forwardedWebSocketAdmission, webSocketResourceAdmission }
  from './websocket-resource-admission.mjs';
import { parkedWebSocketDefaultPlacement, forwardedParkedWebSocketHandoff, parkedWebSocketHomePeerProof, parkedWebSocketLifecycle, parkedWebSocketBusyHandoff }
  from './parked-websocket.mjs';
import { acceptingBinding, acceptingDurableBinding, acceptingBindingUpgrade, acceptingBindingTreeLease } from './accepting-binding.mjs';
import { durableObjectName } from './durable-object-name.mjs';
import { objectInvocationBudget } from './object-invocation-budget.mjs';
import { remoteObjectActivation } from './remote-object-activation.mjs';
import { idleReopen } from './idle-reopen.mjs';
import { startedLimitOutcome } from './started-limit-outcome.mjs';
import { acceptingNativeHttp } from './accepting-native-http.mjs';
import { acceptingNativeExit } from './accepting-native-exit.mjs';
import { acceptingAssets } from './accepting-assets.mjs';
import { acceptingControlStall } from './accepting-control-stall.mjs';
import { websocketAcceptingCpuLimit, websocketControlStall, websocketPlacedPeerFallback } from './websocket-control-stall.mjs';
import { remoteObjectControlStall } from './remote-object-control-stall.mjs';
import { configureLocalHttpRelay, forwardingLoopHttpDrain, localHttpRelay } from './local-http-relay.mjs';
import { forwardedChildWaitUntil, forwardingLoopWebSocket } from './forwarding-loop.mjs';
import { remoteCallerLease } from './remote-caller-lease.mjs';
import { syscallRegression } from './syscall-cases.mjs';
import { workerHistory } from './worker-history.mjs';
import { tenantLogDelivery } from './tenant-log-delivery.mjs';
import { sessionLossOptions, sessionLossOutcomes } from './session-loss-outcomes.mjs';

const sharedLeaseCases = {
  'live-request-lease': connectedRequestLease,
  'upgrade-request-lease': upgradeRequestLease,
  'disconnected-request-lease': disconnectedRequestLease,
  'response-drain-request-lease': responseDrainRequestLease,
  'silent-request-lease': silentRequestLease,
  'graceful-close-request-lease': gracefulCloseRequestLease,
};
const actorLeaseCases = { 'actor-request-lease': true, 'threaded-actor-request-lease': false };
const requestLeaseNode = () => ({
  ingressPlacement: true, placement: { homeProbability: 1, subcalls: 'home' },
  ingress: { tcpKeepalive: { idleSeconds: 1, intervalSeconds: 1, probes: 2 } },
});

async function checkNativeDurableEvents(cluster, kind, minimum, test) {
  await test(cluster);
  const logs = await cluster.compose(['logs', '--no-color', '--no-log-prefix', ...cluster.nodes]);
  const receipts = [...logs.matchAll(/^\[native-shared-test\] (\{[^\n]+\})$/gm)]
    .map(match => JSON.parse(match[1]))
    .filter(row => row.kind === kind && row.phase === 'prepared' && row.role === 'durable');
  assert.ok(receipts.length >= minimum, `expected at least ${minimum} prepared native ${kind} events`);
  assert.equal(new Set(receipts.map(row => row.invocationId)).size, receipts.length);
  assert.ok(receipts.every(row => row.session > 0 && row.generation > 0 && row.sequence > 0));
  if (kind === 'socket') {
    assert.ok(receipts.every(row => row.transferredBudget && row.budgetTicket > 0),
      'each managed socket event must use its own transferred execution budget');
  }
  console.log(`Verified ${receipts.length} prepared native ${kind} events.`);
}

// Give whole projects to shards, the longest first, each to the shard with the least so far. Returns the shard of
// each project, numbered from 1 by the first project in each.
export function divideProjects(seconds, count) {
  const shards = Array.from({ length: count }, () => ({ load: 0 }));
  const assigned = [];
  for (const i of [...seconds.keys()].sort((a, b) => seconds[b] - seconds[a])) {
    assigned[i] = shards.reduce((least, shard) => shard.load < least.load ? shard : least);
    assigned[i].load += seconds[i];
  }
  const order = [...new Set(assigned)];
  return assigned.map(shard => order.indexOf(shard) + 1);
}

export async function runSuite(selected, kernel, signal, options, freshAfterFailure = false, census) {
  let failed = 0;
  let next = 0;
  while (next < selected.length) {
    signal.throwIfAborted();
    const cluster = new Cluster(await mkdtemp(join(tmpdir(), 'coworkerd-cluster-')), kernel, signal, options);
    try {
      const first = next;
      if (census) cluster.firstCase = selected[first][0];
      await cluster.start();
      await cluster.reportMemory();
      while (next < selected.length) {
        signal.throwIfAborted();
        const [name, test] = selected[next++];
        if (census && name !== cluster.firstCase) await cluster.census(name);
        const started = performance.now();
        console.log(`RUN ${name}`);
        try {
          await test(cluster);
          console.log(`PASS ${name} (${((performance.now() - started) / 1000).toFixed(1)} s)`);
        } catch (error) {
          ++failed;
          console.error(`FAIL ${name}\n${error.stack}`);
          await cluster.diagnostics(name, error);
          // Close the failed project before running the next case. Never retry a failed case.
          if (freshAfterFailure) break;
        }
      }
      signal.throwIfAborted();
      if (census) {
        await cluster.compose(['stop', '--timeout', '5', ...cluster.nodes, 'apiserver']);
        census.record(JSON.parse(await cluster.census('finish')), selected.slice(first, next).map(([name]) => name));
        cluster.bucketRead = true;
      }
    } catch (error) {
      await cluster.diagnostics('suite', error);
      throw error;
    } finally {
      await cluster.close();
    }
  }
  return failed;
}

const webSocketAdmissionOptions = {
  webSocketsPerNode: 2,
  // Keep the durable pool fixed while checking the descriptor reserve.
  configureNode: () => ({ processPool: { count: 1 } }),
};

// The accounting case checks that one Worker's second request reuses its live
// native session. Sessions belong to the receiving forwarding loop, and
// SO_REUSEPORT picks that loop per TCP connection, so with several loops the
// declined upgrade can land on another loop and open that loop's own session.
// One loop keeps every connection on the same owner, as the control loop did
// before forwarding loops became the default.
const webSocketAccountingOptions = {
  ...webSocketAdmissionOptions,
  nodeEnvironment: () => ({ COWORKERD_FORWARDING_LOOPS_FOR_TEST: '1' }),
};

// Opt in only when a fixture checks which loop accepted its connection.
function affinityEnvironment(loops) {
  return {
    COWORKERD_FORWARDING_LOOPS_FOR_TEST: String(loops),
    COWORKERD_FORWARDING_HEADER_FOR_TEST: '1',
  };
}

function defaultSuites() {
  // Run the release check before other SQL work. Its sql-release tenant uses the default peer settings.
  const regularCases = {
    'ingress-placement-default': ingressPlacementDefault,
    'durable-threaded-database-release': threadedDatabaseRelease,
    ...cases,
  };
  const placementCases = {
    // Each placement scenario sets its own combination of node count, CPU load and pinned routes.
    'ingress-placement': { test: ingressPlacementEnabled },
    'ingress-placement-saturation': { test: ingressPlacementSaturation, cpuPermilleOnThird: 949 },
    'ingress-placement-all-busy': { test: ingressPlacementAllBusy, cpuPermilleOnThird: 950, fourNodes: true },
    'ingress-placement-unrelated-streams': {
      test: ingressPlacementUnrelatedStreams, cpuPermilleOnThird: 950,
      placements: [{ workerId: placementStreamWorker, nodeId: 'node-3' }],
    },
  };
  const suites = [
    // The generation check stops and restarts a member under short membership timeouts.
    { selected: [['membership-generation', membershipGeneration]], options: {
      membership: { ttlSeconds: 8, heartbeatIntervalMs: 1000, livenessGraceMs: 3500,
        listIntervalMs: 200, startupTimeoutMs: 3000, createSettleMs: 0 },
      nodeEnvironment: () => ({ COWORKERD_FORWARDING_LOOPS_FOR_TEST: '2' }),
      nodeComposeResources: { cpus: 2 },
    } },
    // The session loss test kills the process serving the in-flight calls.
    { selected: [['native-session-loss-outcomes', sessionLossOutcomes]], options: sessionLossOptions },
    // Keep the owner kill last. Seven units keep the shards balanced after removing the SQL project.
    { selected: Object.entries(regularCases), weight: 7 },
    // Admission needs a two-socket limit on the first node and a fixed descriptor budget.
    { selected: Object.entries(webSocketCases), options: webSocketAdmissionOptions },
    // Placement needs fresh close counters. Log delivery replaces the source socket, so it must run last.
    {
      selected: [['websocket-local-placement', webSocketLocalPlacement], ['tenant-log-delivery', tenantLogDelivery]],
      freshAfterFailure: true,
      weight: 2,
      options: {
        singleNode: true,
        configureNode: () => ({
          ingressPlacement: true, processPool: { count: 1 }, durableObjects: { processes: 0, peers: 0 },
        }),
      },
    },
    // The close test kills the local Worker process while a socket is open.
    { selected: [['websocket-local-close', localWebSocketClose]], options: {
      singleNode: true,
      configureNode: () => ({
        ingressPlacement: true, processPool: { count: 1 }, durableObjects: { processes: 0, peers: 0 },
      }),
      nodeEnvironment: () => ({ COWORKERD_TIMING: '1' }),
    } },
    // Forwarding stops the recovery relay.
    { selected: [['websocket-forwarded-placement', forwardedWebSocket]], options: {
      delayRecoveryPeers: true,
      configureNode: node => ({
        processPool: { count: 1 }, durableObjects: { processes: 0, peers: 0 },
        ...(node === 'node-1' && { ingressPlacement: true, placement: { homeProbability: 1 } }),
      }),
      nodeEnvironment: node => node === 'node-1' ? { COWORKERD_PATH_TIMING: '1' } :
        node === 'node-2' ? { COWORKERD_TIMING: '1' } : {},
    } },
    { selected: [['memory-limit-worker', memoryLimitWorker], ['memory-limit-object', memoryLimitObject],
      ['memory-limit-resizable', memoryLimitResizable], ['cpu-limit-optimized-loops', cpuLimitOptimizedLoops]],
    options: {
      singleNode: true,
      // A loop that its limit fails to end grows the node's memory: the container stops it at 4 GiB.
      nodeComposeResources: { mem_limit: '4g', memswap_limit: '4g' },
      configureNode: () => ({ processPool: { count: 1 }, durableObjects: { processes: 1, peers: 0 } }),
    } },
    // Measure session reuse from the registration log of a single forwarding loop.
    { selected: [['native-session-working-set', nativeSessionWorkingSet]], weight: 4, options: {
      singleNode: true,
      configureNode: () => ({ ingressPlacement: false, processPool: { count: 1 }, durableObjects: { processes: 0 } }),
      nodeEnvironment: () => ({ COWORKERD_FORWARDING_LOOPS_FOR_TEST: '1', COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST: '1' }),
    } },
    // The relay variants each create the local-http-relay tenant and start their own origin.
    { selected: [['local-http-relay', localHttpRelay]], options: {
      singleNode: true, configureNode: configureLocalHttpRelay,
    } },
    { selected: [['accepting-binding-durable', acceptingDurableBinding],
      ['accepting-binding-upgrade', acceptingBindingUpgrade]], options: {
      singleNode: true, holdPeerAcks: false,
      configureNode: () => ({ ingressPlacement: false, placement: { subcalls: 'local' },
        // Keep the service child resident while the upgrade case exercises the object modes.
        processPool: { count: 1, ordinaryCopyLingerMs: 60_000 }, durableObjects: { processes: 1, peers: 0 } }),
      nodeEnvironment: () => affinityEnvironment(2),
    } },
    // The response limit check requires a two-CPU quota while the Object is streaming.
    {
      selected: [['accepting-started-limit-outcome', startedLimitOutcome], ['idle-reopen', idleReopen]], options: {
        singleNode: true, holdPeerAcks: false,
        nodeComposeResources: { cpus: 2 },
        configureNode: () => ({ ingressPlacement: false, placement: { subcalls: 'local' },
          processPool: { count: 1 }, durableObjects: { processes: 1, peers: 0 } }),
        nodeEnvironment: () => affinityEnvironment(2),
      },
    },
    // The lease tree needs local subcalls to a single Object process with two accepting loops.
    {
      selected: [['accepting-binding-tree-lease', acceptingBindingTreeLease]], options: {
        singleNode: true, holdPeerAcks: false,
        configureNode: () => ({ ingressPlacement: false, placement: { subcalls: 'local' },
          processPool: { count: 1 }, durableObjects: { processes: 1, peers: 0 } }),
        nodeEnvironment: () => affinityEnvironment(2),
      },
    },
    // Both protocols create the accepting-binding tenant.
    ...[false, true].map(rpc => ({
      selected: [[`accepting-binding-${rpc ? 'rpc' : 'http'}`, cluster => acceptingBinding(cluster, rpc)]],
      options: {
        singleNode: true,
        configureNode: () => ({ ingressPlacement: false, placement: { subcalls: 'local' },
          processPool: { count: 1 }, durableObjects: { processes: 0 } }),
        nodeEnvironment: () => affinityEnvironment(2),
      },
    })),
    // Each loop count is fixed at startup and each run creates the accepting-native tenant.
    ...[1, 2, 4].map(loops => ({
      selected: [[`accepting-native-http-${loops}`, cluster => acceptingNativeHttp(cluster, loops)]],
      options: {
        singleNode: true,
        configureNode: () => ({ ingressPlacement: false, processPool: { count: 1 }, durableObjects: { processes: 0 } }),
        nodeEnvironment: () => affinityEnvironment(loops),
      },
    })),
    // The placement variants also create accepting-native, with ingress placement enabled at startup.
    ...[1, 2, 4].map(loops => ({
      selected: [[`accepting-placement-http-${loops}`, cluster => acceptingNativeHttp(cluster, loops)]],
      options: {
        singleNode: true,
        configureNode: () => ({ ingressPlacement: true, processPool: { count: 1 }, durableObjects: { processes: 0 } }),
        nodeEnvironment: () => affinityEnvironment(loops),
      },
    })),
    // Candidate selection counts peer grants from zero on a home with two forwarding loops.
    { selected: [['accepting-placement-candidates', cluster => ingressPlacementEnabled(cluster, { acceptingLoops: 2 })]], options: {
      configureNode: () => ({ ingressPlacement: true, placement: { homeProbability: 0 },
        processPool: { count: 1 }, durableObjects: { processes: 0 } }),
      nodeEnvironment: () => ({ COWORKERD_FORWARDING_LOOPS_FOR_TEST: '2' }),
    } },
    // Only the Object variant needs the drain gate mounted on the nodes.
    ...['object', 'service'].map(kind => ({
      selected: [[`remote-caller-lease-${kind}-2`, cluster => remoteCallerLease(cluster, kind, 2)]],
      options: {
        objectDrainGate: kind === 'object',
        nodeComposeResources: { cpus: 2 },
        configureNode: () => ({ ingressPlacement: false,
          placement: { subcalls: 'home', homeProbability: 1 },
          processPool: { count: 1 }, durableObjects: { processes: 1, peers: 0 } }),
        nodeEnvironment: () => ({ COWORKERD_FORWARDING_LOOPS_FOR_TEST: '2' }),
      },
    })),
    // The forwarded call checks for zero peer fallbacks and records background writes in an Object.
    {
      selected: [['forwarded-child-wait-until-2', forwardedChildWaitUntil]],
      options: {
        configureNode: () => ({ ingressPlacement: true, processPool: { count: 1 }, durableObjects: { processes: 1, peers: 0 } }),
        nodeEnvironment: () => affinityEnvironment(2),
      },
    },
    // The two-loop placement check pins the third node just below the busy threshold.
    { selected: [['accepting-placement-saturation', ingressPlacementSaturation]], options: {
      configureNode: () => ({ ingressPlacement: true, peerTimeoutMs: 1200, placement: { homeProbability: 1 } }),
      nodeEnvironment: node => ({ COWORKERD_FORWARDING_LOOPS_FOR_TEST: '2',
        COWORKERD_NODE_CPU_PERMILLE_FOR_TEST: node === 'node-1' || node === 'node-2' ? 950 : 949 }),
    } },
    // The two-loop partition test pauses the execution node.
    { selected: [['accepting-peer-partition', peerPartitionRequestLease]], options: {
      configureNode: requestLeaseNode,
      nodeEnvironment: () => ({ COWORKERD_FORWARDING_LOOPS_FOR_TEST: '2' }),
    } },
    // Holding peer acknowledgements affects every node in the project.
    { selected: [['accepting-durable-peer-ack', durableGatedCases['durable-peer-ack'].test]], options: {
      holdPeerAcks: true,
      nodeEnvironment: () => ({ COWORKERD_FORWARDING_LOOPS_FOR_TEST: '2' }),
    } },
    // The asset probe stalls the control loop on a two-CPU node with local subcalls.
    { selected: [['accepting-assets', acceptingAssets]], options: {
      singleNode: true, platformFixture: () => [], nodeComposeResources: { cpus: 2 },
      configureNode: () => ({ ingressPlacement: false, placement: { subcalls: 'local' },
        processPool: { count: 1 }, durableObjects: { processes: 0 } }),
      nodeEnvironment: () => ({ ...affinityEnvironment(2),
        COWORKERD_TEST_CONTROL_GATE: '/tmp/control-gate' }),
    } },
    // Each control stall creates the control-stall tenant with a different loop count.
    ...[1, 2, 4].map(loops => ({
      selected: [[`accepting-control-stall-${loops}`, cluster => acceptingControlStall(cluster, loops)]],
      options: {
        singleNode: true, platformFixture: () => [],
        configureNode: () => ({ ingressPlacement: true, loadCheck: false, quarantineProcesses: 0,
          processPool: { count: 1 }, durableObjects: { processes: 0 } }),
        nodeEnvironment: () => ({ ...affinityEnvironment(loops),
          COWORKERD_TEST_CONTROL_GATE: '/tmp/control-gate' }),
      },
    })),
    // After local binding dispatch, pause CONTROL while the upgraded socket carries the echo.
    { selected: [['accepting-binding-upgrade-control-stall', cluster => acceptingControlStall(cluster, 2, true)]], options: {
      singleNode: true, platformFixture: () => [],
      configureNode: () => ({ ingressPlacement: false, loadCheck: false, quarantineProcesses: 0,
        placement: { subcalls: 'local' }, processPool: { count: 1 }, durableObjects: { processes: 0 } }),
      nodeComposeResources: { cpus: 2 },
      nodeEnvironment: () => ({ ...affinityEnvironment(2),
        COWORKERD_TEST_CONTROL_GATE: '/tmp/control-gate' }),
    } },
    // All four routes create the websocket-control-stall tenant.
    ...[
      ['websocket-accepting-control-stall', false],
      ['websocket-accepting-placed-control-stall', true],
      ['websocket-service-control-stall', true, 'service'],
      ['websocket-asset-control-stall', false, 'assets'],
    ].map(([name, ingressPlacement, route]) => ({
      selected: [[name, cluster => websocketControlStall(cluster, route)]],
      options: {
        singleNode: true, platformFixture: () => [],
        ...(route === 'service' && { nodeComposeResources: { cpus: 2 } }),
        configureNode: () => ({ ingressPlacement, loadCheck: false, quarantineProcesses: 0,
          processPool: { count: 1 }, durableObjects: { processes: 0 } }),
        nodeEnvironment: () => ({ COWORKERD_FORWARDING_LOOPS_FOR_TEST: '2',
          COWORKERD_TEST_CONTROL_GATE: '/tmp/control-gate' }),
      },
    })),
    // Each peer scenario creates websocket-placed-fallback, even when the same peer stalls.
    ...[
      ['websocket-placed-peer-fallback'],
      ['websocket-accepting-peer-control-stall', 'ingress'],
      ['websocket-executing-peer-control-stall', 'home'],
      ['websocket-service-peer-control-stall', 'home', true],
    ].map(([name, pauseAt, withService]) => ({
      selected: [[name, cluster => websocketPlacedPeerFallback(cluster, pauseAt, withService)]],
      options: {
        delayRecoveryPeers: true, platformFixture: () => [],
        ...(pauseAt && { nodeComposeResources: { cpus: 2 } }),
        configureNode: node => ({ processPool: { count: 1 }, durableObjects: { processes: 0, peers: 0 },
          ...(node === 'node-1' && { ingressPlacement: true, placement: { homeProbability: 1 } }) }),
        nodeEnvironment: node => ({
          ...(node === 'node-1' || (node === 'node-2' && pauseAt === 'home') ?
            { COWORKERD_FORWARDING_LOOPS_FOR_TEST: '2' } : {}),
          ...((node === 'node-1' && pauseAt === 'ingress') || (node === 'node-2' && pauseAt === 'home') ?
            { COWORKERD_TEST_CONTROL_GATE: '/tmp/control-gate' } : {}),
        }),
      },
    })),
    // The CPU limit probe needs two CPUs without load checks or quarantine processes.
    { selected: [['websocket-accepting-cpu-limit', websocketAcceptingCpuLimit]], options: {
      singleNode: true, platformFixture: () => [], nodeComposeResources: { cpus: 2 },
      configureNode: () => ({ ingressPlacement: true, loadCheck: false, quarantineProcesses: 0,
        processPool: { count: 1 }, durableObjects: { processes: 0 } }),
      nodeEnvironment: () => ({ COWORKERD_FORWARDING_LOOPS_FOR_TEST: '2' }),
    } },
    // Pin the service to the only Object node and pause CONTROL on the caller and owner.
    { selected: [['remote-object-control-stall', remoteObjectControlStall]], options: {
      platformFixture: () => [],
      nodeComposeResources: { cpus: 2 },
      configureNode: node => ({ ingressPlacement: false, loadCheck: false, quarantineProcesses: 0,
        placements: [{ workerId: 'remote-object-stall/service', nodeId: 'node-2' }],
        processPool: { count: 1 }, durableObjects: { processes: node === 'node-2' ? 1 : 0, peers: 0 } }),
      nodeEnvironment: () => ({ ...affinityEnvironment(2),
        COWORKERD_TEST_CONTROL_GATE: '/tmp/control-gate' }),
    } },
    // The exit probe kills the accepting process before and after response headers.
    { selected: [['accepting-placement-exit', acceptingNativeExit]], options: {
      singleNode: true,
      configureNode: () => ({ ingressPlacement: true, loadCheck: false, quarantineProcesses: 0,
        processPool: { count: 1 }, durableObjects: { processes: 0 } }),
      nodeEnvironment: () => affinityEnvironment(2),
    } },
    // The placement drain waits for the only node to exit.
    { selected: [['accepting-placement-drain', forwardingLoopHttpDrain]], options: {
      singleNode: true,
      configureNode: () => ({ ...configureLocalHttpRelay(), quarantineProcesses: 0, drainTimeoutMs: 15000 }),
      nodeEnvironment: () => affinityEnvironment(1),
    } },
    // This relay uses the local-http-relay tenant with ingress placement disabled.
    { selected: [['accepting-native-http-lifecycle', cluster => localHttpRelay(cluster, { acceptingNative: true })]], options: {
      singleNode: true, configureNode: () => ({ ...configureLocalHttpRelay(), ingressPlacement: false }),
      nodeEnvironment: () => ({ COWORKERD_FORWARDING_LOOPS_FOR_TEST: '2' }),
    } },
    // The native HTTP drain shuts down the only node.
    { selected: [['accepting-native-http-drain', forwardingLoopHttpDrain]], options: {
      singleNode: true,
      configureNode: () => ({ ...configureLocalHttpRelay(), ingressPlacement: false, quarantineProcesses: 0, drainTimeoutMs: 15000 }),
      nodeEnvironment: () => affinityEnvironment(1),
    } },
    // The two-loop relay creates local-http-relay with ingress placement enabled.
    { selected: [['forwarding-loop-http', cluster => localHttpRelay(cluster, { acceptingNative: true })]],
      options: {
        singleNode: true, configureNode: configureLocalHttpRelay,
        nodeEnvironment: () => ({ COWORKERD_FORWARDING_LOOPS_FOR_TEST: '2' }),
      } },
    // Cases that hold peer acknowledgements need a fresh project because the gate affects every node.
    ...Object.entries(durableGatedCases).map(([name, { test, weight, nodes, membership, confirmTimeoutMs, versionDrainTimeoutMs,
      controlDurableLifecycle, delayRecoveryPeers, budgetLifetime, platformFixture, databaseAlarmFixture,
      publishPeerPorts, configureNode, nodeEnvironment, nodeComposeResources, singleNode, holdPeerAcks = true }]) => {
      const options = {
        durableFixtureNodes: nodes, holdPeerAcks, membership, confirmTimeoutMs, versionDrainTimeoutMs,
        controlDurableLifecycle, delayRecoveryPeers, budgetLifetime, platformFixture, databaseAlarmFixture,
        publishPeerPorts, configureNode, nodeEnvironment, nodeComposeResources, singleNode,
      };
      return { selected: [[name, test]], weight, options };
    }),
    ...Object.entries(placementCases).map(([name, { test, cpuPermilleOnThird, placements, fourNodes }]) => ({
      selected: [[name, test]],
      options: {
        fourNodes,
        configureNode: () => ({
          ingressPlacement: true,
          ...(placements && { placements }),
          ...(cpuPermilleOnThird && { peerTimeoutMs: 1200 }),
          placement: { homeProbability: 1 },
        }),
        nodeEnvironment: cpuPermilleOnThird ? node => ({
          COWORKERD_NODE_CPU_PERMILLE_FOR_TEST: node === 'node-1' || node === 'node-2' ? 950 : cpuPermilleOnThird,
        }) : undefined,
      },
    })),
    // Both egress probes create egress-quotas with different tracing settings.
    { selected: [['egress-limits', egressLimits]], options: { configureNode: configureEgressLimits } },
    { selected: [['held-socket-tenant-deletion', heldSocketTenantDeletion]], options: {
      singleNode: true,
      configureNode: () => ({ ingressPlacement: true, quarantineProcesses: 1, durableObjects: { processes: 0 },
        processPool: { count: 1, ordinaryCopyLingerMs: socketLingerMs } }),
    }},
    {selected: [['held-socket-bindings', heldSocketBindings], ['held-socket-close', heldSocketClose],
      ['held-socket-drain-normal', cluster => heldSocketDrain(cluster, false)],
      ['held-socket-drain-lost', cluster => heldSocketDrain(cluster, true)]], options: {
      singleNode: true, configureNode: () => ({processPool: {count: 1}}),
    }},
    // The policy example needs the same five-second egress timeout on all three nodes.
    { selected: [['outbound-worker-example', outboundWorkerExample]], options: outboundExampleOptions },
    {selected: [
      ['outbound-worker', outboundWorker],
      ['outbound-worker-lifetime', outboundWorkerLifetime],
      ['outbound-worker-held-socket', outboundWorkerHeldSocket],
    ], weight: 4, options: outboundWorkerOptions},
    // The actor needs its own egress concurrency budget on a single node.
    {selected: [['outbound-worker-actor', outboundWorkerActor]], options: {
      singleNode: true, configureNode: () => ({processPool: {count: 1},
        egress: {defaultPolicy: 'deny', timeoutMs: 5000, concurrency: 8}}),
    }},
    // The background lifetime probe uses its own streaming origin and lease timeout.
    {selected: [['durable-background-lifetime', durableBackgroundLifetime]], options: durableBackgroundOptions},
    // Only the shared resource probe traces native sessions for egress-quotas.
    { selected: [['egress-shared-resources', cluster => egressLimits(cluster, true)]],
      options: { configureNode: configureEgressLimits,
        nodeEnvironment: () => ({ COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST: '1' }) } },
    // Each abandonment probe creates preparation-abandonment with its own startup fault settings.
    { selected: [['preparation-abandonment', preparationAbandonment]], options: {
      singleNode: true, platformFixture: () => [],
      nodeEnvironment: () => ({ COWORKERD_TEST_ABANDON_PREPARATION: preparationAbandonmentWorker }),
    } },
    { selected: [['tracked-preparation-abandonment', cluster => preparationAbandonment(cluster, true)]], options: {
      singleNode: true, platformFixture: () => [],
      configureNode: () => ({ loadCheck: false }),
      nodeEnvironment: () => ({ COWORKERD_TEST_ABANDON_TRACKED_PREPARATION: preparationAbandonmentWorker }),
    } },
    { selected: [['released-preparation-abandonment', cluster => preparationAbandonment(cluster, true)]], options: {
      singleNode: true, platformFixture: () => [],
      configureNode: () => ({ loadCheck: false, ingressPlacement: false }),
      nodeEnvironment: () => ({ COWORKERD_TEST_ABANDON_RELEASED_PREPARATION: preparationAbandonmentWorker }),
    } },
    { selected: [['accepting-released-preparation-abandonment', cluster => preparationAbandonment(cluster, true)]], options: {
      singleNode: true, platformFixture: () => [],
      configureNode: () => ({ loadCheck: false, ingressPlacement: false }),
      nodeEnvironment: () => ({ COWORKERD_TEST_ABANDON_RELEASED_PREPARATION: preparationAbandonmentWorker,
        COWORKERD_FORWARDING_LOOPS_FOR_TEST: '2' }),
    } },
    // Address discovery needs published peer ports and an empty cluster address list at startup.
    { selected: [['control-plane-addresses', controlPlaneAddresses]], options: {
      publishPeerPorts: true,
      membership: { ttlSeconds: 15, heartbeatIntervalMs: 1000, livenessGraceMs: 3500, listIntervalMs: 1000 },
      configureNode: configureControlPlaneAddresses,
    } },
    // Every node listens on two networks and advertises its address on one of them.
    { selected: [['node-addresses', nodeAddresses]], options: { configureNode: configureNodeAddresses } },
    // The summary test restricts the control plane to trial loads through a proxy.
    { selected: [['node-state-summary', nodeStateSummary]], options: {
      trialOnlyProxy: true,
      membership: { ttlSeconds: 4, heartbeatIntervalMs: 1000, livenessGraceMs: 3500, listIntervalMs: 1000 },
      apiserverMembership: { ttlSeconds: 4, heartbeatIntervalMs: 1000, livenessGraceMs: 3500 },
      configureNode: configureNodeStateSummary,
    } },
    // The hook reuses an invocation ID to check the replacement dispatch slot and its lease.
    { selected: [['dispatch-generation', dispatchGeneration]], options: {
      singleNode: true, platformFixture: () => [],
      nodeEnvironment: () => ({ COWORKERD_TEST_DISPATCH_GENERATION: dispatchGenerationWorker }),
    } },
    // The neighbor latency check needs a four-CPU node without other workloads.
    { selected: [['stateless-cpu-neighbor', statelessCpuNeighbor]], options: {
      singleNode: true, nodeComposeResources: { cpus: 4 },
    } },
    // A half-CPU quota keeps the billing probe below the copy growth threshold.
    { selected: [['stateless-cpu-billing', statelessCpuBilling]], options: {
      singleNode: true, nodeComposeResources: { cpus: billingCpuQuota },
      nodeEnvironment: () => ({ COWORKERD_CPU_BILLING_WORKER_FOR_TEST: billingWorker }),
    } },
    // The single-node fixture holds four calls on one copy with streams and a slow test origin.
    { selected: [['stateless-waits', statelessWaits]], options: {
      singleNode: true, budgetLifetime: statelessOrigin,
      configureNode: () => ({ processPool: { inFlightLimit: 1 } }),
    } },
    // Tenant isolation needs a dedicated four-CPU node with a 2 GiB memory limit.
    { selected: [['stateless-tenant-waiting-isolation', statelessTenantWaitingIsolation]], options: {
      singleNode: true, nodeComposeResources: { cpus: 4, mem_limit: '2g', memswap_limit: '2g' },
      configureNode: () => ({
        ingressPlacement: true, processPool: { count: 1 }, quarantineProcesses: 0,
        durableObjects: { processes: 0, peers: 0 },
      }),
    } },
    // The warm owner check starts with no ordinary copy owners.
    { selected: [['stateless-warm-owner', statelessWarmOwner]], options: {
      singleNode: true,
      configureNode: () => ({ quarantineProcesses: 0 }),
    } },
    // The receipt check pauses the home node.
    { selected: [['stateless-frozen-peer-receipt', statelessFrozenPeerReceipt]],
      options: frozenPeerReceiptOptions },
    // Inject daemon samples on a node with no Object processes.
    { selected: [['remote-object-admission', remoteObjectAdmission]], options: {
      twoNodes: true, platformFixture: () => [], daemonSampleFixture: 'node-1',
      configureNode: node => ({ ingressPlacement: false, loadCheck: false, quarantineProcesses: 0,
        processPool: { count: 1 }, durableObjects: { processes: node === 'node-2' ? 1 : 0, peers: 0 } }),
    } },
    { selected: [['stateless-daemon-admission', statelessDaemonAdmission]], options: {
      singleNode: true, platformFixture: () => [], daemonSampleFixture: true,
      configureNode: () => ({ processPool: { count: 1 }, durableObjects: { processes: 0 } }),
    } },
    // CPU growth needs a four-CPU node with a short copy linger period and a 4 GiB limit.
    { selected: [['stateless-cpu-growth', statelessCpuGrowth]], options: {
      singleNode: true, nodeComposeResources: {cpus: 4, mem_limit: '4g', memswap_limit: '4g'},
      configureNode: () => ({ingressPlacement: true, processPool: {count: 1, ordinaryCopyLingerMs: 1500},
        quarantineProcesses: 0, durableObjects: {processes: 0, peers: 0}}),
    } },
    // Observe copy growth with a short linger period and no quarantine processes.
    { selected: [['stateless-copy-growth', statelessCopyGrowth]], options: {
      singleNode: true,
      configureNode: () => ({ quarantineProcesses: 0, processPool: { ordinaryCopyLingerMs: 1500 } }),
    } },
    // Eviction needs short, distinct timeouts for idle placement, copies and Workers.
    { selected: [['stateless-copy-eviction', statelessCopyEviction]], options: {
      singleNode: true,
      configureNode: () => ({ idleEvictMs: 2500, placement: { idleMs: 500 }, quarantineProcesses: 0, processPool: { ordinaryCopyLingerMs: 100 } }),
    } },
    { selected: [['stateless-streaming-buffers', statelessStreamingBuffers]], options: {
      singleNode: true,
      // Count only the sessions exercised by this streaming fixture. A load
      // check can retain an independent CONTROL session beside the loop sessions.
      configureNode: () => ({ loadCheck: false }),
    } },
    // These cases use distinct tenants and leave all three nodes running.
    { selected: Object.entries(sharedLeaseCases), weight: 9, options: { configureNode: requestLeaseNode } },
    // Only this project should fail the child Open for the drain tenant.
    { selected: [['bounded-child-request-leases', boundedChildRequestLeases]], options: {
      configureNode: requestLeaseNode,
      platformFixture: () => [],
      nodeEnvironment: () => ({ COWORKERD_TEST_FAIL_CHILD_OPEN: 'live-request-drain/lease-open-failure' }),
    } },
    // Pauses an execution node and reuses the disconnected-request-lease tenant.
    { selected: [['peer-partition-request-lease', peerPartitionRequestLease]],
      options: { configureNode: requestLeaseNode } },
    // Both variants create live-request-timers, with different database bindings.
    ...Object.entries(actorLeaseCases).map(([name, withD1]) => ({
      selected: [[name, cluster => actorRequestLease(cluster, withD1)]],
      options: {
        configureNode: requestLeaseNode,
        budgetLifetime: { tenant: 'live-request-timers', leaseMs: 30_000 },
      },
    })),
    { selected: [['durable-threaded-alarm-retry', threadedAlarmRetry]], options: {
      singleNode: true, alarmRetryStartMs: 16,
      configureNode: () => ({ durableObjects: { peers: 0 } }),
    } },
    // Alarm tracing needs a one-second wall limit on every node.
    { selected: [['threaded-alarm-wall-time', cluster => checkNativeDurableEvents(cluster, 'alarm', 3, alarmRequestLease)]],
      options: { alarmWallMs: 1000, nodeEnvironment: () => ({ COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST: '1' }) } },
    // The history reader follows a member across a restart with its original volume.
    { selected: [['worker-history', workerHistory]], options: { nodeComposeResources: { cpus: 2 } } },
    // The forwarding loop drain waits for the only node to exit.
    { selected: [['forwarding-loop-http-drain', forwardingLoopHttpDrain]], options: {
      singleNode: true,
      // Exercise the one ordinary generation serving the request at drain.
      configureNode: () => ({ ...configureLocalHttpRelay(), quarantineProcesses: 0, drainTimeoutMs: 15000 }),
      nodeEnvironment: () => affinityEnvironment(1),
    } },
    ...[
      // Only the local route runs on a single node.
      { routes: ['local'], singleNode: true },
      // Distinct tenants. Each checks for zero parked sockets and reserved frame bytes after close.
      { routes: ['forwarded', 'two-peers'], ingressPlacement: true },
      // Home-peer needs three nodes with ingress placement off.
      { routes: ['home-peer'] },
    ].map(({ routes, singleNode = false, ingressPlacement = false }) => ({
      selected: routes.map(route =>
        [`websocket-maximum-message-${route}`,
          (cluster, fixture) => webSocketMaximumMessage(cluster, route, fixture)]),
      options: {
        singleNode,
        // The default child budget scales with node memory. Keep room for the
        // existing 64 MiB receive reservation in its 1/8 auxiliary allowance.
        nodeComposeResources: { cpus: 2, mem_limit: '4g', memswap_limit: '4g' },
        configureNode: node => ({
          ingressPlacement: ingressPlacement && node === 'node-1',
          placement: { homeProbability: 1 },
          processPool: { count: 1 }, durableObjects: { processes: 1, peers: 0 },
        }),
      },
    })),
    ...[
      // Each local or home-peer variant reuses its route's tenant and expects fresh handoff counters.
      { routes: ['local'] },
      // Distinct tenants and execution counters on node-2 and node-3. Each case removes its gates.
      { routes: ['forwarded', 'two-peers'] },
      { routes: ['home-peer'] },
      { routes: ['local'], holdMs: 35000 }, { routes: ['home-peer'], holdMs: 35000 },
      { routes: ['local'], park: true },
      { routes: ['local'], ending: 'client' }, { routes: ['local'], ending: 'object' },
      { routes: ['home-peer'], ending: 'client' }, { routes: ['home-peer'], ending: 'object' },
      // This case kills the ingress and needs fresh two-peers counters.
      { routes: ['two-peers'], ending: 'lost-leg' },
    ].map(({ routes, holdMs, park, ending }) => ({
      selected: routes.map(route => [
        `websocket-parked-busy-${route}${holdMs ? '-long' : park ? '-park' : ending ? '-' + ending : ''}`,
        (cluster, fixture) => parkedWebSocketBusyHandoff(cluster, route, { holdMs, park, ending }, fixture),
      ]),
      // Both routes charge the same home. A failed teardown must not contaminate the next case.
      freshAfterFailure: routes.length > 1,
      options: {
        singleNode: routes.includes('local'), controlDurableLifecycle: true, writableDurableLifecycle: true,
        nodeEnvironment: () => ({ COWORKERD_TIMING: '1' }),
        durableFixtureNodes: ['node-1', 'node-2', 'node-3'],
        configureNode: node => ({
          ingressPlacement: (routes.includes('forwarded') || routes.includes('two-peers')) && node === 'node-1',
          placement: { homeProbability: 1 },
          processPool: { count: 1 }, durableObjects: { processes: 1, peers: 0 },
        }),
      },
    })),
    // Test default home selection with ingress placement enabled and one Object process per node.
    { selected: [['websocket-parked-default-placement', parkedWebSocketDefaultPlacement]], options: {
      configureNode: () => ({ ingressPlacement: true, processPool: { count: 1 },
        durableObjects: { processes: 1, peers: 0 } }),
    } },
    // The local lifecycle probe counts traced socket events on a single node.
    { selected: [['websocket-parked-lifecycle', cluster => checkNativeDurableEvents(cluster, 'socket', 4,
      parkedWebSocketLifecycle)]], options: {
      singleNode: true,
      ...(process.env.COWORKERD_TEST_SOCKET_HANDOFF_LATE === '1' && {
        controlDurableLifecycle: true, durableFixtureNodes: ['node-1'],
      }),
      configureNode: () => ({ processPool: { count: 1 }, durableObjects: { processes: 1, peers: 0 } }),
      nodeEnvironment: () => ({
        COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST: '1',
        ...((process.env.COWORKERD_TEST_SOCKET_HANDOFF_COMMIT === '1' ||
          process.env.COWORKERD_TEST_SOCKET_HANDOFF_LATE === '1') && { COWORKERD_TIMING: '1' }),
      }),
    } },
    // The forwarded handoff traces timing on the execution node alone.
    ...(process.env.COWORKERD_TEST_SOCKET_HANDOFF_PEER === '1' ? [{
      selected: [['websocket-parked-forwarded-handoff', forwardedParkedWebSocketHandoff]],
      options: {
        ...(process.env.COWORKERD_TEST_SOCKET_HANDOFF_PEER_LATE === '1' && {
          controlDurableLifecycle: true, durableFixtureNodes: ['node-2'],
        }),
        configureNode: node => ({
          processPool: { count: 1 }, durableObjects: { processes: 1, peers: 0 },
          ...(node === 'node-1' && { ingressPlacement: true, placement: { homeProbability: 1 } }),
        }),
        nodeEnvironment: node => node === 'node-2' ? { COWORKERD_TIMING: '1' } : {},
      },
    }] : []),
    // The one-peer proof needs lifecycle controls on the first two nodes with ingress placement off.
    ...(process.env.COWORKERD_TEST_SOCKET_HANDOFF_HOME_PEER === '1' ? [{
      selected: [['websocket-parked-home-peer-proof', parkedWebSocketHomePeerProof]],
      options: {
        holdPeerAcks: true, controlDurableLifecycle: true, durableFixtureNodes: ['node-1', 'node-2'],
        configureNode: () => ({
          ingressPlacement: false, processPool: { count: 1 }, durableObjects: { processes: 1, peers: 0 },
        }),
        platformFixture: () => [],
        nodeEnvironment: () => ({ COWORKERD_TIMING: '1', COWORKERD_TEST_CONTROL_GATE: '/tmp/control-gate' }),
      },
    }] : []),
    // The two-peer proof needs lifecycle controls on the second and third nodes.
    ...(process.env.COWORKERD_TEST_SOCKET_HANDOFF_HOME_PEER === '1' ? [{
      selected: [['websocket-parked-two-peer-handoff', cluster => parkedWebSocketHomePeerProof(cluster, true)]],
      options: {
        controlDurableLifecycle: true, durableFixtureNodes: ['node-2', 'node-3'],
        configureNode: node => ({
          ingressPlacement: node === 'node-1', placement: { homeProbability: 1 },
          processPool: { count: 1 }, durableObjects: { processes: 1, peers: 0 },
        }),
        platformFixture: () => [],
        nodeEnvironment: () => ({ COWORKERD_TIMING: '1', COWORKERD_TEST_CONTROL_GATE: '/tmp/control-gate' }),
      },
    }] : []),
    // This control disables socket handoff on the second node at startup.
    ...(process.env.COWORKERD_TEST_SOCKET_HANDOFF_HOME_PEER === '1' ? [{
      selected: [['websocket-parked-peer-without-handoff', cluster => parkedWebSocketHomePeerProof(cluster, false, false)]],
      options: {
        controlDurableLifecycle: true, durableFixtureNodes: ['node-2'],
        configureNode: () => ({
          ingressPlacement: false, processPool: { count: 1 }, durableObjects: { processes: 1, peers: 0 },
        }),
        nodeEnvironment: node => node === 'node-2' ? { COWORKERD_TEST_DISABLE_PEER_SOCKET_HANDOFF: '1' } : {},
      },
    }] : []),
    // The drain with default quarantine also waits for the only node to exit.
    {
      selected: [['http-drain-default-quarantine-on', forwardingLoopHttpDrain]],
      options: {
        singleNode: true,
        configureNode: () => ({ ...configureLocalHttpRelay(), drainTimeoutMs: 15000 }),
        nodeEnvironment: () => affinityEnvironment(1),
      },
    },
    { selected: [['process-shutdown-immediate', immediateShutdown]], options: immediateShutdownOptions },
    // The hop limit check pins a route on each of four nodes and limits their descriptors.
    { selected: [['ingress-placement-hop-limit', ingressPlacementHopLimit]], options: {
      fourNodes: true,
      budgetLifetime: placementHoldBudget,
      nodeComposeResources: (_node, environment) => {
        // A one-CPU quota gives the product default a predictable fixed cost.
        const override = environment.COWORKERD_FORWARDING_LOOPS_FOR_TEST;
        const limit = placementHopDescriptorLimit(Number(override ?? 1));
        return { ...(override === undefined && { cpus: 1 }), ulimits: { nofile: { soft: limit, hard: limit } } };
      },
      nodeEnvironment: () => ({
        COWORKERD_NODE_CPU_PERMILLE_FOR_TEST: '0',
      }),
      configureNode: node => ({
        ingressPlacement: node === 'node-2',
        placement: { homeProbability: 1 },
        placements: [{ workerId: placementHoldWorker, nodeId: node }],
        ingress: { webSocketsPerNode: 1 },
        loadCheck: false,
        processPool: { count: 1 },
        quarantineProcesses: 0, durableObjects: { processes: 0 },
      }),
    } },
    // The execution admission probe injects daemon samples only on the remote execution node.
    { selected: [['websocket-admission-execution', forwardedWebSocketAdmission]], options: {
      platformFixture: () => [], daemonSampleFixture: 'node-2',
      configureNode: node => ({
        processPool: { count: 1 }, durableObjects: { processes: 0, peers: 0 },
        ...(node === 'node-1' && { ingressPlacement: true, placement: { homeProbability: 1 } }),
      }),
    } },
    // The home admission probe injects samples on a single node running an Object process.
    { selected: [['websocket-admission-home', durableWebSocketAdmission]], options: {
      singleNode: true, platformFixture: () => [], daemonSampleFixture: true,
      configureNode: () => ({ processPool: { count: 1 }, durableObjects: { processes: 1, peers: 0 } }),
    } },
    // Each resource needs a different descriptor limit and only the memory case injects daemon samples.
    ...['memory', 'descriptors'].map(resource => ({
      selected: [[`websocket-admission-${resource}`, cluster => webSocketResourceAdmission(cluster, resource)]],
      options: {
        singleNode: true,
        ...(resource === 'memory' && { platformFixture: () => [], daemonSampleFixture: true }),
        nodeEnvironment: () => ({ COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST: '1' }),
        nodeComposeResources: (_node, environment) => {
          const override = environment.COWORKERD_FORWARDING_LOOPS_FOR_TEST;
          const loops = Number(override ?? 1);
          // Reserve one ordinary session and two descriptors per WebSocket.
          const sockets = resource === 'memory' ? 3 : 1;
          const limit = fixedNodeDescriptors(loops, { count: 1 }) + 1 + 2 * sockets;
          return { ...(override === undefined && { cpus: 1 }), ulimits: { nofile: { soft: limit, hard: limit } } };
        },
        // After the trial drains, a load check could open another CONTROL session during warmup.
        configureNode: () => ({
          loadCheck: false, quarantineProcesses: 0, durableObjects: { processes: 0 },
          processPool: { count: 1, ordinaryCopyLingerMs: admissionCopyLingerMs },
          ...(resource === 'memory' && { ingress: { webSocketsPerNode: 3 } }),
        }),
      },
    })),
    // Keep the HTTP project on the release response path. Append the separate
    // upgrade project so that the other cases retain their existing shards.
    { selected: [['forwarding-loop-websocket', forwardingLoopWebSocket]], options: {
      singleNode: true, configureNode: configureLocalHttpRelay,
      nodeEnvironment: () => affinityEnvironment(2),
    } },
    { selected: [['object-invocation-budget', objectInvocationBudget]], options: {
      configureNode: () => ({ ingressPlacement: false, durableObjects: { processes: 1, peers: 0 } }),
    } },
    // Keep the caller on its ingress node and serve all objects on a different node.
    { selected: [['durable-object-name', durableObjectName], ['remote-object-activation', remoteObjectActivation]], options: {
      configureNode: node => ({ ingressPlacement: false,
        durableObjects: { processes: node === 'node-2' ? 1 : 0, peers: 0 } }),
    } },
    { selected: [['database-tenant-takeover', databaseTenantTakeover]], weight: 3, options: {
      twoNodes: true,
      // Recycle idle database homes before their execution sockets exhaust
      // registration memory. The owned shards still pin all their tenants.
      configureNode: () => ({ durableObjects: { maxHomes: 32 } }),
    } },
    { selected: [['first-smoke', runFirstSmoke]], options: firstSmokeOptions },
    { selected: [['partition-quorum', runPartition]], weight: 2, options: partitionOptions() },
    { selected: [['outbound-worker-headers', outboundWorkerHeaders]], options: {
      singleNode: true, nodeEnvironment: () => ({ COWORKERD_LEASE_TTL_MS: '1000' }),
      configureNode: () => ({ processPool: { count: 1 }, egress: { defaultPolicy: 'deny', timeoutMs: 10_000 } }),
    } },
    { selected: [['outbound-worker-resources', outboundWorkerResources]], options: outboundResourceOptions },
    { selected: [['outbound-worker-measure', outboundWorkerMeasure]], weight: 2, options: outboundMeasureOptions },
    { selected: [['live-request-lease-capacity', liveRequestCapacity]], weight: 2, options: {
      configureNode: node => node === 'node-3' ? {} : ({
        ingressPlacement: true,
        placement: { homeProbability: 1 },
        processPool: { count: 1 },
        quarantineProcesses: 0, durableObjects: { processes: 0 },
      }),
    } },
  ];
  return suites;
}

export async function main(args, executeSuite = runSuite) {
  process.env.COWORKERD_TEST_SOCKET_HANDOFF_COMMIT ??= '1';
  process.env.COWORKERD_TEST_SOCKET_HANDOFF_LATE ??= '1';
  process.env.COWORKERD_TEST_SOCKET_HANDOFF_PEER ??= '1';
  process.env.COWORKERD_TEST_SOCKET_HANDOFF_PEER_LATE ??= '1';
  process.env.COWORKERD_TEST_SOCKET_HANDOFF_HOME_PEER ??= '1';
  let suites = defaultSuites();
  const namedOnly = [
    'resident-http',
    'durable-drain-traffic-50ms',
    'fatal-attribution', 'stateless-placement-receipt', 'stateless-owner-handoff', 'stateless-thread-recovery',
    'stateless-cold-wait', 'stateless-cold-cancel', 'websocket-admission-accounting',
    'outbound-worker-cold-cancel',
    'syscalls-observe', 'syscalls-enforce',
  ];
  await addFaultCases(suites, undefined, namedOnly);
  const names = suites.flatMap(({ selected }) => selected.map(([name]) => name));
  const help = [
    'Usage: node tests/cluster/run.mjs <kernel-directory> [case-name | --shard INDEX/COUNT]',
    '       node tests/cluster/run.mjs --list [--shard INDEX/COUNT]',
    '       node tests/cluster/run.mjs --list-named-only',
    `Cases: ${[...names, ...namedOnly].join('|')}`,
  ].join('\n');
  if (args[0] === '--help' && args.length === 1) return console.log(help);
  if (args[0] === '--list-named-only' && args.length === 1) return console.log(namedOnly.join('\n'));
  const invalid = () => {
    console.error(help);
    process.exitCode = 2;
  };
  const [kernelDirectory, selection, shard] = args;
  const list = kernelDirectory === '--list';
  if (!kernelDirectory) return invalid();
  if (selection === '--shard' && args.length === 3) {
    const match = /^([1-9]\d*)\/([1-9]\d*)$/.exec(shard);
    if (!match) return invalid();
    const index = Number(match[1]);
    const count = Number(match[2]);
    if (index > count || count > suites.length) return invalid();
    // A project without a measurement counts 55 s for each unit of its weight.
    const shards = divideProjects(suites.map(({ selected: [[name]], weight = 1 }) =>
      projectSeconds[name] ?? 55 * weight), count);
    suites = suites.filter((_, i) => shards[i] === index);
  } else if (args.length === 2 && !list && names.includes(selection)) {
    const suite = suites.find(({ selected }) => selected.some(([name]) => name === selection));
    suites = [{ ...suite, selected: suite.selected.filter(([name]) => name === selection) }];
  } else if (args.length === 2 && !list && selection === 'durable-drain-traffic-50ms') {
    const suite = suites.find(({ selected }) => selected[0][0] === 'durable-drain-traffic');
    const [[, runDrain]] = suite.selected;
    suites = [{ ...suite, selected: [[selection, cluster => runDrain(cluster, 50)]] }];
  } else if (args.length === 2 && !list && selection === 'resident-http') {
    suites = [false, true].map(enabled => ({
      selected: [[selection, cluster => residentHttp(cluster, enabled)]],
      options: {
        singleNode: true,
        nodeEnvironment: () => ({
          COWORKERD_LEASE_TTL_MS: '500', COWORKERD_FORWARDING_LOOPS_FOR_TEST: '1',
          COWORKERD_FORWARDING_DRAIN_DELAY_MS_FOR_TEST: '1500',
        }),
        configureNode: () => ({
          ingressPlacement: true, ingress: { residentHttpMaxInFlight: enabled ? 48 : 0 },
          processPool: { count: 1 }, durableObjects: { processes: 0, peers: 0 },
        }),
      },
    }));
  } else if (args.length === 2 && !list && selection === 'outbound-worker-cold-cancel') {
    const testBinary = process.env.COWORKERD_CLUSTER_ORDINARY_TEST_BINARY;
    if (!testBinary) throw new Error(`${selection} requires COWORKERD_CLUSTER_ORDINARY_TEST_BINARY`);
    suites = [{selected: [[selection, outboundWorkerColdCancel]], options: {
      singleNode: true, ordinaryTestBinary: resolve(testBinary), ordinaryJoinGateNode: 'node-1',
      configureNode: () => ({loadCheck: false, quarantineProcesses: 1, durableObjects: {processes: 0},
        processPool: {count: 1, ordinaryCopyLingerMs: 60_000},
        egress: {defaultPolicy: 'deny', timeoutMs: 15_000, concurrency: 1}}),
    }}];
  } else if (args.length === 2 && !list && selection === 'websocket-admission-accounting') {
    suites = [{ selected: [[selection, webSocketAdmissionAccounting]], options: webSocketAccountingOptions }];
  } else if (args.length === 2 && !list && ['syscalls-observe', 'syscalls-enforce'].includes(selection)) {
    const enforce = selection === 'syscalls-enforce';
    suites = [{
      selected: [[selection, cluster => syscallRegression(cluster, enforce)]],
      options: {
        launcherSandbox: true,
        ...(enforce && { configureNode: () => ({ sandbox: { syscalls: { mode: 'enforce', steady: { mode: 'enforce' } } } }) }),
      },
    }];
  } else if (args.length === 2 && !list && selection === 'fatal-attribution') {
    const testBinary = process.env.COWORKERD_CLUSTER_FATAL_TEST_BINARY;
    if (!testBinary) throw new Error('fatal-attribution requires COWORKERD_CLUSTER_FATAL_TEST_BINARY');
    suites = [{ selected: [['fatal-attribution', fatalAttribution]], options: { fatalTestBinary: resolve(testBinary) } }];
  } else if (args.length === 2 && !list &&
      ['stateless-placement-receipt', 'stateless-owner-handoff', 'stateless-thread-recovery',
        'stateless-cold-wait', 'stateless-cold-cancel'].includes(selection)) {
    const testBinary = process.env.COWORKERD_CLUSTER_ORDINARY_TEST_BINARY;
    if (!testBinary) throw new Error(`${selection} requires COWORKERD_CLUSTER_ORDINARY_TEST_BINARY`);
    const ordinaryTestBinary = resolve(testBinary);
    if (selection === 'stateless-placement-receipt' || selection === 'stateless-owner-handoff') {
      const transitionOnly = selection === 'stateless-owner-handoff';
      suites = [{ selected: [[selection, cluster => statelessPlacementReceipt(cluster, { transitionOnly })]],
        options: { ...statelessPlacementOptions, ordinaryTestBinary,
          // The local Open now waits to the caller's deadline. Leave the
          // ingress lease longer than its independent peer timeout.
          ...(!transitionOnly && {
            // A successful deploy trial confirms the load on its process. Run the trial
            // separately so the home process must probe before its first dispatch.
            configureNode: node => ({ ...statelessPlacementOptions.configureNode(node),
              quarantineProcesses: node === 'node-1' ? 1 : 0 }),
            nodeEnvironment: node => node === 'node-1' ? { COWORKERD_LEASE_TTL_MS: '3000' } : {},
          }),
        } }];
    } else if (selection === 'stateless-cold-wait' || selection === 'stateless-cold-cancel') {
      const test = selection === 'stateless-cold-wait' ? statelessColdWait : statelessColdCancel;
      suites = [{ selected: [[selection, test]], options: {
        ordinaryTestBinary, singleNode: true, ordinaryJoinGateNode: 'node-1',
        ...(test === statelessColdWait && { nodeEnvironment: () => ({ COWORKERD_FORWARDING_HEADER_FOR_TEST: '1' }) }),
        configureNode: node => ({ ...statelessPlacementOptions.configureNode(node),
          ingressPlacement: true, loadCheck: false, quarantineProcesses: 1, durableObjects: { processes: 0 } }),
      } }];
    } else {
      suites = [{ selected: [[selection, statelessRecovery]], options: {
        ordinaryTestBinary, singleNode: true,
        configureNode: () => ({ quarantineProcesses: 0, processPool: { ordinaryCopyLingerMs: 0 },
          sandbox: { mode: 'off', syscalls: { mode: 'off' } } }),
        nodeEnvironment: () => ({ COWORKERD_TEST_ORDINARY_START_LIMIT: '4' }),
      } }];
    }
  } else if (args.length !== 1) {
    return invalid();
  }
  if (!list && args.length === 1 && process.env.FULL_CLUSTER === 'true' && process.env.KERNEL_ARCH) {
    // Hosted archives run the mixed admission workload three times per architecture.
    // Each repetition uses a fresh cluster and the same unpacked archive.
    const mixed = suites.find(({ selected }) => selected[0][0] === 'durable-threaded-database-admission-mixed');
    suites.push(mixed, mixed);
  }
  const selectedNames = suites.flatMap(({ selected }) => selected.map(([name]) => name));
  if (list) return console.log(selectedNames.join('\n'));

  const controller = new AbortController();
  const handlers = new Map();
  for (const signal of ['SIGTERM', 'SIGINT']) {
    const abort = () => controller.abort(new Error(`Interrupted by ${signal}`));
    handlers.set(signal, abort);
    process.once(signal, abort);
  }
  const start = performance.now();
  const kernel = resolve(kernelDirectory);
  let failed = 0;
  try {
    const census = bucketCensus();
    if (shard) console.log(`Cluster shard ${shard}: ${selectedNames.join(', ')}`);
    for (const { selected, options, freshAfterFailure } of suites) {
      controller.signal.throwIfAborted();
      failed += await executeSuite(selected, kernel, controller.signal, options, freshAfterFailure, census);
    }
    console.log(`${selectedNames.length} executed, ${failed} failed`);
    const missing = census.report();
    const file = process.env.COWORKERD_CLUSTER_CENSUS_FILE;
    if (file) await writeFile(file, JSON.stringify({ shard, missing, coverage: census.coverage }) + '\n');
  } finally {
    for (const [signal, abort] of handlers) process.off(signal, abort);
    console.log(`Cluster run including setup and cleanup: ${((performance.now() - start) / 1000).toFixed(1)} s`);
  }
  if (failed) process.exitCode = 1;
}

// Older Node 22 releases lack import.meta.main. The command path may
// include a symlink even when the loader has resolved the module path.
const entry = process.argv[1];
const isMain = import.meta.main ??
  (entry && existsSync(entry) && realpathSync(entry) === realpathSync(import.meta.filename));
if (isMain) {
  main(process.argv.slice(2)).catch(error => {
    console.error(error.stack);
    process.exitCode = 1;
  });
}
