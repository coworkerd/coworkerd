/*
Disposable threaded Durable Object fixture

The `cpu-events` mode calibrates finite work from native home-thread CPU samples. Events on
one actor interleave across awaits: their combined CPU must exceed a single event budget while
each stays below it, then one event alone exceeds its budget across repeated awaits. The latter
must reset only its actor tree, preserving stored state, the neighboring object and the ready child.

The `load-cancel` mode holds the first definition's cold load open with the source delay hook.
A TCP reset from its only caller ends the home event and cancels the load. A second
definition on the same home must answer with its own code, the abandoned load must be counted
as canceled, and the first definition must still load afterwards on the other home.

The `open-refusals` mode calls a namespace whose declared class is missing from the bundle,
injects a one-shot WAL readiness refusal for a working object, and opens an event while its
copy outlives the five-second recovery bound after reaching its memory limit. A Worker serving an HTTP
request opens an object after a reload selects a new active version with a failing module.

The positional single-node fixture opts in with `durableObjects.threadedTestStorage: true`.
The node creates a fresh temporary stack for the run and refuses object-store configuration, peers, and
an existing Durable Object storage directory in the fixture stack. Use this setting only with disposable
fixture deployments. Each threaded durable child starts without a persistent log channel.
The `events` mode checks an RPC read, input gating, and an RPC round trip through a neighboring
object that calls back while its caller is suspended. The `rpc-output-gate` mode observes a pending
storage confirmation before the RPC result can arrive, then independently reads the written value.
The `rpc-cpu-events` mode applies the calibrated CPU checks to method calls across awaits.
The fixture derives local namespaces from the active declarations and routes them only within the node.
Each child generation opens a fresh SQLite volume inside the fixture stack.
The `http-output-gate` mode delays the test-storage completion callback by 300 ms and observes its pending
counter before accepting a response to an unawaited write. This default-zero hook is limited to the test
role and at most 1000 ms; it does not simulate peer acknowledgments, a durable log or crash recovery.
The `http 4 64` fixture mode writes and reads two objects, checks unchanged instances after a brief
idle interval, then observes three real idle retirements and wakes. Each first wake request alternates
between a read and a write that verifies the previous stored value before replacing it. Repeated reads
check the new instance and stored value, while the child must retain its ready PID and generation.
It does not send JavaScript RPC calls.
The disposable role defaults to four home loops, capped by the startup thread limit, and 64 roots per
copy. Cold placement closes at 64 MiB or 3000 ms busy time in a four-second window. The per-object
waiting mailbox defaults to 512 events/2 MiB. Reservations keep 256 descriptors for process control and charge five per
created home, then charge 16 KiB/seven descriptors per root and 4 KiB/one descriptor per event plus
declared waiting bytes. Facets reserve their own metadata and descriptors. The capacity, queue,
pressure and overlap measurements in PR #43 cover these reservation costs. Actual body execution
remains subject to the copy/process memory limits.
The `http-overlap` mode observes 16 fully read and written 16 KiB bodies held across four facets while
same-object and neighboring-object requests continue. It records RSS, threads and descriptors, verifies
facet state and exact event-credit return, and checks the original child remains ready. The ordinary
ingress fixture uses 32 call slots so its concurrency limit does not hide durable overlap.
The `group-refusal` mode injects one empty V8-group factory result only in the disposable role, then
requires returned reservations, successful retry and the original ready child. This does not simulate
physical address-space exhaustion; `COWORKERD_DO_TEST_REFUSE_GROUP` is zero by default.
The fixture varies the home ceiling via `durableObjects.maxHomes` and the placement and mailbox limits via
`COWORKERD_DO_TEST_TREES_PER_COPY`, `COWORKERD_DO_TEST_MAILBOX_EVENTS` and
`COWORKERD_DO_TEST_MAILBOX_BYTES`. `COWORKERD_DO_TEST_PLACEMENT_BYTES` and
`COWORKERD_DO_TEST_BUSY_MS` control placement, and `COWORKERD_DO_TEST_FD_HEADROOM` sets the
descriptor headroom before accounting for the home loops. These settings apply to disposable runs.

The `shared-application-fenced` mode needs the kernel's ordinary test child
(`//src/workerd/threaded:coworkerd-threaded-ordinary-test`) as the second argument: the published child ignores
its fence gate. One receiving loop carries a held upload and a call that is then refused as fenced on the same
session. The retry must run on another owner, and the upload must still complete.

On Linux, run `node node/threaded-durable-launch.test.mjs "$NODE" "$KERNEL_DIR/coworkerd-threaded" measure 4 64`
to fill one durable child with four copies of 64 real objects each. The tool checks the next object's admission after an idle retirement
and prints baseline and saturated thread count, RSS, descriptors, and admission counters.

The `placement` mode alternates bounded synchronous work on one object with requests to new objects.
It checks quiet-copy reuse, a distinct copy after the home becomes busy, pinned existing actors,
returned event credits, and an unchanged ready child without actor resets or idle retirement.
For example, `node node/threaded-durable-launch.test.mjs "$NODE" "$KERNEL_DIR/coworkerd-threaded" placement 4 64 3000`
uses four homes, 64 roots per copy, and a 3000 ms busy threshold in the four-second window.
The last argument can vary the threshold for measurements; output includes every work and cold-request
duration plus the child's thread count, RSS, descriptors, and admission counters. These request durations
include transport and scheduling, so they are not direct samples of the kernel's synchronous busy clock.
With `placement-control 4 64 4000`, the same workload runs 32 rounds and must keep one copy;
the four-second threshold excludes busy-triggered splitting while leaving capacity and memory limits unchanged.

The queue modes set a four-event and 64 KiB mailbox. The `queues 4 64` mode measures admission for
64 objects with four events each, declaring 16 KiB per
event. It checks the four-event count limit separately using one-byte declarations, with another object
still admitted. This is a measurement before request bodies are read, not an actor execution or payload
allocation workload. It records reservations, RSS, threads and descriptors, cancels the queued calls,
and checks that reservations and descriptors return to baseline. The final argument varies the object count.
The `queue-limit 4 64` mode sets a descriptor limit of 512 on its durable child. It asserts refusal
at the reservation ceiling, continued control access,
256 descriptors of headroom and full credit return. `queue-memory 4 256` sets a 128 MiB process budget
and checks refusal at its 16 MiB admission memory ceiling. These queue modes verify the original ready
PID and generation after release. They do not execute Worker events or exercise V8 allocation failure.
*/

import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { chmod, copyFile, mkdir, mkdtemp, readFile, readdir, rm, symlink, unlink, writeFile } from 'node:fs/promises';
import { get } from 'node:http';
import { createRequire } from 'node:module';
import { createConnection, createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { promisify } from 'node:util';
import { pinnedIngress } from '../tests/cluster/pinned-ingress.mjs';
import { fencedBesideUpload, servedBeside } from './native-receipt-checks.mjs';

const [nodeBinary, threaded, scenario, homeArg = '8', treeArg = '64', busyArg = '3000'] = process.argv.slice(2);
const measure = scenario === 'measure';
const httpLifecycle = scenario === 'http';
const homeReservation = scenario === 'home-reservation';
const homeResource = scenario === 'home-resource';
// DurableStorage::TREE_DESCRIPTORS includes the writer and pinned reader
// (main file and WAL each), shared SHM, WAL shipping and the facet index.
const treeDescriptors = 7;
// Leave room for the seventh tree and event, but not its five-descriptor home.
const homeResourceBudget = 6 * (5 + treeDescriptors + 1) + treeDescriptors + 1;
const warmCopies = scenario === 'warm-copies';
const events = scenario === 'events';
const rpcCpu = scenario === 'rpc-cpu-events';
const cpuEvents = scenario === 'cpu-events' || rpcCpu;
const loadCancel = scenario === 'load-cancel';
const openRefusals = scenario === 'open-refusals';
const httpIsolation = scenario === 'http-isolation';
const rpcOutputGate = scenario === 'rpc-output-gate';
const outputGate = scenario === 'http-output-gate' || rpcOutputGate;
const httpMemory = scenario === 'http-memory';
const groupRefusal = scenario === 'group-refusal';
const overlap = scenario === 'http-overlap';
const overlapRequestsPerFacet = 4;
const sharedExitRole = scenario === 'shared-application-exit' ? 'ordinary'
  : scenario === 'shared-application-durable-exit' ? 'durable' : undefined;
const sharedFence = scenario === 'shared-application-fenced';
const sharedRetire = scenario === 'shared-application-retiring';
const plannedRotation = scenario === 'shared-application-planned-rotation';
const coldPlacement = scenario === 'shared-application-cold-placement';
const cancelRegistration = scenario === 'shared-application-registration-cancel';
const sharedRegistration = scenario === 'shared-application-concurrent-registration' || cancelRegistration;
const sharedSlowReader = scenario === 'shared-application-slow-reader';
const sharedWireBounds = scenario === 'shared-application-wire-bounds';
const sharedWriteCredits = scenario === 'shared-application-write-credits';
const sharedWebSocket = scenario === 'shared-application-websocket';
const sharedJsRpc = scenario === 'shared-application-js-rpc';
const sharedApplication = scenario === 'shared-application' || sharedExitRole !== undefined ||
  sharedFence || sharedRetire || plannedRotation || coldPlacement || sharedRegistration || sharedSlowReader || sharedWireBounds ||
  sharedWriteCredits || sharedWebSocket || sharedJsRpc;
const coldRegistration = scenario === 'session-registration-cold-abandon';
const registrationCapacity = scenario === 'session-registration-capacity';
const memoryPlacementMiB = httpMemory ? Number(busyArg) : 64;
if (httpMemory) assert.ok(Number.isInteger(memoryPlacementMiB) && memoryPlacementMiB >= 8 && memoryPlacementMiB <= 64);
const boundedEvents = events || httpIsolation;
const queueLimit = scenario === 'queue-limit';
const queueMemory = scenario === 'queue-memory';
const queues = scenario === 'queues' || queueLimit || queueMemory;
const mailboxBytes = queues ? 64 * 1024 : 2 * 1024 * 1024;
const placementControl = scenario === 'placement-control';
const placement = scenario === 'placement' || placementControl;
const exerciseEvents = loadCancel || openRefusals || cpuEvents || warmCopies || boundedEvents || measure || placement || httpLifecycle || outputGate || httpMemory || groupRefusal || overlap || sharedApplication;
const homeCount = Number(homeArg);
const treesPerHome = Number(treeArg);
const maxHomes = overlap ? 4
  : homeReservation || warmCopies || loadCancel || coldPlacement ? 2
  : cpuEvents ? 1
  : queues || measure || placement || httpLifecycle || httpMemory ? homeCount
  : undefined;
if (measure || placement) {
  assert.ok(Number.isInteger(homeCount) && homeCount >= 1 && homeCount <= 32);
  assert.ok(Number.isInteger(Number(busyArg)) && Number(busyArg) > 0 && Number(busyArg) <= 4000);
  assert.ok(Number.isInteger(treesPerHome) && treesPerHome >= 2 && treesPerHome <= 128);
}
if (placementControl) assert.equal(Number(busyArg), 4000);
if (queues) assert.ok(Number.isInteger(treesPerHome) && treesPerHome >= 1 && treesPerHome <= 4096);
const exec = promisify(execFile);
const scratch = await mkdtemp(join(tmpdir(), 'cwkd-durable-'));
const ingressClients = [];
const ordinaryGate = join(scratch, 'ordinary');
const sharedRotationGate = join(scratch, 'shared-rotation');
const sharedRegistrationGate = join(scratch, 'shared-registration');
const env = {
  ...Object.fromEntries(Object.entries(process.env).filter(([key]) => !/^(COWORKERD_|WORKERD_)/.test(key))),
  TMPDIR: scratch,
  ...(sharedApplication || coldRegistration || registrationCapacity
    ? { COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST: '1' } : {}),
  ...(sharedWireBounds ? { COWORKERD_NATIVE_SHARED_WRITE_TRACE_FOR_TEST: '1' } : {}),
  // One receiving loop keeps every connection on one native session per route,
  // so the fenced call shares the held upload's session.
  ...(sharedFence ? { COWORKERD_TEST_ORDINARY_JOIN_GATE: ordinaryGate, COWORKERD_FORWARDING_LOOPS_FOR_TEST: '1' } : {}),
  ...(sharedRetire || plannedRotation || coldPlacement
    ? { COWORKERD_NATIVE_SHARED_HOLD_OPEN_FOR_TEST: sharedRotationGate } : {}),
  ...(coldPlacement ? { COWORKERD_DO_TEST_TREES_PER_COPY: '2' } : {}),
  ...(sharedRegistration ? { COWORKERD_NATIVE_SHARED_HOLD_REGISTRATION_FOR_TEST: sharedRegistrationGate } : {}),
  ...(outputGate ? { COWORKERD_DO_TEST_COMMIT_DELAY_MS: '300' } : {}),
  ...(homeResource ? { COWORKERD_DO_TEST_FD_HEADROOM: String(512 - homeResourceBudget) } : {}),
  ...(registrationCapacity ? { COWORKERD_DO_TEST_FD_HEADROOM: '506' } : {}),
  ...(groupRefusal ? { COWORKERD_DO_TEST_REFUSE_GROUP: '1' } : {}),
  ...(openRefusals ? { COWORKERD_DO_TEST_LIFECYCLE_DIR: join(scratch, 'lifecycle') } : {}),
  ...(loadCancel ? { COWORKERD_THREADED_SOURCE_DELAY_FOR_TEST: '2500',
    COWORKERD_LEASE_TTL_MS: '4000' } : {}),
  ...(httpMemory ? { COWORKERD_DO_TEST_PLACEMENT_BYTES: String(memoryPlacementMiB * 1024 * 1024) } : {}),
  ...(queues ? { COWORKERD_DO_TEST_MAILBOX_EVENTS: '4',
    COWORKERD_DO_TEST_MAILBOX_BYTES: String(mailboxBytes) } : {}),
  ...(queueMemory ? { COWORKERD_THREADED_MEMORY_BYTES: String(128 * 1024 * 1024) } : {}),
  ...(cpuEvents ? { COWORKERD_CPU_LIMIT_MS: '250', COWORKERD_THREADED_TRACE_FOR_TEST: '1' } : {}),
  ...(boundedEvents ? {
    COWORKERD_CPU_LIMIT_MS: '250',
    COWORKERD_THREADED_TRACE_FOR_TEST: '1',
  } : {}),
  ...(measure || placement || httpLifecycle || httpMemory ? {
    COWORKERD_DO_TEST_TREES_PER_COPY: treeArg,
    ...(placement ? { COWORKERD_DO_TEST_BUSY_MS: busyArg } : {}),
  } : {}),
};
const fixture = join(scratch, 'fixture');
const configPath = join(fixture, 'node.json');
const manifestPath = join(fixture, 'workers', 'manifest.json');
const descriptorLimitedThreaded = join(fixture, 'threaded-fd-limit');
const workerId = 'counter';
const token = 'fixture-management-placeholder';
const configuredCpuLimitMs = cpuEvents || boundedEvents ? 500 : openRefusals ? 250 : scenario === undefined ? 1200 : undefined;
const config = {
  nodeId: 'fixture',
  ...(configuredCpuLimitMs === undefined ? {} : { cpuLimitMs: configuredCpuLimitMs }),
  ...(httpMemory || openRefusals ? { memoryLimitMiB: 128 } : {}),
  durableObjects: {
    processes: 1, threadedTestStorage: true, maxHomes, ...(measure || placement || queues || httpLifecycle || httpMemory ? { residentObjects: 0 } : {}),
  },
  processPool: { count: exerciseEvents ? 1 : 0, inFlightLimit: overlap ? 32 : Math.max(8, maxHomes ?? 0),
    ...(queueLimit || homeResource || registrationCapacity ? { threadedExecutable: descriptorLimitedThreaded } : {}) },
  quarantineProcesses: 0,
  sandbox: { mode: 'off', syscalls: { mode: 'off' } },
  peerListenAddress: '127.0.0.1:0',
  hostCheck: { intervalMs: 0 },
  management: { token },
};

const args = port => [manifestPath, threaded, `127.0.0.1:${port}`, '127.0.0.1:0', '127.0.0.1:0', configPath];
const writeConfig = value => writeFile(configPath, JSON.stringify(value));

async function refuseStart(pattern) {
  await assert.rejects(exec(nodeBinary, args(0), { env, timeout: 3000 }), error => {
    assert.equal(error.code, 1);
    assert.match(error.stderr, pattern);
    return true;
  });
  assert.deepEqual(await readdir(scratch), ['fixture']);
}

function reservePort() {
  return new Promise((resolve, reject) => {
    const socket = createServer();
    socket.on('error', reject);
    socket.listen(0, '127.0.0.1', () => {
      const { port } = socket.address();
      socket.close(error => error ? reject(error) : resolve(port));
    });
  });
}

function sendPreface(path, preface) {
  return new Promise((resolve, reject) => {
    const socket = createConnection(path, () => socket.write(preface));
    socket.setTimeout(1000, () => socket.destroy(new Error('admission response timed out')));
    socket.once('error', reject);
    socket.once('data', bytes => {
      socket.setTimeout(0);
      resolve({ socket, receipt: bytes.subarray(0, 1).toString() });
    });
    socket.once('end', () => reject(new Error('admission closed without a response')));
  });
}

async function readOrdinaryRoleRefusal(socketPath) {
  const socket = createConnection(socketPath, () => socket.write('T'));
  socket.setTimeout(1000, () => socket.destroy(new Error('ordinary role refusal did not close')));
  const chunks = [];
  for await (const chunk of socket) chunks.push(chunk);
  return Buffer.concat(chunks).toString();
}

function readThreadedResponse(socketPath) {
  return new Promise((resolve, reject) => {
    const socket = createConnection(socketPath, () => {
      socket.write('GET /__coworkerd/threaded HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n');
    });
    const chunks = [];
    socket.on('data', chunk => chunks.push(chunk));
    socket.once('error', reject);
    // The test also counts the child's open descriptors. The response body can
    // arrive before the child closes the probe's own descriptor.
    socket.once('end', () => {
      try {
        const response = Buffer.concat(chunks).toString();
        assert.match(response, /^HTTP\/1\.1 200 /);
        const headersEnd = response.indexOf('\r\n\r\n');
        assert.ok(headersEnd > 0);
        resolve({
          headers: response.slice(0, headersEnd),
          body: JSON.parse(response.slice(headersEnd + 4)),
        });
      } catch (error) {
        reject(error);
      }
    });
  });
}

async function readThreaded(socketPath) {
  return (await readThreadedResponse(socketPath)).body;
}

async function readAdmission(socketPath) {
  return (await readThreaded(socketPath)).durableAdmission;
}

function assertOnlyNativeSocketReservations(admission, expectedSockets) {
  const {nativeSocketReservedBytes, nativeSocketReservedDescriptors, reservedBytes, reservedDescriptors} = admission;
  const state = JSON.stringify(admission);
  assert.equal(nativeSocketReservedDescriptors, expectedSockets, state);
  assert.ok(Number.isSafeInteger(nativeSocketReservedBytes) &&
    (expectedSockets === 0 ? nativeSocketReservedBytes === 0 : nativeSocketReservedBytes > 0), state);
  assert.equal(reservedBytes, nativeSocketReservedBytes, state);
  assert.equal(reservedDescriptors, nativeSocketReservedDescriptors, state);
}

async function durableSessionCount(port, token, child) {
  const response = await fetch(`http://127.0.0.1:${port}/__coworkerd/state`, {
    headers: { Authorization: `Bearer ${token}` }, signal: AbortSignal.timeout(1000),
  });
  assert.equal(response.status, 200);
  const {executions} = await response.json();
  const sessions = new Map();
  for (const row of executions) {
    if (row.processId !== child.processId || row.processGeneration !== child.generation) continue;
    for (const attempt of row.openAttempts ?? []) {
      if (attempt.outcome !== 'prepared') continue;
      const owner = `${attempt.nodeOwner}:${attempt.owner}:${attempt.ownerIncarnation}`;
      const previous = sessions.get(owner);
      if (previous !== undefined) assert.equal(attempt.session, previous, 'one native session per pair of owners');
      sessions.set(owner, attempt.session);
    }
  }
  assert.ok(sessions.size > 0, 'the durable child has a prepared native session');
  assert.equal(new Set(sessions.values()).size, sessions.size);
  return sessions.size;
}

async function readProcessResources(pid) {
  const status = await readFile(`/proc/${pid}/status`, 'utf8');
  return {
    threads: Number(status.match(/^Threads:\s+(\d+)/m)[1]),
    rssKiB: Number(status.match(/^VmRSS:\s+(\d+) kB/m)[1]),
    descriptors: (await readdir(`/proc/${pid}/fd`)).length,
  };
}

// One reading can be too high: the child answers a status probe before it closes the probe's own descriptor,
// and Linux still counts a joined thread for a moment. Wait until the descriptors and the threads are the
// expected ones or, without an expectation, until two readings agree. Returns the last reading.
async function settledProcessResources(pid, expected) {
  const same = (a, b) => a.descriptors === b.descriptors && a.threads === b.threads;
  let last = await readProcessResources(pid);
  for (const until = performance.now() + 2000; performance.now() < until;) {
    if (expected && same(last, expected)) return last;
    await delay(20);
    const next = await readProcessResources(pid);
    if (!expected && same(next, last)) return next;
    last = next;
  }
  return last;
}

function durablePreface(objectId, invocationId, queuedBytes, expiry = process.hrtime.bigint() + 5_000_000_000n, definition = 'fixture') {
  return 'D' + JSON.stringify({
    namespaceId: 'a'.repeat(64), objectId, invocationId, className: 'Counter', definition,
    uniqueKey: 'coworkerd-do-root-v1-' + 'a'.repeat(64), storageId: objectId,
    generation: '1', dataEpoch: '1', shardEpoch: '1', openId: '1',
    queuedBytes: String(queuedBytes), expiresMonotonicNs: String(expiry),
  }) + '\n';
}

async function waitForAdmission(path, waiting, homeSessions = 0, { running, workerThreads, retainedAttemptBytes } = {}) {
  let state;
  const until = performance.now() + 2000;
  do {
    state = await readAdmission(path);
    if (state.waiting === waiting && state.homeSessions === homeSessions &&
        (running === undefined || state.running === running) &&
        (retainedAttemptBytes === undefined || state.retainedAttemptBytes === retainedAttemptBytes) &&
        (workerThreads === undefined || state.workerThreads === workerThreads)) return state;
    await delay(20);
  } while (performance.now() < until);
  const expected = JSON.stringify({ waiting, homeSessions, running, workerThreads, retainedAttemptBytes });
  assert.fail(`Admission counters did not reach ${expected}: ${JSON.stringify(state)}`);
}

let child, exited;
let diagnostics = '';
let sharedDiagnostics = '';
let sharedNodeOutput = '';
fixtureRun: try {
  const modules = join(fixture, 'workers', workerId, 'v1');
  await mkdir(modules, { recursive: true });
  if (queueLimit || homeResource || registrationCapacity) {
    await copyFile(new URL('./threaded-durable-fd-limit.test.sh', import.meta.url), descriptorLimitedThreaded);
    await chmod(descriptorLimitedThreaded, 0o755);
    await symlink(threaded, `${descriptorLimitedThreaded}.target`);
  }
  const source = exerciseEvents ? `
    import { DurableObject } from "cloudflare:workers";
    const DEFINITION = "first";
    let isolate;
    let inputGate = "idle";
    let ordinaryHeld = 0;
    let ordinaryDownloadBytes = 0;
    const heldUploads = new Set();
    let releaseHeldUploads = false;
    const ordinaryEntries = new Map();
    export class Counter extends DurableObject {
      instance = crypto.randomUUID();
      latch;
      echoNativeValue(bytes) {
        this.sharedRpcCalls = (this.sharedRpcCalls ?? 0) + 1;
        return {bytes, count: this.sharedRpcCalls};
      }
      async fetch(request) {
        isolate ??= crypto.randomUUID();
        const query = new URL(request.url).searchParams;
        if (query.has("exceedCopyMemory")) {
          this.allocation = new Uint8Array(256 * 1024 * 1024).fill(1);
        }
        if (query.has("plannedRotation")) {
          const audit = query.getAll("audit");
          if (audit.length > 0) return Response.json(Object.fromEntries(await this.ctx.storage.get(audit)));
          const marker = query.get("marker");
          const entries = (await this.ctx.storage.get(marker) ?? 0) + 1;
          await this.ctx.storage.put(marker, entries);
          return Response.json({marker, entries});
        }
        if (query.has("nativeShared")) {
          const marker = query.get("marker");
          this.sharedEntries ??= new Map();
          this.sharedEntries.set(marker, (this.sharedEntries.get(marker) ?? 0) + 1);
          if (query.has("hold")) {
            this.sharedHeld = (this.sharedHeld ?? 0) + 1;
            try {
              if (query.has("suspend")) await new Promise(() => {});
              else await request.text();
            } finally { --this.sharedHeld; }
          }
          return Response.json({marker, entries: this.sharedEntries.get(marker), held: this.sharedHeld ?? 0,
            instance: this.instance});
        }
        if (query.has("definition")) return Response.json({definition: DEFINITION, isolate});
        if (query.has("sliceWaiting")) return Response.json(this.slicePart ?? 0);
        if (query.has("sliceRelease")) {
          this.sliceLatch.resolve();
          return Response.json("released");
        }
        if (query.has("sliceWork")) {
          return Response.json(await this.sliceWork(Number(query.get("sliceWork")), Number(query.get("parts"))));
        }
        if (query.has("work")) return Response.json(this.work(Number(query.get("work"))));
        if (query.has("allocateMiB")) {
          const size = Number(query.get("allocateMiB"));
          if (!Number.isInteger(size) || size < 1 || size > 120) {
            return new Response("invalid allocation size", {status: 400});
          }
          this.allocation = new Uint8Array(size * 1024 * 1024);
          this.allocation.fill(1);
        }
        if (query.has("hold")) {
          this.latch = Promise.withResolvers();
          if (query.has("cancelable")) {
            request.signal.addEventListener("abort", () => {
              this.aborts = (this.aborts ?? 0) + 1;
              this.latch.resolve();
            }, {once: true});
          }
          await this.latch.promise;
          this.latch = undefined;
        }
        if (query.has("waiting")) return Response.json(this.latch !== undefined);
        if (query.has("aborts")) return Response.json(this.aborts ?? 0);
        if (query.has("release")) this.latch.resolve();
        if (query.has("nested")) {
          const next = this.env.COUNTERS.get(this.env.COUNTERS.idFromName("/other"));
          return Response.json(await next.value());
        }
        if (query.has("facet")) {
          const facet = this.ctx.facets.get("facet", () => ({class: this.ctx.exports.Counter}));
          const target = new URL("https://fixture.invalid/");
          for (const action of ["overlapHold", "overlapState", "overlapRelease"]) {
            if (query.has(action)) target.searchParams.set(action, "");
          }
          return facet.fetch(target.href, request.method === "POST"
            ? { method: "POST", body: await request.text() } : {});
        }
        if (query.has("overlapState")) {
          const heldAtEntry = this.heldPayloads ?? 0;
          if (heldAtEntry < ${overlapRequestsPerFacet}) {
            this.overlapReady ??= Promise.withResolvers();
            await this.overlapReady.promise;
          }
          return new Response(null, {status: 204, headers: {
            "x-held-payloads": String(this.heldPayloads),
            "x-held-payloads-at-entry": String(heldAtEntry),
          }});
        }
        if (query.has("overlapRelease")) {
          this.overlapReleased = true;
          return Response.json(this.heldPayloads);
        }
        if (query.has("overlapHold")) {
          const payload = await request.text();
          await this.ctx.storage.put("overlap", payload);
          this.heldPayloads = (this.heldPayloads ?? 0) + 1;
          if (this.heldPayloads === ${overlapRequestsPerFacet}) this.overlapReady?.resolve();
          try {
            while (!this.overlapReleased) await scheduler.wait(10);
          } finally { --this.heldPayloads; }
          return Response.json({instance: this.instance, isolate, bytes: payload.length});
        }
        if (query.has("gateState")) return Response.json(inputGate);
        if (query.has("releaseGate")) {
          inputGate = "released";
          return Response.json(inputGate);
        }
        if (query.has("inputGate")) {
          await this.ctx.blockConcurrencyWhile(async () => {
            inputGate = "held";
            try {
              while (inputGate === "held") await scheduler.wait(5);
              await this.ctx.storage.put("counter", "after input gate");
            } finally { inputGate = "idle"; }
          });
        }
        if (query.has("outputGate")) {
          this.ctx.storage.put("outputGate", "http write");
          return Response.json("http committed");
        }
        if (query.has("readOutputGate")) {
          return Response.json(await this.ctx.storage.get("outputGate"));
        }
        if (query.has("cpu")) {
          await Promise.resolve();
          for (;;) {}
        }
        if (query.has("sqlCpu")) {
          this.ctx.storage.sql.exec("WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1000000000) SELECT count(*) FROM n").one();
        }
        if (query.has("expect") && await this.ctx.storage.get("counter") !== query.get("expect")) {
          return new Response("previous value mismatch", {status: 409});
        }
        if (request.method === "POST") await this.ctx.storage.put("counter", await request.text());
        return Response.json({instance: this.instance, isolate, counter: await this.ctx.storage.get("counter")});
      }
      work(iterations) {
        if (!Number.isInteger(iterations) || iterations < 1 || iterations > 200000000) {
          throw new Error("invalid work size");
        }
        let checksum = 1;
        for (let i = 0; i < iterations; ++i) checksum = Math.imul(checksum, 1664525) + i | 0;
        return {instance: this.instance, isolate, checksum};
      }
      async sliceWork(iterations, parts) {
        if (![2, 4].includes(parts)) throw new Error("invalid slices");
        for (let part = 1; part <= parts; ++part) {
          this.sliceChecksum = this.work(iterations).checksum;
          this.slicePart = part;
          if (part < parts) {
            this.sliceLatch = Promise.withResolvers();
            await this.sliceLatch.promise;
          }
        }
        this.slicePart = 0;
        return {instance: this.instance, isolate, counter: await this.ctx.storage.get("counter")};
      }
      writeThroughRpc() {
        this.ctx.storage.put("outputGate", "rpc write");
        return "rpc committed";
      }
      async roundTrip() {
        this.order = ["begin"];
        const peer = this.env.COUNTERS.get(this.env.COUNTERS.idFromName("/other"));
        const instance = await peer.callBack();
        this.order.push("end");
        return {order: this.order, instance};
      }
      async callBack() {
        const caller = this.env.COUNTERS.get(this.env.COUNTERS.idFromName("/first"));
        return await caller.recordNested();
      }
      recordNested() { this.order.push("nested"); return this.instance; }
      async value() { return this.ctx.storage.get("counter"); }
    }
    export default { async fetch(request, env) {
      const url = new URL(request.url);
      if (url.searchParams.has("nativeOrdinary")) {
        isolate ??= crypto.randomUUID();
        const marker = url.searchParams.get("marker");
        ordinaryEntries.set(marker, (ordinaryEntries.get(marker) ?? 0) + 1);
        if (url.searchParams.has("websocket")) {
          const pair = new WebSocketPair();
          pair[1].binaryType = "arraybuffer";
          pair[1].accept();
          pair[1].addEventListener("message", event => pair[1].send(event.data));
          return new Response(null, {status: 101, webSocket: pair[0]});
        }
        if (url.searchParams.has("download")) {
          const total = 16 * 1024 * 1024;
          let produced = 0;
          const body = new ReadableStream({
            pull(controller) {
              const chunk = new Uint8Array(64 * 1024).fill(117);
              controller.enqueue(chunk);
              ordinaryDownloadBytes += chunk.byteLength;
              produced += chunk.byteLength;
              if (produced === total) controller.close();
            },
          });
          return new Response(body, {headers: {"content-length": String(total)}});
        }
        if (url.searchParams.has("downloadProgress")) {
          return Response.json({instance: isolate, entries: ordinaryEntries.get(marker), ordinaryDownloadBytes});
        }
        if (url.searchParams.has("holdUpload")) {
          heldUploads.add(marker);
          try {
            while (!releaseHeldUploads) await scheduler.wait(5);
            const reader = request.body.getReader();
            let bytes = 0;
            let valid = true;
            for (;;) {
              const {value, done} = await reader.read();
              if (done) break;
              bytes += value.byteLength;
              valid = valid && value.every(byte => byte === 121);
            }
            return Response.json({bytes, valid});
          } finally {
            heldUploads.delete(marker);
          }
        }
        if (url.searchParams.has("releaseUploads")) releaseHeldUploads = true;
        if (url.searchParams.has("wireState")) {
          return Response.json({instance: isolate, uploads: heldUploads.size, ordinaryDownloadBytes});
        }
        if (url.searchParams.has("hold")) {
          ++ordinaryHeld;
          try {
            if (url.searchParams.has("suspend")) await new Promise(() => {});
            else await request.text();
          } finally { --ordinaryHeld; }
        }
        return Response.json({marker, entries: ordinaryEntries.get(marker), held: ordinaryHeld, instance: isolate});
      }
      const counter = env.COUNTERS.get(env.COUNTERS.idFromName(url.pathname));
      try {
        const query = url.searchParams;
        if (query.has("deferDoOpen")) {
          ++ordinaryHeld;
          try { await request.text(); } finally { --ordinaryHeld; }
          return await counter.fetch(new Request(request.url));
        }
        if (query.has("sharedJsRpc")) {
          const value = new Uint8Array(3 * 1024 * 1024 + 31).fill(83);
          value[value.length - 1] = 79;
          const returned = await counter.echoNativeValue(value);
          const valid = returned.bytes.length === value.length &&
            returned.bytes.every((byte, index) => index === value.length - 1 ? byte === 79 : byte === 83);
          return Response.json({valid, length: returned.bytes.length, count: returned.count});
        }
        if (query.has("rpcWrite")) return Response.json(await counter.writeThroughRpc());
        if (query.has("roundTrip")) return Response.json(await counter.roundTrip());
        if (query.has("rpcCpu")) {
          return Response.json(query.has("work")
            ? await counter.work(Number(query.get("work")))
            : await counter.sliceWork(Number(query.get("sliceWork")), Number(query.get("parts"))));
        }
        return query.has("rpc")
          ? Response.json(await counter.value())
          : await counter.fetch(request);
      } catch (error) {
        return Response.json({error: String(error), code: error.code},
          {status: error.code === "CPU_LIMIT_EXCEEDED" ? 503 : 502});
      }
    } };
  ` : 'export default { fetch() { return new Response("fixture"); } };';
  const hash = value => createHash('sha256').update(value).digest('hex');
  const version = { versionId: 'v1', mainModule: 'index.js', contentHash: hash(source), bindings: [] };
  await writeFile(join(modules, 'index.js'), source);
  if (exerciseEvents) {
    const packageManifest = JSON.stringify({ modules: [
      { bytes: Buffer.byteLength(source), name: 'index.js', sha256: hash(source), type: 'esm' },
    ] });
    await writeFile(join(modules, 'package.json'), packageManifest);
    Object.assign(version, {
      format: 'v2', compatibilityDate: '2026-08-27', contentHash: hash(packageManifest),
      // Incoming cancellation and forwarding its signal are opt-ins for this date.
      ...(httpIsolation ? {compatibilityFlags: ['enable_request_signal', 'request_signal_passthrough']} : {}),
      durableObjects: [{ binding: 'COUNTERS', className: 'Counter' }], classes: { declared: ['Counter'] },
    });
  }
  const routes = [{ host: '*', pathPrefix: '/', workerId }];
  const workers = [{ workerId, activeVersion: 'v1', versions: [version] }];
  let loadWorker;
  if (openRefusals) {
    const fixtureVersion = async (id, versionId, fixtureSource) => {
      const directory = join(fixture, 'workers', id, versionId);
      await mkdir(directory, {recursive: true});
      const pack = JSON.stringify({modules: [
        {bytes: Buffer.byteLength(fixtureSource), name: 'index.js', sha256: hash(fixtureSource), type: 'esm'},
      ]});
      await writeFile(join(directory, 'index.js'), fixtureSource);
      await writeFile(join(directory, 'package.json'), pack);
      return {...version, versionId, contentHash: hash(pack)};
    };
    const missingClass = `
      export default {
        fetch(request, env) {
          return env.COUNTERS.get(env.COUNTERS.idFromName("missing")).fetch(request);
        }
      };
    `;
    routes.unshift({host: '*', pathPrefix: '/missing-class', workerId: 'missing-class'});
    workers.push({workerId: 'missing-class', activeVersion: 'v1',
      versions: [await fixtureVersion('missing-class', 'v1', missingClass)]});
    const loadId = 'load-refusal';
    loadWorker = {workerId: loadId, activeVersion: 'v1', versions: await Promise.all([
      fixtureVersion(loadId, 'v1', source),
      fixtureVersion(loadId, 'throw', 'throw new Error("fixture durable module failure");\n' + source),
      fixtureVersion(loadId, 'cpu', 'let sum = 0; for (let i = 0; i < 10000; ++i) ' +
        'for (let j = 0; j < 100000; ++j) sum = (sum + j) | 0; export const spun = sum;\n' + source),
    ])};
    routes.unshift({host: '*', pathPrefix: '/load-refusal', workerId: loadId});
    workers.push(loadWorker);
  }
  if (warmCopies || loadCancel) {
    const secondId = 'second-counter';
    const secondModules = join(fixture, 'workers', secondId, 'v1');
    await mkdir(secondModules, {recursive: true});
    const secondSource = source.replace('DEFINITION = "first"', 'DEFINITION = "second"') +
      '\n// A distinct fixture definition.\n';
    assert.ok(secondSource.includes('DEFINITION = "second"'));
    const secondPackage = JSON.stringify({modules: [
      {bytes: Buffer.byteLength(secondSource), name: 'index.js', sha256: hash(secondSource), type: 'esm'},
    ]});
    await writeFile(join(secondModules, 'index.js'), secondSource);
    await writeFile(join(secondModules, 'package.json'), secondPackage);
    routes.unshift({host: '*', pathPrefix: '/warm-second', workerId: secondId});
    workers.push({workerId: secondId, activeVersion: 'v1',
      versions: [{...version, contentHash: hash(secondPackage)}]});
  }
  const manifest = {compatibilityDate: '2026-08-27', routes, workers};
  await writeFile(manifestPath, JSON.stringify(manifest));

  await writeConfig({ ...config, storage: { endpoint: 'http://127.0.0.1:1' } });
  await refuseStart(/requires the positional single-node fixture and disposable local storage/);
  await writeConfig(config);
  const productionDirectory = join(fixture, 'do');
  await mkdir(productionDirectory);
  await writeFile(join(productionDirectory, 'format'), 'existing state');
  await refuseStart(/refuses an existing Durable Object storage directory/);
  assert.equal(await readFile(join(productionDirectory, 'format'), 'utf8'), 'existing state');
  await rm(productionDirectory, { recursive: true });
  await symlink('missing-storage', productionDirectory);
  await refuseStart(/refuses an existing Durable Object storage directory/);
  await unlink(productionDirectory);

  await assert.rejects(exec(threaded, ['4', 'unused', 'd0:1', '1', '--durable-test-storage'], {
    env: { ...env, COWORKERD_DO_WAL_FD: '9' },
    timeout: 3000,
  }), error => {
    assert.equal(error.code, 78);
    assert.match(error.stderr, /refuses a persistent durable log channel/);
    return true;
  });

  const port = await reservePort();
  if (openRefusals) await mkdir(env.COWORKERD_DO_TEST_LIFECYCLE_DIR);
  child = spawn(nodeBinary, args(port), { env, detached: true, stdio: ['ignore', 'pipe', 'pipe'] });
  for (const stream of [child.stdout, child.stderr]) {
    stream.on('data', bytes => { diagnostics = (diagnostics + bytes).slice(-5000); });
  }
  if (sharedApplication) {
    child.stderr.on('data', bytes => { sharedDiagnostics += bytes; });
    child.stdout.on('data', bytes => { sharedNodeOutput += bytes; });
  }
  let done = false;
  exited = new Promise(resolve => {
    child.on('error', error => { diagnostics += error.message; });
    child.on('close', () => { done = true; resolve(); });
  });
  let ready;
  for (const until = performance.now() + 8000; !done && performance.now() < until;) {
    try {
      const response = await fetch(`http://127.0.0.1:${port}/__coworkerd/state`, {
        headers: { Authorization: `Bearer ${token}` }, signal: AbortSignal.timeout(500),
      });
      const state = await response.json();
      if (response.ok && state.processes.entries.every(entry => entry.state === 'ready')) {
        ready = state.processes.entries;
        break;
      }
    } catch {}
    await delay(30);
  }
  assert.ok(ready, diagnostics);
  assert.equal(ready.length, exerciseEvents ? 2 : 1);
  const processInfo = ready.find(entry => entry.processClass === 'durable');
  assert.equal(processInfo.processClass, 'durable');
  assert.equal(processInfo.generation, 1);
  assert.equal(processInfo.sandbox.durableServer, 'threaded-test');
  assert.equal(processInfo.sandbox.threadedProtocol, 3);
  assert.equal(processInfo.sandbox.defaultCpuLimitMs, boundedEvents || cpuEvents ? 250 : (configuredCpuLimitMs ?? 30000));
  const environment = (await readFile(`/proc/${processInfo.pid}/environ`, 'utf8')).split('\0');
  assert.ok(environment.some(value => value.startsWith('COWORKERD_PARENT_FD=')));
  assert.ok(environment.every(value => !value.startsWith('COWORKERD_DO_WAL_FD=')));
  const paths = (await readdir(scratch)).filter(name => name.startsWith('coworkerd-durable-test-'));
  assert.equal(paths.length, 1);
  const stack = join(scratch, paths[0]);
  const socketPath = join(stack, 'run', processInfo.socket);
  const empty = await readAdmission(socketPath);
  const memoryBudget = Number(environment.find(value =>
    value.startsWith('COWORKERD_THREADED_MEMORY_BYTES='))?.split('=')[1]);
  assert.ok(Number.isSafeInteger(memoryBudget) && memoryBudget > 0);
  const defaultCeiling = Math.max(512, Math.min(16384, Math.floor(memoryBudget / 1048576)));
  assert.ok(empty.maxHomes > 0 && empty.maxHomes <= (maxHomes ?? defaultCeiling));
  assert.ok(environment.includes(`COWORKERD_DO_MAX_HOMES=${empty.maxHomes}`));
  assert.equal(empty.workerThreads, 0);
  assert.equal(empty.homeReservedBytes, 0);
  assert.equal(empty.homeReservedDescriptors, 0);
  assert.equal(await readOrdinaryRoleRefusal(socketPath), 'R');
  if (scenario === 'ordinary-role-probe') break fixtureRun;
  if (openRefusals) {
    const request = (path, options) =>
      fetch(`http://127.0.0.1:${port}${path}`, {...options, signal: AbortSignal.timeout(6000)});
    const executions = async () => {
      const response = await fetch(`http://127.0.0.1:${port}/__coworkerd/state`, {
        headers: {Authorization: `Bearer ${token}`}, signal: AbortSignal.timeout(5000),
      });
      assert.equal(response.status, 200);
      return (await response.json()).executions.filter(row => row.kind === 'durable')
        .sort((left, right) => left.sequence - right.sequence);
    };
    const missing = await request('/missing-class');
    const failure = await missing.json();
    assert.equal(missing.status, 503, JSON.stringify(failure) + diagnostics);
    assert.equal(failure.code, 'LOAD_FAILED');
    assert.equal(failure.category, 'evaluation');
    assert.equal(failure.dispatched, false);
    assert.equal(failure.retryable, false);
    const refused = await executions();
    assert.equal(refused.length, 1, JSON.stringify(refused));
    const [load] = refused;
    assert.equal(load.dispatched, false);
    assert.equal(load.httpStatus, 503);
    assert.equal(load.resultUncertain, false);
    assert.deepEqual(load.openAttempts.map(row => [row.outcome, row.refusal]), [
      ['refused', 'loadEvaluationFailed'],
    ]);
    await waitForAdmission(socketPath, 0, 0, {running: 0, retainedAttemptBytes: 0});

    await writeFile(join(env.COWORKERD_DO_TEST_LIFECYCLE_DIR, 'wal-open-refusal'), '1');
    const recovered = await request('/retry-wal?nativeShared&marker=after-wal');
    const result = await recovered.json();
    assert.equal(recovered.status, 200, JSON.stringify(result) + diagnostics);
    assert.equal(result.entries, 1);
    const [, wal, retry] = await executions();
    assert.ok(wal && retry);
    assert.equal(wal.dispatched, false);
    assert.equal(wal.httpStatus, 503);
    assert.equal(wal.resultUncertain, false);
    assert.deepEqual(wal.openAttempts.map(row => [row.outcome, row.refusal]), [['refused', 'walUnavailable']]);
    assert.equal(retry.dispatched, true);
    assert.deepEqual(retry.openAttempts.map(row => row.outcome), ['prepared']);
    assert.notEqual(retry.invocationId, wal.invocationId);
    assert.equal(retry.parentInvocationId, wal.parentInvocationId);
    for (const field of ['treeId', 'callSequence', 'expiresAtMonotonicMs']) {
      assert.equal(wal[field], retry[field], field);
    }
    assert.equal((await executions()).length, 3);
    await waitForAdmission(socketPath, 0, 0, {running: 0, retainedAttemptBytes: 0});

    const resetGate = join(env.COWORKERD_DO_TEST_LIFECYCLE_DIR, 'hold-copy-reset');
    await writeFile(resetGate, '1');
    try {
      const exceeded = await request('/retry-wal?exceedCopyMemory');
      assert.ok([502, 503].includes(exceeded.status));
      assert.match(await exceeded.text(), /MEMORY_LIMIT_EXCEEDED/);
      assert.equal((await readAdmission(socketPath)).isolateResets, 0);
      const resetWaitStarted = performance.now();
      const invalid = await request('/retry-wal');
      assert.ok(performance.now() - resetWaitStarted >= 5000, 'the held reset must exhaust the recovery bound');
      const body = await invalid.json();
      assert.equal(invalid.status, 503, JSON.stringify(body) + diagnostics);
      assert.equal(body.code, 'DO_UNAVAILABLE');
      assert.equal(body.dispatched, false);
      assert.equal(body.retryable, true);
      const attempt = (await executions()).at(-1);
      assert.equal(attempt.dispatched, false);
      assert.deepEqual(attempt.openAttempts.map(row => [row.outcome, row.refusal]), [['refused', 'unavailable']]);
    } finally {
      await unlink(resetGate);
    }
    const resetBy = performance.now() + 4500;
    while ((await readAdmission(socketPath)).isolateResets === 0 && performance.now() < resetBy) await delay(20);
    assert.equal((await readAdmission(socketPath)).isolateResets, 1);
    const afterReset = await request('/retry-wal?nativeShared&marker=after-reset');
    assert.equal(afterReset.status, 200);
    assert.equal((await afterReset.json()).entries, 1);

    const selectVersion = async versionId => {
      loadWorker.activeVersion = versionId;
      await writeFile(manifestPath, JSON.stringify(manifest));
      const reloaded = await request('/__coworkerd/reload', {
        method: 'POST', headers: {Authorization: `Bearer ${token}`},
      });
      assert.equal(reloaded.status, 200, await reloaded.text());
    };
    for (const [versionId, category, reason] of [
      ['throw', 'evaluation', 'loadEvaluationFailed'], ['cpu', 'limit', 'loadLimitExceeded'],
    ]) {
      let upload;
      const uploadBody = new ReadableStream({
        start(controller) {
          upload = controller;
          controller.enqueue(new Uint8Array([1]));
        },
      });
      const pending = request('/load-refusal?deferDoOpen', {method: 'POST', body: uploadBody, duplex: 'half'});
      pending.catch(() => {});
      try {
        let held = 0;
        for (const until = performance.now() + 2500; performance.now() < until;) {
          const probe = await request('/load-refusal?nativeOrdinary&marker=before-reload');
          assert.equal(probe.status, 200);
          held = (await probe.json()).held;
          if (held !== 0) break;
          await delay(15);
        }
        assert.equal(held, 1, 'the original Worker is waiting for the body before opening the object');
        await selectVersion(versionId);
      } finally {
        upload.close();
      }
      const refused = await pending;
      const body = await refused.json();
      assert.equal(refused.status, 503, JSON.stringify(body) + diagnostics);
      assert.equal(body.code, 'LOAD_FAILED');
      assert.equal(body.category, category);
      assert.equal(body.dispatched, false);
      assert.equal(body.retryable, false);
      assert.ok(!JSON.stringify(body).includes('fixture durable module failure'));
      const attempts = (await executions()).filter(row => row.target === `default/load-refusal@${versionId}`);
      assert.equal(attempts.length, 1);
      const [failed] = attempts;
      assert.equal(failed.dispatched, false);
      assert.equal(failed.httpStatus, 503);
      assert.equal(failed.resultUncertain, false);
      assert.deepEqual(failed.openAttempts.map(row => [row.outcome, row.refusal]), [['refused', reason]]);
      await selectVersion('v1');
    }
    console.log(JSON.stringify({scenario, load: failure.code, category: failure.category,
      wal: wal.openAttempts[0].refusal, handlerEntries: result.entries, reset: true}));
    break fixtureRun;
  }
  const objectId = 'b'.repeat(64);
  if (sharedApplication) {
    const opens = () => Array.from(sharedDiagnostics.matchAll(/^\[native-shared-test\] (\{[^\n]*\})$/gm),
      match => JSON.parse(match[1]));
    const receipts = role => opens().filter(open =>
      open.role === role && open.kind === 'application' && open.phase === 'prepared');
    const forInvocation = invocationId => opens().filter(open => open.invocationId === invocationId);
    const observe = async (read, message) => {
      for (const until = performance.now() + 2000; performance.now() < until;) {
        const seen = await read();
        if (seen) return seen;
        await delay(10);
      }
      assert.fail(`${message}\n${sharedDiagnostics}\n${sharedNodeOutput.slice(-10000)}`);
    };
    const nodeResources = async () => {
      const response = await fetch(`http://127.0.0.1:${port}/__coworkerd/state`, {
        headers: {Authorization: `Bearer ${token}`}, signal: AbortSignal.timeout(5000),
      });
      assert.equal(response.status, 200);
      const {processes} = await response.json();
      return {...processes.nativeExecutionMemory, nativeDescriptors: processes.invocationDescriptors.native};
    };
    if (sharedJsRpc) {
      const response = await fetch(`http://127.0.0.1:${port}/native-object?sharedJsRpc`, {
        signal: AbortSignal.timeout(8000),
      });
      const answer = await response.json();
      assert.equal(response.status, 200, JSON.stringify(answer) + diagnostics);
      assert.deepEqual(answer, {valid: true, length: 3 * 1024 * 1024 + 31, count: 1});
      const durable = await observe(() => receipts('durable').at(-1), 'JS RPC ran on a native durable session');
      const refunded = await observe(async () => {
        const resources = await nodeResources();
        return resources.bulkReceiveBytes === 0 && resources.bulkSendBytes === 0 && resources;
      }, 'completed JS RPC released both native transfer charges');
      assert.ok(refunded.bulkReceivePeakBytes >= 2 * answer.length, JSON.stringify(refunded));
      assert.ok(refunded.bulkSendPeakBytes >= 2 * answer.length, JSON.stringify(refunded));
      console.log(JSON.stringify({scenario, session: durable.session, ...answer, refunded}));
      break fixtureRun;
    }
    if (sharedWireBounds) {
      const url = `http://127.0.0.1:${port}/native-ordinary?nativeOrdinary`;
      const small = async (marker, extra = '') => {
        const response = await fetch(`${url}&marker=${marker}${extra}`, {signal: AbortSignal.timeout(5000)});
        assert.equal(response.status, 200);
        return response.json();
      };
      const warm = await small('warm');
      const endpoint = await observe(() => receipts('ordinary').at(-1), 'warm shared writer');
      const collectTimes = async prefix => {
        const times = [];
        for (let i = 0; i < 20; ++i) {
          const start = performance.now();
          const result = await small(`${prefix}-${i}`);
          times.push(performance.now() - start);
          assert.equal(result.instance, warm.instance);
          assert.equal(result.entries, 1);
        }
        return times;
      };
      const aloneMs = await collectTimes('alone');
      const uploadSize = 3 * 1024 * 1024;
      const downloads = [];
      const uploads = [0, 1].map(index => fetch(`${url}&marker=upload-${index}&holdUpload`, {
        method: 'POST', body: Buffer.alloc(uploadSize, 121), signal: AbortSignal.timeout(10000),
      }).then(async response => {
        const answer = await response.json();
        assert.equal(response.status, 200, JSON.stringify(answer));
        assert.deepEqual(answer, {bytes: uploadSize, valid: true});
      }));
      for (const upload of uploads) upload.catch(() => {});
      try {
        await observe(async () => (await small('wait-uploads', '&wireState')).uploads === 2, 'two held upload readers');
        for (let index = 0; index < 2; ++index) {
          const stream = await new Promise((resolve, reject) => {
            get(`${url}&marker=download-${index}&download`, {signal: AbortSignal.timeout(10000)}, response => {
              response.pause();
              resolve(response);
            }).once('error', reject);
          });
          assert.equal(stream.statusCode, 200);
          downloads.push(stream);
        }
        const besideMs = await collectTimes('beside');
        const stalled = await small('still-held', '&wireState');
        assert.equal(stalled.uploads, 2);
        assert.ok(stalled.ordinaryDownloadBytes > 0 && stalled.ordinaryDownloadBytes < 32 * 1024 * 1024);
        await small('release', '&releaseUploads');
        const read = downloads.map(async stream => {
          let bytes = 0;
          for await (const piece of stream) {
            assert.ok(piece.every(byte => byte === 117));
            bytes += piece.length;
          }
          assert.equal(bytes, 16 * 1024 * 1024);
        });
        await Promise.all([...uploads, ...read]);
        const released = await observe(async () => {
          const resources = await nodeResources();
          return resources.bulkSendBytes === 0 && resources.bulkReceiveBytes === 0 && resources;
        }, 'both directions returned bulk credits');
        const samples = value => [...value.matchAll(/^\[native-write-trace\] (\{[^\n]+\})$/gm)]
          .map(match => JSON.parse(match[1]))
          .filter(row => row.session === endpoint.session && row.owner === endpoint.owner &&
              row.generation === endpoint.generation);
        const wire = await observe(async () => {
          const child = await readFile(join(stack, 'logs', 'workerd.log'), 'utf8');
          const data = {node: samples(sharedDiagnostics), child: samples(child)};
          return Object.values(data).every(rows => rows.some(row => row.senders >= 2)) && data;
        }, 'two charged senders sampled on both native endpoints');
        for (const [side, rows] of Object.entries(wire)) {
          assert.ok(rows.every(row => row.side === side && row.window > 0 && row.credit <= 8 * 1024 * 1024 &&
              row.queued + row.active <= 10 * 1024 * 1024 && row.largest <= 68 * 1024 && row.framing > 0),
            JSON.stringify(rows));
        }
        assert.ok(receipts('ordinary').every(row => row.session === endpoint.session));
        console.log(JSON.stringify({scenario, session: endpoint.session, aloneMs, besideMs, stalled, wire, released}));
      } finally {
        for (const stream of downloads) stream.destroy();
      }
      break fixtureRun;
    }
    if (sharedWebSocket) {
      const Ws = createRequire(new URL('../cli/package.json', import.meta.url))('ws');
      const url = `127.0.0.1:${port}/native-ordinary?nativeOrdinary`;
      const small = async marker => {
        const response = await fetch(`http://${url}&marker=${marker}`, {signal: AbortSignal.timeout(4000)});
        assert.equal(response.status, 200);
        return response.json();
      };
      const warm = await small('warm');
      const original = await observe(() => receipts('ordinary').at(-1), 'warm ordinary shared session');
      const socket = new Ws(`ws://${url}&websocket&marker=upgrade`, {handshakeTimeout: 4000});
      try {
        await once(socket, 'open');
        const text = 'héllo'.repeat(28_000) + '\0end';
        const textEcho = once(socket, 'message', {signal: AbortSignal.timeout(4000)});
        socket.send(text);
        const [returnedText, wasBinary] = await textEcho;
        assert.equal(wasBinary, false);
        assert.equal(returnedText.toString(), text);
        const data = Buffer.alloc(8 * 1024 * 1024 + 23, 117);
        data[data.length - 1] = 81;
        const binaryEcho = once(socket, 'message', {signal: AbortSignal.timeout(6000)});
        binaryEcho.catch(() => {});
        socket.pause();
        socket.send(data);
        const started = performance.now();
        const neighbor = await small('neighbor');
        const neighborMs = performance.now() - started;
        assert.equal(neighbor.entries, 1);
        assert.equal(neighbor.instance, warm.instance);
        assert.ok(socket.isPaused);
        socket.resume();
        const [echo, binary] = await binaryEcho;
        assert.equal(binary, true, String(echo.subarray(0, 100)));
        assert.deepEqual(echo, data);
        const attempts = await observe(() => {
          const pending = receipts('ordinary').slice(1);
          return pending.length >= 2 && pending;
        }, 'upgrade and small request shared the warm native session');
        assert.deepEqual(attempts.map(open => [open.session, open.sequence]),
          [[original.session, original.sequence + 1], [original.session, original.sequence + 2]]);
        const refunded = await observe(async () => {
          const resources = await nodeResources();
          return resources.bulkSendBytes === 0 && resources.bulkReceiveBytes === 0 && resources;
        }, 'both WebSocket directions returned their reservations');
        assert.ok(refunded.bulkSendPeakBytes >= data.length, JSON.stringify(refunded));
        assert.ok(refunded.bulkReceivePeakBytes >= 2 * data.length, JSON.stringify(refunded));
        const closed = once(socket, 'close', {signal: AbortSignal.timeout(5000)});
        socket.close(1000, 'fixture done');
        assert.equal((await closed)[0], 1000);
        console.log(JSON.stringify({scenario, bytes: echo.length, neighborMs, session: original.session, refunded}));
      } finally {
        socket.terminate();
      }
      break fixtureRun;
    }
    if (sharedRegistration) {
      const before = sharedDiagnostics.length;
      const transportCount = phase => [...sharedDiagnostics.slice(before).matchAll(
        /^\[native-shared-transport-test\] durable (\S+)$/gm)].filter(record => record[1] === phase).length;
      const request = async (marker, signal = AbortSignal.timeout(5000)) => {
        const response = await fetch(`http://127.0.0.1:${port}/native-do?nativeShared&marker=${marker}`, {
          signal,
        });
        const body = await response.json().catch(error => {
          throw new Error(`read ${marker} response body, status ${response.status}`, {cause: error});
        });
        assert.equal(response.status, 200, JSON.stringify(body) + diagnostics);
        assert.equal(body.marker, marker);
        assert.equal(body.entries, 1);
        return body;
      };
      await writeFile(sharedRegistrationGate, '');
      const caller = new AbortController();
      const first = request('cold-first', AbortSignal.any([caller.signal, AbortSignal.timeout(5000)]));
      const pending = cancelRegistration ? [] : [first];
      first.catch(() => {});
      const attemptBytes = {};
      let firstWaiterBytes;
      try {
        await observe(() => transportCount('registration-held') === 1, 'the first registration reached the gate');
        const firstResources = await nodeResources();
        firstWaiterBytes = firstResources.waiterBytes;
        assert.ok(firstResources.registrationBytes > 0 && firstWaiterBytes > 0);
        assert.equal(firstResources.attemptBytes, 4096);
        attemptBytes.first = firstResources.attemptBytes;
        for (const marker of ['cold-second', 'cold-third']) {
          const requestDone = request(marker);
          requestDone.catch(() => {});
          pending.push(requestDone);
        }
        await observe(() => transportCount('registration-join') === 2, 'both callers joined the pending route lookup');
        const joined = await nodeResources();
        assert.equal(joined.registrationBytes, firstResources.registrationBytes);
        assert.equal(joined.nativeDescriptors, firstResources.nativeDescriptors);
        assert.ok(joined.waiterBytes > firstWaiterBytes);
        assert.equal(joined.attemptBytes, 3 * firstResources.attemptBytes);
        attemptBytes.joined = joined.attemptBytes;
        if (cancelRegistration) {
          caller.abort();
          await assert.rejects(first, {name: 'AbortError'});
          const remaining = await observe(async () => {
            const resources = await nodeResources();
            return resources.waiterBytes === joined.waiterBytes - firstWaiterBytes &&
                resources.attemptBytes === joined.attemptBytes - firstResources.attemptBytes && resources;
          }, 'canceled caller returned its exact waiter credit before registration resumed');
          assert.equal(transportCount('registration-wait-canceled'), 1);
          attemptBytes.afterCancellation = remaining.attemptBytes;
          assert.equal(remaining.registrationBytes, joined.registrationBytes);
          assert.equal(remaining.nativeDescriptors, joined.nativeDescriptors);
        }
        assert.equal(transportCount('connect'), 0);
        assert.equal(receipts('durable').length, 0);
      } finally {
        await unlink(sharedRegistrationGate);
      }
      const results = await Promise.all(pending);
      assert.equal(new Set(results.map(result => result.instance)).size, 1);
      const completed = await observe(() => {
        const seen = receipts('durable');
        return seen.length >= results.length && seen;
      }, 'cold application receipts for surviving callers');
      assert.equal(completed.length, results.length);
      assert.equal(new Set(completed.map(open => open.session)).size, 1);
      assert.deepEqual(completed.map(open => open.sequence).sort((a, b) => a - b),
        results.map((_, index) => index + 1));
      for (const attempt of completed) {
        assert.deepEqual(forInvocation(attempt.invocationId).map(open => open.phase), ['submitted', 'prepared']);
      }
      assert.equal(transportCount('connect'), 1);
      assert.equal(transportCount('register'), 1);
      assert.equal(transportCount('legacy-route'), 0);
      const released = await observe(async () => {
        const resources = await nodeResources();
        return resources.waiterBytes === 0 && resources.registrationBytes === 0 &&
            resources.openBytes === 0 && resources.attemptBytes === 0 && resources;
      }, 'all registration, waiter, open and attempt credits returned');
      attemptBytes.afterSettlement = released.attemptBytes;
      console.log(JSON.stringify({scenario, connects: 1, registrations: 1, joins: 2, legacyRoutes: 0,
        canceledBeforeOpen: cancelRegistration, firstWaiterBytes, attemptBytes, released,
        session: completed[0].session, handlerEntries: results.map(result => result.entries)}));
      break fixtureRun;
    }
    if (sharedWriteCredits || sharedSlowReader) {
      const url = `http://127.0.0.1:${port}/native-ordinary?nativeOrdinary`;
      const request = async marker => {
        const response = await fetch(`${url}&marker=${marker}`, {signal: AbortSignal.timeout(5000)});
        assert.equal(response.status, 200);
        return response.json();
      };
      const {instance} = await request('warm');
      const before = await observe(() => receipts('ordinary').at(-1), 'warm ordinary native session');
      if (sharedWriteCredits) {
        const baseline = await observe(async () => {
          const resources = await nodeResources();
          return resources.openBytes === 0 && resources.waiterBytes === 0 && resources;
        }, 'idle session with no pending opens');
        const worker = ready.find(entry => entry.processClass === 'ordinary');
        const pending = [];
        const charges = [];
        process.kill(worker.pid, 'SIGSTOP');
        try {
          for (const marker of ['queued-first', 'queued-second']) {
            const call = request(marker);
            call.catch(() => {});
            pending.push(call);
            const previous = charges.at(-1) ?? baseline;
            const held = await observe(async () => {
              const resources = await nodeResources();
              return resources.openBytes > previous.openBytes && resources;
            }, `charged ${marker} before the owner could acknowledge the open`);
            assert.equal(held.nativeDescriptors, baseline.nativeDescriptors);
            assert.equal(held.sessionBytes, baseline.sessionBytes);
            assert.equal(held.registrationBytes, 0);
            assert.ok(held.waiterBytes > previous.waiterBytes);
            charges.push(held);
          }
          assert.equal(receipts('ordinary').length, 1);
        } finally {
          process.kill(worker.pid, 'SIGCONT');
        }
        const completed = await Promise.all(pending);
        assert.ok(completed.every(answer => answer.entries === 1 && answer.instance === instance));
        const later = await observe(() => {
          const seen = receipts('ordinary').slice(1);
          return seen.length >= 2 && seen;
        }, 'both pending opens prepared on the original session');
        assert.deepEqual(later.map(open => [open.session, open.sequence]),
          [[before.session, before.sequence + 1], [before.session, before.sequence + 2]]);
        const released = await observe(async () => {
          const resources = await nodeResources();
          return resources.openBytes === baseline.openBytes && resources.waiterBytes === baseline.waiterBytes && resources;
        }, 'both pending open charges returned');
        assert.equal(released.sessionBytes, baseline.sessionBytes);
        assert.equal(released.nativeDescriptors, baseline.nativeDescriptors);
        console.log(JSON.stringify({scenario, session: before.session,
          openBytesWhilePending: charges.map(reading => reading.openBytes), released}));
        break fixtureRun;
      }
      const stream = await new Promise((resolve, reject) => {
        get(`${url}&marker=bulk&download`, {signal: AbortSignal.timeout(10000)}, response => {
          response.pause();
          resolve(response);
        }).once('error', reject);
      });
      const total = 16 * 1024 * 1024;
      assert.equal(stream.statusCode, 200);
      const start = performance.now();
      const small = await fetch(`${url}&marker=neighbor&downloadProgress`, {signal: AbortSignal.timeout(5000)});
      assert.equal(small.status, 200);
      const neighbor = await small.json();
      const neighborMs = performance.now() - start;
      assert.equal(neighbor.instance, instance);
      assert.equal(neighbor.entries, 1);
      assert.ok(neighbor.ordinaryDownloadBytes > 0 && neighbor.ordinaryDownloadBytes < total,
        JSON.stringify(neighbor));
      const attempts = await observe(() => {
        const seen = receipts('ordinary').filter(open => open.session === before.session && open.sequence > before.sequence);
        return seen.length >= 2 && seen;
      }, 'bulk and neighbor used the same native session');
      assert.deepEqual(attempts.map(open => open.sequence), [before.sequence + 1, before.sequence + 2]);
      let received = 0;
      for await (const piece of stream) {
        assert.ok(piece.every(byte => byte === 117));
        received += piece.length;
      }
      assert.equal(received, total);
      const released = await observe(async () => {
        const resources = await nodeResources();
        return resources.waiterBytes === 0 && resources.openBytes === 0 && resources;
      }, 'the bulk and neighbor open credits returned');
      console.log(JSON.stringify({scenario, session: before.session, neighborMs, received, ...neighbor, released}));
      break fixtureRun;
    }
    const workerLog = join(stack, 'logs', 'workerd.log');
    const ordinaryEntry = marker => observe(async () => {
      const log = await readFile(workerLog, 'utf8');
      const entries = Array.from(log.matchAll(/^\[tenant-entry\] (\{[^\n]*\})$/gm), match => JSON.parse(match[1]))
        .filter(entry => entry.callId === marker);
      assert.ok(entries.length <= 1, `repeated handler entry for ${marker}: ${JSON.stringify(entries)}`);
      return entries[0];
    }, `handler entry for ${marker} was not recorded`);
    if (coldPlacement) {
      const origin = `http://127.0.0.1:${port}`;
      const state = async () => {
        const response = await fetch(`${origin}/__coworkerd/state`, {
          headers: {Authorization: `Bearer ${token}`}, signal: AbortSignal.timeout(5000),
        });
        assert.equal(response.status, 200);
        return response.json();
      };
      const gate = `${sharedRotationGate}.durable`;
      await writeFile(gate, '');
      const pending = Promise.all([0, 1, 2, 3].map(async index => {
        const marker = `cold-placement-${index}`;
        const response = await fetch(`${origin}/${marker}?nativeShared&marker=${marker}`, {
          headers: {'x-placement-call-id': marker}, signal: AbortSignal.timeout(5000),
        });
        const text = await response.text();
        assert.equal(response.status, 200, text);
        const body = JSON.parse(text);
        assert.equal(body.marker, marker);
        assert.equal(body.entries, 1);
        return {marker, ingressId: (await ordinaryEntry(marker)).invocationId, handlerEntries: body.entries};
      }));
      pending.catch(() => {});
      try {
        await observe(() => Array.from(sharedDiagnostics.matchAll(
          /^\[native-shared-rotation-test\] queued \S+ generation=\d+$/gm)).length === 4,
        'all cold registrations finished before sending their first open');
        // The original cold session timer elapsed at 250 ms. All leases are still live.
        await delay(300);
      } finally {
        await unlink(gate);
      }
      const calls = await pending;
      const settled = await observe(async () => {
        const snapshot = await state();
        const rows = snapshot.executions.filter(row => row.kind === 'durable');
        return calls.every(call => rows.some(row => row.parentInvocationId === call.ingressId && row.httpStatus === 200))
          && {rows, process: snapshot.processes.entries.find(entry => entry.processId === processInfo.processId)};
      }, 'all cold calls reached the durable handler');
      assert.equal(settled.process.pid, processInfo.pid);
      assert.equal(settled.process.generation, processInfo.generation);
      const homes = new Map();
      for (const call of calls) {
        const rows = settled.rows.filter(row => row.parentInvocationId === call.ingressId);
        assert.equal(rows.length, 1);
        const [row] = rows;
        assert.equal(row.processId, processInfo.processId);
        assert.equal(row.processGeneration, processInfo.generation);
        assert.equal(row.openAttempts.length, 1);
        const [attempt] = row.openAttempts;
        assert.equal(attempt.outcome, 'prepared');
        assert.ok(attempt.owner > 0 && attempt.session > 0 && attempt.sequence > 0);
        homes.set(attempt.owner, (homes.get(attempt.owner) ?? 0) + 1);
        console.log(JSON.stringify({scenario, ...call, invocationId: row.invocationId,
          generation: row.processGeneration, status: row.httpStatus, attempt}));
      }
      assert.deepEqual([...homes.values()].sort(), [2, 2]);
      break fixtureRun;
    }
    if (plannedRotation) {
      const previous = ready.find(entry => entry.processClass === 'durable');
      const auth = {Authorization: `Bearer ${token}`};
      const nodeUrl = `http://127.0.0.1:${port}`;
      const url = `${nodeUrl}/planned-rotation?plannedRotation`;
      const state = async () => {
        const response = await fetch(`${nodeUrl}/__coworkerd/state`, {headers: auth, signal: AbortSignal.timeout(5000)});
        assert.equal(response.status, 200);
        return response.json();
      };
      const request = async marker => {
        const response = await fetch(`${url}&marker=${marker}`, {
          headers: {'x-placement-call-id': marker}, signal: AbortSignal.timeout(8000),
        });
        const text = await response.text();
        assert.equal(response.status, 200, text);
        assert.deepEqual(JSON.parse(text), {marker, entries: 1});
        const entry = await ordinaryEntry(marker);
        return {marker, ingressId: entry.invocationId, status: response.status};
      };
      const auditEntries = async calls => {
        const query = calls.map(call => `audit=${call.marker}`).join('&');
        const response = await fetch(`${url}&${query}`, {signal: AbortSignal.timeout(5000)});
        assert.equal(response.status, 200);
        const entries = await response.json();
        assert.deepEqual(entries, Object.fromEntries(calls.map(call => [call.marker, 1])));
        return entries;
      };
      const serial = [await request('serial-before-1'), await request('serial-before-2')];
      // Threaded test storage is disposable at generation exit.
      const beforeEntries = await auditEntries(serial);
      const parallelMarkers = ['parallel-1', 'parallel-2', 'parallel-3'];
      const across = ['serial-across', ...parallelMarkers];
      const gate = `${sharedRotationGate}.durable`;
      await writeFile(gate, '');
      const beforeQueue = sharedDiagnostics.length;
      const crossing = across.map(request);
      const completed = Promise.all(crossing);
      completed.catch(() => {});
      let queuedIds;
      try {
        queuedIds = await observe(async () => {
          const queued = Array.from(sharedDiagnostics.slice(beforeQueue).matchAll(
            /\[native-shared-rotation-test\] queued (\S+) generation=(\d+)/g));
          if (queued.length < across.length) return;
          assert.equal(queued.length, across.length);
          const ids = new Set(queued.map(([, id, generation]) => {
            assert.equal(Number(generation), previous.generation);
            return id;
          }));
          assert.equal(ids.size, across.length);
          const rows = (await state()).executions.filter(row => ids.has(row.invocationId));
          // Forwarding owners publish diagnostics back to CONTROL asynchronously.
          if (rows.length < across.length || rows.some(row => !row.openAttempts)) return;
          assert.equal(rows.length, across.length);
          for (const row of rows) assert.deepEqual(row.openAttempts, [{outcome: 'queued'}]);
          return ids;
        }, 'all crossing calls are queued before send');
        const rotate = await fetch(`${nodeUrl}/__coworkerd/rotate?process=${previous.processId}`, {
          method: 'POST', headers: auth, signal: AbortSignal.timeout(5000),
        });
        assert.equal(rotate.status, 200, await rotate.text());
        const notice = `[native-shared-drain-test] notified durable generation=${previous.generation} `;
        await observe(async () => {
          const slot = (await state()).processes.entries.find(entry => entry.processId === previous.processId);
          return slot.retiring.some(entry => entry.generation === previous.generation) &&
            sharedDiagnostics.slice(beforeQueue).includes(notice);
        }, 'the old generation entered drain and notified its session');
      } finally {
        await unlink(gate);
      }
      const [serialAcross, ...parallel] = await completed;
      const successor = await observe(async () => {
        const slot = (await state()).processes.entries.find(entry => entry.processId === previous.processId);
        return slot.generation > previous.generation && slot.state === 'ready' && slot;
      }, 'planned durable successor is ready');
      assert.equal(successor.generation, previous.generation + 1);
      const serialAfter = await request('serial-after');
      const afterEntries = await auditEntries([serialAcross, serialAfter, ...parallel]);
      serial.push(serialAcross, serialAfter);
      const calls = [...serial, ...parallel];
      const entries = {...beforeEntries, ...afterEntries};
      const rows = await observe(async () => {
        const {executions} = await state();
        const durable = executions.filter(row => row.kind === 'durable');
        return calls.every(call => durable.some(row => row.parentInvocationId === call.ingressId && row.httpStatus === 200))
          && durable;
      }, 'all durable handler replies are recorded');
      for (const [index, call] of calls.entries()) {
        const attempts = rows.filter(row => row.parentInvocationId === call.ingressId);
        const moved = across.includes(call.marker);
        const generation = index < 2 ? previous.generation : successor.generation;
        assert.deepEqual(attempts.map(row => row.processGeneration),
          moved ? [previous.generation, generation] : [generation]);
        const success = attempts.at(-1);
        assert.equal(success.processId, previous.processId);
        assert.equal(success.resultUncertain, false);
        assert.equal(success.openAttempts.length, 1);
        const [receipt] = success.openAttempts;
        assert.equal(receipt.outcome, 'prepared');
        for (const field of ['owner', 'ownerIncarnation', 'session', 'sequence']) assert.ok(receipt[field] > 0);
        if (moved) {
          const [refused] = attempts;
          assert.equal(refused.invocationId, success.invocationId);
          assert.equal(refused.dispatched, false);
          assert.ok(queuedIds.delete(refused.invocationId));
          assert.deepEqual(refused.openAttempts, [{outcome: 'notSent', refusal: 'retiring'}]);
        }
        console.log(JSON.stringify({scenario, ...call, invocationId: success.invocationId,
          handlerEntries: entries[call.marker], attempts: attempts.map(row => ({processId: row.processId,
            generation: row.processGeneration, openAttempts: row.openAttempts, httpStatus: row.httpStatus,
            resultUncertain: row.resultUncertain}))}));
      }
      assert.equal(queuedIds.size, 0);
      break fixtureRun;
    }
    const phases = [];
    const exitBase = `http://127.0.0.1:${port}`;
    const serial = sharedExitRole ? pinnedIngress(exitBase) : undefined;
    if (serial) ingressClients.push(serial);
    for (const [role, route] of [['ordinary', '/native-ordinary?nativeOrdinary'], ['durable', '/native-do?nativeShared']]) {
      const url = `http://127.0.0.1:${port}${route}`;
      const request = async (marker, target = url) => {
        const path = `${target}&marker=${marker}`;
        const options = {
          headers: {'x-placement-call-id': `${role}-${marker}`}, signal: AbortSignal.timeout(5000),
        };
        const response = serial ? await serial.request(path, options) : await fetch(path, options);
        const text = serial ? response.text : await response.text();
        assert.equal(response.status, 200, text + diagnostics);
        const body = JSON.parse(text);
        assert.equal(body.marker, marker);
        assert.equal(body.entries, 1, `repeated application handler for ${marker}`);
        return body;
      };
      assert.equal(receipts(role).length, 0, sharedDiagnostics);
      const initial = await request('cold');
      let cold;
      if (role === 'ordinary') {
        const entry = await ordinaryEntry('ordinary-cold');
        const coldReceipt = await observe(() => receipts(role).find(open => open.invocationId === entry.invocationId),
          'cold application receipt');
        assert.equal(receipts(role).length, 1, sharedDiagnostics);
        assert.deepEqual(forInvocation(entry.invocationId).map(open => open.phase), ['submitted', 'prepared']);
        const probe = await observe(() => Array.from(sharedNodeOutput.matchAll(/^\[load-check\] (\{[^\n]*\})$/gm),
          match => JSON.parse(match[1])).find(row => row.forInvocationId === entry.invocationId), 'cold load check');
        assert.equal(probe.ok, true);
        assert.equal(probe.coldLoad, true);
        const probeOpens = forInvocation(probe.invocationId);
        assert.deepEqual(probeOpens.map(open => open.phase), ['submitted', 'prepared']);
        const [, preparedProbe] = probeOpens;
        assert.deepEqual(probeOpens[0], {...preparedProbe, phase: 'submitted'});
        assert.equal(preparedProbe.kind, 'load-check');
        assert.equal(preparedProbe.generation, coldReceipt.generation);
        assert.equal(preparedProbe.owner, coldReceipt.owner);
        assert.equal(preparedProbe.sequence, 1);
        // The CONTROL load check and the forwarding owner can use separate sessions.
        assert.equal(coldReceipt.sequence, preparedProbe.session === coldReceipt.session ? 2 : 1);
        cold = {receipt: coldReceipt, probe: probeOpens[1], handlerEntries: initial.entries};
      } else {
        const coldReceipt = await observe(() => receipts(role)[0], 'cold durable application receipt');
        assert.equal(receipts(role).length, 1);
        assert.equal(coldReceipt.sequence, 1);
        assert.deepEqual(forInvocation(coldReceipt.invocationId).map(open => open.phase), ['submitted', 'prepared']);
        cold = {receipt: coldReceipt, handlerEntries: initial.entries};
      }
      const start = receipts(role).length;
      const first = await request('first');
      const second = await request('second');
      assert.equal(first.instance, second.instance);
      const completed = await observe(() => {
        const seen = receipts(role).slice(start);
        return seen.length >= 2 && seen;
      }, `${role} application receipts`);
      assert.equal(completed.length, 2, sharedDiagnostics);
      assert.equal(completed[0].session, completed[1].session);
      assert.equal(completed[0].owner, completed[1].owner);
      assert.equal(completed[0].generation, completed[1].generation);
      assert.equal(completed[1].sequence, completed[0].sequence + 1);
      if (cold) {
        assert.equal(first.instance, initial.instance);
        assert.equal(completed[0].session, cold.receipt.session);
        assert.equal(completed[0].owner, cold.receipt.owner);
        assert.equal(completed[0].generation, cold.receipt.generation);
        assert.equal(completed[0].sequence, cold.receipt.sequence + 1);
      }

      const durableDescriptors = role === 'durable' ? (await readAdmission(socketPath)).reservedDescriptors : undefined;
      const warmDurableSessions = role === 'durable' && sharedExitRole
        ? await durableSessionCount(port, token, processInfo) : undefined;
      let subsequentInstance = first.instance;
      let subsequent = completed[0];
      let reselected;
      const abort = new AbortController();
      let finished = false;
      let heldOutcome;
      let uploadBody;
      let uploaded = false;
      const upload = new ReadableStream({start: stream => {
        uploadBody = stream;
        stream.enqueue(new Uint8Array(8192));
      }});
      const pending = fetch(`${url}&hold&marker=held`, {
        method: 'POST', body: upload, duplex: 'half', signal: abort.signal,
        headers: {'x-placement-call-id': `${role}-held`},
      }).then(response => {
        heldOutcome = response.status;
        return response;
      }, error => {
        heldOutcome = String(error);
        throw error;
      }).finally(() => { finished = true; });
      pending.catch(() => {});
      try {
        let progressed;
        let besideCalls = 0;
        for (const until = performance.now() + 1500; performance.now() < until;) {
          progressed = await request(`beside-held-upload-${++besideCalls}`);
          if (progressed.held > 0) break;
          await delay(10);
        }
        if (finished) {
          heldOutcome = await pending.then(async response => ({
            status: response.status, body: await response.text(),
          })).catch(error => String(error));
        }
        assert.ok(progressed.held > 0 && !finished,
          JSON.stringify({reason: 'the small call must finish during the suspended upload', progressed, finished, heldOutcome}));
        assert.equal(progressed.instance, first.instance);
        // The upload and the small calls reach the node in either order and may travel on
        // different sessions: the guarantee is the owner and generation that prepare them.
        const during = await observe(() => {
          const seen = receipts(role).slice(start + completed.length);
          return seen.length >= besideCalls + 1 && seen;
        }, `${role} receipts during the held upload`);
        servedBeside(during, completed[0], `\n${sharedDiagnostics}`);
        if (role === 'ordinary' && sharedFence) {
          const {owner, generation} = completed[0];
          const held = await ordinaryEntry('ordinary-held');
          const heldReceipt = await observe(() => receipts(role).find(open => open.invocationId === held.invocationId),
            'held upload receipt');
          await writeFile(`${ordinaryGate}.shared-fence`, '');
          const replacement = await request('after-fenced');
          const entry = await ordinaryEntry('ordinary-after-fenced');
          await observe(() => receipts(role).find(open => open.invocationId === entry.invocationId),
            'replacement application receipt');
          assert.equal(finished, false, 'reselection must leave the prior session’s other invocation alive');
          uploadBody.close();
          uploaded = true;
          const timeout = setTimeout(() => abort.abort(), 5000);
          const done = await pending.finally(() => clearTimeout(timeout));
          const text = await done.text();
          assert.equal(done.status, 200, text + diagnostics);
          assert.deepEqual(JSON.parse(text), {marker: 'held', entries: 1, held: 0, instance: first.instance});
          const {fenced, accepted} = fencedBesideUpload(opens(), {upload: heldReceipt, invocationId: entry.invocationId});
          assert.deepEqual([fenced.owner, fenced.generation], [owner, generation]);
          subsequentInstance = replacement.instance;
          subsequent = accepted;
          reselected = {generation, fenced, accepted, handlerEntries: replacement.entries};
        }
        if (durableDescriptors !== undefined) {
          const active = await readAdmission(socketPath);
          assert.ok(active.running >= 1);
          const extraSessions = warmDurableSessions === undefined ? 0
            : await durableSessionCount(port, token, processInfo) - warmDurableSessions;
          assert.equal(active.reservedDescriptors, durableDescriptors + extraSessions);
        }
      } finally {
        if (!uploaded) abort.abort();
      }
      if (!uploaded) await assert.rejects(pending, {name: 'AbortError'});
      const settled = receipts(role).length;
      const after = await request('after-cancel');
      assert.equal(after.instance, subsequentInstance);
      const afterCancel = await observe(() => receipts(role)[settled], `${role} receipt after the held upload`);
      assert.deepEqual([afterCancel.owner, afterCancel.generation], [subsequent.owner, subsequent.generation]);
      let sharedTrees;
      if (role === 'durable') {
        const transports = () => {
          const records = Array.from(sharedDiagnostics.matchAll(/^\[native-shared-transport-test\] durable (\S+)$/gm),
            match => match[1]);
          return {
            connects: records.filter(phase => phase === 'connect').length,
            registrations: records.filter(phase => phase === 'register').length,
            legacyRoutes: records.filter(phase => phase === 'legacy-route').length,
          };
        };
        const beforeTree = await waitForAdmission(socketPath, 0, 0, {running: 0});
        const last = receipts(role).at(-1);
        const beforeAlternating = receipts(role).length;
        const beforeWarm = transports();
        const neighborUrl = `http://127.0.0.1:${port}/native-other-do?nativeShared`;
        const neighbor = await request('first-other-tree', neighborUrl);
        assert.notEqual(neighbor.instance, first.instance);
        const warm = transports();
        assert.deepEqual(warm, {...beforeWarm, connects: beforeWarm.connects + 1, registrations: beforeWarm.registrations + 1});
        const handlerEntries = [];
        for (const [index, target] of [url, neighborUrl, url, neighborUrl].entries()) {
          const answer = await request(`alternate-${index}`, target);
          assert.equal(answer.instance, target === url ? first.instance : neighbor.instance);
          handlerEntries.push(answer.entries);
        }
        const interleaved = await observe(() => {
          const later = receipts(role).slice(beforeAlternating);
          return later.length >= 5 && later;
        }, 'shared receipt for both durable trees');
        assert.deepEqual(interleaved.map(open => [open.generation, open.owner, open.session, open.sequence]),
          Array.from({length: 5}, (_, index) => [last.generation, last.owner, last.session, last.sequence + index + 1]));
        const end = transports();
        const connections = {
          connects: end.connects - warm.connects,
          registrations: end.registrations - warm.registrations,
          legacyRoutes: end.legacyRoutes - warm.legacyRoutes,
        };
        const sessions = new Set(interleaved.slice(1).map(open => open.session)).size;
        assert.deepEqual(connections, {connects: 0, registrations: 0, legacyRoutes: 0},
          JSON.stringify({pattern: 'A/B/A/B', ...connections, sessions, handlerEntries}));
        const resident = await waitForAdmission(socketPath, 0, 0, {running: 0});
        assert.equal(resident.homes, beforeTree.homes);
        assert.equal(resident.trees, beforeTree.trees + 1);
        sharedTrees = {session: last.session, trees: resident.trees, home: last.owner,
          alternating: {pattern: 'A/B/A/B', ...connections, sessions, handlerEntries}};
      }
      phases.push({role, session: completed[0].session, owner: completed[0].owner,
        requests: 2, heldUploadProgress: true, subsequentCall: true,
        ...(cold ? {coldStartOnSession: cold} : {}),
        ...(reselected ? {reselected} : {}),
        ...(sharedTrees ? {sharedTrees} : {}),
        ...(durableDescriptors === undefined ? {} : {additionalTransportDescriptors: 0})});
    }
    if (sharedRetire) {
      const auth = {Authorization: `Bearer ${token}`};
      const processState = async processId => {
        const response = await fetch(`http://127.0.0.1:${port}/__coworkerd/state`, {
          headers: auth, signal: AbortSignal.timeout(5000),
        });
        const state = await response.json();
        return state.processes.entries.find(entry => entry.processId === processId);
      };
      const rotation = [];
      for (const [role, route] of [['ordinary', '/native-ordinary?nativeOrdinary'], ['durable', '/native-do?nativeShared']]) {
        const previous = ready.find(entry => entry.processClass === role);
        const url = `http://127.0.0.1:${port}${route}`;
        const warm = await fetch(`${url}&marker=before-rotation`, {signal: AbortSignal.timeout(5000)});
        assert.equal(warm.status, 200);
        const warmBody = await warm.json();
        const warmOpen = await observe(() => receipts(role).at(-1), 'old session is ready before rotation');
        assert.equal(warmOpen.generation, previous.generation);
        const beforeHeld = receipts(role).length;
        let input;
        const upload = new ReadableStream({start(controller) {
          input = controller;
          controller.enqueue(new Uint8Array(8192));
        }});
        let heldFinished = false;
        const held = fetch(`${url}&hold&marker=accepted-before-rotation`, {
          method: 'POST', body: upload, duplex: 'half',
          headers: {'x-placement-call-id': `${role}-accepted-before-rotation`},
          signal: AbortSignal.timeout(15000),
        }).then(async response => {
          const body = await response.json();
          assert.equal(response.status, 200, JSON.stringify(body) + diagnostics);
          return body;
        }).finally(() => { heldFinished = true; });
        held.catch(() => {});
        const accepted = await observe(() => receipts(role).at(beforeHeld), 'old session accepted the held call');
        assert.deepEqual([accepted.generation, accepted.owner, accepted.session],
          [previous.generation, warmOpen.owner, warmOpen.session]);
        await observe(async () => {
          const response = await fetch(`${url}&marker=held-before-rotation-probe`, {signal: AbortSignal.timeout(5000)});
          assert.equal(response.status, 200);
          const state = await response.json();
          return state.instance === warmBody.instance && state.held > 0;
        }, `${role} old handler must be running before rotation`);
        const beforeQueue = sharedDiagnostics.length;
        const gate = `${sharedRotationGate}.${role}`;
        await writeFile(gate, '');
        const pending = fetch(`${url}&marker=across-rotation`, {
          headers: {'x-placement-call-id': `${role}-across-rotation`}, signal: AbortSignal.timeout(7000),
        });
        pending.catch(() => {});
        let queued, successor;
        try {
          queued = await observe(() => sharedDiagnostics.slice(beforeQueue).match(
            /\[native-shared-rotation-test\] queued (\S+) generation=(\d+)/), `${role} invocation waiting to send`);
          assert.equal(Number(queued[2]), previous.generation);
          assert.deepEqual(forInvocation(queued[1]), []);
          const result = await fetch(`http://127.0.0.1:${port}/__coworkerd/rotate?process=${previous.processId}`, {
            method: 'POST', headers: auth, signal: AbortSignal.timeout(5000),
          });
          assert.equal(result.status, 200, await result.text());
          await observe(async () => {
            const state = await processState(previous.processId);
            return state.retiring.some(entry => entry.generation === previous.generation);
          }, `${role} cutover fenced the previous generation`);
          const notice = `[native-shared-drain-test] notified ${role} generation=${previous.generation} session=${accepted.session}`;
          await observe(() => sharedDiagnostics.slice(beforeQueue).includes(notice),
            `${role} old session must receive the child's drain notice`);
          assert.equal(heldFinished, false, 'the accepted response is held through notification');
          assert.deepEqual(forInvocation(queued[1]), [], 'no open was sent while cutover was pending');
        } finally {
          await unlink(gate);
        }
        const blocked = `[native-shared-drain-test] blocked ${role} generation=${previous.generation} invocation=${queued[1]}`;
        await observe(() => sharedDiagnostics.slice(beforeQueue).includes(blocked),
          `${role} drain notice fences a selected open at submission`);
        assert.equal(heldFinished, false);
        input.close();
        const oldBody = await held;
        assert.equal(oldBody.marker, 'accepted-before-rotation');
        assert.equal(oldBody.instance, warmBody.instance);
        assert.equal(oldBody.entries, 1);
        assert.deepEqual(forInvocation(accepted.invocationId).map(open => [open.phase, open.generation]),
          [['submitted', previous.generation], ['prepared', previous.generation]]);
        const response = await pending;
        const body = await response.json();
        assert.equal(response.status, 200, JSON.stringify(body) + diagnostics);
        assert.equal(body.marker, 'across-rotation');
        assert.equal(body.entries, 1);
        successor = await observe(async () => {
          const state = await processState(previous.processId);
          return state.generation > previous.generation && state.state === 'ready' && state;
        }, `${role} replacement generation`);
        const delivered = await observe(() => {
          const attempts = forInvocation(queued[1]);
          return attempts.some(open => open.phase === 'prepared') && attempts;
        }, `${role} successor shared open`);
        assert.deepEqual(delivered.map(open => [open.phase, open.generation]),
          [['submitted', successor.generation], ['prepared', successor.generation]]);
        if (role === 'ordinary') {
          const entry = await ordinaryEntry('ordinary-across-rotation');
          assert.equal(entry.invocationId, queued[1]);
          assert.equal(entry.processGeneration, successor.generation);
        } else {
          const dispatches = await observe(() => {
            const logs = Array.from(sharedNodeOutput.matchAll(/^\[do\] (\{[^\n]*\})$/gm), match => JSON.parse(match[1]))
              .filter(entry => entry.invocationId === queued[1]);
            return logs.length >= 2 && logs;
          }, 'durable refusal and successor execution');
          assert.deepEqual(dispatches.map(entry => [entry.processGeneration, entry.status]),
            [[previous.generation, 503], [successor.generation, 200]]);
        }
        rotation.push({role, invocationId: queued[1], previousGeneration: previous.generation,
          successorGeneration: successor.generation, handlerEntries: body.entries,
          drainNoticeSession: accepted.session, blockedBeforeSend: true,
          acceptedInvocationId: accepted.invocationId, acceptedHandlerEntries: oldBody.entries});
      }
      console.log(JSON.stringify({scenario, phases, rotation}));
    } else if (sharedExitRole) {
      const victim = ready.find(entry => entry.processClass === sharedExitRole);
      assert.ok(victim && victim.pid > 0, JSON.stringify(ready));
      const route = sharedExitRole === 'ordinary' ? '/native-ordinary?nativeOrdinary' : '/native-do?nativeShared';
      const url = `http://127.0.0.1:${port}${route}`;
      const warmed = new Map();
      let heldClient, progressClient;
      // There are at most 16 receiving loops. Keep sampling distinct TCP
      // connections until two reach the same native session.
      for (let index = 0; index <= 16; ++index) {
        const client = pinnedIngress(exitBase);
        ingressClients.push(client);
        const before = receipts(sharedExitRole).length;
        const response = await client.request(`${url}&marker=warm-for-exit-${index}`);
        assert.equal(response.status, 200);
        const prepared = receipts(sharedExitRole);
        assert.equal(prepared.length, before + 1);
        const {session, owner, generation} = prepared.at(-1);
        assert.equal(generation, victim.generation);
        const key = `${owner}:${session}`;
        if (warmed.has(key)) {
          heldClient = warmed.get(key);
          progressClient = client;
          break;
        }
        warmed.set(key, client);
      }
      assert.ok(heldClient && progressClient, 'two receiving connections must share a native session');
      const openedBeforeExit = receipts(sharedExitRole).length;
      const lost = heldClient.request(`${url}&hold&suspend&marker=lost`, {
        headers: {'x-placement-call-id': `${sharedExitRole}-lost`}, signal: AbortSignal.timeout(5000),
      });
      lost.catch(() => {});
      const lostReceipt = await observe(() => receipts(sharedExitRole)[openedBeforeExit], 'lost invocation prepared');
      if (sharedExitRole === 'ordinary') {
        assert.equal((await ordinaryEntry('ordinary-lost')).invocationId, lostReceipt.invocationId);
      }
      let held;
      for (const until = performance.now() + 1500; performance.now() < until;) {
        const result = await progressClient.request(`${url}&marker=beside-crash`);
        assert.equal(result.status, 200);
        held = JSON.parse(result.text);
        if (held.held > 0) break;
        await delay(10);
      }
      assert.ok(held.held > 0, 'the victim must have entered its handler before the kill');
      const exitAttempts = receipts(sharedExitRole).slice(openedBeforeExit);
      assert.ok(exitAttempts.length >= 2, sharedDiagnostics);
      const last = exitAttempts.at(-1);
      assert.equal(last.session, exitAttempts[0].session);
      assert.equal(last.generation, victim.generation);
      process.kill(victim.pid, 'SIGKILL');
      const failed = await lost;
      const outcome = JSON.parse(failed.text);
      assert.ok(failed.status === 503 || (sharedExitRole === 'durable' && failed.status === 502),
        JSON.stringify(outcome) + diagnostics);
      assert.equal(outcome.code, 'RESULT_UNCERTAIN', JSON.stringify(outcome) + diagnostics);
      assert.deepEqual(receipts(sharedExitRole).at(-1), last, 'the lost attempt was never reissued');
      assert.deepEqual(forInvocation(lostReceipt.invocationId).map(open => open.phase), ['submitted', 'prepared']);
      console.log(JSON.stringify({scenario, phases, processExit: {role: sharedExitRole, code: outcome.code, lostReceipt}}));
    } else {
      console.log(JSON.stringify({scenario, phases}));
    }
    break fixtureRun;
  }
  if (scenario === 'session-registration' || coldRegistration || registrationCapacity) {
    const registrationExpiry = process.hrtime.bigint() + (coldRegistration ? 1_000_000_000n : 5_000_000_000n);
    const route = durablePreface(objectId, 'session-owner', 32, registrationExpiry);
    const processId = processInfo.socket.slice(0, -`-${processInfo.generation}.sock`.length);
    const {headers} = await readThreadedResponse(socketPath);
    const version = headers.match(/^X-Coworkerd-Execution-Session-Protocol: (\d+)\r?$/im);
    assert.ok(version, 'threaded readiness advertises its session registration protocol');
    const offer = {
      processIdentity: `${processId}:${processInfo.generation}`,
      protocol: Number(version[1]),
      endpoint: {
        nodeOwner: '0', nodeIncarnation: 'fixture-epoch', processGeneration: String(processInfo.generation),
        executionOwner: '0', executionIncarnation: '0', sessionIncarnation: '0',
      },
      durableRouteJson: route.slice(1, -1),
    };
    const encodeRegistration = request => `S${JSON.stringify(request)}\n`;
    const register = request => sendPreface(socketPath, encodeRegistration(request));
    const assertRefusal = async (request, kind, detail, description) => {
      const socket = createConnection(socketPath, () => socket.write(encodeRegistration(request)));
      socket.setTimeout(1000, () => socket.destroy(new Error(`${description}: typed registration refusal did not close`)));
      const chunks = [];
      const tag = kind.charCodeAt(0);
      for await (const chunk of socket) {
        if (chunks.length === 0) assert.equal(chunk[0], tag, description);
        chunks.push(chunk);
      }
      assert.deepEqual(Buffer.concat(chunks), Buffer.from([tag, detail]), description);
    };
    if (registrationCapacity) {
      // The fixture has six admission descriptors: five for the cold
      // home and one for its first native session.
      const held = await register(offer);
      assert.equal(held.receipt, 'A');
      try {
        await assertRefusal(offer, 'L', 2, 'registration descriptor cap');
        const admission = await readAdmission(socketPath);
        assert.equal(admission.trees, 0);
        assert.equal(admission.waiting + admission.running, 0);
        assert.equal(admission.reservedDescriptors, empty.reservedDescriptors + 1);
      } finally {
        held.socket.destroy();
      }
      const drained = await waitForAdmission(socketPath, 0, 0, {workerThreads: 0});
      for (const resource of ['reservedDescriptors', 'homeReservedDescriptors', 'reservedBytes', 'homeReservedBytes'])
        assert.equal(drained[resource], empty[resource], resource);
      const next = await register(offer);
      try {
        assert.equal(next.receipt, 'A');
      } finally {
        next.socket.destroy();
      }
      console.log(JSON.stringify({scenario, resource: 'descriptors', executed: 0, admittedAgain: true}));
      break fixtureRun;
    }
    if (coldRegistration) {
      const registered = await register(offer);
      assert.equal(registered.receipt, 'A');
      try {
        const ended = new Promise((resolve, reject) => {
          registered.socket.once('end', () => resolve(process.hrtime.bigint()));
          registered.socket.once('error', reject);
        });
        const pending = await readAdmission(socketPath);
        // "homes" counts loops with an assigned definition. The unclaimed
        // registration has a live loop and reservations without a definition.
        assert.equal(pending.homes, 0);
        assert.equal(pending.workerThreads, empty.workerThreads + 1);
        assert.equal(pending.trees, 0);
        assert.equal(pending.residentRoots, 0);
        assert.equal(pending.waiting, 0);
        assert.equal(pending.waitingBytes, 0);
        assert.equal(pending.running, 0);
        assert.equal(pending.homeSessions, 0);
        assert.equal(pending.objectSqliteConnections, 0);
        assert.ok(pending.homeReservedDescriptors > empty.homeReservedDescriptors);
        assert.ok(pending.homeReservedBytes > empty.homeReservedBytes);
        assert.equal(pending.reservedDescriptors, empty.reservedDescriptors + 1);
        assert.ok(pending.reservedBytes > empty.reservedBytes);
        const tasks = join('/proc', String(processInfo.pid), 'task');
        const threads = await Promise.all((await readdir(tasks)).map(tid =>
          readFile(join(tasks, tid, 'comm'), 'utf8').catch(error => {
            if (error.code !== 'ENOENT') throw error;
            return '';
          })));
        assert.equal(threads.filter(name => name.trim() === 'cwkd-home').length, 1);
        const timeout = new AbortController();
        const eofWaitStarted = process.hrtime.bigint();
        let closedAt;
        try {
          closedAt = await Promise.race([ended, delay(2000, undefined, {signal: timeout.signal}).then(() => {
            assert.fail('an empty cold registration must expire');
          })]);
          assert.ok(closedAt >= registrationExpiry, 'an acknowledged cold registration keeps its original lease');
        } finally {
          timeout.abort();
        }
        const drained = await waitForAdmission(socketPath, 0, 0, {workerThreads: 0});
        assert.equal(drained.homes, 0);
        for (const resource of ['reservedDescriptors', 'homeReservedDescriptors', 'reservedBytes', 'homeReservedBytes'])
          assert.equal(drained[resource], empty[resource], resource);
        console.log(JSON.stringify({scenario, assignedHomes: pending.homes, liveHomeThreads: pending.workerThreads,
          leaseToEofMs: Number(closedAt - registrationExpiry) / 1e6,
          eofWaitMs: Number(closedAt - eofWaitStarted) / 1e6, eofWaitLimitMs: 2000,
          eofWaitMarginMs: 2000 - Number(closedAt - eofWaitStarted) / 1e6,
          transportDescriptors: pending.reservedDescriptors - empty.reservedDescriptors,
          transportBytes: pending.reservedBytes - empty.reservedBytes,
          homeDescriptors: pending.homeReservedDescriptors - empty.homeReservedDescriptors,
          homeBytes: pending.homeReservedBytes - empty.homeReservedBytes, trees: pending.trees,
          executionClaims: pending.waiting + pending.running, creditsReturned: true}));
      } finally {
        registered.socket.destroy();
      }
      break fixtureRun;
    }
    const bootstrap = await sendPreface(socketPath, route);
    assert.equal(bootstrap.receipt, 'A');
    let registered;
    try {
      const before = await waitForAdmission(socketPath, 1);
      for (const [description, stale] of [
        ['wrong process identity', {...offer, processIdentity: 'other-process:1'}],
        ['obsolete protocol', {...offer, protocol: offer.protocol - 1}],
        ['wrong process generation', {...offer, endpoint: {...offer.endpoint, processGeneration: '2'}}],
        ['stale definition for the admitted tree', {
          ...offer,
          durableRouteJson: JSON.stringify({...JSON.parse(offer.durableRouteJson), definition: 'stale-definition'}),
        }],
      ]) {
        await assertRefusal(stale, 'U', 0, description);
      }
      registered = await register(offer);
      assert.equal(registered.receipt, 'A');
      await assertRefusal(offer, 'U', 0, 'duplicate peer without reuse');
      const live = await waitForAdmission(socketPath, 1);
      assert.equal(live.reservedDescriptors, before.reservedDescriptors + 1);
      assert.ok(live.reservedBytes > before.reservedBytes);
      // This raw peer received A but has no RPC observer to publish it.
      // A second socket can wait for publication, but must never get H for it.
      const lookup = assertRefusal({...offer, reuseRegisteredSession: true}, 'U', 0, 'unpublished peer disconnected');
      void lookup.catch(() => {});
      let pendingLookup;
      for (const until = performance.now() + 750; performance.now() < until;) {
        pendingLookup = await waitForAdmission(socketPath, 1);
        if (pendingLookup.reservedDescriptors === before.reservedDescriptors + 2) break;
        await delay(10);
      }
      assert.equal(pendingLookup?.reservedDescriptors, before.reservedDescriptors + 2,
        'the publication waiter holds its real lookup descriptor');
      registered.socket.destroy();
      registered = undefined;
      await lookup;
      let after;
      for (const until = performance.now() + 2000; performance.now() < until;) {
        after = await waitForAdmission(socketPath, 1);
        if (after.reservedDescriptors === before.reservedDescriptors) break;
        await delay(10);
      }
      assert.equal(after.reservedDescriptors, before.reservedDescriptors);
      assert.equal(after.reservedBytes, before.reservedBytes);
      console.log(JSON.stringify({scenario, assignedHomes: live.homes, sessionDescriptors: 1,
        reservedEvents: live.waiting, staleRejected: 4, duplicateRejected: true,
        unpublishedLookupRefused: true, creditsReturned: true}));
    } finally {
      registered?.socket.destroy();
      bootstrap.socket.destroy();
    }
    break fixtureRun;
  }
  const held = [];
  try {
    for (const [id, sequence, bytes, expected] of [
      [objectId, 'first', mailboxBytes / 2, 'A'],
      [objectId, 'second', mailboxBytes / 2, 'A'],
      [objectId, 'overflow', 1, 'R'],
      ['c'.repeat(64), 'unrelated', 1024, 'A'],
    ]) {
      const { socket, receipt } = await sendPreface(socketPath, durablePreface(id, sequence, bytes));
      held.push(socket);
      assert.equal(receipt, expected);
    }
    const loaded = await readAdmission(socketPath);
    assert.equal(loaded.trees, 2);
    assert.equal(loaded.waiting, 3);
    assert.equal(loaded.waitingBytes, mailboxBytes + 1024);
    assert.equal(loaded.overloaded, 1);
    assert.ok(loaded.reservedDescriptors > 0);
    assert.ok(loaded.reservedBytes > loaded.waitingBytes);
  } finally {
    for (const socket of held) socket.destroy();
  }
  let released = await waitForAdmission(socketPath, 0);
  assert.equal(released.trees, 0);
  assert.equal(released.reservedDescriptors, 0);
  assert.equal(released.reservedBytes, 0);
  const routed = await sendPreface(socketPath, durablePreface(objectId, 'home-cancellation', 32));
  try {
    assert.equal(routed.receipt, 'A');
    // Begin RPC framing, then cancel it while the home holds the connection.
    routed.socket.write(Buffer.alloc(1));
    await waitForAdmission(socketPath, 1, 1);
  } finally {
    routed.socket.destroy();
  }
  released = await waitForAdmission(socketPath, 0);
  assert.equal(released.reservedBytes, 0);
  const expiring = await sendPreface(socketPath,
    durablePreface(objectId, 'expiry', 8, process.hrtime.bigint() + 500_000_000n));
  try {
    assert.equal(expiring.receipt, 'A');
    released = await waitForAdmission(socketPath, 0);
    assert.equal(released.expired, 1);
    assert.equal(released.reservedBytes, 0);
  } finally {
    expiring.socket.destroy();
  }
  const live = await fetch(`http://127.0.0.1:${port}/__coworkerd/state`, {
    headers: { Authorization: `Bearer ${token}` }, signal: AbortSignal.timeout(500),
  });
  const output = await live.json();
  const durable = output.processes.entries.find(entry => entry.processClass === 'durable');
  assert.equal(durable.pid, processInfo.pid);
  assert.equal(durable.generation, processInfo.generation);
  assert.equal(durable.state, 'ready');
  if (homeReservation || homeResource) {
    const homeThreads = async () => {
      const tasks = join('/proc', String(processInfo.pid), 'task');
      // A thread that ends between the listing and the reading has no name any more.
      const rows = await Promise.all((await readdir(tasks)).map(async tid =>
        [(await readFile(join(tasks, tid, 'comm'), 'utf8').catch(() => '')).trim(), Number(tid)]));
      return rows.filter(([name]) => name === 'cwkd-home').map(([, tid]) => tid).sort((a, b) => a - b);
    };
    const homes = homeResource ? 6 : 2;
    await waitForAdmission(socketPath, 0, 0, { workerThreads: 0 });
    assert.deepEqual(await homeThreads(), []);
    const baseline = await settledProcessResources(processInfo.pid);
    const keep = [];
    const claim = async id => {
      const connection = await sendPreface(socketPath,
        durablePreface(String(id).repeat(64), `home-${id}`, 0, undefined, `definition-${id}`));
      keep.push(connection.socket);
      return connection;
    };
    let originalThreads;
    try {
      for (let id = 1; id <= homes; ++id) {
        const connection = await claim(id);
        assert.equal(connection.receipt, 'A');
        connection.socket.write(Buffer.alloc(1));
        // Grow while the previous home sessions are still in use.
        await waitForAdmission(socketPath, id, id, { workerThreads: id });
      }
      const occupied = await readAdmission(socketPath);
      assert.equal(occupied.homes, homes);
      originalThreads = await homeThreads();
      assert.equal(originalThreads.length, homes);
      assert.equal(occupied.homeReservedDescriptors, homes * 5);
      assert.equal(occupied.homeReservedBytes, homes * 256 * 1024);
      const refused = await claim(homes + 1);
      assert.equal(refused.receipt, 'R',
        'a definition without a reservable home must be refused before acknowledgement');
      const bounded = await readAdmission(socketPath);
      assert.equal(bounded.trees, homes);
      assert.equal(bounded.waiting, homes);
      assert.equal(bounded.homes, homes);
      assert.equal(bounded.reservedBytes, occupied.reservedBytes);
      assert.equal(bounded.reservedDescriptors, occupied.reservedDescriptors);
      assert.deepEqual(await homeThreads(), originalThreads, 'refusal must not create another home thread');
      assert.equal(bounded.lastHomeRefusal, homeResource ? 'home-descriptors' : 'home-ceiling');
      if (homeResource) {
        assert.equal(bounded.maxHomes, empty.maxHomes);
        assert.equal(bounded.descriptorBudget, homeResourceBudget);
      }
    } finally {
      for (const socket of keep) socket.destroy();
    }
    const drained = await waitForAdmission(socketPath, 0, 0, { workerThreads: 0 });
    assert.equal(drained.trees, 0);
    for (const field of ['reservedBytes', 'reservedDescriptors', 'homeReservedBytes', 'homeReservedDescriptors']) {
      assert.equal(drained[field], 0);
    }
    const emptyResources = await settledProcessResources(processInfo.pid, baseline);
    assert.equal(emptyResources.descriptors, baseline.descriptors);
    assert.equal(emptyResources.threads, baseline.threads);
    const retry = await claim(homes + 1);
    try {
      assert.equal(retry.receipt, 'A');
      const reserved = await readAdmission(socketPath);
      assert.equal(reserved.homes, 1, 'the home must already be reserved when acknowledgement arrives');
    } finally { retry.socket.destroy(); }
    await waitForAdmission(socketPath, 0, 0, { workerThreads: 0 });
    const state = await fetch(`http://127.0.0.1:${port}/__coworkerd/state`, {
      headers: {Authorization: `Bearer ${token}`}, signal: AbortSignal.timeout(1000),
    }).then(response => response.json());
    const live = state.processes.entries.find(entry => entry.processClass === 'durable');
    assert.equal(live.pid, processInfo.pid);
    assert.equal(live.generation, processInfo.generation);
    assert.equal(live.state, 'ready');
    assert.deepEqual(await homeThreads(), []);
    console.log(JSON.stringify({event: 'home-reserved-before-ack', homes,
      homeThreadIds: originalThreads, refusedDefinitions: 1, creditsReturned: true}));
  } else if (cpuEvents) {
    const request = async (path, options, accepted = [200]) => {
      if (rpcCpu && /[?&](work|sliceWork)=/.test(path)) path += '&rpcCpu';
      const response = await fetch(`http://127.0.0.1:${port}${path}`, {
        ...options, signal: AbortSignal.timeout(5000),
      });
      const body = await response.text();
      assert.ok(accepted.includes(response.status), `${path}: ${response.status} ${body}\n${diagnostics}`);
      return {status: response.status, value: JSON.parse(body)};
    };
    const original = (await request('/event-owner', {method: 'POST', body: 'saved owner'})).value;
    const neighbor = (await request('/event-neighbor', {method: 'POST', body: 'saved neighbor'})).value;
    assert.equal(original.isolate, neighbor.isolate);
    const tasks = join('/proc', String(processInfo.pid), 'task');
    const tids = new Set();
    for (const tid of await readdir(tasks)) {
      if ((await readFile(join(tasks, tid, 'comm'), 'utf8')).trim() === 'cwkd-home') tids.add(Number(tid));
    }
    assert.equal(tids.size, 1);
    const samples = [];
    const cpuTurns = async () => Array.from(
      (await readFile(join(stack, 'logs', 'workerd.log'), 'utf8')).matchAll(/\[threaded-js\] (\{[^\n]*\})/g),
      match => JSON.parse(match[1]));
    const measure = async (iterations) => {
      await delay(20);
      const start = (await cpuTurns()).length;
      await request(`/event-owner?work=${iterations}`);
      await waitForAdmission(socketPath, 0);
      await delay(50);
      const cpuMs = (await cpuTurns()).slice(start).filter(row => tids.has(row.tid))
        .reduce((total, row) => total + row.cpuNs / 1e6, 0);
      assert.ok(cpuMs > 0, 'calibration requires native home-thread CPU samples');
      samples.push({iterations, cpuMs});
      return cpuMs;
    };
    await measure(1000000);
    let iterations = 10000000, sliceCpuMs;
    for (let attempt = 0; attempt < 5; ++attempt) {
      sliceCpuMs = await measure(iterations);
      if (sliceCpuMs >= 75 && sliceCpuMs <= 100) break;
      iterations = Math.min(200000000, Math.max(100000, Math.round(iterations * 85 / sliceCpuMs)));
    }
    assert.ok(sliceCpuMs >= 75 && sliceCpuMs <= 100, JSON.stringify(samples));
    const waiting = async (part, ended = () => false) => {
      for (const until = performance.now() + 2000; performance.now() < until;) {
        if (ended()) return false;
        const response = await request('/event-owner?sliceWaiting', undefined, [200, 502, 503]);
        if (response.status !== 200) return false;
        if (response.value === part) return true;
        await delay(10);
      }
      assert.fail('the sliced event did not suspend at part ' + part);
    };
    // Four calibrated slices in total exceed the actor's 250 ms budget, but no event does.
    const cpuStart = (await cpuTurns()).length;
    const within = request(`/event-owner?sliceWork=${iterations}&parts=2`);
    within.catch(() => {});
    assert.ok(await waiting(1));
    await request(`/event-owner?work=${iterations}`);
    await request(`/event-owner?work=${iterations}`);
    await request('/event-owner?sliceRelease');
    assert.deepEqual((await within).value, original);
    assert.deepEqual((await request('/event-owner')).value, original);
    assert.equal((await waitForAdmission(socketPath, 0)).actorResets, 0);
    await delay(50);
    const interleavedCpuMs = (await cpuTurns()).slice(cpuStart).filter(row => tids.has(row.tid))
      .reduce((total, row) => total + row.cpuNs / 1e6, 0);
    assert.ok(interleavedCpuMs > 250, 'the interleaved total must exceed one event budget');
    // The same event must retain its own CPU charge after repeated yields and other events.
    let ended = false;
    const over = request(`/event-owner?sliceWork=${iterations}&parts=4`, undefined, [503])
      .then(result => { ended = true; return result; });
    over.catch(() => {});
    for (let part = 1; part <= 3; ++part) {
      if (!(await waiting(part, () => ended))) break;
      await request('/event-owner?work=1');
      await request('/event-owner?sliceRelease', undefined, [200, 502, 503]);
    }
    assert.equal((await over).value.code, 'CPU_LIMIT_EXCEEDED');
    await waitForAdmission(socketPath, 0);
    await delay(300);
    const rebuilt = (await request('/event-owner')).value;
    assert.notEqual(rebuilt.instance, original.instance);
    assert.equal(rebuilt.counter, original.counter);
    assert.equal(rebuilt.isolate, original.isolate);
    assert.deepEqual((await request('/event-neighbor')).value, neighbor);
    const after = await waitForAdmission(socketPath, 0);
    assert.equal(after.actorResets, 1);
    assert.equal(after.isolateResets, 0);
    const state = await fetch(`http://127.0.0.1:${port}/__coworkerd/state`, {
      headers: {Authorization: `Bearer ${token}`}, signal: AbortSignal.timeout(1000),
    }).then(response => response.json());
    const sameChild = state.processes.entries.find(entry => entry.processClass === 'durable');
    assert.equal(sameChild.pid, processInfo.pid);
    assert.equal(sameChild.generation, processInfo.generation);
    assert.equal(sameChild.state, 'ready');
    console.log(JSON.stringify({scenario, samples, interleavedCpuMs, isolatedEventCpu: true,
      cumulativeCpuAcrossAwaits: true, neighborPreserved: true, admission: after}));
  } else if (loadCancel) {
    const request = async path => {
      const response = await fetch(`http://127.0.0.1:${port}${path}`, {signal: AbortSignal.timeout(8000)});
      const body = await response.text();
      assert.equal(response.status, 200, `${path}: ${body}\n${diagnostics}`);
      return JSON.parse(body);
    };
    const before = await readThreaded(socketPath);
    assert.equal(before.durableAdmission.trees, 0);
    let caller;
    const aborted = new Promise((resolve, reject) => {
      caller = get(`http://127.0.0.1:${port}/first?definition`, {agent: false}, response => {
        response.resume();
        reject(new Error('the cold request returned a response before the client reset'));
      });
      caller.once('error', resolve);
    });
    aborted.catch(() => {});
    let resetAt;
    try {
      // The ordinary child spends its source delay first. Wait for the durable
      // home to receive the event, while its first definition is still loading.
      const until = performance.now() + 7000;
      let loading;
      do {
        loading = await readThreaded(socketPath);
        if (loading.durableAdmission.running === 1) break;
        await delay(10);
      } while (performance.now() < until);
      assert.equal(loading.durableAdmission.running, 1, 'the durable event started');
      assert.equal(loading.durableAdmission.homes, 1, 'the call reached the durable home');
      assert.equal(loading.durableAdmission.nativeSocketReservedDescriptors, 1);
      assert.equal(loading.durableAdmission.homeSessions, 0);
      assert.equal(loading.durableAdmission.residentRoots, 0);
      assert.equal(loading.compilations, before.compilations, 'the cold definition is still loading');
      resetAt = performance.now();
      caller.socket.resetAndDestroy();
      assert.equal((await aborted).code, 'ECONNRESET');
    } finally {
      caller.destroy();
    }
    let drained;
    for (const until = performance.now() + 3000; performance.now() < until;) {
      drained = await readAdmission(socketPath);
      if (drained.trees === 0 && drained.running === 0) break;
      await delay(10);
    }
    const canceledAfterMs = Math.round(performance.now() - resetAt);
    assert.equal(drained.trees, 0, `the disconnected caller must release its tree: ${JSON.stringify(drained)}`);
    assert.equal(drained.running, 0);
    assert.equal(drained.residentRoots, 0);
    // The second definition is placed on the home whose cold load lost its only waiter.
    const second = await request('/warm-second?definition');
    assert.equal(second.definition, 'second',
      'a tree must never receive the isolate of a cold load canceled for another definition');
    assert.equal((await readThreaded(socketPath)).canceledLoads, before.canceledLoads + 1,
      'a cold load must end with its last waiter');
    const first = await request('/first?definition');
    assert.equal(first.definition, 'first');
    assert.notEqual(first.isolate, second.isolate);
    assert.deepEqual(await request('/warm-second?definition'), second);
    const after = await waitForAdmission(socketPath, 0);
    assert.equal(after.homes, 2);
    assert.equal(after.actorResets, 0);
    assert.equal(after.isolateResets, 0);
    const state = await fetch(`http://127.0.0.1:${port}/__coworkerd/state`, {
      headers: {Authorization: `Bearer ${token}`}, signal: AbortSignal.timeout(1000),
    }).then(response => response.json());
    const sameChild = state.processes.entries.find(entry => entry.processClass === 'durable');
    assert.equal(sameChild.pid, processInfo.pid);
    assert.equal(sameChild.generation, processInfo.generation);
    assert.equal(sameChild.state, 'ready');
    console.log(JSON.stringify({scenario, canceledColdLoad: true, definitionsKeptApart: true,
      canceledAfterMs, admission: after}));
  } else if (warmCopies) {
    const request = async (path, options) => {
      const response = await fetch(`http://127.0.0.1:${port}${path}`, {
        ...options, signal: AbortSignal.timeout(5000),
      });
      const body = await response.text();
      assert.equal(response.status, 200, `${path}: ${body}\n${diagnostics}`);
      return JSON.parse(body);
    };
    const paths = ['/warm-first', '/warm-second'];
    const initial = [];
    for (const path of paths) initial.push(await request(path, {method: 'POST', body: path}));
    assert.notEqual(initial[0].isolate, initial[1].isolate);
    assert.equal((await waitForAdmission(socketPath, 0)).homes, 2);
    let idle;
    for (const until = performance.now() + 15000; performance.now() < until;) {
      idle = await readAdmission(socketPath);
      if (idle.residentRoots === 0 && idle.idleRetirements >= 2) break;
      await delay(50);
    }
    assert.equal(idle.residentRoots, 0, JSON.stringify(idle));
    assert.equal(idle.trees, 0);
    assertOnlyNativeSocketReservations(idle, 2);
    // Reverse creation order: choosing the lowest empty home would destroy both warm copies.
    for (const index of [1, 0]) {
      const woken = await request(paths[index]);
      assert.equal(woken.counter, paths[index]);
      assert.notEqual(woken.instance, initial[index].instance);
      assert.equal(woken.isolate, initial[index].isolate,
        'an empty matching warm copy must be preferred over another definition’s empty home');
      assert.deepEqual(await request(paths[index]), woken);
    }
    const current = await fetch(`http://127.0.0.1:${port}/__coworkerd/state`, {
      headers: {Authorization: `Bearer ${token}`}, signal: AbortSignal.timeout(1000),
    }).then(response => response.json());
    const sameChild = current.processes.entries.find(entry => entry.processClass === 'durable');
    assert.equal(sameChild.pid, processInfo.pid);
    assert.equal(sameChild.generation, processInfo.generation);
    assert.equal(sameChild.state, 'ready');
    const after = await waitForAdmission(socketPath, 0);
    assert.equal(after.actorResets, 0);
    assert.equal(after.isolateResets, 0);
    console.log(JSON.stringify({scenario, definitions: 2, warmCopiesPreserved: true,
      statePreserved: true, admission: after}));
  } else if (httpLifecycle) {
    const request = async (path, options) => {
      const started = performance.now();
      const response = await fetch(`http://127.0.0.1:${port}${path}`, {
        ...options, signal: AbortSignal.timeout(5000),
      });
      const body = await response.text();
      assert.equal(response.status, 200, `${path}: ${body}\n${diagnostics}`);
      return {value: JSON.parse(body), elapsedMs: performance.now() - started};
    };
    const paths = ['/http-first', '/http-second'];
    const records = [];
    for (const path of paths) {
      const value = `saved at startup: ${path}`;
      const initial = await request(path, {method: 'POST', body: value});
      assert.equal(initial.value.counter, value);
      assert.deepEqual((await request(path)).value, initial.value);
      records.push(initial.value);
    }
    assert.equal(records[0].isolate, records[1].isolate);
    assert.notEqual(records[0].instance, records[1].instance);
    for (let i = 0; i < 10; ++i) {
      for (const [index, path] of paths.entries()) {
        assert.deepEqual((await request(path)).value, records[index]);
      }
    }
    console.log(JSON.stringify({event: 'http-writes-reads-passed', objects: paths.length}));
    // A brief idle interval must preserve the still-resident actor's instance.
    await delay(4200);
    for (const [index, path] of paths.entries()) {
      assert.deepEqual((await request(path)).value, records[index]);
    }
    console.log(JSON.stringify({event: 'http-brief-idle-passed'}));
    const wakes = [];
    for (let round = 0; round < 3; ++round) {
      const before = await waitForAdmission(socketPath, 0);
      let idle;
      for (const until = performance.now() + 20000; performance.now() < until;) {
        idle = await readAdmission(socketPath);
        if (idle.residentRoots === 0 && idle.idleRetirements >= before.idleRetirements + paths.length) break;
        await delay(100);
      }
      console.log(JSON.stringify({event: 'http-idle-observed', round, admission: idle}));
      assert.equal(idle.residentRoots, 0, JSON.stringify(idle));
      assert.equal(idle.trees, 0);
      assertOnlyNativeSocketReservations(idle, await durableSessionCount(port, token, processInfo));
      assert.ok(idle.idleRetirements >= before.idleRetirements + paths.length);
      for (const [index, path] of paths.entries()) {
        const previous = records[index];
        const writing = (round + index) % 2 === 1;
        const value = writing ? `saved at wake ${round}: ${path}` : previous.counter;
        const first = await request(writing ? `${path}?expect=${encodeURIComponent(previous.counter)}` : path,
          writing ? {method: 'POST', body: value} : undefined);
        assert.notEqual(first.value.instance, previous.instance);
        assert.equal(first.value.counter, value);
        assert.deepEqual((await request(path)).value, first.value);
        records[index] = first.value;
        wakes.push({round, method: writing ? 'POST' : 'GET', elapsedMs: first.elapsedMs,
          oldInstance: previous.instance, instance: first.value.instance, statePreserved: true});
      }
      const current = await fetch(`http://127.0.0.1:${port}/__coworkerd/state`, {
        headers: { Authorization: `Bearer ${token}` }, signal: AbortSignal.timeout(1000),
      }).then(reply => reply.json());
      const sameChild = current.processes.entries.find(entry => entry.processClass === 'durable');
      assert.equal(sameChild.pid, processInfo.pid);
      assert.equal(sameChild.generation, processInfo.generation);
      assert.equal(sameChild.state, 'ready');
      const after = await waitForAdmission(socketPath, 0);
      assert.equal(after.actorResets, before.actorResets);
      assert.equal(after.isolateResets, before.isolateResets);
    }
    console.log(JSON.stringify({scenario, pid: processInfo.pid, generation: processInfo.generation,
      wakes, admission: await readAdmission(socketPath)}));
  } else if (overlap) {
    const baseline = await readProcessResources(processInfo.pid);
    const request = async (path, options, status = 200) => {
      const response = await fetch(`http://127.0.0.1:${port}${path}`, {
        ...options, signal: AbortSignal.timeout(6000),
      });
      const body = await response.text();
      assert.equal(response.status, status, body + '\n' + diagnostics);
      return JSON.parse(body);
    };
    const facets = [];
    for (let index = 0; index < 4; ++index) {
      facets.push(await request(`/overlap-${index}?facet`, {method: 'POST', body: `facet ${index}`}));
    }
    const quiet = await waitForAdmission(socketPath, 0, 0, { running: 0, retainedAttemptBytes: 0 });
    const warmSessions = await durableSessionCount(port, token, processInfo);
    assert.equal(quiet.nativeSocketReservedDescriptors, warmSessions);
    const bytesPerSession = quiet.nativeSocketReservedBytes / warmSessions;
    assert.ok(Number.isSafeInteger(bytesPerSession) && bytesPerSession > 0);
    const additionalSessionReservations = async admission => {
      const sessions = await durableSessionCount(port, token, processInfo);
      assert.equal(admission.nativeSocketReservedDescriptors, sessions);
      assert.equal(admission.nativeSocketReservedBytes, sessions * bytesPerSession);
      return sessions - warmSessions;
    };
    const warm = await readProcessResources(processInfo.pid);
    const held = [];
    const bodyBytes = 16 * 1024;
    const payload = new Uint8Array(bodyBytes).fill(120);
    for (let index = 0; index < 4; ++index) {
      for (let event = 0; event < overlapRequestsPerFacet; ++event) {
        // Reading this stream to EOF requires the native hop to end it after acknowledging its writes.
        const body = new ReadableStream({
          start(controller) {
            controller.enqueue(payload);
            controller.close();
          },
        });
        const promise = request(`/overlap-${index}?facet&overlapHold`, {
          method: 'POST', body, duplex: 'half',
        });
        promise.catch(() => {});
        held.push(promise);
      }
    }
    const loaded = await waitForAdmission(socketPath, 0, 0, { running: held.length });
    assert.equal(loaded.residentRoots, 4);
    assert.equal(loaded.reservedDescriptors, quiet.reservedDescriptors + await additionalSessionReservations(loaded));
    const full = await readProcessResources(processInfo.pid);
    // Admission counts an event as running before the facet finishes its upload and write.
    const observations = await Promise.all(facets.map(async (_, index) => {
      const response = await fetch(`http://127.0.0.1:${port}/overlap-${index}?facet&overlapState`, {
        signal: AbortSignal.timeout(6000),
      });
      assert.equal(response.status, 204, (await response.text()) + '\n' + diagnostics);
      return {
        held: Number(response.headers.get('x-held-payloads')),
        heldAtEntry: Number.parseInt(response.headers.get('x-held-payloads-at-entry'), 10),
      };
    }));
    const counts = observations.map(({held}) => held);
    assert.deepEqual(counts, [4, 4, 4, 4], 'all bodies must be read and written before releasing them');
    // The held uploads have reached EOF, and the observers have no body on either leg.
    // Wait for observer foreground credit to return to the child ledger.
    // A finished observer can still retain one attempt alongside the 16 held events.
    const observed = await waitForAdmission(socketPath, 0, 0, { running: held.length });
    assert.equal(observed.running, 16);
    const retainedObservers = observed.retainedAttemptBytes / 4096;
    assert.ok(Number.isInteger(retainedObservers) && retainedObservers >= 0 &&
      retainedObservers <= counts.length, JSON.stringify(observed));
    assert.equal(observed.waiting, 0);
    assert.equal(observed.waitingBytes, 0);
    assert.equal(observed.homeSessions, 0);
    assert.equal(observed.trees, quiet.trees);
    assert.equal(observed.residentRoots, quiet.residentRoots);
    const observedSessions = await additionalSessionReservations(observed);
    assert.equal(observed.reservedBytes, quiet.reservedBytes + observedSessions * bytesPerSession +
      observed.running * 4096 + observed.retainedAttemptBytes, JSON.stringify(observed));
    assert.equal(observed.reservedDescriptors, quiet.reservedDescriptors + observedSessions);
    let foreground;
    for (const until = performance.now() + 1000; performance.now() < until;) {
      const response = await fetch(`http://127.0.0.1:${port}/__coworkerd/state`, {
        headers: { Authorization: `Bearer ${token}` }, signal: AbortSignal.timeout(1000),
      }).then(reply => reply.json());
      foreground = response.placement.inFlight.nested;
      if (foreground === held.length) break;
      await delay(10);
    }
    assert.equal(foreground, held.length, 'finished observations return node foreground credit');

    // Mailbox limits apply to waiting events; these delivered events are suspended at await.
    const interleaved = await request('/overlap-0');
    assert.equal(interleaved.isolate, facets[0].isolate);
    const neighbor = await request('/overlap-neighbor', {method: 'POST', body: 'still available'});
    const released = await Promise.all(facets.map((_, index) => request(`/overlap-${index}?facet&overlapRelease`)));
    assert.deepEqual(released, [4, 4, 4, 4]);
    const replies = await Promise.all(held);
    for (const [index, reply] of replies.entries()) {
      assert.equal(reply.instance, facets[Math.floor(index / overlapRequestsPerFacet)].instance);
      assert.equal(reply.bytes, bodyBytes);
    }
    for (let index = 0; index < 4; ++index) {
      assert.deepEqual(await request(`/overlap-${index}?facet`), facets[index]);
    }
    assert.deepEqual(await request('/overlap-neighbor'), neighbor);
    const drained = await waitForAdmission(socketPath, 0, 0, { running: 0, retainedAttemptBytes: 0 });
    assert.equal(drained.running, 0);
    const drainedSessions = await additionalSessionReservations(drained);
    assert.equal(drained.reservedBytes, quiet.reservedBytes + drainedSessions * bytesPerSession + 16 * 1024);
    assert.equal(drained.reservedDescriptors, quiet.reservedDescriptors + drainedSessions + treeDescriptors);
    assert.equal(drained.actorResets, 0);
    assert.equal(drained.isolateResets, 0);
    const current = await fetch(`http://127.0.0.1:${port}/__coworkerd/state`, {
      headers: { Authorization: `Bearer ${token}` }, signal: AbortSignal.timeout(1000),
    }).then(reply => reply.json());
    const sameChild = current.processes.entries.find(entry => entry.processClass === 'durable');
    assert.equal(sameChild.pid, processInfo.pid);
    assert.equal(sameChild.generation, processInfo.generation);
    assert.equal(sameChild.state, 'ready');
    console.log(JSON.stringify({scenario, roots: 4, facets: 4, events: held.length, bodyBytes,
      observationStartedWith: observations.map(({heldAtEntry}) => heldAtEntry),
      confirmedBodies: counts.reduce((sum, count) => sum + count, 0), baseline, warm, full, after: await readProcessResources(processInfo.pid),
      quiet, loaded, observed, foreground, drained, pid: sameChild.pid, generation: sameChild.generation}));
  } else if (groupRefusal) {
    const refused = await fetch(`http://127.0.0.1:${port}/group-refused`, {
      method: 'POST', body: 'must not reach the actor', signal: AbortSignal.timeout(5000),
    });
    const refusal = await refused.text();
    assert.equal(refused.status, 503, refusal + '\n' + diagnostics);
    assert.equal(JSON.parse(refusal).code, 'OVERLOADED');
    assert.equal(JSON.parse(refusal).dispatched, false);
    assert.equal(JSON.parse(refusal).retryable, true);
    const empty = await waitForAdmission(socketPath, 0);
    assert.equal(empty.groupCreationRefusals, 1);
    for (const field of ['trees', 'residentRoots', 'homes', 'running']) assert.equal(empty[field], 0, field);
    assertOnlyNativeSocketReservations(empty, 1);
    const request = async (path, options) => {
      const response = await fetch(`http://127.0.0.1:${port}${path}`, {
        ...options, signal: AbortSignal.timeout(5000),
      });
      const body = await response.text();
      assert.equal(response.status, 200, body + '\n' + diagnostics);
      return JSON.parse(body);
    };
    const retry = await request('/group-refused');
    assert.equal(retry.counter, undefined, 'the refused request entered the actor');
    const saved = await request('/group-refused', {method: 'POST', body: 'after group refusal'});
    assert.deepEqual(await request('/group-refused'), saved);
    const neighbor = await request('/group-neighbor', {method: 'POST', body: 'neighbor'});
    assert.equal(neighbor.isolate, saved.isolate);
    const current = await fetch(`http://127.0.0.1:${port}/__coworkerd/state`, {
      headers: { Authorization: `Bearer ${token}` }, signal: AbortSignal.timeout(1000),
    }).then(reply => reply.json());
    const sameChild = current.processes.entries.find(entry => entry.processClass === 'durable');
    assert.equal(sameChild.pid, processInfo.pid);
    assert.equal(sameChild.generation, processInfo.generation);
    assert.equal(sameChild.state, 'ready');
    const final = await waitForAdmission(socketPath, 0);
    assert.equal(final.groupCreationRefusals, 1);
    assert.equal(final.actorResets, 0);
    assert.equal(final.isolateResets, 0);
    console.log(JSON.stringify({scenario, injectedFactoryRefusal: true, refusedBeforeActor: true,
      retried: true, pid: sameChild.pid, generation: sameChild.generation, admission: final}));
  } else if (httpMemory) {
    const request = async (path, options, status = 200) => {
      const response = await fetch(`http://127.0.0.1:${port}${path}`, {
        ...options, signal: AbortSignal.timeout(5000),
      });
      const body = await response.text();
      assert.equal(response.status, status, `${path}: ${body}\n${diagnostics}`);
      return JSON.parse(body);
    };
    const untilState = async (condition, label) => {
      let state;
      for (const until = performance.now() + 4000; performance.now() < until;) {
        state = await readAdmission(socketPath);
        if (condition(state)) return state;
        await delay(10);
      }
      assert.fail(`${label}: ${JSON.stringify(state)}`);
    };
    const resources = {baseline: await readProcessResources(processInfo.pid)};
    const initial = await request('/memory-idle', {method: 'POST', body: 'idle value'});
    const moderateMiB = memoryPlacementMiB + 8;
    await request(`/memory-idle?allocateMiB=${moderateMiB}`);
    const evicted = await untilState(state => state.pressureRetirements > 0 && state.trees === 0 &&
      state.maxHomeMemoryBytes < memoryPlacementMiB * 1024 * 1024, 'idle-first memory eviction');
    assert.equal(evicted.isolateResets, 0);
    assertOnlyNativeSocketReservations(evicted, await durableSessionCount(port, token, processInfo));
    resources.afterIdleEviction = await readProcessResources(processInfo.pid);
    const reopened = await request('/memory-idle');
    assert.notEqual(reopened.instance, initial.instance);
    assert.equal(reopened.counter, initial.counter);
    console.log(JSON.stringify({event: 'http-idle-first-memory-eviction-passed', admission: evicted}));

    const heldInitial = await request('/memory-held', {method: 'POST', body: 'held value'});
    const held = request(`/memory-held?allocateMiB=${moderateMiB}&hold`);
    held.catch(() => {});
    const closed = await untilState(state => state.placementClosedHomes > 0, 'closed memory placement');
    assert.equal(closed.isolateResets, 0);
    assert.ok(closed.maxHomeMemoryBytes >= memoryPlacementMiB * 1024 * 1024);
    assert.equal(await request('/memory-held?waiting'), true);
    const cold = await request('/memory-cold', {method: 'POST', body: 'other copy'});
    assert.notEqual(cold.isolate, heldInitial.isolate);
    resources.closedPlacement = await readProcessResources(processInfo.pid);
    await request('/memory-held?release');
    assert.deepEqual(await held, heldInitial);
    const reclaimed = await untilState(state => state.pressureRetirements > closed.pressureRetirements &&
      state.placementClosedHomes === 0, 'reclaim released memory');
    assert.equal(reclaimed.isolateResets, 0);
    assert.deepEqual(await request('/memory-cold'), cold);
    console.log(JSON.stringify({event: 'http-memory-placement-passed', admission: closed,
      coldIsolate: cold.isolate, heldIsolate: heldInitial.isolate}));

    const hardInitial = await request('/memory-hard', {method: 'POST', body: 'hard value'});
    const resetting = request('/memory-hard?allocateMiB=118&hold', undefined, 503);
    resetting.catch(() => {});
    let hardPeakBytes = 0;
    const hard = await untilState(state => {
      hardPeakBytes = Math.max(hardPeakBytes, state.maxHomeMemoryBytes);
      return state.isolateResets === 1;
    }, 'hard isolate reset');
    // This is a copy-pressure reset below the 128 MiB allocation ceiling. An already
    // connected call interrupted by that close has the existing uncertain-result contract.
    assert.ok(hardPeakBytes >= 128 * 1024 * 1024 * 0.9, String(hardPeakBytes));
    assert.ok(hardPeakBytes < 128 * 1024 * 1024, String(hardPeakBytes));
    assert.equal((await resetting).code, 'RESULT_UNCERTAIN');
    assert.equal(hard.actorResets, 0);
    const recovered = await request('/memory-hard');
    assert.notEqual(recovered.instance, hardInitial.instance);
    assert.notEqual(recovered.isolate, hardInitial.isolate);
    assert.equal(recovered.counter, hardInitial.counter);
    resources.afterReset = await readProcessResources(processInfo.pid);
    const current = await fetch(`http://127.0.0.1:${port}/__coworkerd/state`, {
      headers: {Authorization: `Bearer ${token}`}, signal: AbortSignal.timeout(1000),
    }).then(reply => reply.json());
    const sameChild = current.processes.entries.find(entry => entry.processClass === 'durable');
    assert.equal(sameChild.pid, processInfo.pid);
    assert.equal(sameChild.generation, processInfo.generation);
    assert.equal(sameChild.state, 'ready');
    const final = await waitForAdmission(socketPath, 0);
    assert.equal(final.isolateResets, 1);
    console.log(JSON.stringify({scenario, memoryPlacementMiB, moderateMiB, resources,
      idleFirst: evicted, closed, hardPeakBytes, hard, final, pid: sameChild.pid, generation: sameChild.generation}));
  } else if (outputGate) {
    // Warm the actor and drain initialization before observing the unawaited write.
    const initial = await fetch(`http://127.0.0.1:${port}/output`, {
      method: 'POST', body: 'initial value', signal: AbortSignal.timeout(5000),
    });
    assert.equal(initial.status, 200);
    assert.equal((await initial.json()).counter, 'initial value');
    assert.equal((await waitForAdmission(socketPath, 0)).pendingCommits, 0);
    let replied = false;
    const method = rpcOutputGate ? 'rpc' : 'http';
    const query = rpcOutputGate ? 'rpcWrite' : 'outputGate';
    const pending = fetch(`http://127.0.0.1:${port}/output?${query}`, {
      signal: AbortSignal.timeout(5000),
    }).then(async response => {
      replied = true;
      assert.equal(response.status, 200);
      assert.equal((await readAdmission(socketPath)).pendingCommits, 0,
        method + ' result arrived before test storage confirmation');
      return response.json();
    });
    pending.catch(() => {});
    let confirmationObserved = false;
    for (const until = performance.now() + 2000; performance.now() < until;) {
      if ((await readAdmission(socketPath)).pendingCommits > 0) {
        confirmationObserved = true;
        break;
      }
      if (replied) break;
      await delay(10);
    }
    assert.ok(confirmationObserved, 'no pending test storage confirmation was observed');
    assert.equal(await pending, method + ' committed');
    const saved = await fetch(`http://127.0.0.1:${port}/output?readOutputGate`, {
      signal: AbortSignal.timeout(5000),
    });
    assert.equal(saved.status, 200);
    const savedValue = await saved.json();
    assert.equal(savedValue, method + ' write');
    const counters = await waitForAdmission(socketPath, 0);
    assert.equal(counters.pendingCommits, 0);
    assert.equal(counters.actorResets, 0);
    assert.equal(counters.isolateResets, 0);
    const state = await fetch(`http://127.0.0.1:${port}/__coworkerd/state`, {
      headers: { Authorization: `Bearer ${token}` }, signal: AbortSignal.timeout(1000),
    }).then(reply => reply.json());
    const sameChild = state.processes.entries.find(entry => entry.processClass === 'durable');
    assert.equal(sameChild.pid, processInfo.pid);
    assert.equal(sameChild.generation, processInfo.generation);
    assert.equal(sameChild.state, 'ready');
    console.log(JSON.stringify({scenario, confirmationObserved, responseWaited: true,
      savedValue, pid: sameChild.pid, generation: sameChild.generation, admission: counters}));
  } else if (queues) {
    const deadline = process.hrtime.bigint() + 30_000_000_000n;
    const keep = [];
    const queue = async (id, sequence, bytes, expected) => {
      const connection = await sendPreface(socketPath, durablePreface(id, sequence, bytes, deadline));
      keep.push(connection.socket);
      assert.equal(connection.receipt, expected);
    };
    const depthId = 'd'.repeat(64);
    try {
      for (let event = 0; event < 4; ++event) await queue(depthId, `depth-${event}`, 1, 'A');
      await queue(depthId, 'depth-overflow', 1, 'R');
      await queue('e'.repeat(64), 'depth-unrelated', 1, 'A');
      const depth = await readAdmission(socketPath);
      assert.equal(depth.waiting, 5);
      assert.equal(depth.waitingBytes, 5);
    } finally {
      for (const socket of keep.splice(0)) socket.destroy();
    }
    await waitForAdmission(socketPath, 0, 0, { workerThreads: 0 });
    const baseline = await settledProcessResources(processInfo.pid);
    const start = performance.now();
    let full, reserved;
    let accepted = 0, refused = false;
    try {
      filling: for (let object = 0; object < treesPerHome; ++object) {
        const id = (object + 1000).toString(16).padStart(64, '0');
        for (let event = 0; event < 4; ++event) {
          const connection = await sendPreface(socketPath,
            durablePreface(id, `mailbox-${object}-${event}`, 16384, deadline));
          keep.push(connection.socket);
          if ((queueLimit || queueMemory) && connection.receipt === 'R') { refused = true; break filling; }
          assert.equal(connection.receipt, 'A');
          ++accepted;
        }
      }
      reserved = await readAdmission(socketPath);
      assert.equal(reserved.trees, Math.ceil(accepted / 4));
      assert.equal(reserved.waiting, accepted);
      assert.equal(reserved.waitingBytes, accepted * 16384);
      assert.equal(reserved.reservedDescriptors, reserved.trees * treeDescriptors + accepted);
      assert.equal(reserved.reservedBytes, reserved.trees * 16384 + accepted * 20480);
      full = await readProcessResources(processInfo.pid);
      if (queueLimit) {
        assert.ok(refused, 'descriptor reservation ceiling was not reached');
        const limits = await readFile(`/proc/${processInfo.pid}/limits`, 'utf8');
        const [, soft, hard] = limits.match(/^Max open files\s+(\d+)\s+(\d+)/m);
        const maxFiles = Number(soft);
        assert.equal(maxFiles, 512);
        assert.equal(Number(hard), 512);
        const remaining = maxFiles - 256 - reserved.homeReservedDescriptors - reserved.reservedDescriptors;
        assert.ok(remaining >= 0 && remaining < (accepted % 4 === 0 ? treeDescriptors + 1 : 1));
        assert.ok(full.descriptors <= maxFiles - 256, 'fixed descriptor headroom consumed');
      } else if (queueMemory) {
        assert.ok(refused, 'memory reservation ceiling was not reached');
        const remaining = 16 * 1024 * 1024 - reserved.homeReservedBytes - reserved.reservedBytes;
        assert.ok(remaining >= 0 && remaining < (accepted % 4 === 0 ? 36864 : 20480));
      } else {
        assert.equal(accepted, treesPerHome * 4);
      }
    } finally {
      for (const socket of keep) socket.destroy();
    }
    const released = await waitForAdmission(socketPath, 0, 0, { workerThreads: 0 });
    assert.equal(released.trees, 0);
    assert.equal(released.reservedDescriptors, 0);
    assert.equal(released.reservedBytes, 0);
    const drained = await settledProcessResources(processInfo.pid, baseline);
    assert.equal(drained.descriptors, baseline.descriptors);
    assert.equal(drained.threads, baseline.threads);
    const current = await fetch(`http://127.0.0.1:${port}/__coworkerd/state`, {
      headers: { Authorization: `Bearer ${token}` }, signal: AbortSignal.timeout(1000),
    }).then(reply => reply.json());
    const sameChild = current.processes.entries.find(entry => entry.processClass === 'durable');
    assert.equal(sameChild.pid, processInfo.pid);
    assert.equal(sameChild.generation, processInfo.generation);
    assert.equal(sameChild.state, 'ready');
    console.log(JSON.stringify({scenario, objects: reserved.trees, events: accepted, refused,
      declaredBytesPerEvent: 16384, elapsedMs: performance.now() - start,
      baseline, full, drained, reserved, released}));
  } else if (placement) {
    const request = async path => {
      const start = performance.now();
      const response = await fetch(`http://127.0.0.1:${port}${path}`, {
        signal: AbortSignal.timeout(8000),
      });
      const body = await response.text();
      assert.equal(response.status, 200, body + '\n' + diagnostics);
      return { value: JSON.parse(body), elapsedMs: performance.now() - start };
    };
    const root = (await request('/busy')).value;
    const quiet = (await request('/quiet')).value;
    assert.equal(quiet.isolate, root.isolate);
    // Adjust bounded work for host speed while keeping each event short.
    let iterations = 15000000;
    const baseline = await readProcessResources(processInfo.pid);
    const before = await waitForAdmission(socketPath, 0);
    const start = performance.now();
    const workMs = [], workIterations = [], coldMs = [];
    let split;
    for (let i = 0; performance.now() - start < 10000 && (!placementControl || i < 32); ++i) {
      const work = await request(`/busy?work=${iterations}`);
      assert.equal(work.value.instance, root.instance);
      assert.equal(work.value.isolate, root.isolate);
      workMs.push(work.elapsedMs);
      workIterations.push(iterations);
      iterations = Math.min(200000000, Math.max(1000000,
        Math.round(iterations * 120 / Math.max(1, work.elapsedMs))));
      const cold = await request(`/probe-${i}`);
      coldMs.push(cold.elapsedMs);
      if (placementControl) {
        assert.equal(cold.value.isolate, root.isolate, 'control unexpectedly split');
        split = cold.value;
      } else if (cold.value.isolate !== root.isolate) { split = cold.value; break; }
      assert.ok(i < treesPerHome - 3, 'capacity reached before busy threshold');
    }
    if (placementControl) assert.equal(coldMs.length, 32);
    else assert.ok(split, 'busy home did not divert a cold tree');
    const elapsedMs = performance.now() - start;
    const after = await waitForAdmission(socketPath, 0);
    assert.equal(after.homes, before.homes + (placementControl ? 0 : 1));
    assert.equal(after.idleRetirements, before.idleRetirements);
    assert.equal(after.actorResets, before.actorResets);
    assert.equal(after.isolateResets, before.isolateResets);
    assert.ok(after.residentRoots < treesPerHome);
    const pinned = (await request('/busy')).value;
    assert.equal(pinned.instance, root.instance);
    assert.equal(pinned.isolate, root.isolate);
    assert.equal((await request(`/probe-${coldMs.length - 1}`)).value.instance, split.instance);
    const finalState = await fetch(`http://127.0.0.1:${port}/__coworkerd/state`, {
      headers: { Authorization: `Bearer ${token}` }, signal: AbortSignal.timeout(1000),
    }).then(reply => reply.json());
    const finalChild = finalState.processes.entries.find(entry => entry.processClass === 'durable');
    assert.equal(finalChild.pid, processInfo.pid);
    assert.equal(finalChild.generation, processInfo.generation);
    assert.equal(finalChild.state, 'ready');
    console.log(JSON.stringify({scenario, busyThresholdMs: Number(busyArg),
      elapsedMs, workMs, workIterations, coldMs, baseline,
      full: await readProcessResources(processInfo.pid), before, after}));
  } else if (measure) {
    const query = (index, body) => fetch(`http://127.0.0.1:${port}/occupy-${index}`, {
      method: 'POST', body, signal: AbortSignal.timeout(5000),
    });
    const baseline = await readProcessResources(processInfo.pid);
    const isolates = new Set();
    const body = 'x'.repeat(4096);
    const count = homeCount * treesPerHome;
    const start = performance.now();
    for (let i = 0; i < count; ++i) {
      const reply = await query(i, body);
      const payload = await reply.text();
      assert.equal(reply.status, 200, payload + '\n' + diagnostics);
      isolates.add(JSON.parse(payload).isolate);
    }
    assert.equal(isolates.size, homeCount);
    const loaded = await readAdmission(socketPath);
    assert.equal(loaded.homes, homeCount);
    assert.equal(loaded.residentRoots, count);
    const full = await readProcessResources(processInfo.pid);
    const next = await query(count, body);
    assert.equal(next.status, 200, await next.text() + '\n' + diagnostics);
    const after = await readAdmission(socketPath);
    assert.equal(after.admissionRetirements, loaded.admissionRetirements + 1);
    assert.equal((await query(0, 'still ready')).status, 200);
    console.log(JSON.stringify({ homes: homeCount, treesPerHome, residentRoots: count,
      bodyBytes: body.length, warmupMs: performance.now() - start, baseline, full, admission: loaded }));
  } else if (exerciseEvents) {
    const request = async (path, options, status = 200) => {
      const response = await fetch(`http://127.0.0.1:${port}${path}`, {
        ...options, signal: AbortSignal.timeout(5000),
      });
      const body = await response.text();
      assert.equal(response.status, status, body + '\n' + diagnostics);
      return JSON.parse(body);
    };
    const initial = await request('/first', { method: 'POST', body: 'confirmed in fixture SQLite' });
    assert.deepEqual(await request('/first'), initial);
    assert.equal(await request('/first?rpc'), 'confirmed in fixture SQLite');
    const other = await request('/other', { method: 'POST', body: 'other tree' });
    assert.notEqual(other.instance, initial.instance);
    assert.equal(other.isolate, initial.isolate);
    const firstFacet = await request('/first?facet', { method: 'POST', body: 'fixture facet' });
    assert.notEqual(firstFacet.instance, initial.instance);
    assert.equal(firstFacet.isolate, initial.isolate);
    assert.equal(firstFacet.counter, 'fixture facet');
    assert.deepEqual(await request('/first?facet'), firstFacet);
    const waiting = request('/first?hold');
    waiting.catch(() => {});
    // Observe the first event in its await before issuing another event to the same actor.
    let held = false;
    for (const until = performance.now() + 2000; performance.now() < until;) {
      if (await request('/first?waiting')) {
        held = true;
        break;
      }
      await delay(10);
    }
    assert.ok(held);
    if (httpIsolation) {
      assert.deepEqual(await request('/first'), initial);
      assert.deepEqual(await request('/other'), other);
    } else {
      assert.equal(await request('/first?rpc'), initial.counter);
      assert.equal(await request('/first?nested'), other.counter);
    }
    await request('/first?release');
    assert.deepEqual(await waiting, initial);
    if (events) {
      assert.deepEqual(await request('/first?roundTrip'),
        {order: ['begin', 'nested', 'end'], instance: initial.instance});
      // The RPC reply can arrive before the last admission credits return.
      const drained = await waitForAdmission(socketPath, 0, 0, { running: 0 });
      assert.equal(drained.running, 0);
      assert.equal(drained.waitingBytes, 0);
    }

    if (httpIsolation) {
      for (let attempt = 0; attempt < 3; ++attempt) {
        // Foreground completion can precede return of the session attempt's credit.
        const before = await waitForAdmission(socketPath, 0, 0,
          { running: 0, retainedAttemptBytes: 0 });
        const sessionsBefore = await durableSessionCount(port, token, processInfo);
        assert.equal(before.nativeSocketReservedDescriptors, sessionsBefore);
        const bytesPerSession = before.nativeSocketReservedBytes / sessionsBefore;
        assert.ok(Number.isSafeInteger(bytesPerSession) && bytesPerSession > 0);
        let caller;
        const aborted = new Promise((resolve, reject) => {
          caller = get(`http://127.0.0.1:${port}/first?hold&cancelable`, response => {
            response.resume();
            reject(new Error('canceled request unexpectedly produced a response'));
          });
          caller.once('error', resolve);
        });
        aborted.catch(() => {});
        let observed = false;
        for (const until = performance.now() + 2000; performance.now() < until;) {
          if (await request('/first?waiting')) {
            observed = true;
            break;
          }
          await delay(10);
        }
        assert.ok(observed, 'the canceled request never reached the actor');
        assert.ok((await readAdmission(socketPath)).running > 0);
        // Send a TCP reset explicitly while response headers are pending.
        caller.socket.resetAndDestroy();
        assert.equal((await aborted).code, 'ECONNRESET');
        const drained = await waitForAdmission(socketPath, 0, 0,
          { running: 0, retainedAttemptBytes: 0 });
        // A fresh TCP connection can warm a different receiving owner's
        // native session. Subtract only the sessions proved by the receipts.
        const sessionsAfter = await durableSessionCount(port, token, processInfo);
        assert.equal(drained.nativeSocketReservedDescriptors, sessionsAfter);
        const extraSessions = sessionsAfter - sessionsBefore;
        assert.equal(drained.nativeSocketReservedBytes, before.nativeSocketReservedBytes + extraSessions * bytesPerSession);
        assert.equal(drained.reservedBytes, before.reservedBytes + extraSessions * bytesPerSession);
        assert.equal(drained.reservedDescriptors, before.reservedDescriptors + extraSessions);
        for (const field of ['residentRoots', 'actorResets', 'isolateResets'])
          assert.equal(drained[field], before[field], field);
        console.log(JSON.stringify({event: 'http-cancellation-settled', attempt: attempt + 1, before, drained}));
        assert.equal(await request('/first?aborts'), attempt + 1);
        assert.deepEqual(await request('/first'), initial);
        assert.deepEqual(await request('/other'), other);
      }
      console.log(JSON.stringify({event: 'http-cancellation-passed', attempts: 3}));
    }

    const gated = request('/first?inputGate');
    gated.catch(() => {});
    const observe = async condition => {
      for (const until = performance.now() + 2000; performance.now() < until;) {
        if (await condition()) return;
        await delay(5);
      }
      assert.fail('the input gate or the independent call was never observed');
    };
    await observe(async () => (await request('/other?gateState')) === 'held');
    let replied = false;
    const read = request(httpIsolation ? '/first' : '/first?rpc').then(value => {
      replied = true;
      return value;
    });
    read.catch(() => {});
    try {
      await observe(async () => replied || (await readAdmission(socketPath)).running >= 2);
      assert.deepEqual(await request('/other'), other);
      assert.equal(replied, false, 'independent call returned while the input gate was closed');
    } finally {
      await request('/other?releaseGate');
    }
    const [write, gatedRead] = await Promise.all([gated, read]);
    assert.equal(write.counter, 'after input gate');
    assert.equal(httpIsolation ? gatedRead.counter : gatedRead, write.counter);

    console.log(JSON.stringify({event: 'http-input-gate-and-interleaving-passed', scenario}));
    let previous = write;
    let resets = (await readAdmission(socketPath)).actorResets;
    for (const cause of ['cpu', 'sqlCpu']) {
      const sibling = request('/other?hold');
      sibling.catch(() => {});
      let siblingHeld = false;
      for (const until = performance.now() + 2000; performance.now() < until;) {
        if (await request('/other?waiting')) {
          siblingHeld = true;
          break;
        }
        await delay(10);
      }
      assert.ok(siblingHeld, 'the neighboring event must be suspended before the CPU reset');
      const refused = await request('/first?' + cause, undefined, 503);
      assert.equal(refused.code, 'CPU_LIMIT_EXCEEDED');
      let resetObserved = false;
      for (const until = performance.now() + 2000; performance.now() < until;) {
        if ((await readAdmission(socketPath)).actorResets === resets + 1) {
          resetObserved = true;
          break;
        }
        await delay(10);
      }
      assert.ok(resetObserved, diagnostics);
      ++resets;
      assert.deepEqual(await request('/other'), other);
      const rebuilt = await request('/first');
      assert.notEqual(rebuilt.instance, previous.instance);
      assert.equal(rebuilt.isolate, previous.isolate);
      assert.equal(rebuilt.counter, previous.counter);
      previous = rebuilt;
      await request('/other?release');
      assert.deepEqual(await sibling, other);
      console.log(JSON.stringify({event: 'http-actor-cpu-reset-passed', cause, resets,
        suspendedNeighborSurvived: true}));
    }
    await delay(11500);
    const reopened = await request('/first');
    assert.notEqual(reopened.instance, previous.instance);
    assert.equal(reopened.isolate, previous.isolate);
    assert.equal(reopened.counter, previous.counter);
    const reopenedFacet = await request('/first?facet');
    assert.notEqual(reopenedFacet.instance, firstFacet.instance);
    assert.equal(reopenedFacet.isolate, reopened.isolate);
    assert.equal(reopenedFacet.counter, firstFacet.counter);

    const log = join(stack, 'logs', 'workerd.log');
    let completeTrace = false;
    for (const until = performance.now() + 2000; performance.now() < until;) {
      const lines = await readFile(log, 'utf8');
      const records = Array.from(lines.matchAll(/\[threaded-durable-actor\] (\{[^\n]*\})/g),
        match => JSON.parse(match[1]));
      const closedFacet = records.find(record => record.facet !== 0 && record.phase === 'destroyed');
      if (closedFacet) {
        const root = records.find(record => record.tree === closedFacet.tree && record.facet === 0);
        const actors = new Set(records.filter(record => record.tree === closedFacet.tree).map(record => record.actor));
        for (const actor of actors) {
          const turns = records.filter(record => record.actor === actor);
          assert.ok(turns.every(record => record.home === root.home && record.tid === root.tid));
          if (turns.some(record => record.phase === 'destroyed')) {
            for (const phase of ['created', 'executed', 'delivered', 'destroyed']) {
              assert.ok(turns.some(record => record.phase === phase), phase);
            }
          }
        }
        const rootEnd = records.findIndex(record => record.actor === root.actor && record.phase === 'destroyed');
        if (rootEnd !== -1) {
          assert.ok(rootEnd > records.indexOf(closedFacet));
          completeTrace = true;
          break;
        }
      }
      await delay(25);
    }
    assert.ok(completeTrace, 'missing same-home facet and root destruction evidence');
    const finalState = await fetch(`http://127.0.0.1:${port}/__coworkerd/state`, {
      headers: { Authorization: `Bearer ${token}` }, signal: AbortSignal.timeout(1000),
    }).then(reply => reply.json());
    const sameChild = finalState.processes.entries.find(entry => entry.processClass === 'durable');
    assert.equal(sameChild.pid, processInfo.pid);
    assert.equal(sameChild.generation, processInfo.generation);
    assert.equal(sameChild.state, 'ready');
    const counters = await waitForAdmission(socketPath, 0);
    assert.equal(counters.isolateResets, 0);
    assert.equal(counters.actorResets, 2);
    console.log(JSON.stringify({scenario, inputGate: true, interleavedHttp: httpIsolation,
      httpCancellation: httpIsolation, facetStatePreserved: true, sameHomeLifecycle: true, pid: sameChild.pid,
      generation: sameChild.generation, admission: counters}));
  }
  assert.deepEqual((await readdir(fixture)).sort(),
    ['node.json', ...(queueLimit || homeResource || registrationCapacity ? ['threaded-fd-limit', 'threaded-fd-limit.target'] : []), 'workers']);
  child.kill('SIGTERM');
  await exited;
  assert.equal(child.exitCode, 0);
  assert.deepEqual(await readdir(scratch), ['fixture']);
} catch (error) {
  console.error(diagnostics);
  if (sharedApplication) console.error(sharedDiagnostics.slice(-16_000));
  if (sharedApplication) console.error(sharedDiagnostics.split('\n').filter(line =>
    /request failed|exception|error|failed/i.test(line)).slice(-30).join('\n'));
  const stack = (await readdir(scratch)).find(name => name.startsWith('coworkerd-durable-test-'));
  if (stack) {
    const log = await readFile(join(scratch, stack, 'logs', 'workerd.log'), 'utf8').catch(() => '');
    if (log) console.error(log.slice(-16_000));
  }
  throw error;
} finally {
  for (const client of ingressClients) client.close();
  if (child?.pid && child.exitCode === null && child.signalCode === null) {
    try { process.kill(-child.pid, 'SIGTERM'); } catch {}
    const timer = setTimeout(() => { try { process.kill(-child.pid, 'SIGKILL'); } catch {} }, 1500);
    await exited;
    clearTimeout(timer);
  }
  await rm(scratch, { recursive: true, force: true });
}
