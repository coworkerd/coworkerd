import assert from 'node:assert/strict';
import test from 'node:test';
import { analyse, firstUse, liveOpening, probeGaps, summarize, transition } from './interruption.mjs';

function* orders(items) {
  if (items.length === 0) yield [];
  for (const [i, item] of items.entries()) {
    for (const rest of orders(items.filter((_, j) => j !== i))) yield [item, ...rest];
  }
}

test('all orders of interruption, failed probe, retry, another success and a delayed reply', () => {
  let count = 0;
  for (const order of orders(['stop', 'failure', 'retry', 'other', 'reply'])) {
    const at = key => 10 * (1 + order.indexOf(key));
    const stop = at('stop');
    // This request always started before the stop. Its reply can cross it.
    const before = [{ start: 1, end: 2 }, { start: 3, end: at('reply') }];
    const failure = { start: at('failure'), end: at('failure') + 1, error: 'timeout' };
    for (const successes of [[], ['retry'], ['retry', 'other']]) {
      const rows = [...before, failure, ...successes.map(key => ({ start: at(key), end: at(key) + 1 }))];
      const expected = [2, at('reply'), ...successes.map(key => at(key) + 1)];
      const last = Math.max(...expected.filter(end => end < stop));
      const first = successes.map(key => at(key) + 1).filter(end => end > stop).sort((a, b) => a - b)[0] ?? null;
      const result = probeGaps(rows.reverse(), stop, stop);
      assert.equal(result.last, last);
      assert.equal(result.first, first);
      assert.equal(result.gapMs, first == null ? null : first - last);
      assert.equal(result.late, Number(at('reply') > stop));
      assert.deepEqual(result.failures, { timeout: 1 });
      ++count;
    }
  }
  assert.equal(count, 360);
});

test('concurrent attempts use completion order, excluding replies across the stop or OPEN', () => {
  const result = probeGaps([
    { start: 0, end: 9 }, { start: 1, end: 7 }, { start: 2, end: 10 },
    { start: 10, end: 13 }, { start: 11, end: 16 }, { start: 12, end: 14 },
  ], 10, 11);
  assert.equal(result.last, 9);
  assert.equal(result.first, 14);
  assert.equal(probeGaps([{ start: 10, end: 12 }], 10, 20).firstAfterStop, 12);
  assert.equal(probeGaps([{ start: 10, end: 12 }], 10, 20).first, null);
  assert.equal(result.late, 1);
  assert.equal(result.cadence.worstMs, 8);
  assert.equal(probeGaps([{ start: 10, end: 11 }], 10, 10).gapMs, null);
  assert.throws(() => probeGaps([{ start: 4, end: 3 }], 2, 2), /reversed/);
});

test('a quick first success can precede a longer interruption', () => {
  const rows = [
    { start: 1, end: 8 },
    { start: 7, end: 35 }, // Late reply across the stop.
    { start: 11, end: 45 }, // Sent before the new owner was observed.
    { start: 14, end: 26, error: 'timeout' },
    { start: 15, end: 17 },
    { start: 17, end: 21, error: 'HTTP 503' },
    { start: 20, end: 23, error: 'timeout' },
    { start: 24, end: 60 },
    { start: 25, end: 50 },
    { start: 52, end: 64 },
  ];
  const result = probeGaps([...rows].reverse(), 10, 12);
  assert.equal(result.gapMs, 9);
  assert.deepEqual(result.failures, { 'HTTP 503': 1, timeout: 2 });
  assert.deepEqual(result.afterFirst, { failures: 2, longestIntervalMs: 33 });
  assert.deepEqual(probeGaps(rows.slice(0, 7), 10, 12).afterFirst, { failures: 2, longestIntervalMs: null });
  assert.equal(probeGaps(rows, 10, null).afterFirst, null);
  assert.equal(probeGaps(rows, 10, 55).afterFirst, null);
});

const before = {
  namespaceId: 'ns', shard: 7, epoch: '9007199254740992', type: 'term',
  nodeId: 'a', instance: 'old', partners: ['b'],
};
const winner = {
  ...before, at: 30, nodeId: 'b', instance: 'new', epoch: '9007199254740993', partners: [],
};
const old = (type, at) => ({ type, at, nodeId: before.nodeId, epoch: before.epoch });
const release = at => ({ ...old('end', at), kind: 'released' });
const loss = [old('exit', 11), old('membership-lost', 15), { type: 'finish-request', at: 17 },
  { type: 'partner-upload', at: 18 }, { type: 'answers-ready', at: 21 }];
const open = [
  { type: 'first-open', at: 31, attempt: 1 },
  { type: 'read', start: 31, at: 34, attempt: 1, bytes: 81 },
  { type: 'read', start: 32, at: 33, attempt: 1, bytes: 5 },
  { type: 'reopen-verified', at: 35, ok: true, sameBoot: true, attempt: 1 },
  { type: 'serve', at: 37, source: 'local', imageBytes: 4096, attempt: 1 },
];
const control = { ...before, shard: 8, nodeId: 'b', partners: ['a'] };
const trace = { before, control, controlAfter: control, stop: 10, until: 60, mode: 'takeover', events: [...loss, winner, ...open] };

test('takeover needs removal and the actual winning OPEN, including a one-copy interval', () => {
  const change = transition(trace);
  assert.equal(change.ready, 30);
  assert.equal(change.detectionMs, 4);
  assert.equal(change.answersMs, 4);
  assert.equal(change.uploads, 1);
  assert.equal(transition({ ...trace, events: [...trace.events, { ...open[1], attempt: 2 }] }).storageBytes, 167);
  assert.deepEqual(change.singleCopy, [{ from: 30, ms: 30, ongoing: true }]);
  const rejoined = { ...winner, at: 48, epoch: '9007199254740994', partners: ['a'] };
  assert.deepEqual(transition({ ...trace, events: [rejoined, ...trace.events] }).singleCopy,
    [{ from: 30, ms: 18, ongoing: false }]);
  for (const invalid of [{ nodeId: 'a' }, { instance: '' }, { shard: 6 }, { namespaceId: 'other' }]) {
    assert.throws(() => transition({ ...trace, events: [...loss, { ...winner, ...invalid }] }));
  }
  assert.throws(() => transition({ ...trace, events: [old('exit', 11), winner] }), /membership/);
  assert.throws(() => transition({ ...trace, events: [...trace.events, release(19)] }), /release/);
  for (const event of [{ ...winner, type: 'term-create' }, { ...winner, epoch: before.epoch }]) {
    const waiting = transition({ ...trace, events: [...loss, event] });
    assert.equal(waiting.ready, null);
    assert.equal(waiting.waitingMs, 50);
  }
});

test('departure requires the old term release and restart needs a new instance of the same owner', () => {
  const departure = { ...trace, mode: 'departure', events: [release(12), winner] };
  assert.equal(transition(departure).releaseMs, 2);
  assert.throws(() => transition({ ...trace, mode: 'departure' }), /release/);
  assert.throws(() => transition({ ...departure, events: [release(35), winner] }), /reversed/);
  const events = [old('restarting', 11), old('exit', 14), { type: 'launch', at: 16 },
    { type: 'process-ready', at: 21 }];
  const restart = { ...trace, mode: 'restart' };
  const returned = { ...winner, nodeId: 'a' };
  assert.equal(transition({ ...restart, events: [...events, returned] }).startupMs, 5);
  for (const bad of [winner, { ...returned, instance: 'old' }]) {
    assert.throws(() => transition({ ...restart, events: [...events, bad] }));
  }
  assert.throws(() => transition({ ...restart, events: [...events, release(13), returned] }), /released/);
});

test('prompt unannounced return verifies the directory, daemon and winning member separately', () => {
  const stopped = { ...old('exit', 11), identity: 'boot/directory' };
  const launch = { type: 'launch', nodeId: 'a', at: 12 };
  const process = { type: 'process-ready', nodeId: 'a', instance: 'new', nodeEpoch: '6', at: 24 };
  const directory = { type: 'directory', nodeId: 'a', identity: stopped.identity, at: 26 };
  const member = { ...old('membership-returned', 35), nodeEpoch: '6' };
  const returned = { ...winner, nodeId: 'a', nodeEpoch: '6', instance: 'new', partners: ['b'], priorEnd: 'taken' };
  const end = { ...old('end', 28), nodeEpoch: '6', kind: 'taken' };
  const events = [stopped, launch, process, directory, member, returned, end];
  const run = { ...trace, mode: 'return', before: { ...before, nodeEpoch: '5' }, events };
  const report = transition(run);
  assert.equal(report.startupMs, 12);
  assert.equal(report.membershipReturnMs, 23);
  assert.equal(liveOpening({ ...run, probes: [] }, 30).endToTermMs, 2);
  for (const change of [{ nodeId: 'b' }, { nodeEpoch: '7' }]) {
    const other = { ...run, probes: [], events: events.with(6, { ...end, ...change }) };
    assert.throws(() => transition(other), /another node|different returning epoch/);
    assert.throws(() => liveOpening(other, 30), /another node|different returning epoch/);
  }
  assert.equal(report.ready, 30);
  assert.equal(report.releaseMs, null);
  const waiting = transition({ ...run, events: events.slice(0, 4) });
  assert.equal(waiting.waitingMs, 50);
  assert.equal(waiting.membershipReturnMs, null);
  for (const [index, changes] of [[3, { identity: 'other' }], [2, { nodeId: 'b' }], [5, { priorEnd: 'released' }],
    [5, { nodeId: 'c' }], [5, { instance: 'third' }], [5, { nodeEpoch: '7' }]]) {
    assert.throws(() => transition({ ...run, events: events.with(index, { ...events[index], ...changes }) }));
  }
  for (const edit of [{ nodeEpoch: '5' }, { instance: 'old' }]) {
    assert.throws(() => transition({ ...run, events: events.with(2, { ...process, ...edit })
      .with(5, { ...returned, ...edit }) }));
  }
  for (const marker of [release(11), old('restarting', 11)]) {
    assert.throws(() => transition({ ...run, events: [...events, marker] }));
  }
  assert.throws(() => transition({ ...run, mode: 'restart' }), /missing restart/);
});

test('reuse needs verified local evidence, includes overlapping reads, excludes unrelated attempts', () => {
  assert.deepEqual(firstUse([...open, { ...open[1], attempt: 2 }].reverse(), 30), {
    source: 'local', bytes: 86, imageBytes: 4096, reuseProved: true, demandMs: 1, openMs: 6, transferMs: 3,
  });
  assert.equal(firstUse([...open, { ...open[1], attempt: 2, bytes: 4096 }], 30).reuseProved, false);
  assert.equal(firstUse([...open, { ...open[1], start: 35, at: 36 }], 30).transferMs, 4);
  for (const [index, change] of [[1, { bytes: 4091 }], [3, { ok: false }], [3, { sameBoot: false }],
    [4, { source: 'bucket' }]]) {
    const changed = open.with(index, { ...open[index], ...change });
    assert.equal(firstUse(changed, 30).reuseProved, false);
  }
  assert.equal(firstUse(open.slice(0, -1), 30), null);
  assert.equal(firstUse(open, null), null);
});

test('acknowledgement and readback are independent, incomplete cases stay in the summary', () => {
  const row = { kind: 'write', lane: 'target', confirmed: true, expected: 'a', returned: 'a' };
  const probes = [
    { ...row, id: 'p', start: 1, end: 2 },
    { ...row, id: 'late', start: 8, end: 40 },
    { ...row, id: 'uncertain', start: 41, end: 42, confirmed: false },
    { ...row, id: 'reply', start: 42, end: 44 },
    { ...row, id: 'control', start: 4, end: 5, lane: 'control' },
    { ...row, id: 'other', start: 11, end: 12, lane: 'control' },
  ];
  for (const p of probes) p.key = p.id;
  const run = { ...trace, probes, readback: { target: { p: 'a', late: 'a', reply: 'a' },
    control: { control: 'a', other: 'a' } } };
  const result = analyse(run);
  assert.throws(() => analyse({ ...run, controlAfter: before }), /control changed/);
  assert.equal(result.target.write.gapMs, 42);
  assert.deepEqual(result.target.write.failures, { unconfirmed: 1 });
  assert.equal(result.control.write.gapMs, 7);
  const stalled = analyse({ ...run, probes: [...probes,
    { ...row, lane: 'control', key: 'failed', id: 'failed', start: 13, end: 18, confirmed: false },
    { ...row, lane: 'control', key: 'next', id: 'next', start: 40, end: 50 },
  ], readback: { ...run.readback, control: { ...run.readback.control, next: 'a' } } });
  assert.deepEqual(stalled.control.write.afterFirst, { failures: 1, longestIntervalMs: 38 });
  assert.deepEqual(stalled.target.write, result.target.write);
  const waiting = analyse({ ...run, events: loss, probes: probes.filter(p => p.id !== 'reply') });
  assert.equal(waiting.target.write.first, null);
  const group = summarize([result, waiting]);
  assert.deepEqual(group.target.write, { observed: 1, missing: 1, medianMs: 42, worstMs: 42 });
  assert.equal(group.target.read.worstMs, null);
  const more = [20, 90, 60].map(gapMs => ({ ...result, target: { ...result.target, write: { gapMs } } }));
  assert.deepEqual(summarize(more).target.write, { observed: 3, missing: 0, medianMs: 60, worstMs: 90 });
  assert.throws(() => analyse({ ...run, readback: { ...run.readback, target: { p: 'a', reply: 'a' } } }),
    /lost confirmed write/);
  assert.throws(() => analyse({ ...run, probes: [{ ...row, id: 'bad', kind: 'read',
    start: 33, end: 38, returned: 'wrong' }] }), /incorrect value/);
});

const oldHolder = { nodeId: 'a', instance: '10', epoch: '9007199254740992', shard: 7, namespaceId: '0123456789abcdef' };
const survivor = { ...oldHolder, nodeId: 'b', instance: '11', shard: 2 };
const taken = { ...oldHolder, nodeId: 'b', instance: '11', epoch: '9007199254740993', type: 'held', at: 34 };
const stopped = { type: 'exit', at: 16, nodeId: 'a', epoch: oldHolder.epoch };
const released = { event: 'released', nodeId: 'a', epoch: oldHolder.epoch, shard: 7, namespaceId: '0123456789ab',
  markerWritten: true, elapsedMs: 4 };
const acquired = { event: 'acquired', nodeId: 'b', nodeEpoch: '11', epoch: taken.epoch, shard: 7,
  namespaceId: '0123456789ab', previous: { nodeId: 'a', nodeEpoch: '10', epoch: oldHolder.epoch, released: true } };
const baseline = { protocol: '0.6', mode: 'departure', before: oldHolder, control: survivor, controlAfter: survivor,
  stop: 10, until: 60, events: [stopped, taken], evidence: { release: released, acquired }, probes: [] };

test('0.6 requires held and acquired evidence for the same successor and a released predecessor', () => {
  const result = analyse(baseline);
  assert.equal(result.change.ready, 34);
  assert.equal(result.change.releaseOperationMs, 4);
  assert.equal(result.database, null);
  for (const edit of [{ markerWritten: false }, { epoch: '5' }, { shard: 8 }, { namespaceId: 'other' }, { nodeId: 'b' }]) {
    assert.throws(() => analyse({ ...baseline, evidence: { release: { ...released, ...edit }, acquired } }), /marker/);
  }
  for (const edit of [{ epoch: oldHolder.epoch }, { nodeId: 'a' }, { nodeEpoch: '12' }, { shard: 9 },
    { namespaceId: 'wrong' }, ...[{ released: false }, { epoch: '8' }, { nodeEpoch: '2' }, { nodeId: 'b' }]
      .map(previous => ({ previous: { ...acquired.previous, ...previous } }))]) {
    assert.throws(() => analyse({ ...baseline, evidence: { release: released, acquired: { ...acquired, ...edit } } }));
  }
  assert.throws(() => analyse({ ...baseline, controlAfter: { ...survivor, epoch: '9' } }), /control/);
  assert.throws(() => analyse({ ...baseline, events: [stopped, { ...taken, epoch: oldHolder.epoch }] }), /stale/);
  const waiting = analyse({ ...baseline, events: [stopped], evidence: { release: released, acquired: null } });
  assert.equal(waiting.change.ready, null);
  assert.equal(waiting.change.waitingMs, 50);
});

test('0.6 restart releases even with an intact directory and loss requires membership observations', () => {
  const restart = { ...baseline, mode: 'restart', events: [stopped, { type: 'launch', at: 20 },
    { type: 'process-ready', at: 31, nodeId: 'a', instance: '12' }, taken] };
  assert.equal(analyse(restart).change.startupMs, 11);
  assert.throws(() => analyse({ ...restart, evidence: { release: null, acquired } }), /marker/);
  const returned = { ...restart, events: [...restart.events.slice(0, 3), { ...taken, nodeId: 'a', instance: '12' }],
    evidence: { release: released, acquired: { ...acquired, nodeId: 'a', nodeEpoch: '12' } } };
  assert.equal(analyse(returned).change.ready, 34);
  assert.throws(() => analyse({ ...returned, mode: 'departure' }));
  const abrupt = { ...baseline, mode: 'takeover', events: [stopped, { type: 'membership-lost', nodeId: 'a', at: 32 }, taken],
    evidence: { release: null, acquired: { ...acquired, previous: { ...acquired.previous, released: false } } } };
  assert.equal(analyse(abrupt).change.detectionMs, 16);
  assert.throws(() => analyse({ ...abrupt, events: [stopped, taken] }), /membership/);
  assert.throws(() => analyse({ ...abrupt, evidence: { ...abrupt.evidence, release: released } }), /release/);
});

test('live first use needs a new incarnation and separates LIST, log and partner bytes', () => {
  const next = { ...winner, priorEnd: 'taken' };
  const end = { type: 'end', epoch: before.epoch, at: 22, kind: 'taken', nodeId: 'b' };
  const get = { type: 'read', key: 'x.ltx', start: 31, at: 34, status: 206, bytes: 95, node: 'b' };
  const events = [end, next, { ...get, node: 'c' }, get, { ...get, list: true, bytes: 8, at: 35 },
    { ...get, at: 45 }, { type: 'waiting', candidateTerm: next.epoch, at: 27 }];
  const first = { first: true, id: 'read', kind: 'read', lane: 'target', incarnation: 'new',
    start: 29, end: 36, expected: 'v', returned: 'v' };
  const old = { ...first, incarnation: 'old', start: 2, end: 8 };
  const run = { ...trace, before: { ...before, nodeEpoch: '5', confirmations: 1 }, events,
    probes: [old, { ...old, start: 12, end: 32 }, first] };
  const result = liveOpening(run, 30);
  assert.equal(result.endToTermMs, 8);
  assert.equal(result.waiting.length, 1);
  assert.equal(result.answerCountRequired, 1);
  assert.deepEqual(result.firstUse, { id: 'read', at: 36, openToReplyMs: 6, firstStoreRequest: 31,
    storeToReplyMs: 5, bytes: 103, ltxBytes: 95, transferMs: 4, source: 'bucket data observed', reuseProved: false });
  assert.equal(liveOpening(run, null), null);
  for (const edit of [{ first: false }, { start: 9 }, { kind: 'write', confirmed: false }]) {
    assert.equal(liveOpening({ ...run, probes: [old, { ...first, ...edit }] }, 30).firstUse, null);
  }
  assert.throws(() => liveOpening({ ...run, events: [{ ...end, kind: 'released' }, next] }, 30));
  assert.equal(transition({ ...trace, events: [loss[0], next, { ...loss[1], at: 36 }] }).detectionMs, 25);
});

test('real HTTP probes audit every confirmed key, including when cleanup brings the shard back', async t => {
  const { createServer } = await import('node:http');
  const { once } = await import('node:events');
  const { json } = await import('node:stream/consumers');
  const { observeInterruption, populate } = await import('../durable-interruption-measure.mjs');
  const stored = new Map();
  const audited = new Set();
  let offline = false;
  let audit = false;
  const server = createServer(async (req, res) => {
    const body = await json(req);
    const key = req.url + '/' + body.key;
    if (req.url === '/target' && offline) {
      res.writeHead(503).end();
      return;
    }
    const confirmed = req.method === 'PUT';
    if (confirmed) stored.set(key, body.value);
    else assert.ok(!('value' in body));
    if (audit) audited.add(key);
    res.end(JSON.stringify({ id: body.id, value: stored.get(key), confirmed }));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => server.close());
  const url = 'http://127.0.0.1:' + server.address().port;
  const urls = { target: url + '/target', control: url + '/control' };
  let emit;
  const fixture = {
    target: { owner: before, url: urls.target, seed: await populate(urls.target, 65537) },
    control: { owner: control, url: urls.control, seed: await populate(urls.control, 4096) },
    async interrupt(mode, observe) {
      assert.equal(mode, 'takeover');
      emit = observe;
      offline = true;
      observe(old('exit', 0));
      observe(old('membership-lost', 0));
    },
    async controlOwner() { return control; },
    async prepareAudit() {
      offline = false;
      audit = true;
      emit(winner);
      return urls;
    },
  };
  assert.equal(stored.get('/target/padding-65536').length, 1);
  const run = await observeInterruption(fixture, {
    mode: 'takeover', cadenceMs: 30, warmupMs: 400, durationMs: 200, timeoutMs: 5000,
  });
  const result = analyse(run);
  assert.equal(result.change.ready, null);
  assert.ok(result.change.waitingMs > 0);
  for (const kind of ['read', 'write']) {
    assert.ok(result.target[kind].failures['HTTP 503'] > 0);
    assert.equal(result.target[kind].gapMs, null);
    assert.ok(result.control[kind].gapMs > 0);
  }
  const writes = run.probes.filter(p => p.kind === 'write' && p.confirmed);
  assert.deepEqual(audited, new Set(writes.map(p => '/' + p.lane + '/' + p.id)));
  assert.ok(writes.some(p => p.lane === 'target'));
  assert.ok(writes.some(p => p.lane === 'control'));

  audit = false;
  audited.clear();
  fixture.evidence = async () => ({ marker: 'before audit' });
  fixture.checkSeed = async lane => {
    if (lane === 'target') throw new Error('seed HTTP 503');
  };
  await assert.rejects(observeInterruption(fixture, {
    mode: 'takeover', cadenceMs: 30, warmupMs: 200, durationMs: 100, timeoutMs: 5000,
  }), error => {
    assert.deepEqual(error.errors, { target: 'seed HTTP 503' });
    const { probes, readback, evidence } = error.partialRun;
    const confirmed = probes.filter(p => p.kind === 'write' && p.confirmed);
    assert.ok(confirmed.some(p => p.lane === 'target'));
    assert.deepEqual(readback.target, {});
    const checked = confirmed.filter(p => p.lane === 'control');
    assert.ok(checked.length > 0);
    assert.deepEqual(readback.control, Object.fromEntries(checked.map(p => [p.id, p.expected])));
    assert.deepEqual(audited, new Set(checked.map(p => '/control/' + p.id)));
    assert.deepEqual(evidence, { marker: 'before audit' });
    return true;
  });
});

test('report replay recomputes gaps from raw samples and rejects missing repetitions', async () => {
  const { replay } = await import('../durable-interruption-measure.mjs');
  const row = { kind: 'read', lane: 'target', expected: 'seed', returned: 'seed' };
  const run = { ...trace, probes: [
    { ...row, id: 'warm', start: 1, end: 8 }, { ...row, id: 'read', start: 40, end: 45 },
  ] };
  const scenario = { mode: 'takeover', nodes: 2 };
  const first = JSON.stringify({ scenario, repetition: 1, run });
  const next = JSON.stringify({ scenario, repetition: 2, run: { ...run, probes: [] } });
  const [group] = await replay([first, JSON.stringify({ scenario, summary: { gapMs: 0 } }), next]);
  assert.deepEqual(group.summary.target.read, { observed: 1, missing: 1, medianMs: 37, worstMs: 37 });
  await assert.rejects(replay([first, JSON.stringify({ scenario, repetition: 2, partialRun: run })]),
    /incomplete write audit/);
  await assert.rejects(replay([next]), /missing or duplicate/);
  await assert.rejects(replay([first, first]), /missing or duplicate/);
  await assert.rejects(replay([]), /no recorded samples/);
});

test('measurement checks both kernel provenance and executable bytes before collecting samples', async t => {
  const { mkdtemp, readFile, rm, writeFile } = await import('node:fs/promises');
  const { tmpdir } = await import('node:os');
  const { join } = await import('node:path');
  const { provenance } = await import('../durable-interruption-measure.mjs');
  const dir = await mkdtemp(join(tmpdir(), 'interruption-pin-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const path = join(dir, 'kernel.json');
  await writeFile(path, '{}');
  await assert.rejects(provenance(dir), /kernel differs/);
  const pin = JSON.parse(await readFile(new URL('../../../kernel/artifacts.json', import.meta.url)));
  await writeFile(path, JSON.stringify({ ...pin, architecture: Object.keys(pin.archives)[0],
    files: { workerd: 'wrong hash' } }));
  await writeFile(join(dir, 'workerd'), 'wrong binary');
  await assert.rejects(provenance(dir), /workerd/);
});

test('baseline fixture scopes service records and follows a real held row instead of a routing hint', async () => {
  const { selectObject, records, interrupt } = await import('../durable-interruption-baseline.mjs');
  const nodes = ['a', 'b', 'c', 'd'];
  const space = { namespaceId: oldHolder.namespaceId, shards: 1024 };
  const target = selectObject(space, nodes, ['a', 'b']);
  const control = selectObject(space, nodes, ['b'], target.shard);
  assert.notEqual(target.shard, control.shard);
  const event = { nodeId: 'b', nodeEpoch: '11', event: 'rebuilt', object: space.namespaceId + '/object/8',
    ms: 22, laps: { setupMs: 5 }, segments: { bytes: 80 } };
  const log = [released, acquired, { ...released, epoch: '7' }, { ...acquired, shard: 10 }]
    .map(row => '[do-shard] ' + JSON.stringify(row)).concat([event, { ...event, nodeEpoch: '10' },
      { ...event, object: space.namespaceId + '/other/8' }].map(row => '[do-log] ' + JSON.stringify(row)));
  assert.deepEqual(records(log.join('\n'), oldHolder, { ...taken, dataEpoch: '8' }, 'object'), {
    release: released, acquired, rebuilds: [{ ms: 22, laps: event.laps, segments: event.segments }],
  });
  const commands = [];
  for (const mode of ['departure', 'restart', 'takeover']) {
    const events = [];
    const cluster = {
      nodes,
      async compose(args) { commands.push(args); },
      async refreshUrl(node) { assert.equal(node, 'a'); },
      async state(node) {
        const shards = node === 'b' ? [{ ...taken, nodeEpoch: '11' }] : [];
        return { durableLog: { localRecovery: { startupReady: true }, nodeEpoch: '12' },
          membership: { members: [] }, durableShards: { held: { namespaces: { [space.namespaceId]: { shards } } } } };
      },
    };
    await interrupt(cluster, oldHolder, mode, e => events.push(e), undefined, performance.now() + 2000);
    const expected = mode === 'takeover' ? ['exit', 'held', 'membership-lost'] :
      mode === 'restart' ? ['exit', 'held', 'launch', 'process-ready'] : ['exit', 'held'];
    assert.deepEqual(events.map(e => e.type).sort(), expected);
    assert.equal(events.find(e => e.type === 'held').instance, '11');
  }
  assert.deepEqual(commands.map(args => args[0]), ['stop', 'stop', 'start', 'kill']);
});

test('I1/E4: store observation joins the winning term and end on the measured shard', async () => {
  const { history } = await import('../durable-interruption-live.mjs');
  const shard = { namespaceId: 'ns', shard: 2 };
  const fields = { ...shard, term: 1, nodeId: 'a', nodeEpoch: '7', format: 2 };
  const record = { ...fields, instance: 'first', partners: ['b'], confirmations: 1, nonce: 'a'.repeat(32) };
  const put = (suffix, body) => ({ method: 'PUT', node: 'a', status: 200,
    key: 'do/ns/shards/2/terms/00000001' + suffix, body: JSON.stringify(body) });
  const won = put('', record), end = put('.end', { ...fields, kind: 'released' });
  const rows = [{ ...won, status: 412 }, won, end];
  assert.deepEqual(history(rows, shard).map(e => e.kind ?? e.type), ['term', 'released']);
  assert.deepEqual(history(rows, { ...shard, shard: 1 }), []);
  assert.deepEqual(history([won], shard).map(e => e.type), ['term']);
  assert.throws(() => history([won, { ...end, node: 'b' }], shard), /wrong writer/);
  assert.throws(() => history([won, put('.end', { ...fields, kind: 'released', nodeEpoch: '8' })], shard), /E4/);
});

test('the sole installed holder agrees with the stored owner and its process', async () => {
  const { checkHolder } = await import('../durable-interruption-live.mjs');
  const term = { ...before, nodeEpoch: '2' };
  const state = { membership: { instance: term.instance }, durableShards: { held: { namespaces: {
    ns: { shards: [{ shard: term.shard, nodeEpoch: '2' }] },
  } } } };
  const one = ['a', state];
  assert.equal(checkHolder([one], term).nodeId, 'a');
  for (const views of [[], [one, ['b', state]], [['b', state]]]) assert.throws(() => checkHolder(views, term));
  assert.throws(() => checkHolder([one], { ...term, instance: 'other' }));
});

test('the hot successor has actually held the shard, including the four-node wrap', async () => {
  const { targetOrder } = await import('../durable-interruption-live.mjs');
  const { selectObject } = await import('../durable-interruption-baseline.mjs');
  const { createHash } = await import('node:crypto');
  const space = { namespaceId: 'ab'.repeat(32), shards: 1024 };
  for (const nodes of [['a', 'b'], ['a', 'b', 'c', 'd']]) {
    for (const hot of [true, false]) {
      const order = targetOrder(nodes, hot);
      const { shard } = selectObject(space, nodes, order);
      const score = node => createHash('sha256').update(space.namespaceId + '/' + shard + '\0' + node).digest('hex');
      const ring = nodes.toSorted((a, b) => score(b).localeCompare(score(a)));
      const next = node => ring[(ring.indexOf(node) + 1) % ring.length];
      let holder = ring[0];
      const prior = [];
      if (hot) for (const from of order.slice(0, -1)) {
        assert.equal(holder, from);
        prior.push(holder);
        holder = next(holder);
      }
      assert.equal(holder, 'a');
      assert.equal(next(holder), 'b');
      assert.equal(prior.includes(next(holder)), hot);
    }
  }
});

test('manual scopes cover the live operations and never select protected restart', async () => {
  const { liveCases } = await import('../durable-interruption-live.mjs');
  const { scenarios } = await import('../durable-interruption-measure.mjs');
  const selected = (scope, skipGroups) => {
    const plan = liveCases(scope, skipGroups);
    return scenarios(plan).map(s => [s.nodes, s.payloadBytes, s.temperature, s.mode, plan.repetitions]);
  };
  const all = selected('interruption');
  assert.equal(new Set(all.map(row => JSON.stringify(row))).size, 24);
  assert.deepEqual(new Set(all.map(row => row[3])), new Set(['departure', 'takeover', 'return']));
  assert.ok(all.every(row => row[4] === 3));
  assert.deepEqual(selected('interruption-four'), all.filter(row => row[0] === 4));
  assert.deepEqual(selected('interruption-smoke'), [[2, 4096, 'cold', 'departure', 1]]);
  assert.deepEqual(selected('interruption-return'), [[2, 4096, 'cold', 'return', 1]]);
  const returns = selected('interruption-returns');
  assert.equal(returns.length, 8);
  assert.deepEqual(returns, all.filter(row => row[3] === 'return'));
  assert.throws(() => selected('interruption-returns', 1));
  assert.deepEqual(selected('interruption-hot-return'), [[2, 4096, 'hot', 'return', 3]]);
  assert.deepEqual(selected('interruption-check'), [
    [2, 4096, 'hot', 'takeover', 1], [4, 8388608, 'cold', 'departure', 1],
  ]);
  const remaining = selected('interruption', 2);
  assert.deepEqual(remaining, all.slice(2));
  assert.deepEqual(remaining[0], [2, 4096, 'hot', 'return', 3]);
  for (const n of [-1, 0.1, 24, NaN]) assert.throws(() => selected('interruption', n));
  assert.throws(() => liveCases('interruption-smoke', 1));
  assert.throws(() => liveCases('all'));
});
