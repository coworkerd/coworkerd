import assert from 'node:assert/strict';
import test from 'node:test';
import { analyse, firstUse, probeGaps, summarize, transition } from './interruption.mjs';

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

const before = {
  namespaceId: 'ns', shard: 7, epoch: '9007199254740992', start: 'open',
  nodeId: 'a', instance: 'old', partners: ['b'],
};
const winner = {
  ...before, type: 'open', at: 30, nodeId: 'b', instance: 'new', epoch: '9007199254740993', partners: [],
};
const old = (type, at) => ({ type, at, nodeId: before.nodeId, epoch: before.epoch });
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
  for (const invalid of [{ nodeId: 'a' }, { start: 'void' }, { shard: 6 }, { namespaceId: 'other' }]) {
    assert.throws(() => transition({ ...trace, events: [...loss, { ...winner, ...invalid }] }));
  }
  assert.throws(() => transition({ ...trace, events: [old('exit', 11), winner] }), /membership/);
  assert.throws(() => transition({ ...trace, events: [...trace.events, old('release', 19)] }), /release/);
  for (const event of [{ ...winner, type: 'term-create' }, { ...winner, epoch: before.epoch }]) {
    const waiting = transition({ ...trace, events: [...loss, event] });
    assert.equal(waiting.ready, null);
    assert.equal(waiting.waitingMs, 50);
  }
});

test('departure requires the old term release and restart needs a new instance of the same owner', () => {
  const departure = { ...trace, mode: 'departure', events: [old('release', 12), winner] };
  assert.equal(transition(departure).releaseMs, 2);
  assert.throws(() => transition({ ...trace, mode: 'departure' }), /release/);
  assert.throws(() => transition({ ...departure, events: [old('release', 35), winner] }), /reversed/);
  const events = [old('restarting', 11), old('exit', 14), { type: 'launch', at: 16 },
    { type: 'process-ready', at: 21 }];
  const restart = { ...trace, mode: 'restart' };
  const returned = { ...winner, nodeId: 'a' };
  assert.equal(transition({ ...restart, events: [...events, returned] }).startupMs, 5);
  for (const bad of [winner, { ...returned, instance: 'old' }]) {
    assert.throws(() => transition({ ...restart, events: [...events, bad] }));
  }
  assert.throws(() => transition({ ...restart, events: [...events, old('release', 13), returned] }), /released/);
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
