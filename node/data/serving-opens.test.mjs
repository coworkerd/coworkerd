import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { createInterface } from 'node:readline';
import { once } from 'node:events';
import { createServer } from 'node:http';

const objects = new Map();
let reads, heads, child, lines, scenario, left;
const seen = new Set();
let stall, release;
const passes = new Map();
let selected, candidate, sweeps, previous, asked, requests, trace, lost;

const store = createServer(async (req, res) => {
  const { pathname, searchParams } = new URL(req.url, 'http://localhost');
  const key = decodeURIComponent(pathname.slice('/ox-lifetime/'.length));
  ++requests;
  trace.push(req.method + ' ' + (searchParams.get('prefix') ?? key));
  const reply = (status, body = '') => {
    res.writeHead(status, { 'content-length': Buffer.byteLength(body) });
    res.end(body);
  };
  const tag = bytes => '"' + createHash('sha256').update(bytes).digest('hex') + '"';
  if (searchParams.has('list-type')) {
    const prefix = searchParams.get('prefix') ?? '';
    if (prefix === 'do/' && searchParams.get('delimiter') === '/') ++sweeps;
    if (/\/shards\/\d+\/terms\/$/.test(prefix)) ++asked;
    const after = searchParams.get('start-after') ?? '';
    const items = [...objects.keys()].filter(k => k.startsWith(prefix) && k > after).sort().map(k =>
      `<Contents><Key>${k}</Key><LastModified>${new Date().toISOString()}</LastModified>` +
      `<ETag>${tag(objects.get(k))}</ETag><Size>${objects.get(k).length}</Size></Contents>`).join('');
    return reply(200, `<ListBucketResult><IsTruncated>false</IsTruncated>${items}</ListBucketResult>`);
  }
  if (req.method === 'PUT') {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    if (req.headers['if-none-match'] === '*' && objects.has(key)) return reply(412);
    const bytes = Buffer.concat(chunks);
    if (lost && key.endsWith('.end')) return res.destroy();
    if (scenario.startsWith('selection-') && key.endsWith('/shards/3/terms/0000000' + scenario.at(-1))) {
      assert.equal(req.headers['if-none-match'], '*');
      if (!candidate) {
        candidate = bytes;
        selected = key;
        const rotating = scenario === 'selection-registration-1' && !previous;
        if (rotating || /^selection-(single|existing|new)-/.test(scenario)) {
          child.stdin.write('!');
          for (;;) {
            const line = await lines.next();
            assert.ok(!line.done);
            if (line.value === 'selection-active') break;
          }
        }
        if (rotating) {
          previous = candidate;
          candidate = undefined;
          return res.destroy();
        }
        if (scenario.startsWith('selection-new-')) return res.destroy();
        if (scenario.startsWith('selection-existing-')) {
          objects.set(key, bytes);
          return res.destroy();
        }
      } else {
        assert.deepEqual(bytes, candidate);
      }
    }
    objects.set(key, bytes);
    return reply(200);
  }
  if (req.method === 'DELETE') {
    assert.match(key, /^alarm-wake\//, 'removed something else than an old locator');
    objects.delete(key);
    return reply(204);
  }
  const bytes = objects.get(key);
  if (!bytes) return reply(404, '<Error><Code>NoSuchKey</Code></Error>');
  res.setHeader('etag', tag(bytes));
  res.setHeader('last-modified', new Date().toUTCString());
  if (key.includes('/log0-') && req.method === 'HEAD') ++heads;
  if (req.headers.range) {
    if (key.includes('/log0-')) {
      if (scenario.startsWith('reload-')) {
        const id = parseInt(key.split('/').at(-2), 16);
        // Count complete visits to the original prefix even when the
        // fixture appends more logs during the test.
        if (id && key.includes('/log0-0000000000000001-')) passes.set(id, (passes.get(id) ?? 0) + 1);
        if (id === stall) {
          stall = undefined;
          child.stdin.write('!');
          await new Promise(resolve => { release = resolve; });
        }
      } else if (scenario === 'burst') assert.ok(!seen.has(key), key);
      seen.add(key);
      if (scenario.startsWith('death-')) {
        // The second process opens from the bucket at once.
      } else if (++reads === 1 && !scenario.startsWith('reload-') && !scenario.startsWith('late') && scenario !== 'retained-facet') {
        child.stdin.write('!');
        left = (async () => {
          for (;;) {
            const line = await lines.next();
            assert.ok(!line.done);
            if (line.value === 'waiter-left') return;
            console.log(line.value);
          }
        })();
        await left;
      } else if (scenario === 'burst') {
        await left;
      }
    }
    assert.equal(req.headers['if-match'], tag(bytes));
    const [, start, end] = /^bytes=(\d+)-(\d+)$/.exec(req.headers.range);
    res.setHeader('content-range', `bytes ${start}-${end}/${bytes.length}`);
    const range = bytes.subarray(Number(start), Number(end) + 1);
    // Deliver a complete but corrupt log to fail the installation itself.
    if (scenario === 'failure' && reads === 1) return reply(206, Buffer.alloc(range.length));
    return reply(206, range);
  }
  return reply(200, bytes);
});
store.listen(0, '127.0.0.1');
await once(store, 'listening');
try {
  const selections = ['initial', 'final', 'shared', 'single', 'existing', 'new', 'doubt']
    .flatMap(kind => [1, 2].map(n => 'selection-' + kind + '-' + n));
  selections.push('selection-idle-1', 'selection-continued-2', 'selection-registration-1', 'selection-progress-2');
  const scenarios = [...selections, 'unused-shards',
    'cold-known', 'cold-aged', 'cold-old', 'cold-missed',
    'stop-known', 'stop-old', 'stop-ended', 'stop-waiting',
    'reload-written', 'reload-one', 'reload-siblings',
    'reload-nested', 'reload-client', 'reload-reset', 'reload-retired',
    'retained-facet', 'pruned-facet', 'merged-facet', 'late', 'late-d1', 'late-facet', 'root', 'd1', 'facet', 'facet-eof',
    'slow-facet', 'slow-facet-reload-eof', 'slow-facet-loss', 'slow-facet-namespace', 'slow-facet-tenant', 'slow-facet-drain',
    'burst', 'failure',
    'exit', 'replace', 'rotate', 'loss', 'namespace', 'tenant', 'drain', 'activation', 'activation-exit', 'attach-namespace',
    'death-first', 'death-before', 'death-granted', 'death-reported',
    'death-clear', 'death-clear-granted', 'death-clear-reported'];
  for (const name of scenarios) {
    scenario = name;
    console.log(scenario);
    objects.clear();
    selected = candidate = previous = undefined;
    seen.clear();
    reads = heads = sweeps = asked = requests = 0;
    trace = [];
    const late = scenario.startsWith('late');
    child = spawn(process.argv[2], ['data-port-lifetime'], {
      stdio: ['pipe', 'pipe', scenario === 'failure' || late ? 'pipe' : 'inherit'], timeout: 20000,
    });
    let errors = '';
    child.stderr?.setEncoding('utf8').on('data', chunk => { errors += chunk; });
    lines = createInterface({ input: child.stdout })[Symbol.asyncIterator]();
    child.stdin.write([store.address().port, 'ox-lifetime', 'fixture', 'fixture', scenario, ''].join('\n'));
    const closed = once(child, 'close');
    const checkDiscovery = scenario === 'selection-idle-1' || scenario === 'selection-continued-2' ||
      scenario === 'selection-progress-2';
    const messages = [];
    if (checkDiscovery) child.stdout.on('data', chunk => messages.push(chunk));
    if (scenario.startsWith('cold-')) {
      const phases = {}, all = {};
      for await (const line of lines) {
        if (!line.startsWith('phase ')) continue;
        phases[line.slice(6)] = asked;
        all[line.slice(6)] = requests;
        asked = requests = 0;
        child.stdin.write('!');
      }
      assert.deepEqual(await closed, [0, null]);
      // What the node's own rounds know is not asked again, also when they had to be renewed first. What is left
      // stands before a request that writes.
      assert.deepEqual([phases.object, phases.attached, phases.facet], [1, 0, 2]);
      // Taking over a shard reads its terms at every step.
      assert.ok(all.taken < 45, all.taken);
      continue;
    }
    if (scenario.startsWith('stop-')) {
      const phases = {};
      for await (const line of lines) {
        if (!line.startsWith('phase ')) continue;
        phases[line.slice(6)] = trace;
        trace = [];
        lost = line === 'phase ending';
        child.stdin.write('!');
      }
      assert.deepEqual(await closed, [0, null]);
      // Two uploads that confirm no write any more, then the mark. The node knows by itself that it is still the
      // owner. If its own rounds are old, one look serves both. If it may have ended the term, it asks before each.
      const uploads = phases.stopped.flatMap((request, i) => request.startsWith('PUT') && request.includes('/log0-') ? [i] : []);
      const terms = phases.stopped.filter(request => request.startsWith('GET') && request.includes('/terms/'));
      const names = phases.stopped.filter(request => request.startsWith('GET namespaces/'));
      assert.equal(uploads.length, 2, phases.stopped.join('\n'));
      const asks = (from, to) => phases.stopped.slice(from, to).some(r => r.startsWith('GET') && r.endsWith('/terms/'));
      if (scenario === 'stop-waiting') {
        // The store's answer can confirm the write that is still open in the object, so that upload asks first. The
        // facet has none.
        assert.ok(phases.stopped[uploads[0]].includes('/00000000/') && asks(0, uploads[0]), phases.stopped.join('\n'));
        assert.ok(!asks(uploads[0], uploads[1]), phases.stopped.join('\n'));
        continue;
      }
      assert.ok(phases.stopped.findIndex(r => r.startsWith('PUT') && r.endsWith('.end')) > uploads[1]);
      if (scenario === 'stop-known') assert.equal(phases.stopped.length, 3, phases.stopped.join('\n'));
      if (scenario === 'stop-old') {
        assert.deepEqual([uploads[1] - uploads[0], terms, names], [1, [], []], phases.stopped.join('\n'));
      }
      if (scenario === 'stop-ended') {
        assert.ok(asks(0, uploads[0]) && asks(uploads[0], uploads[1]), phases.stopped.join('\n'));
      }
      continue;
    }
    if (scenario.startsWith('reload-')) {
      passes.clear();
      for await (const line of lines) {
        if (line.startsWith('stall ')) {
          stall = Number(line.slice(6));
          child.stdin.write('!');
        } else if (line === 'release') {
          release();
        }
      }
      assert.deepEqual(await closed, [0, null]);
      // Each file is read to learn its size and once more to install it. Closing the object adds nothing to that.
      const files = { 'reload-written': 3, 'reload-siblings': 2, 'reload-nested': 2 }[scenario] ?? 1;
      const expected = scenario === 'reload-retired' ? [[1, 1]] : scenario === 'reload-reset' ? [[1, 4]] :
        Array.from({ length: files }, (_, i) => [i + 1, 2]);
      assert.deepEqual([...passes].sort(), expected);
      continue;
    }
    if (late) {
      for await (const line of lines) {
        if (line !== 'successor-ready') continue;
        assert.equal(heads, 0, 'retired generation attempted a small-log HEAD');
        assert.equal(reads, 0, 'retired generation attempted a small-log GET');
        child.stdin.write('!');
        break;
      }
    }
    assert.deepEqual(await closed, [0, null], errors);
    if (scenario.startsWith('death-')) {
      // What the owner's log had was uploaded before the second process opened the object.
      if (scenario !== 'death-first') assert.ok([...objects.keys()].some(k => k.includes('/log0-0000000000000001-')));
      continue;
    }
    if (scenario === 'pruned-facet' || scenario === 'merged-facet') {
      const events = [];
      for await (const line of lines) {
        if (line.startsWith('[do-log] ')) events.push(JSON.parse(line.slice(9)));
      }
      assert.equal(events.filter(e => e.event === 'owner-archive-cleanup-failed').length, 1);
      const settled = events.filter(e => e.event === 'owner-settled');
      assert.equal(settled.length, 1);
      const [event] = settled;
      assert.deepEqual([event.term, event.first, event.last, event.proof], [1, 1, 1, 'line-without-original']);
      assert.ok(objects.has(event.database + (scenario === 'merged-facet'
        ? 'log1-0000000000000001-0000000000000002-00000002.ltx' : 'snapshot-0000000000000001-00000002.ltx')));
      assert.match(event.directory, /^owner-superseded\/\d{4}-\d\d-\d\d$/);
      assert.equal(reads, 0);
      assert.equal(heads, 0);
      continue;
    }
    if (scenario === 'unused-shards') {
      assert.equal(sweeps, 0);
      continue;
    }
    // Two empty objects: nothing is read from the store.
    if (scenario.startsWith('activation') || scenario === 'attach-namespace') continue;
    if (scenario.startsWith('selection-')) {
      if (checkDiscovery) {
        assert.equal(sweeps, 0, 'looked at every shard instead of following the clues');
        const events = Buffer.concat(messages).toString().split('\n')
          .filter(line => line.includes('"event":"selection-')).map(line => JSON.parse(line.slice(line.indexOf('{'))));
        assert.deepEqual(events.map(e => e.event), scenario === 'selection-idle-1'
          ? ['selection-slow', 'selection-failed'] : []);
        for (const e of events) {
          assert.equal(e.namespaceId, 'a'.repeat(12));
          assert.equal(e.shard, 3);
          assert.ok(e.step);
          if (e.event === 'selection-failed') assert.ok(e.reason);
        }
      }
      assert.ok(candidate);
      assert.deepEqual(objects.get(selected), candidate);
      if (scenario === 'selection-registration-1') {
        assert.ok(previous);
        assert.notDeepEqual(candidate, previous);
      }
      const chain = [...objects.keys()].filter(k => k.includes('/terms/'));
      const expected = scenario.endsWith('-2') ? ['00000001', '00000001.end', '00000002'] : ['00000001'];
      const shards = ['selection-progress-2', 'selection-registration-1'].includes(scenario) ? [3, 4] : [3];
      assert.equal(chain.length, expected.length * shards.length);
      for (const n of shards) {
        assert.deepEqual(chain.filter(k => k.includes('/shards/' + n + '/')).map(k => k.split('/').at(-1)), expected);
      }
      continue;
    }
    if (late) assert.doesNotMatch(errors, /database installation failed/);
    if (scenario === 'failure') assert.equal(errors.match(/database installation failed/g)?.length, 1, errors);
    // The replacement generation and the explicit retry after failure read again.
    assert.equal(reads, ({ replace: 2, failure: 2, burst: 6 })[scenario] ?? 1);
    assert.equal(heads, reads);
  }
} finally {
  store.close();
}
