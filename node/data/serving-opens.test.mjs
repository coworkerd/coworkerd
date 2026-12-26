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
// Optional exhaustive mode records one successful restore, then starts
// afresh for each request, returning a single error at that position.
const sweep = process.argv[3] === '--restore-sweep';
let armed, injected, requests, baseline, ordinal;
let selected, candidate, sweeps, previous;

const store = createServer(async (req, res) => {
  const { pathname, searchParams } = new URL(req.url, 'http://localhost');
  const key = decodeURIComponent(pathname.slice('/ox-lifetime/'.length));
  const reply = (status, body = '') => {
    res.writeHead(status, { 'content-length': Buffer.byteLength(body) });
    res.end(body);
  };
  const tag = bytes => '"' + createHash('sha256').update(bytes).digest('hex') + '"';
  if (armed && !injected) {
    const description = searchParams.has('list-type')
      ? 'LIST ' + searchParams.get('prefix') : req.method + ' ' + key;
    requests.push(description);
    const number = scenario.endsWith('-first') ? 1 : 2;
    const match = req.headers.range && key.includes('/0000000' + number + '/log0-0000000000000001-')
      && passes.get(number) === 3;
    if (sweep ? requests.length === ordinal : match) {
      injected = true;
      if (scenario.startsWith('reload-fault-cancel')) {
        child.stdin.write('!');
        await new Promise(resolve => { release = resolve; });
      }
      // Bypass the store client's transparent retries of 5xx responses.
      return reply(400, '<Error><Code>InvalidRequest</Code></Error>');
    }
  }
  if (searchParams.has('list-type')) {
    const prefix = searchParams.get('prefix') ?? '';
    if (prefix === 'do/' && searchParams.get('delimiter') === '/') ++sweeps;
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
    if (scenario === 'reload-broken' && key.includes('/00000002/log0-') && passes.get(2) >= 4) {
      // After size, open, and the new size following a confirmed write,
      // fail every serving replay of the second facet.
      const corrupt = Buffer.from(range);
      corrupt[corrupt.length - 1] ^= 1;
      return reply(206, corrupt);
    }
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
  const scenarios = sweep ? ['reload-fault-sweep'] : [...selections,
    'reload-fault-first', 'reload-fault-later', 'reload-fault-cancel-first', 'reload-fault-cancel-later',
    'reload-wide', 'reload-broken', 'reload-written', 'reload-one', 'reload-siblings',
    'reload-nested', 'reload-client', 'reload-reset', 'reload-retired',
    'retained-facet', 'pruned-facet', 'late', 'late-d1', 'late-facet', 'root', 'd1', 'facet', 'facet-eof',
    'slow-facet', 'slow-facet-reload-eof', 'slow-facet-loss', 'slow-facet-namespace', 'slow-facet-tenant', 'slow-facet-drain',
    'burst', 'failure',
    'exit', 'replace', 'rotate', 'loss', 'namespace', 'tenant', 'drain',
    'death-first', 'death-before', 'death-granted', 'death-reported',
    'death-clear', 'death-clear-granted', 'death-clear-reported'];
  for (const [index, name] of scenarios.entries()) {
    scenario = name;
    ordinal = index;
    armed = injected = false;
    requests = [];
    console.log(sweep ? 'restore request ' + index + '/' + (scenarios.length - 1) : scenario);
    objects.clear();
    selected = candidate = previous = undefined;
    seen.clear();
    reads = heads = sweeps = 0;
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
    if (scenario.startsWith('reload-')) {
      passes.clear();
      for await (const line of lines) {
        if (line.startsWith('stall ')) {
          stall = Number(line.slice(6));
          child.stdin.write('!');
        } else if (line === 'release') {
          armed = scenario.startsWith('reload-fault');
          release();
        } else if (line.startsWith('reserved ')) {
          armed = false;
          if (scenario.startsWith('reload-fault-cancel')) release();
          child.stdin.write('!');
        }
      }
      assert.deepEqual(await closed, [0, null]);
      if (scenario.startsWith('reload-fault')) {
        if (sweep && !index) {
          baseline = requests;
          assert.ok(baseline.length);
          for (const _ of baseline) scenarios.push(scenario);
        } else {
          assert.ok(injected);
          if (sweep) assert.deepEqual(requests, baseline.slice(0, index));
        }
        continue;
      }
      if (scenario === 'reload-wide') {
        for (let n = 1; n <= 21; n++) {
          const extra = n === 17 || n === 18 ? 2 : n === 15 || n === 16 ? 1 : 0;
          assert.equal(passes.get(n), 2 + extra);
        }
        continue;
      }
      const expected = scenario === 'reload-retired' ? [[1, 1]] : scenario === 'reload-broken' ? [[1, 4], [2, 5]] :
        scenario === 'reload-written' ? [[1, 6], [2, 4], [3, 2]] :
        scenario === 'reload-siblings' || scenario === 'reload-nested' ? [[1, 2], [2, 2]] : [[1, 2]];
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
    if (scenario === 'pruned-facet') {
      const events = [];
      for await (const line of lines) {
        if (line.startsWith('[do-log] ')) events.push(JSON.parse(line.slice(9)));
      }
      assert.equal(events.filter(e => e.event === 'owner-archive-cleanup-failed').length, 1);
      const settled = events.filter(e => e.event === 'owner-settled');
      assert.equal(settled.length, 1);
      const [event] = settled;
      assert.deepEqual([event.term, event.first, event.last, event.proof], [1, 1, 1, 'line-without-original']);
      assert.ok(objects.has(event.database + 'snapshot-0000000000000001-00000002.ltx'));
      assert.match(event.directory, /^owner-superseded\/\d{4}-\d\d-\d\d$/);
      assert.equal(reads, 0);
      assert.equal(heads, 0);
      continue;
    }
    if (scenario.startsWith('selection-')) {
      if (checkDiscovery) {
        assert.equal(sweeps, 1);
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
      const shards = scenario === 'selection-progress-2' ? [3, 4] : [3];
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
