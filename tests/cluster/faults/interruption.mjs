import assert from 'node:assert/strict';

// All times are observer-relative milliseconds. In particular, never subtract
// a membership timestamp or the owner's wall clock from a client timestamp.
function time(value) {
  assert.ok(Number.isFinite(value) && value >= 0, 'missing or invalid observation time');
  return value;
}

function interval(start, end) {
  if (start == null || end == null) return null;
  assert.ok(time(end) >= time(start), 'reversed interval');
  return end - start;
}

function stats(values) {
  const sorted = values.filter(value => value != null).sort((a, b) => a - b);
  return {
    observed: sorted.length, missing: values.length - sorted.length,
    medianMs: sorted[Math.ceil(sorted.length / 2) - 1] ?? null, worstMs: sorted.at(-1) ?? null,
  };
}

// A response to a request already in flight at the boundary cannot establish
// recovery. Order by completion for both endpoints, independently of arrival
// order in the trace. Keep failed attempts and retries as separate samples.
export function probeGaps(probes, stop, ready) {
  time(stop);
  interval(stop, ready);
  const failures = new Map();
  const sent = [];
  let last = null;
  let first = null;
  let firstAfterStop = null;
  let late = 0;
  for (const { start, end, error } of probes) {
    interval(time(start), time(end));
    sent.push(start);
    if (error != null) {
      failures.set(error, (failures.get(error) ?? 0) + 1);
    } else if (end < stop) {
      if (last === null || end > last) last = end;
    } else if (start < stop) {
      ++late;
    } else {
      if (firstAfterStop === null || end < firstAfterStop) firstAfterStop = end;
      if (ready != null && start >= ready && (first === null || end < first)) first = end;
    }
  }
  sent.sort((a, b) => a - b);
  return {
    last, firstAfterStop, first, gapMs: interval(last, first), late, attempts: probes.length,
    failures: Object.fromEntries(failures),
    cadence: stats(sent.slice(1).map((start, i) => start - sent[i])),
  };
}

function epoch(value) {
  assert.equal(typeof value, 'string');
  assert.match(value, /^[1-9][0-9]*$/);
  const n = BigInt(value);
  assert.ok(n < (1n << 64n));
  return n;
}

function owner(term) {
  assert.ok(Number.isSafeInteger(term.shard) && term.shard >= 0 && term.namespaceId);
  assert.ok(term.nodeId && term.instance && term.start === 'open', 'need an open term');
  epoch(term.epoch);
  assert.ok(Array.isArray(term.partners) && !term.partners.includes(term.nodeId));
}

// Events are scoped to the measured shard by the fixture. Only a verified
// OPEN winner can end the wait. A successful create of a term cannot.
export function transition({ mode, before, stop, until, events }) {
  owner(before);
  interval(time(stop), time(until));
  assert.ok(['restart', 'departure', 'takeover'].includes(mode));
  const ordered = events.toSorted((a, b) => a.at - b.at);
  for (const event of ordered) {
    assert.ok(time(event.at) >= stop && event.at <= until, 'event outside observation');
  }
  const find = name => ordered.find(event => event.type === name);
  const previous = type => ordered.find(e => e.type === type &&
    e.nodeId === before.nodeId && e.epoch === before.epoch)?.at ?? null;
  const release = previous('release');
  const lost = previous('membership-lost');
  const exit = previous('exit');
  const launch = find('launch')?.at;
  const opened = ordered.filter(e => e.type === 'open' && epoch(e.epoch) > epoch(before.epoch));
  const winner = opened[0];
  const ready = winner?.at ?? null;
  if (winner) {
    if (mode === 'restart') {
      assert.equal(winner.nodeId, before.nodeId, 'lost protected owner');
      assert.notEqual(winner.instance, before.instance, 'process did not restart');
      assert.equal(release, null, 'restart released the shard');
      assert.ok(previous('restarting') != null && exit != null && launch != null, 'missing restart evidence');
      interval(previous('restarting'), exit);
      interval(exit, launch);
      interval(launch, ready);
    } else {
      assert.notEqual(winner.nodeId, before.nodeId, 'owner did not change');
      if (mode === 'departure') {
        assert.notEqual(release, null, 'missing maintenance release');
        interval(release, ready);
      } else {
        assert.equal(release, null, 'unexpected release on loss');
        assert.ok(exit != null && lost != null, 'missing membership loss');
        interval(exit, lost);
        interval(lost, ready);
      }
    }
  }
  // A two-node cluster can keep serving on one holder. Report the
  // right-censored interval explicitly when no partner has returned.
  const singleCopy = [];
  let singleSince = before.partners.length ? null : stop;
  let previousEpoch = epoch(before.epoch);
  for (const term of opened) {
    owner(term);
    assert.equal(term.shard, before.shard);
    assert.equal(term.namespaceId, before.namespaceId);
    assert.ok(epoch(term.epoch) > previousEpoch, 'stale term');
    previousEpoch = epoch(term.epoch);
    if (term.partners.length === 0) singleSince ??= term.at;
    else if (singleSince !== null) {
      singleCopy.push({ from: singleSince, ms: interval(singleSince, term.at), ongoing: false });
      singleSince = null;
    }
  }
  if (singleSince !== null) {
    singleCopy.push({ from: singleSince, ms: interval(singleSince, until), ongoing: true });
  }
  return {
    ready, waitingMs: winner ? null : until - stop,
    startupMs: interval(launch, find('process-ready')?.at),
    detectionMs: interval(exit, lost), releaseMs: interval(stop, release),
    answersMs: interval(find('finish-request')?.at, find('answers-ready')?.at),
    uploads: ordered.filter(e => e.type === 'partner-upload').length,
    storageBytes: sumBytes(ordered.filter(e => e.type === 'read')),
    singleCopy,
  };
}

function sumBytes(reads) {
  let bytes = 0;
  for (const read of reads) {
    assert.ok(time(read.start) <= read.at);
    assert.ok(Number.isSafeInteger(read.bytes) && read.bytes >= 0);
    bytes += read.bytes;
    assert.ok(Number.isSafeInteger(bytes));
  }
  return bytes;
}

// Keep all response bytes (including retries and metadata) for the same
// database and attempt. Tiny transfers alone do not establish image reuse.
export function firstUse(events, ready) {
  const sorted = events.toSorted((a, b) => a.at - b.at);
  const serve = sorted.find(e => e.type === 'serve' && ready != null && e.at >= ready);
  if (!serve) return null;
  assert.ok(serve.attempt != null);
  const allBytes = sumBytes(sorted.filter(e => e.type === 'read' && e.at >= ready && e.at <= serve.at));
  const attempt = sorted.filter(e => e.attempt === serve.attempt && e.at >= ready && e.at <= serve.at);
  const open = attempt.find(e => e.type === 'first-open');
  assert.ok(open, 'missing first open');
  const reads = attempt.filter(e => e.type === 'read');
  const bytes = sumBytes(reads);
  assert.ok(reads.every(read => read.start >= open.at));
  assert.ok(['local', 'bucket', 'empty'].includes(serve.source));
  assert.ok(Number.isSafeInteger(serve.imageBytes) && serve.imageBytes >= 0);
  const verified = attempt.findLast(e => e.type === 'reopen-verified');
  let transferMs = 0;
  let through = open.at;
  for (const read of reads.toSorted((a, b) => a.start - b.start)) {
    transferMs += Math.max(0, read.at - Math.max(through, read.start));
    through = Math.max(through, read.at);
  }
  return {
    source: serve.source, bytes, imageBytes: serve.imageBytes,
    reuseProved: serve.source === 'local' && verified?.ok === true && verified.sameBoot === true &&
      verified.at >= open.at && allBytes < serve.imageBytes,
    demandMs: interval(ready, open.at), openMs: interval(open.at, serve.at),
    transferMs: reads.length ? transferMs : null,
  };
}

export function analyse(run) {
  const change = transition(run);
  owner(run.control);
  owner(run.controlAfter);
  assert.equal(run.control.namespaceId, run.before.namespaceId);
  assert.notEqual(run.control.shard, run.before.shard);
  assert.notEqual(run.control.nodeId, run.before.nodeId);
  for (const field of ['shard', 'namespaceId', 'nodeId', 'instance']) {
    assert.equal(run.controlAfter[field], run.control[field], 'control changed ' + field);
  }
  const ids = new Set();
  for (const p of run.probes) {
    assert.ok(['read', 'write'].includes(p.kind) && ['target', 'control'].includes(p.lane));
    assert.ok(p.id && !ids.has(p.id), 'duplicate request');
    ids.add(p.id);
    assert.ok(p.expected && p.end <= run.until);
    if (p.kind === 'write') assert.equal(p.key, p.id, 'wrong write key');
  }
  const report = { change, database: firstUse(run.events, change.ready) };
  for (const lane of ['target', 'control']) {
    const ready = lane === 'target' ? change.ready : run.stop;
    report[lane] = {};
    for (const kind of ['read', 'write']) {
      const rows = run.probes.filter(p => p.lane === lane && p.kind === kind);
      report[lane][kind] = probeGaps(rows.map(p => {
        if (p.error != null) return p;
        if (kind === 'write' && p.confirmed !== true) return { ...p, error: 'unconfirmed' };
        assert.equal(p.returned, p.expected, 'incorrect value');
        if (kind === 'write') {
          assert.equal(run.readback[lane][p.id], p.expected, 'lost confirmed write');
        }
        return p;
      }), run.stop, ready);
    }
  }
  return report;
}

export function summarize(reports) {
  return Object.fromEntries(['target', 'control'].map(lane => [lane,
    Object.fromEntries(['read', 'write'].map(kind => [kind, stats(reports.map(r => r[lane][kind].gapMs))])),
  ]));
}
