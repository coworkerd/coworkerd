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
  const completions = [];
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
      if (ready != null && start >= ready) completions.push(end);
    }
  }
  sent.sort((a, b) => a - b);
  // The control can answer once before a later stall. Keep the original
  // recovery boundary and measure subsequent completions independently.
  completions.sort((a, b) => a - b);
  const first = completions[0] ?? null;
  let longestIntervalMs = null;
  for (let i = 1; i < completions.length; ++i) {
    longestIntervalMs = Math.max(longestIntervalMs ?? 0, completions[i] - completions[i - 1]);
  }
  return {
    last, firstAfterStop, first, gapMs: interval(last, first), late, attempts: probes.length,
    afterFirst: first == null ? null : {
      failures: probes.filter(p => p.error != null && p.start >= first).length,
      longestIntervalMs,
    },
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
  assert.ok(term.nodeId && term.instance && term.type === 'term', 'need an open term');
  epoch(term.epoch);
  assert.ok(Array.isArray(term.partners) && !term.partners.includes(term.nodeId));
}

function checkReturn(events, before, winner) {
  const mark = events.find(e => e.type === 'end' && e.epoch === before.epoch);
  assert.equal(mark?.kind, 'taken', 'missing return end');
  assert.equal(mark.nodeId, before.nodeId, 'another node took the term');
  assert.equal(mark.nodeId, winner.nodeId, 'different returning owner');
  assert.equal(mark.nodeEpoch, winner.nodeEpoch, 'different returning epoch');
  assert.equal(epoch(winner.epoch), epoch(before.epoch) + 1n, 'intervening term');
  interval(mark.at, winner.at);
}

// The observer emits a term event only for the conditional winner.
export function transition({ mode, before, stop, until, events }) {
  owner(before);
  interval(time(stop), time(until));
  assert.ok(['restart', 'departure', 'takeover', 'return'].includes(mode));
  const ordered = events.toSorted((a, b) => a.at - b.at);
  for (const event of ordered) {
    assert.ok(time(event.at) >= stop && event.at <= until, 'event outside observation');
  }
  const find = name => ordered.find(event => event.type === name);
  const previous = type => ordered.find(e => e.type === type &&
    e.nodeId === before.nodeId && e.epoch === before.epoch)?.at ?? null;
  const release = ordered.find(e => e.type === 'end' && e.kind === 'released' &&
    e.nodeId === before.nodeId && e.epoch === before.epoch)?.at ?? null;
  const lost = previous('membership-lost');
  const exit = previous('exit');
  const launch = find('launch')?.at;
  const opened = ordered.filter(e => e.type === 'term' && epoch(e.epoch) > epoch(before.epoch));
  const winner = opened[0];
  const ready = winner?.at ?? null;
  if (mode === 'return') {
    const stopped = find('exit');
    const process = find('process-ready');
    const directory = find('directory');
    assert.ok(exit != null && launch != null && process && directory, 'incomplete process return');
    assert.ok(release == null && !find('restarting'), 'unexpected release or restart mark');
    assert.ok(stopped.identity && stopped.identity === directory.identity, 'changed directory or boot');
    for (const record of [process, directory, find('launch')]) assert.equal(record.nodeId, before.nodeId);
    assert.equal(epoch(process.nodeEpoch), epoch(before.nodeEpoch) + 1n);
    assert.ok(process.instance && process.instance !== before.instance, 'old daemon');
    interval(exit, launch);
    interval(launch, process.at);
    if (winner) {
      assert.equal(winner.nodeId, process.nodeId, 'different returning owner');
      assert.equal(winner.nodeEpoch, process.nodeEpoch);
      assert.equal(winner.instance, process.instance);
      assert.equal(winner.priorEnd, 'taken');
      checkReturn(events, before, winner);
      interval(launch, ready);
    }
  } else if (winner) {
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
        // Bucket membership can exclude the old owner before every
        // survivor's periodic membership listing has caught up.
        if (winner.priorEnd !== 'taken') interval(lost, ready);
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
    ...(mode === 'return' && { membershipReturnMs: interval(launch, previous('membership-returned')) }),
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
  return {
    source: serve.source, bytes, imageBytes: serve.imageBytes,
    reuseProved: serve.source === 'local' && verified?.ok === true && verified.sameBoot === true &&
      verified.at >= open.at && allBytes < serve.imageBytes,
    demandMs: interval(ready, open.at), openMs: interval(open.at, serve.at),
    transferMs: transferTime(reads),
  };
}

function transferTime(reads) {
  let transferMs = 0;
  let through = 0;
  for (const read of reads.toSorted((a, b) => a.start - b.start)) {
    transferMs += Math.max(0, read.at - Math.max(through, read.start));
    through = Math.max(through, read.at);
  }
  return reads.length ? transferMs : null;
}

// A live daemon exposes the waiting snapshot, not timestamps for private
// peer RPCs. Keep the entire end-to-term envelope distinct from those RPCs.
// Likewise the first observed use includes the client response trip.
export function liveOpening({ events, probes, before, stop, mode }, ready) {
  const winner = events.find(e => e.type === 'term' && e.at === ready);
  if (!winner) return null;
  const end = events.find(e => e.type === 'end' && e.epoch === before.epoch);
  assert.equal(end?.kind, mode === 'departure' ? 'released' : 'taken', 'E1/E2: unexpected predecessor end');
  assert.equal(winner.priorEnd, end.kind);
  if (mode === 'return') checkReturn(events, before, winner);
  assert.equal(epoch(winner.epoch), epoch(before.epoch) + 1n, 'I1: skipped successor');
  const waiting = events.filter(e => e.type === 'waiting' && e.candidateTerm === winner.epoch);
  const result = {
    endToTermMs: interval(end.at, ready), waiting,
    answerCountRequired: mode === 'departure' ? 0 : before.partners.length - before.confirmations + 1,
    firstUse: null,
  };
  const target = probes.filter(p => p.lane === 'target' && !p.error && p.incarnation);
  const prior = new Set(target.filter(p => p.end < stop).map(p => p.incarnation));
  const first = target.filter(p => p.first && p.start >= stop && p.end >= ready &&
    !prior.has(p.incarnation) && p.returned === p.expected && (p.kind === 'read' || p.confirmed === true))
    .sort((a, b) => a.end - b.end)[0];
  if (!first || !prior.size) return result;
  const reads = events.filter(e => e.type === 'read' && e.node === winner.nodeId &&
    e.start >= ready && e.at <= first.end);
  const data = reads.filter(e => !e.list && e.key.endsWith('.ltx') && [200, 206].includes(e.status));
  const earliest = reads.length ? Math.min(...reads.map(e => e.start)) : null;
  result.firstUse = {
    id: first.id, at: first.end, openToReplyMs: interval(ready, first.end),
    firstStoreRequest: earliest, storeToReplyMs: interval(earliest, first.end),
    bytes: sumBytes(reads), ltxBytes: sumBytes(data), transferMs: transferTime(reads),
    // A prior local file or small byte count cannot prove verified reuse.
    source: data.length ? 'bucket data observed' : 'unknown', reuseProved: false,
  };
  return result;
}

// Before the 0.7 cutover a clean stop drains and releases, including on
// restart. Prove ownership with the held table and the matching acquire
// record. Neither a routing hint nor a log's wall clock is a ready time.
function held(term) {
  assert.ok(term.nodeId && term.namespaceId && Number.isSafeInteger(term.shard) && term.shard >= 0);
  epoch(term.epoch);
  epoch(term.instance);
}

function baseline({ before, mode, events, stop, until, evidence }) {
  held(before);
  assert.ok(['restart', 'departure', 'takeover'].includes(mode));
  interval(time(stop), time(until));
  for (const event of events) assert.ok(time(event.at) >= stop && event.at <= until);
  const get = name => events.find(e => e.type === name);
  const exit = get('exit');
  assert.ok(exit && exit.nodeId === before.nodeId && exit.epoch === before.epoch);
  const { release, acquired } = evidence;
  if (mode === 'takeover') {
    assert.equal(release, null, 'release on abrupt stop');
  } else {
    assert.ok(release?.markerWritten && release.nodeId === before.nodeId && release.epoch === before.epoch &&
      release.shard === before.shard && release.namespaceId === before.namespaceId.slice(0, 12), 'no release marker');
  }
  const launch = get('launch');
  const started = get('process-ready');
  if (mode === 'restart') {
    assert.ok(launch && started && started.nodeId === before.nodeId && started.instance !== before.instance);
    epoch(started.instance);
    interval(exit.at, launch.at);
  } else {
    assert.ok(!launch && !started);
  }
  const next = get('held');
  const lost = get('membership-lost');
  if (next) {
    held(next);
    assert.equal(next.namespaceId, before.namespaceId);
    assert.equal(next.shard, before.shard);
    assert.ok(epoch(next.epoch) > epoch(before.epoch), 'stale holder');
    if (next.nodeId === before.nodeId) {
      assert.equal(mode, 'restart');
      assert.equal(next.instance, started.instance);
      interval(launch.at, next.at);
    }
    if (mode === 'takeover') assert.ok(lost && lost.nodeId === before.nodeId, 'no membership loss');
    assert.ok(acquired && acquired.nodeId === next.nodeId && acquired.nodeEpoch === next.instance &&
      acquired.shard === next.shard && acquired.namespaceId === next.namespaceId.slice(0, 12) &&
      acquired.epoch === next.epoch, 'missing acquisition');
    assert.ok(acquired.previous?.nodeId === before.nodeId && acquired.previous.nodeEpoch === before.instance &&
      acquired.previous.epoch === before.epoch && acquired.previous.released === (mode !== 'takeover'),
    'wrong predecessor');
  } else {
    assert.equal(acquired, null);
  }
  return {
    ready: next?.at ?? null, waitingMs: next ? null : until - stop,
    startupMs: interval(launch?.at, started?.at), detectionMs: interval(exit.at, lost?.at),
    releaseOperationMs: release?.elapsedMs ?? null,
  };
}

export function analyse(run) {
  const legacy = run.protocol === '0.6';
  const change = legacy ? baseline(run) : transition(run);
  const check = legacy ? held : owner;
  check(run.control);
  check(run.controlAfter);
  if (legacy) assert.equal(run.controlAfter.epoch, run.control.epoch, 'control changed epoch');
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
  const report = { change, database: legacy ? null : run.protocol === '0.7'
    ? liveOpening(run, change.ready) : firstUse(run.events, change.ready) };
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
