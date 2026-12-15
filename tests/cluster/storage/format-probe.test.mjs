import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import test from 'node:test';
import { FORMAT_CHECKS, KNOWN_FAILURES, LARGE_CREATE_BYTES, LITERAL_NAMES, builderSpelling, contractFailures,
  formatFailures, judgeFormatChecks, readFormatChecks } from './format-probe.mjs';

const clone = value => structuredClone(value);
const winner = { sha256: 'a'.repeat(64), etag: '"e-2"', lastModifiedMs: 1797313326534 };
const cleanup = () => ({ failures: 0, error: null, empty: true });
const digest = names => createHash('sha256').update(names.map(name => `${name}\n`).join('')).digest('hex');
// The listing workload as RustFS 1.0.7 reported it: 1,600 names, 1,066 after 338/y and 799 after 459-x/y-.
const workload = (() => {
  const names = [];
  for (let n = 0; n < 800; ++n) names.push(`${n}/y`, `${n}-x/y`);
  names.sort((a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b)));
  return names;
})();
const later = start => workload.filter(name => Buffer.compare(Buffer.from(name), Buffer.from(start)) > 0);

// What a store that holds every behaviour reports, one check at a time.
function clean() {
  const multipart = payloads => ({
    payloads, initiation: { winnerStoreDateMs: 1797313324000, loserStoreDateMs: 1797313325000 },
    first: { status: 200 }, winner: { ...winner },
    clockTick: { lastModifiedMs: winner.lastModifiedMs, storeDateMs: 1797313327000 },
    attempts: ['repeat', 'other'].map(upload => ({ upload, refused: true, status: 412, code: 'PreconditionFailed',
      after: { ...winner } })),
    present: true, discard: 'aborted', final: { ...winner }, ok: true,
  });
  const run = action => ({
    action, uploads: ['k1/0', 'k1/1', 'k2/0'], leadPages: 0, firstPage: ['k1/0'], pair: 'k1/0', pairNamesTarget: true,
    control: 'ok', actionResult: { complete: 'completed', abort: 'aborted', keep: 'none' }[action],
    pages: [{ uploads: ['k1/1'], marker: 'k1/1' }, { uploads: ['k2/0'], marker: null }],
    failure: null, repeat: null, guard: null, continuationRejected: false,
    freshScan: action === 'keep' ? ['k1/0', 'k1/1', 'k2/0'] : ['k1/1', 'k2/0'], freshScanError: null, ok: true,
  });
  const suffix = startAfter => ({ startAfter, expected: later(startAfter).length, listed: later(startAfter).length,
    sha256: digest(later(startAfter)), exact: true });
  const repeat = index => ({ repeat: index, sha256: digest(workload), created: 1600, createFailures: 0, listed: 1600,
    pages: 16, missing: 0, unexpected: 0, duplicates: 0, byteOrder: true, afterExisting: suffix('338/y'),
    afterAbsent: suffix('459-x/y-'), ok: true });
  // RustFS 1.0.7's answers: dot segments and empty segments refused, the same again, with a/x served around each;
  // percent text kept.
  const refusal = answer => ({ answer, repeat: answer, controlBefore: 'ok', controlAfter: 'ok', neighbours: 'ok' });
  const refused = { 'a/../x': refusal('403 SignatureDoesNotMatch'), 'a/./x': refusal('403 SignatureDoesNotMatch'),
    'a//x': refusal('400 InvalidArgument') };
  const accepted = LITERAL_NAMES.filter(name => !Object.hasOwn(refused, name)).sort();
  const inventory = (removed, aborted) => ({
    objects: accepted.filter(name => name !== removed),
    reads: Object.fromEntries(accepted.filter(name => name !== removed).map(name => [name, 'own'])),
    uploads: Object.fromEntries(accepted.map(name => [name, name === aborted ? [1] : [0, 1]])), uploadError: null,
  });
  return {
    largeCreate: { check: 'largeCreate', bytes: LARGE_CREATE_BYTES, first: { status: 200, created: true },
      clockTick: { lastModifiedMs: 1797313320000, storeDateMs: 1797313321000 },
      second: { status: 412, created: false }, lengthBefore: LARGE_CREATE_BYTES, lengthAfter: LARGE_CREATE_BYTES,
      etagUnchanged: true, lastModifiedBefore: 1797313320000, lastModifiedAfter: 1797313320000,
      readBack: { ranges: 2, bytesMatch: true }, cleanup: cleanup(), ok: true },
    rangeIfMatch: { check: 'rangeIfMatch', firstRange: { status: 206, bytesMatch: true }, etagChanged: true,
      secondRange: { status: 412, code: 'PreconditionFailed', servedBytes: 'none' }, cleanup: cleanup(), ok: true },
    abortedUpload: { check: 'abortedUpload', parts: 2, abort: 'aborted',
      complete: { refused: true, status: 404, code: 'NoSuchUpload' }, keyExists: false, cleanup: cleanup(), ok: true },
    uploadListing: { check: 'uploadListing', runs: [run('complete'), run('abort'), run('keep')], cleanup: cleanup(),
      ok: true },
    listingAfterCreate: { check: 'listingAfterCreate', writers: 8, keysPerWriter: 200, pageSize: 100,
      repeats: Array.from({ length: 20 }, (_, index) => repeat(index)), cleanup: cleanup(), ok: true },
    literalKeys: { check: 'literalKeys', names: LITERAL_NAMES,
      builderSpellings: { 'a/./x': false, 'a/../x': false, 'a//x': false, 'a/%2E/x': false, 'a/%2E%2E/x': false,
        'a/x': true, x: true },
      create: { objectRefused: refused, uploadRefused: clone(refused) }, created: inventory(null, null),
      targets: accepted.map(target => ({ target, create: { objectRefused: clone(refused), uploadRefused: clone(refused) },
        before: inventory(null, null), remove: 'ok', abort: 'aborted', after: inventory(target, target), ok: true })),
      cleanup: cleanup(), ok: true },
    multipartCreateIfAbsent: { check: 'multipartCreateIfAbsent', variants: [multipart('distinct'), multipart('equal')],
      cleanup: cleanup(), ok: true },
    storeFacts: { check: 'storeFacts',
      lifecycleRule: { result: 'accepted', putStatus: 200, code: '', readBack: true, rulesRemoved: true },
      multipartEtag: { etag: '"e-2"', stableAcrossReads: true } },
  };
}

// The contract line as node/storage-probe.c++ writes it (RustFS 1.0.7's facts), with the given format results.
function contract(results) {
  const failed = FORMAT_CHECKS.filter(name => results[name] !== true);
  const stages = failed.length ? ['dataFormat'] : [];
  return { contract: {
    createIfAbsent: { firstStatus: 200, secondStatus: 412, secondFoundTheKey: true, firstBytesKept: true, ok: true },
    listing: { objects: 1, dateHeader: true, lastModified: true },
    clock: { skewMs: 446, minSkewMs: -56, maxSkewMs: 947, toleranceMs: 2000, ok: true },
    readIdentityLists: { prefix: 'members/', objects: 0, ok: true },
    clusterFormat: { key: 'cluster/format/1', present: false, status: 404 },
    policy: { checked: false, reason: 'COWORKERD_READ_NODE_ID names no node' },
    conditionalPutAtomic: true,
    concurrency: { conditionalPutAtomic: true, writers: 8, rounds: 20, roundsWithExactlyOneCreated: 20,
      roundsWithMoreThanOne: 0, roundsWithNone: 0, createdPerRound: Array(20).fill(1), statuses: { 200: 20, 412: 140 },
      errors: [], retriedCreates: 0, retryAttempts: 0, retriedStatuses: {}, confirmedAfter503: 0, elapsedMs: 5241 },
    dataFormat: { failed, ...results, ok: failed.length === 0 }, failedStages: stages, ok: stages.length === 0,
  } };
}

// The command's output: the check lines, then the contract line.
function output(checks, dataFormat) {
  const lines = Object.values(checks).map(check => JSON.stringify(check));
  lines.push(JSON.stringify(contract(dataFormat ?? Object.fromEntries(FORMAT_CHECKS.map(name => [name, checks[name]?.ok])))));
  return lines.join('\n') + '\n';
}

// The verdict of one check after a change to the facts. The probe's own verdict follows the change, as a probe
// that reports the facts faithfully would: the reader must reach the failure from the facts alone.
function verdict(name, mutate, probeOk = false) {
  const checks = clean();
  mutate(checks[name]);
  checks[name].ok = probeOk;
  return judgeFormatChecks(readFormatChecks(output(checks))).results[name];
}

function violates(name, mutate, pattern) {
  const result = verdict(name, mutate);
  assert.equal(result.ok, false, `${name} accepted the violation`);
  assert.match(result.reasons.join('\n'), pattern);
  // A probe claiming success does not change it.
  assert.equal(verdict(name, mutate, true).ok, false);
}

test('a store that holds every behaviour passes every check', () => {
  const judged = judgeFormatChecks(readFormatChecks('init noise\n' + output(clean())));
  for (const name of FORMAT_CHECKS) assert.deepEqual(judged.results[name], { ok: true, reasons: [] }, name);
  assert.deepEqual(formatFailures('rustfs', judged), []);
  assert.equal(judged.storeFacts.lifecycleRule.result, 'accepted');
});

test('a missing, repeated or contradicted check fails', () => {
  const checks = clean();
  delete checks.rangeIfMatch;
  assert.deepEqual(judgeFormatChecks(readFormatChecks(output(checks))).results.rangeIfMatch.reasons, ['not reported']);
  const twice = output(clean()) + JSON.stringify(clean().largeCreate) + '\n';
  assert.match(judgeFormatChecks(readFormatChecks(twice)).results.largeCreate.reasons.join(), /reported twice/);
  const contract = Object.fromEntries(FORMAT_CHECKS.map(name => [name, true]));
  contract.abortedUpload = false;
  assert.match(judgeFormatChecks(readFormatChecks(output(clean(), contract))).results.abortedUpload.reasons.join(),
    /contract line disagrees/);
});

test('large create-if-absent: a second create that overwrites, or bytes that differ, fail', () => {
  violates('largeCreate', c => { c.second = { status: 200, created: true }; }, /second create-if-absent answered 200/);
  violates('largeCreate', c => { c.readBack.bytesMatch = false; }, /bytes read back differ/);
  violates('largeCreate', c => { c.bytes = 64 << 20; }, /size/);
});

test('a ranged read after a change must be refused, never served', () => {
  violates('rangeIfMatch', c => { c.secondRange = { status: 206, code: '', servedBytes: 'new' }; }, /served new bytes/);
  violates('rangeIfMatch', c => { c.secondRange = { status: 206, code: '', servedBytes: 'changed' }; }, /not 412/);
});

test('an aborted upload that completes or leaves its key fails', () => {
  violates('abortedUpload', c => { c.complete = { refused: false, status: 200, code: '' }; }, /completion after the abort/);
  violates('abortedUpload', c => { c.keyExists = true; }, /key exists/);
});

test('upload listing: the second id omitted fails', () => {
  violates('uploadListing', c => {
    c.runs[0].pages = [{ uploads: ['k2/0'], marker: null }];
  }, /complete run: the continuation omitted k1\/1/);
  violates('uploadListing', c => {
    c.runs[1].pages = [{ uploads: ['k2/0'], marker: null }];
  }, /abort run: the continuation omitted k1\/1/);
});

test('upload listing: a reused marker pair fails', () => {
  violates('uploadListing', c => {
    c.runs[0].pages = [{ uploads: ['k1/1'], marker: 'k1/1' }, { uploads: ['k1/1'], marker: 'k1/1' },
      { uploads: ['k2/0'], marker: null }];
  }, /marker pair repeated/);
  violates('uploadListing', c => {
    c.runs[0].pages = [{ uploads: [], marker: 'k1/0' }, { uploads: ['k1/1', 'k2/0'], marker: null }];
  }, /marker pair repeated/);
});

test('upload listing: an explicit rejection is allowed, an empty page in its place is an omission', () => {
  const rejected = (run, status = 400, code = 'InvalidArgument') => {
    run.pages = [];
    run.failure = { status, code, error: `multipart listing failed: HTTP ${status} ${code}` };
    run.repeat = clone(run.failure);
    run.continuationRejected = true;
  };
  const allowed = verdict('uploadListing', c => rejected(c.runs[0]), true);
  assert.deepEqual(allowed, { ok: true, reasons: [] });
  // The same store, read as if the refusal were an empty last page.
  violates('uploadListing', c => {
    c.runs[0].pages = [{ uploads: [], marker: null }];
  }, /omitted k1\/1, k2\/0/);
  violates('uploadListing', c => { c.runs[0].freshScan = ['k2/0']; }, /fresh scan missed a survivor/);
});

test('upload listing: only the first continuation from a gone upload may be refused, and only explicitly', () => {
  // A refusal after a page that continued, from the marker of k1/1, which is still outstanding.
  violates('uploadListing', c => {
    Object.assign(c.runs[1], { pages: [{ uploads: ['k1/1'], marker: 'k1/1' }], continuationRejected: true,
      failure: { status: 400, code: 'InvalidArgument', error: 'multipart listing failed: HTTP 400 InvalidArgument' } });
  }, /abort run: the continuation failed with 400 InvalidArgument after 1 pages \(again: not sent\), not an allowed/);
  // A refusal of the continuation from an upload that is still outstanding.
  violates('uploadListing', c => {
    const failure = { status: 400, code: 'InvalidArgument', error: 'multipart listing failed: HTTP 400 InvalidArgument' };
    Object.assign(c.runs[2], { pages: [], continuationRejected: true, failure, repeat: clone(failure) });
  }, /keep run: the continuation failed with 400 InvalidArgument after 0 pages/);
  // Throttling, a server error or no answer at all is no refusal, and is not recorded as one.
  for (const [status, code] of [[429, 'SlowDown'], [503, 'ServiceUnavailable'], [0, ''], [403, 'AccessDenied']]) {
    violates('uploadListing', c => {
      const failure = { status, code, error: 'failed' };
      Object.assign(c.runs[0], { pages: [], continuationRejected: true, failure, repeat: clone(failure) });
    }, new RegExp(`complete run: the continuation failed with ${status} ${code} after 0 pages`));
  }
  violates('uploadListing', c => {
    Object.assign(c.runs[0], { pages: [], continuationRejected: false,
      failure: { status: 503, code: 'ServiceUnavailable', error: 'failed' } });
  }, /complete run: the continuation failed with 503/);
});

test('upload listing: the rejection flag must agree with the failure', () => {
  // An allowed rejection (decision 127) not recorded as one, and nothing else wrong.
  const allowed = { status: 400, code: 'InvalidArgument', error: 'multipart listing failed: HTTP 400 InvalidArgument' };
  assert.deepEqual(verdict('uploadListing', c => {
    Object.assign(c.runs[0], { pages: [], failure: allowed, repeat: clone(allowed), continuationRejected: false });
  }).reasons, ['complete run: the rejection was not recorded as such']);
  // A 503 recorded as a rejection: both the failure and the flag are reported.
  const busy = { status: 503, code: 'ServiceUnavailable', error: 'failed' };
  assert.deepEqual(verdict('uploadListing', c => {
    Object.assign(c.runs[0], { pages: [], failure: busy, repeat: clone(busy), continuationRejected: true });
  }).reasons, ['complete run: the continuation failed with 503 ServiceUnavailable after 0 pages ' +
    '(again: 503 ServiceUnavailable), not an allowed refusal', 'complete run: the rejection was not recorded as such']);
  // A run without any failure, flagged as a rejection.
  assert.deepEqual(verdict('uploadListing', c => { c.runs[2].continuationRejected = true; }).reasons,
    ['keep run: the rejection was not recorded as such']);
});

test('upload listing: a recorded rejection and a failed fresh scan are both reported', () => {
  const result = verdict('uploadListing', c => {
    const failure = { status: 400, code: 'InvalidArgument', error: 'multipart listing failed: HTTP 400 InvalidArgument' };
    Object.assign(c.runs[0], { pages: [], continuationRejected: true, freshScan: null,
      freshScanError: 'multipart listing failed: HTTP 503 ServiceUnavailable', failure, repeat: clone(failure) });
  });
  assert.deepEqual(result.reasons, ['complete run: a fresh scan failed: multipart listing failed: HTTP 503 ServiceUnavailable']);
});

test('listing after create: a missing key, a wrong order or a wrong suffix fails', () => {
  violates('listingAfterCreate', c => { c.repeats[7].missing = 1; c.repeats[7].listed = 1599; }, /repeat 7: 1 created keys missing/);
  violates('listingAfterCreate', c => { c.repeats[3].byteOrder = false; }, /not in byte order/);
  violates('listingAfterCreate', c => { c.repeats[0].afterAbsent.exact = false; }, /after the absent name 459-x\/y-/);
  violates('listingAfterCreate', c => { c.repeats.pop(); }, /19 repeats/);
});

test('listing after create: a failed create counts even when the listing then fails', () => {
  // SeaweedFS 4.48's known failure, after one create failed.
  const checks = clean();
  for (const r of checks.listingAfterCreate.repeats) {
    for (const field of ['sha256', 'listed', 'pages', 'missing', 'unexpected', 'duplicates', 'byteOrder', 'afterExisting',
      'afterAbsent']) delete r[field];
    r.error = { status: 0, code: '', error: 'invalid or unordered object page entry' };
    r.ok = false;
  }
  checks.listingAfterCreate.ok = false;
  const failures = () => formatFailures('seaweedfs', judgeFormatChecks(readFormatChecks(output(checks))))
    .filter(failure => failure.startsWith('listingAfterCreate'));
  assert.deepEqual(failures(), []);
  Object.assign(checks.listingAfterCreate.repeats[5], { created: 1599, createFailures: 1 });
  assert.deepEqual(failures(), ['listingAfterCreate fails otherwise than known on seaweedfs: repeat 5: 1 creates failed']);
});

test('listing after create: boundaries, counts, names and rounds are derived, not taken from the probe', () => {
  // The suffix after the existing name reported for the absent one too.
  violates('listingAfterCreate', c => {
    for (const r of c.repeats) r.afterAbsent = clone(r.afterExisting);
  }, /repeat 0: the listing after the absent name 459-x\/y- is not exactly the later names/);
  // Counts that agree with each other, for names that are not the later ones.
  violates('listingAfterCreate', c => {
    Object.assign(c.repeats[4].afterExisting, { expected: 1065, listed: 1065, sha256: digest(later('338/y').slice(1)) });
  }, /repeat 4: the listing after the existing name 338\/y/);
  violates('listingAfterCreate', c => { c.repeats[9].sha256 = digest([...workload].reverse()); }, /repeat 9: the listed names/);
  // Round zero reported twenty times.
  violates('listingAfterCreate', c => { c.repeats = c.repeats.map(() => clone(c.repeats[0])); }, /repeat 0 reported as round 1/);
});

test('literal keys: collapsed segments fail', () => {
  // SeaweedFS 4.48: a//x is accepted and stored as a/x, over the bytes written to a/x.
  violates('literalKeys', c => {
    for (const refusal of [c.create.objectRefused, c.create.uploadRefused]) delete refusal['a//x'];
    for (const inventory of [c.created, ...c.targets.flatMap(entry => [entry.before, entry.after])]) {
      if (inventory.reads['a/x']) inventory.reads['a/x'] = 'a//x';
    }
  }, /created: a\/x reads a\/\/x/);
});

test('literal keys: double decoding fails', () => {
  // a/%2E/x read back the bytes written to a/./x, or listed under the decoded name.
  violates('literalKeys', c => { c.created.reads['a/%2E/x'] = 'a/./x'; }, /created: a\/%2E\/x reads a\/.\/x/);
  violates('literalKeys', c => {
    c.created.objects = c.created.objects.map(name => name === 'a/%2E/x' ? 'a/./x' : name);
  }, /created: listed/);
});

test('literal keys: a removal or abort that reports success but leaves its target fails', () => {
  violates('literalKeys', c => {
    const entry = c.targets.find(target => target.target === 'a/%2E%2E/x');
    entry.after = clone(entry.before);
  }, /a\/%2E%2E\/x after: listed/);
  violates('literalKeys', c => {
    const entry = c.targets.find(target => target.target === 'x');
    entry.after.uploads.x = [0, 1];
  }, /x after: x lists uploads \[0,1\]/);
  // ... or that takes a neighbour with it.
  violates('literalKeys', c => {
    const entry = c.targets.find(target => target.target === 'a/x');
    entry.after.objects = entry.after.objects.filter(name => name !== 'x');
    delete entry.after.reads.x;
  }, /a\/x after: listed/);
  violates('literalKeys', c => { c.create.objectRefused.x = { answer: '400 InvalidArgument', repeat: '400 InvalidArgument',
    controlBefore: 'ok', controlAfter: 'ok' }; }, /the object x was refused/);
});

test('literal keys: throttling is no refusal of a name, and the fixture must be rebuilt alike', () => {
  violates('literalKeys', c => {
    for (const refusal of [c.create.objectRefused, ...c.targets.map(entry => entry.create.objectRefused)])
      Object.assign(refusal['a//x'], { answer: '429 SlowDown', repeat: '429 SlowDown' });
  }, /the object a\/\/x failed with 429 SlowDown, not a refusal of the name/);
  // The uploads of a/%2E/x refused when the fixture was rebuilt for a/x, though created the first time: the reduced
  // inventory follows the rebuilt fixture.
  violates('literalKeys', c => {
    const entry = c.targets.find(target => target.target === 'a/x');
    entry.create.uploadRefused = { ...entry.create.uploadRefused, 'a/%2E/x': { answer: '400 InvalidRequest',
      repeat: '400 InvalidRequest', controlBefore: 'ok', controlAfter: 'ok' } };
    for (const inventory of [entry.before, entry.after]) delete inventory.uploads['a/%2E/x'];
  }, /a\/x: the fixture was rebuilt with other refusals/);
});

test('literal keys: refusals met before a failure are judged on their own', () => {
  // SeaweedFS 4.48's known failure: the dot segments refused as decision 126 allows, then a//x answered for a/x.
  const seaweed = c => {
    const refusal = { answer: '400 InvalidRequest', repeat: '400 InvalidRequest', controlBefore: 'ok', controlAfter: 'ok',
      neighbours: 'ok' };
    c.create = { objectRefused: { 'a/../x': clone(refusal), 'a/./x': clone(refusal) },
      uploadRefused: { 'a/../x': clone(refusal), 'a/./x': clone(refusal) } };
    c.error = { status: 0, code: '', error: 'the initiation of a//x was answered for another name or without an id' };
    delete c.created;
    delete c.targets;
  };
  const known = checks => formatFailures('seaweedfs', judgeFormatChecks(readFormatChecks(output(checks))))
    .filter(failure => failure.startsWith('literalKeys'));
  const checks = clean();
  seaweed(checks.literalKeys);
  checks.literalKeys.ok = false;
  assert.deepEqual(known(checks), []);
  // A throttled name before that failure is a failure of its own.
  checks.literalKeys.create.objectRefused['a/./x'] = { answer: '429 SlowDown', repeat: '429 SlowDown',
    controlBefore: 'ok', controlAfter: 'ok', neighbours: 'ok' };
  assert.deepEqual(known(checks), ['literalKeys fails otherwise than known on seaweedfs: ' +
    'the object a/./x failed with 429 SlowDown, not a refusal of the name']);
  // So is one met while the fixture was rebuilt for a target.
  violates('literalKeys', c => {
    const entry = c.targets.find(target => target.target === 'x');
    entry.create.uploadRefused['a//x'].controlAfter = 'a/x: 503 ServiceUnavailable';
    entry.error = { status: 0, code: '', error: 'timed out' };
  }, /x rebuilt: the upload a\/\/x: the same operation on a\/x and x around it answered ok, a\/x: 503 ServiceUnavailable/);
});

test('decision 126: a refused create must leave both neighbours as they were', () => {
  // A refused PUT of a//x that wrote to a/x anyway; the control after it rewrites a/x.
  violates('literalKeys', c => { c.create.objectRefused['a//x'].neighbours = 'a/x: other bytes'; },
    /the object a\/\/x: refused, but changed a\/x: other bytes/);
});

test('decision 126: a refusal counts only for a spelling the builders never produce, repeated, between served controls', () => {
  assert.deepEqual(LITERAL_NAMES.filter(builderSpelling), ['a/x', 'x']);
  violates('literalKeys', c => { c.builderSpellings['a//x'] = true; }, /the builder spellings differ/);
  violates('literalKeys', c => { c.create.uploadRefused['a/./x'].repeat = '200 '; },
    /the upload a\/.\/x was refused once, then answered 200/);
  violates('literalKeys', c => { c.create.objectRefused['a//x'].controlAfter = 'x: 503 ServiceUnavailable'; },
    /the object a\/\/x: the same operation on a\/x and x around it answered ok, x: 503 ServiceUnavailable/);
  violates('literalKeys', c => {
    const entry = c.targets.find(target => target.target === 'x');
    entry.create.objectRefused['a/../x'].controlBefore = 'a/x: 429 SlowDown';
  }, /x rebuilt: the object a\/..\/x: the same operation on a\/x and x around it answered a\/x: 429 SlowDown, ok/);
  for (const code of ['400 InvalidURI', '403 AccessDenied']) {
    violates('literalKeys', c => {
      for (const create of [c.create, ...c.targets.map(entry => entry.create)])
        Object.assign(create.objectRefused['a//x'], { answer: code, repeat: code });
    }, new RegExp(`the object a//x failed with ${code}, not a refusal of the name`));
  }
});

test('decision 127: a refusal after the marker\'s upload disappeared repeats, and the same request was served before', () => {
  const refuse = (run, failure) => {
    Object.assign(run, { pages: [], failure, repeat: clone(failure), continuationRejected: true });
  };
  // A generic 404 qualifies as NoSuchUpload does.
  assert.deepEqual(verdict('uploadListing', c => refuse(c.runs[1], { status: 404, code: 'NoSuchKey', error: 'gone' }), true),
    { ok: true, reasons: [] });
  violates('uploadListing', c => {
    refuse(c.runs[0], { status: 404, code: 'NoSuchUpload', error: 'gone' });
    c.runs[0].repeat = { status: 200, code: '', error: '' };
  }, /complete run: the continuation failed with 404 NoSuchUpload after 0 pages \(again: 200 \)/);
  violates('uploadListing', c => {
    refuse(c.runs[0], { status: 400, code: 'InvalidArgument', error: 'refused' });
    c.runs[0].control = { status: 400, code: 'InvalidArgument', error: 'refused' };
  }, /complete run: the identical continuation failed before the removal/);
});

test('decision 138: any 404 qualifies, its code recorded or absent, only when the fresh scan finds every other upload', () => {
  const failed = code => ({ status: 404, code, error: `multipart listing failed: HTTP 404${code ? ` ${code}` : ''}` });
  const refuse = (run, failure, repeat = failure) => {
    Object.assign(run, { pages: [], failure, repeat: clone(repeat), continuationRejected: true });
  };
  // NoSuchBucket, a code no list names, and no code at all; after completing and after discarding the listed upload.
  for (const code of ['NoSuchBucket', 'NoSuchWidget', '']) {
    for (const [index, action] of [[0, 'complete'], [1, 'abort']]) {
      assert.deepEqual(verdict('uploadListing', c => refuse(c.runs[index], failed(code)), true), { ok: true, reasons: [] },
        `${action}, 404 ${code}`);
      // The same refusal, while the fresh scan lost another upload: the same key's other id, or the later key.
      for (const lost of ['k1/1', 'k2/0']) {
        assert.deepEqual(verdict('uploadListing', c => {
          refuse(c.runs[index], failed(code));
          c.runs[index].freshScan = c.runs[index].freshScan.filter(label => label !== lost);
        }).reasons, [`${action} run: a fresh scan missed a survivor`], `${action}, 404 ${code}, ${lost} lost`);
      }
    }
  }
  // The code, or its absence, is part of the answer that must repeat.
  assert.deepEqual(verdict('uploadListing', c => {
    refuse(c.runs[1], failed('NoSuchBucket'), failed(''));
    c.runs[1].continuationRejected = false;
  }).reasons, ['abort run: the continuation failed with 404 NoSuchBucket after 0 pages (again: 404 ), not an allowed refusal']);
});

test('decision 128: the pair is an opaque cursor, and a synthetic pair gets no disappearance exception', () => {
  // An empty truncated page first, and a pair that names no upload of the run: the continuation lists both survivors.
  const synthetic = run => Object.assign(run, { leadPages: 1, pair: 'unknown', pairNamesTarget: false,
    pages: [{ uploads: [], marker: 'unknown' }, { uploads: ['k1/1'], marker: 'k1/1' }, { uploads: ['k2/0'], marker: null }] });
  assert.deepEqual(verdict('uploadListing', c => c.runs.forEach(synthetic), true), { ok: true, reasons: [] });
  violates('uploadListing', c => {
    synthetic(c.runs[0]);
    const failure = { status: 404, code: 'NoSuchUpload', error: 'gone' };
    Object.assign(c.runs[0], { pages: [], failure, repeat: clone(failure), continuationRejected: true });
  }, /complete run: the continuation failed with 404 NoSuchUpload after 0 pages/);
  // A pair seen before stops the scan before its page is used; a pair said to name the upload must name it.
  violates('uploadListing', c => {
    c.runs[2].guard = 'multipart listing repeats a cursor';
    c.runs[2].pages = [{ uploads: ['k1/1'], marker: 'k1/1' }];
  }, /keep run: the listing guard stopped the scan/);
  violates('uploadListing', c => { c.runs[1].pairNamesTarget = false; }, /abort run: the pair was not recorded/);
});

test('multipart create-if-absent: a successful overwrite fails', () => {
  violates('multipartCreateIfAbsent', c => {
    Object.assign(c.variants[0].attempts[1], { refused: false, status: 200, code: '' });
  }, /distinct payloads: completing the other upload answered 200/);
});

test('multipart create-if-absent: changed bytes, a changed ETag or a changed timestamp alone fail', () => {
  violates('multipartCreateIfAbsent', c => { c.variants[0].attempts[1].after.sha256 = 'b'.repeat(64); },
    /other attempt changed sha256/);
  violates('multipartCreateIfAbsent', c => { c.variants[1].attempts[0].after.etag = '"f-2"'; },
    /equal payloads: the repeat attempt changed etag/);
  violates('multipartCreateIfAbsent', c => { c.variants[1].attempts[0].after.lastModifiedMs += 1000; },
    /repeat attempt changed lastModifiedMs/);
});

test('multipart create-if-absent: a winner lost on discard fails', () => {
  violates('multipartCreateIfAbsent', c => { c.variants[0].final = null; }, /winner did not survive the discard/);
  violates('multipartCreateIfAbsent', c => { c.variants[0].discard = 'multipart abort failed: HTTP 500'; },
    /discarding the loser answered/);
});

test('multipart create-if-absent: a probe that never saw a distinct clock tick fails', () => {
  violates('multipartCreateIfAbsent', c => { c.variants[0].clockTick.storeDateMs = 1797313326000; },
    /clock was never seen past/);
  // Both uploads started in one second: a loser that takes its start as LastModified would not show.
  violates('multipartCreateIfAbsent', c => { c.variants[1].initiation.loserStoreDateMs = 1797313324999; },
    /equal payloads: the loser did not start in a later second than the winner/);
});

test('refusals: throttling or an unrelated error is no refusal of a completion', () => {
  violates('abortedUpload', c => { c.complete = { refused: true, status: 429, code: 'SlowDown' }; },
    /completion after the abort answered 429 SlowDown/);
  violates('multipartCreateIfAbsent', c => {
    Object.assign(c.variants[0].attempts[1], { status: 429, code: 'SlowDown' });
  }, /distinct payloads: completing the other upload answered 429 SlowDown/);
  // The loser's own upload is still there: NoSuchUpload refuses no precondition.
  violates('multipartCreateIfAbsent', c => {
    Object.assign(c.variants[1].attempts[1], { status: 404, code: 'NoSuchUpload' });
  }, /equal payloads: completing the other upload answered 404 NoSuchUpload/);
});

test('large create-if-absent: a retry that rewrites only the timestamp fails', () => {
  violates('largeCreate', c => { c.lastModifiedAfter += 1000; }, /the LastModified changed/);
  violates('largeCreate', c => { c.clockTick.storeDateMs = c.clockTick.lastModifiedMs + 999; },
    /clock was never seen past the first create/);
});

test('cleanup: a failed removal or a directory left with objects or uploads fails the check', () => {
  violates('largeCreate', c => { c.cleanup = { failures: 1, error: 'object DELETE failed: HTTP 503', empty: true }; },
    /cleanup: 1 requests failed: object DELETE failed: HTTP 503/);
  violates('literalKeys', c => { c.cleanup.empty = false; }, /cleanup: the directory was not empty afterwards/);
  violates('uploadListing', c => { delete c.cleanup; }, /cleanup: not reported/);
});

test('each fact of the first checks is judged on its own', () => {
  violates('largeCreate', c => { c.first.created = false; }, /the first create-if-absent did not create/);
  violates('largeCreate', c => { c.lengthAfter = LARGE_CREATE_BYTES - 1; }, /the length changed/);
  violates('rangeIfMatch', c => { c.firstRange.status = 200; }, /the first range failed/);
  violates('rangeIfMatch', c => { c.etagChanged = false; }, /the replacement kept the ETag/);
  violates('abortedUpload', c => { c.parts = 0; }, /0 parts uploaded, not 2/);
  violates('uploadListing', c => {
    c.runs[1].pages = [{ uploads: ['k2/0'], marker: 'k2/0' }, { uploads: ['k1/1'], marker: null }];
  }, /abort run: listed out of key order/);
});

test('known store failures must keep failing with their own reasons, and nothing else may fail', () => {
  const checks = clean();
  checks.uploadListing.runs = ['complete', 'abort', 'keep'].map(action => ({ action,
    error: { status: 0, code: '', error: 'invalid multipart continuation' }, ok: false }));
  checks.uploadListing.ok = false;
  const judged = judgeFormatChecks(readFormatChecks(output(checks)));
  assert.ok(Object.hasOwn(KNOWN_FAILURES.seaweedfs, 'uploadListing'));
  // Only the other known failures of SeaweedFS are reported, as now holding.
  assert.deepEqual(formatFailures('seaweedfs', judged), Object.keys(KNOWN_FAILURES.seaweedfs)
    .filter(name => name !== 'uploadListing').map(name => `${name} now holds on seaweedfs: take it out of the known failures`));
  assert.match(formatFailures('rustfs', judged).join(), /^uploadListing: complete run: error/);
  assert.match(formatFailures('seaweedfs', judgeFormatChecks(readFormatChecks(output(clean())))).join(),
    /uploadListing now holds on seaweedfs/);
});

test('a known failure that is missing, timed out or fails otherwise is no evidence of that failure', () => {
  const failing = () => {
    const checks = clean();
    checks.uploadListing.runs = ['complete', 'abort', 'keep'].map(action => ({ action,
      error: { status: 0, code: '', error: 'invalid multipart continuation' }, ok: false }));
    checks.uploadListing.ok = false;
    return checks;
  };
  const failures = checks => formatFailures('seaweedfs', judgeFormatChecks(readFormatChecks(output(checks))))
    .filter(failure => failure.startsWith('uploadListing'));
  assert.deepEqual(failures(failing()), []);
  const missing = failing();
  delete missing.uploadListing;
  assert.match(failures(missing).join(), /uploadListing fails otherwise than known on seaweedfs: not reported/);
  const timedOut = failing();
  timedOut.uploadListing.runs[1].error.error = 'timed out';
  assert.match(failures(timedOut).join(), /fails otherwise than known on seaweedfs: abort run: error: timed out/);
  const twice = output(failing()) + JSON.stringify(failing().uploadListing) + '\n';
  assert.match(formatFailures('seaweedfs', judgeFormatChecks(readFormatChecks(twice))).join(), /otherwise than known.*reported twice/);
});

test('the contract line and the exit status must agree with the checks', () => {
  const read = text => readFormatChecks(text);
  assert.deepEqual(contractFailures(read(output(clean())), 0), []);
  // Seven passing checks, then the command killed before its contract line.
  const lines = output(clean()).trim().split('\n');
  assert.deepEqual(contractFailures(read(lines.slice(0, -1).join('\n')), 137), ['no contract line (exit status 137)']);
  assert.match(contractFailures(read(output(clean())), 1).join(), /exit status 1, not 0/);
  // Another stage of the contract failed.
  const contract = JSON.parse(lines.at(-1));
  Object.assign(contract.contract, { failedStages: ['concurrency'], ok: false });
  const concurrency = read([...lines.slice(0, -1), JSON.stringify(contract)].join('\n'));
  assert.match(contractFailures(concurrency, 1).join(), /failed stages are \["concurrency"\]/);
  // A failed list that leaves out a failed check, and results for a check that did not run.
  const checks = clean();
  checks.literalKeys.cleanup.empty = false;
  checks.literalKeys.ok = false;
  const failedOne = JSON.parse(output(checks).trim().split('\n').at(-1));
  failedOne.contract.dataFormat.failed = [];
  assert.match(contractFailures(read(JSON.stringify(failedOne)), 1).join(), /lists \[\] as failed/);
  assert.match(contractFailures(read(output(clean())), 0, ['literalKeys']).join(), /the contract names/);
  // Exactly one contract line, complete.
  assert.deepEqual(contractFailures(read(output(clean()) + lines.at(-1)), 0), ['2 contract lines']);
  const failing = JSON.parse(lines.at(-1));
  failing.contract.concurrency.errors = [{ round: 0, writer: 0, phase: 'create', status: 503 }];
  Object.assign(failing.contract, { failedStages: ['concurrency'], ok: false });
  assert.deepEqual(contractFailures(read([...lines, JSON.stringify(failing)].join('\n')), 0), ['2 contract lines']);
  const bare = JSON.parse(lines.at(-1));
  for (const field of ['createIfAbsent', 'listing', 'clock', 'readIdentityLists', 'clusterFormat', 'policy',
    'conditionalPutAtomic', 'concurrency']) delete bare.contract[field];
  assert.deepEqual(contractFailures(read(JSON.stringify(bare)), 0), ['the contract has no createIfAbsent, listing, clock, ' +
    'readIdentityLists, clusterFormat, policy, concurrency, conditionalPutAtomic']);
  // Another stage that failed fails the run even when the contract reports it faithfully.
  assert.deepEqual(contractFailures(read(JSON.stringify(failing)), 1), ['the contract\'s concurrency stage failed']);
  // More than one winner in a round, which the command reports without failing a stage.
  const split = JSON.parse(lines.at(-1));
  Object.assign(split.contract, { conditionalPutAtomic: false });
  Object.assign(split.contract.concurrency, { conditionalPutAtomic: false, roundsWithExactlyOneCreated: 19,
    roundsWithMoreThanOne: 1 });
  assert.deepEqual(contractFailures(read(JSON.stringify(split)), 0),
    ['the concurrent create-if-absent round was not atomic (19 of 20 rounds with one winner)']);
  // Without a contract line every check fails as well.
  assert.match(judgeFormatChecks(read(lines.slice(0, -1).join('\n'))).results.largeCreate.reasons.join(), /no contract line/);
});
