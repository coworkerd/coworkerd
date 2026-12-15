import assert from 'node:assert/strict';
import test from 'node:test';
import { FORMAT_CHECKS, KNOWN_FAILURES, LARGE_CREATE_BYTES, LITERAL_NAMES, formatFailures, judgeFormatChecks,
  readFormatChecks } from './format-probe.mjs';

const clone = value => structuredClone(value);
const winner = { sha256: 'a'.repeat(64), etag: '"e-2"', lastModifiedMs: 1797313326534 };

// What a store that holds every behaviour reports, one check at a time.
function clean() {
  const multipart = payloads => ({
    payloads, first: { status: 200 }, winner: { ...winner },
    clockTick: { lastModifiedMs: winner.lastModifiedMs, storeDateMs: 1797313327000 },
    attempts: ['repeat', 'other'].map(upload => ({ upload, refused: true, status: 412, code: 'PreconditionFailed',
      after: { ...winner } })),
    present: true, discard: 'aborted', final: { ...winner }, ok: true,
  });
  const run = action => ({
    action, uploads: ['k1/0', 'k1/1', 'k2/0'], firstPage: ['k1/0'], firstMarker: 'k1/0',
    actionResult: action === 'complete' ? 'completed' : 'aborted',
    pages: [{ uploads: ['k1/1'], marker: 'k1/1' }, { uploads: ['k2/0'], marker: null }],
    rejected: null, guard: null, freshScan: ['k1/1', 'k2/0'], continuationRejected: false, ok: true,
  });
  const repeat = index => ({ repeat: index, created: 1600, createFailures: 0, listed: 1600, pages: 16, missing: 0,
    unexpected: 0, duplicates: 0, byteOrder: true, afterExisting: { startAfter: '338/y', expected: 1066, listed: 1066,
      exact: true }, afterAbsent: { startAfter: '499/y-', expected: 800, listed: 800, exact: true }, ok: true });
  // RustFS 1.0.7's answers: dot segments and empty segments refused, percent text kept.
  const refused = { 'a/../x': '403 SignatureDoesNotMatch', 'a/./x': '403 SignatureDoesNotMatch', 'a//x': '400 InvalidArgument' };
  const accepted = LITERAL_NAMES.filter(name => !Object.hasOwn(refused, name)).sort();
  const inventory = (removed, aborted) => ({
    objects: accepted.filter(name => name !== removed),
    reads: Object.fromEntries(accepted.filter(name => name !== removed).map(name => [name, 'own'])),
    uploads: Object.fromEntries(accepted.map(name => [name, name === aborted ? [1] : [0, 1]])), uploadError: null,
  });
  return {
    largeCreate: { check: 'largeCreate', bytes: LARGE_CREATE_BYTES, first: { status: 200, created: true },
      second: { status: 412, created: false }, lengthBefore: LARGE_CREATE_BYTES, lengthAfter: LARGE_CREATE_BYTES,
      etagUnchanged: true, readBack: { ranges: 2, bytesMatch: true }, ok: true },
    rangeIfMatch: { check: 'rangeIfMatch', firstRange: { status: 206, bytesMatch: true }, etagChanged: true,
      secondRange: { status: 412, code: 'PreconditionFailed', servedBytes: 'none' }, ok: true },
    abortedUpload: { check: 'abortedUpload', parts: 2, abort: 'aborted',
      complete: { refused: true, status: 404, code: 'NoSuchUpload' }, keyExists: false, ok: true },
    uploadListing: { check: 'uploadListing', runs: [run('complete'), run('abort')], ok: true },
    listingAfterCreate: { check: 'listingAfterCreate', writers: 8, keysPerWriter: 200, pageSize: 100,
      repeats: Array.from({ length: 20 }, (_, index) => repeat(index)), ok: true },
    literalKeys: { check: 'literalKeys', names: LITERAL_NAMES, create: { objectRefused: refused, uploadRefused: refused },
      created: inventory(null, null),
      targets: accepted.map(target => ({ target, before: inventory(null, null), remove: 'ok', abort: 'aborted',
        after: inventory(target, target), ok: true })),
      emptyAfter: true, ok: true },
    multipartCreateIfAbsent: { check: 'multipartCreateIfAbsent', variants: [multipart('distinct'), multipart('equal')],
      ok: true },
    storeFacts: { check: 'storeFacts', lifecycleRule: { result: 'accepted', putStatus: 200, code: '', readBack: true },
      multipartEtag: { etag: '"e-2"', stableAcrossReads: true } },
  };
}

function output(checks, dataFormat) {
  const lines = Object.values(checks).map(check => JSON.stringify(check));
  const results = dataFormat ?? Object.fromEntries(FORMAT_CHECKS.map(name => [name, checks[name]?.ok]));
  lines.push(JSON.stringify({ contract: { dataFormat: results, ok: true } }));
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
  const rejected = run => {
    run.pages = [];
    run.rejected = { status: 400, code: 'InvalidArgument', error: 'multipart listing failed: HTTP 400' };
    run.continuationRejected = true;
  };
  const allowed = verdict('uploadListing', c => rejected(c.runs[0]), true);
  assert.deepEqual(allowed, { ok: true, reasons: [] });
  // The same store, read as if the refusal were an empty last page.
  violates('uploadListing', c => {
    c.runs[0].pages = [{ uploads: [], marker: null }];
  }, /omitted k1\/1, k2\/0/);
  // A transport failure, the client's own guard or a server error is no refusal by the store.
  for (const status of [0, 503]) {
    violates('uploadListing', c => {
      rejected(c.runs[0]);
      c.runs[0].rejected.status = status;
    }, new RegExp(`failed with ${status}, not an explicit refusal`));
  }
  violates('uploadListing', c => { c.runs[0].freshScan = ['k2/0']; }, /fresh scan missed a survivor/);
});

test('listing after create: a missing key, a wrong order or a wrong suffix fails', () => {
  violates('listingAfterCreate', c => { c.repeats[7].missing = 1; c.repeats[7].listed = 1599; }, /repeat 7: 1 created keys missing/);
  violates('listingAfterCreate', c => { c.repeats[3].byteOrder = false; }, /not in byte order/);
  violates('listingAfterCreate', c => { c.repeats[0].afterAbsent.exact = false; }, /after an absent key/);
  violates('listingAfterCreate', c => { c.repeats.pop(); }, /19 repeats/);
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
  violates('literalKeys', c => { c.create.objectRefused.x = '400 InvalidArgument'; }, /the object x was refused/);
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
});

test('known store failures must keep failing, and nothing else may fail', () => {
  const checks = clean();
  checks.uploadListing.runs[0] = { action: 'complete', error: { status: 0, code: '', error: 'invalid multipart continuation' },
    ok: false };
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
