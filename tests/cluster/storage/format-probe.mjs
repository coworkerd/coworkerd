// The storage checks of the 0.7 data format (docs/durable-data-format.md section 12), as `coworkerd check storage`
// reports them with COWORKERD_CHECK_DATA_FORMAT (node/storage-format-probe.c++): one JSON line of facts per check.
// The acceptance judges each check again from those facts and does not take the probe's own verdict on trust.

import { createHash } from 'node:crypto';

export const LARGE_CREATE_BYTES = 68 * 1024 * 1024;
export const LITERAL_NAMES = ['a/./x', 'a/../x', 'a//x', 'a/%2E/x', 'a/%2E%2E/x', 'a/x', 'x'];
// Whether the key builders can produce a spelling below a data directory (node/data/keys.c++): segments never empty,
// never "." or "..", of lowercase letters, digits, '.' and '-' only. Such a spelling must be stored literally; another
// may be refused explicitly (decision 126).
export const builderSpelling = name => name.split('/').every(segment =>
  segment !== '' && segment !== '.' && segment !== '..' && /^[a-z0-9.-]+$/.test(segment));
const LISTING = { writers: 8, keysPerWriter: 200, repeats: 20 };
export const FORMAT_CHECKS = ['largeCreate', 'rangeIfMatch', 'abortedUpload', 'uploadListing', 'listingAfterCreate',
  'literalKeys', 'multipartCreateIfAbsent'];

// Known failures of a pinned store image: the report of each, and the reasons that make up that failure. The acceptance
// passes while every other check holds and each of these fails with those reasons alone. A known failure that holds,
// fails for another reason or is not reported fails the run.
export const KNOWN_FAILURES = {
  seaweedfs: {
    uploadListing: {
      report: 'https://github.com/coworkerd/coworkerd/issues/563#issuecomment-7724884203',
      reasons: [/^(complete|abort|keep) run: error: invalid multipart continuation$/],
    },
    listingAfterCreate: {
      report: 'https://github.com/coworkerd/coworkerd/issues/563#issuecomment-7725351115',
      reasons: [/^repeat \d+: error: invalid or unordered object page entry$/],
    },
    // `a//x` is stored as `a/x`: its initiation already answers for `a/x`.
    literalKeys: {
      report: 'https://github.com/coworkerd/coworkerd/issues/563#issuecomment-7724945294',
      reasons: [/^error: the initiation of a\/\/x was answered for another name or without an id$/],
    },
  },
  rustfs: {},
};

// The answers S3 gives when it refuses the operation under test, by status and code; "*" is any code
// (node/storage-format-probe.c++ lists the same). Throttling, timeouts, authorisation failures and server errors are
// no evidence of a refusal.
const REFUSALS = {
  abortedUpload: ['404 NoSuchUpload'],
  existingName: ['412 PreconditionFailed', '409 ConditionalRequestConflict'],
  repeat: ['412 PreconditionFailed', '409 ConditionalRequestConflict', '404 NoSuchUpload'],
  // Decision 127: from the marker of an upload that is gone, a generic 400 or any 404.
  continuation: ['400 InvalidArgument', '400 InvalidRequest', '404 *'],
  // Decision 126: a spelling the key builders never produce.
  name: ['400 InvalidArgument', '400 InvalidRequest', '403 SignatureDoesNotMatch'],
};
const refusedAs = (answer, kind) => typeof answer === 'string' && REFUSALS[kind].some(refusal =>
  refusal === answer || (refusal.endsWith(' *') && answer.startsWith(refusal.slice(0, -1))));

// Every check line of the output, by name, and the contract line; a name reported twice keeps its first line, and the
// second is a failure. So does a second contract line (`contracts` counts them).
export function readFormatChecks(output) {
  const checks = {};
  const repeated = [];
  let contract = null, contracts = 0;
  for (const line of output.split('\n')) {
    const start = line.indexOf('{"');
    if (start === -1) continue;
    let value;
    try {
      value = JSON.parse(line.slice(start));
    } catch {
      continue;
    }
    if (typeof value?.check === 'string') {
      if (Object.hasOwn(checks, value.check)) repeated.push(value.check);
      else checks[value.check] = value;
    } else if (value?.contract) {
      if (contracts++ === 0) contract = value.contract;
    }
  }
  return { checks, repeated, contract, contracts, dataFormat: contract?.dataFormat ?? null };
}

const sameFile = (a, b) => a != null && b != null && a.sha256 === b.sha256 && a.etag === b.etag &&
  a.lastModifiedMs === b.lastModifiedMs;
const sorted = values => [...values].sort((a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b)));
const equalLists = (a, b) => Array.isArray(a) && Array.isArray(b) && a.length === b.length &&
  a.every((value, index) => value === b[index]);
const answer = facts => `${facts?.status} ${facts?.code}`;
// The store's clock seen past the second of a LastModified.
const passedSecond = tick => Number.isSafeInteger(tick?.storeDateMs) && Number.isSafeInteger(tick?.lastModifiedMs) &&
  tick.lastModifiedMs > 0 && Math.floor(tick.storeDateMs / 1000) > Math.floor(tick.lastModifiedMs / 1000);

// What removing a check's leftovers did: no failed request, and nothing left below its directory.
function cleanupReasons(c) {
  const cleanup = c.cleanup;
  if (!cleanup) return ['cleanup: not reported'];
  const reasons = [];
  if (cleanup.failures !== 0) reasons.push(`cleanup: ${cleanup.failures} requests failed: ${cleanup.error}`);
  if (cleanup.empty !== true) reasons.push('cleanup: the directory was not empty afterwards');
  return reasons;
}

function judgeLargeCreate(c) {
  const reasons = [];
  if (c.error) reasons.push(`error: ${c.error.error}`);
  if (c.bytes !== LARGE_CREATE_BYTES) reasons.push(`size ${c.bytes}, not ${LARGE_CREATE_BYTES}`);
  if (!(c.first?.created === true && c.first?.status === 200)) reasons.push('the first create-if-absent did not create');
  if (!(c.second?.created === false && [409, 412].includes(c.second?.status)))
    reasons.push(`the second create-if-absent answered ${c.second?.status}`);
  if (c.lengthBefore !== LARGE_CREATE_BYTES || c.lengthAfter !== LARGE_CREATE_BYTES) reasons.push('the length changed');
  if (c.etagUnchanged !== true) reasons.push('the ETag changed');
  if (!(passedSecond(c.clockTick) && c.clockTick.lastModifiedMs === c.lastModifiedBefore))
    reasons.push("the store's clock was never seen past the first create's LastModified");
  if (c.lastModifiedAfter !== c.lastModifiedBefore) reasons.push('the LastModified changed');
  if (!(c.readBack?.bytesMatch === true && c.readBack?.ranges >= 2)) reasons.push('the bytes read back differ');
  return reasons;
}

function judgeRangeIfMatch(c) {
  const reasons = [];
  if (c.error) reasons.push(`error: ${c.error.error}`);
  if (!(c.firstRange?.status === 206 && c.firstRange?.bytesMatch === true)) reasons.push('the first range failed');
  if (c.etagChanged !== true) reasons.push('the replacement kept the ETag');
  if (c.secondRange?.servedBytes !== 'none') reasons.push(`the range after the change served ${c.secondRange?.servedBytes} bytes`);
  if (c.secondRange?.status !== 412) reasons.push(`the range after the change answered ${c.secondRange?.status}, not 412`);
  return reasons;
}

function judgeAbortedUpload(c) {
  const reasons = [];
  if (c.error) reasons.push(`error: ${c.error.error}`);
  if (c.parts !== 2) reasons.push(`${c.parts} parts uploaded, not 2`);
  if (c.abort !== 'aborted') reasons.push(`the abort answered ${c.abort}`);
  if (!(c.complete?.refused === true && refusedAs(answer(c.complete), 'abortedUpload')))
    reasons.push(`completion after the abort answered ${answer(c.complete)}`);
  if (c.keyExists !== false) reasons.push('the key exists after the abort');
  return reasons;
}

// Decision 41: the returned pair continues by order after the first listed upload completed, after it was discarded and
// while it is outstanding; every later upload outstanding throughout is listed, the second id of its key included. The
// pair is an opaque cursor (decision 128): it may follow empty pages and need not name the listed upload. Only the first
// continuation from a pair naming the removed upload may be refused (decision 127): explicitly, the same again on a
// second attempt, with the identical request answered before the removal and a fresh scan missing only that upload.
const UPLOAD_ACTIONS = { complete: 'completed', abort: 'aborted', keep: 'none' };

function judgeUploadRun(run, action) {
  const reasons = [];
  const where = `${action} run`;
  if (run?.action !== action) return [`${where}: missing`];
  if (run.error) return [`${where}: error: ${run.error.error}`];
  const uploads = ['k1/0', 'k1/1', 'k2/0'];
  if (!equalLists(run.uploads, uploads)) reasons.push(`${where}: unexpected uploads`);
  const firstPage = Array.isArray(run.firstPage) ? run.firstPage : [];
  const target = firstPage.length === 1 && uploads.includes(firstPage[0]) ? firstPage[0] : null;
  if (target === null) reasons.push(`${where}: the first page that listed anything did not list one upload`);
  if (run.pair === null) reasons.push(`${where}: the first listed upload ended the scan`);
  if (run.pairNamesTarget !== (target !== null && run.pair === target))
    reasons.push(`${where}: the pair was not recorded as naming the listed upload or not`);
  if (run.control !== 'ok') reasons.push(`${where}: the identical continuation failed before the removal`);
  if (run.actionResult !== UPLOAD_ACTIONS[action]) reasons.push(`${where}: the listed upload was ${run.actionResult}`);
  if (run.guard !== null) reasons.push(`${where}: the listing guard stopped the scan: ${run.guard}`);
  const later = uploads.filter(label => label !== target);
  const pages = Array.isArray(run.pages) ? run.pages : [];
  // A pair that names no upload of the run is the guard's to compare.
  const pairs = [run.pair, ...pages.map(page => page.marker)].filter(pair => pair !== null && pair !== 'unknown');
  if (new Set(pairs).size !== pairs.length) reasons.push(`${where}: a marker pair repeated`);
  const listed = pages.flatMap(page => page.uploads ?? []);
  if (new Set(listed).size !== listed.length) reasons.push(`${where}: an upload was listed twice`);
  if (listed.some(label => !later.includes(label))) reasons.push(`${where}: an upload outside the later ones was listed`);
  const keys = [target, ...listed].map(label => String(label).split('/')[0]);
  if (keys.some((key, index) => index > 0 && key < keys[index - 1])) reasons.push(`${where}: listed out of key order`);
  const failure = run.failure ?? null;
  const rejected = failure !== null && action !== 'keep' && pages.length === 0 && run.pairNamesTarget === true &&
    run.control === 'ok' && refusedAs(answer(failure), 'continuation') && answer(run.repeat) === answer(failure);
  if (failure !== null && !rejected) {
    reasons.push(`${where}: the continuation failed with ${answer(failure)} after ${pages.length} pages ` +
      `(again: ${run.repeat ? answer(run.repeat) : 'not sent'}), not an allowed refusal`);
  }
  if (failure === null) {
    const missing = later.filter(label => !listed.includes(label));
    if (missing.length) reasons.push(`${where}: the continuation omitted ${missing.join(', ')}`);
    if (pages.at(-1)?.marker !== null) reasons.push(`${where}: the scan did not end`);
  }
  if (run.continuationRejected !== rejected) reasons.push(`${where}: the rejection was not recorded as such`);
  const survivors = action === 'keep' ? uploads : later;
  if (run.freshScanError !== null) reasons.push(`${where}: a fresh scan failed: ${run.freshScanError}`);
  else if (!equalLists(sorted(run.freshScan ?? []), sorted(survivors))) reasons.push(`${where}: a fresh scan missed a survivor`);
  return reasons;
}

function judgeUploadListing(c) {
  const runs = Array.isArray(c.runs) ? c.runs : [];
  const reasons = Object.keys(UPLOAD_ACTIONS).flatMap((action, index) => judgeUploadRun(runs[index], action));
  if (runs.length !== 3) reasons.push(`${runs.length} runs, not 3`);
  return reasons;
}

// The names the listing workload creates, relative to its directory, in byte order; and the SHA-256 the probe reports
// for a list of names.
function listingNames() {
  const names = [];
  for (let i = 0; i < LISTING.writers * LISTING.keysPerWriter; ++i)
    names.push(`${Math.floor(i / 2)}${i % 2 ? '-x/y' : '/y'}`);
  return sorted(names);
}
const namesSha256 = names => createHash('sha256').update(names.map(name => `${name}\n`).join('')).digest('hex');
const LISTED = (() => {
  const names = listingNames();
  const after = start => names.filter(name => Buffer.compare(Buffer.from(name), Buffer.from(start)) > 0);
  const suffix = startAfter => ({ startAfter, count: after(startAfter).length, sha256: namesSha256(after(startAfter)) });
  return {
    count: names.length, sha256: namesSha256(names),
    // An existing name a third of the way, and an absent one between existing ones ('-' sorts before every digit).
    existing: suffix(names[Math.floor(names.length / 3)]), absent: suffix(`${names[names.length / 2]}-`),
  };
})();

function judgeListingAfterCreate(c) {
  const reasons = [];
  const keys = LISTING.writers * LISTING.keysPerWriter;
  if (c.writers !== LISTING.writers || c.keysPerWriter !== LISTING.keysPerWriter) reasons.push('a different workload');
  const repeats = Array.isArray(c.repeats) ? c.repeats : [];
  if (repeats.length !== LISTING.repeats) reasons.push(`${repeats.length} repeats, not ${LISTING.repeats}`);
  for (const [index, r] of repeats.entries()) {
    const where = `repeat ${r.repeat}`;
    if (r.repeat !== index) reasons.push(`${where} reported as round ${index}`);
    // The creates count whatever happened after them.
    if (r.createFailures !== 0 || r.created !== keys) reasons.push(`${where}: ${r.createFailures} creates failed`);
    if (r.error) { reasons.push(`${where}: error: ${r.error.error}`); continue; }
    if (r.listed !== keys || r.missing !== 0) reasons.push(`${where}: ${r.missing} created keys missing from the listing`);
    if (r.unexpected !== 0 || r.duplicates !== 0) reasons.push(`${where}: unexpected or repeated keys`);
    if (r.byteOrder !== true) reasons.push(`${where}: not in byte order`);
    if (r.sha256 !== LISTED.sha256) reasons.push(`${where}: the listed names are not the created ones in byte order`);
    if (!(r.pages > 1)) reasons.push(`${where}: a single page`);
    // Boundaries, counts and names derived here, not taken from the probe.
    for (const [name, suffix, want] of [['existing', r.afterExisting, LISTED.existing], ['absent', r.afterAbsent, LISTED.absent]]) {
      if (!(suffix?.startAfter === want.startAfter && suffix.expected === want.count && suffix.listed === want.count &&
          suffix.sha256 === want.sha256 && suffix.exact === true))
        reasons.push(`${where}: the listing after the ${name} name ${want.startAfter} is not exactly the later names`);
    }
  }
  return reasons;
}

// Exactly the accepted names, each listed as itself and reading its own bytes, with the uploads still outstanding.
function literalHolds(inventory, objectNames, uploadNames, target) {
  const reasons = [];
  if (!inventory) return ['no inventory'];
  if (inventory.uploadError !== null) reasons.push(`the upload listing failed: ${inventory.uploadError}`);
  const objects = sorted(objectNames.filter(name => name !== target));
  if (!equalLists(inventory.objects, objects)) reasons.push(`listed ${JSON.stringify(inventory.objects)}`);
  for (const name of inventory.objects ?? []) {
    if (inventory.reads?.[name] !== 'own') reasons.push(`${name} reads ${inventory.reads?.[name]}`);
  }
  const uploads = inventory.uploads ?? {};
  for (const name of Object.keys(uploads)) {
    if (!uploadNames.includes(name)) reasons.push(`an upload listed as ${name}`);
  }
  for (const name of uploadNames) {
    const expected = name === target ? [1] : [0, 1];
    if (!equalLists([...(uploads[name] ?? [])].sort(), expected)) reasons.push(`${name} lists uploads ${JSON.stringify(uploads[name])}`);
  }
  return reasons;
}

// The names refused when a fixture was built, with the store's answers.
const refusedNames = create => ['objectRefused', 'uploadRefused']
  .map(kind => JSON.stringify(Object.entries(create?.[kind] ?? {}).map(([name, why]) => [name, why?.answer]).sort()))
  .join(' ');

// A refused create (decision 126): only of a spelling the builders never produce, with a listed answer, the same answer
// to the identical request, the same operation on a/x and x served just before and just after, and for an object both
// neighbours still reading their own bytes after the refused requests.
function refusalReasons(create) {
  const reasons = [];
  for (const [kind, refused] of [['object', create?.objectRefused ?? {}], ['upload', create?.uploadRefused ?? {}]]) {
    for (const [name, why] of Object.entries(refused)) {
      const where = `the ${kind} ${name}`;
      if (!LITERAL_NAMES.includes(name) || builderSpelling(name)) { reasons.push(`${where} was refused`); continue; }
      if (!refusedAs(why?.answer, 'name')) reasons.push(`${where} failed with ${why?.answer}, not a refusal of the name`);
      else if (why.repeat !== why.answer) reasons.push(`${where} was refused once, then answered ${why.repeat}`);
      if (why?.controlBefore !== 'ok' || why?.controlAfter !== 'ok')
        reasons.push(`${where}: the same operation on a/x and x around it answered ${why?.controlBefore}, ${why?.controlAfter}`);
      if (kind === 'object' && why?.neighbours !== 'ok') reasons.push(`${where}: refused, but changed ${why?.neighbours}`);
    }
  }
  return reasons;
}

function judgeLiteralKeys(c) {
  const reasons = [];
  if (!equalLists(c.names, LITERAL_NAMES)) return ['a different set of names'];
  const spellings = Object.fromEntries(LITERAL_NAMES.map(name => [name, builderSpelling(name)]));
  if (JSON.stringify(c.builderSpellings) !== JSON.stringify(spellings)) reasons.push('the builder spellings differ');
  const objectRefused = c.create?.objectRefused ?? {}, uploadRefused = c.create?.uploadRefused ?? {};
  // Refusals met before a failure are judged on their own.
  reasons.push(...refusalReasons(c.create));
  if (c.error) return [...reasons, `error: ${c.error.error}`];
  const objectNames = LITERAL_NAMES.filter(name => !Object.hasOwn(objectRefused, name));
  const uploadNames = LITERAL_NAMES.filter(name => !Object.hasOwn(uploadRefused, name));
  for (const reason of literalHolds(c.created, objectNames, uploadNames, null)) reasons.push(`created: ${reason}`);
  const targets = Array.isArray(c.targets) ? c.targets : [];
  for (const name of LITERAL_NAMES) {
    const object = objectNames.includes(name), upload = uploadNames.includes(name);
    const entries = targets.filter(entry => entry.target === name);
    if (!object && !upload) {
      if (entries.length) reasons.push(`${name}: a target although refused`);
      continue;
    }
    if (entries.length !== 1) { reasons.push(`${name}: ${entries.length} target entries`); continue; }
    const [entry] = entries;
    for (const reason of refusalReasons(entry.create)) reasons.push(`${name} rebuilt: ${reason}`);
    if (entry.error) { reasons.push(`${name}: error: ${entry.error.error}`); continue; }
    if (refusedNames(entry.create) !== refusedNames(c.create)) reasons.push(`${name}: the fixture was rebuilt with other refusals`);
    for (const reason of literalHolds(entry.before, objectNames, uploadNames, null)) reasons.push(`${name} before: ${reason}`);
    if (object && entry.remove !== 'ok') reasons.push(`${name}: removal answered ${entry.remove}`);
    if (upload && entry.abort !== 'aborted') reasons.push(`${name}: abort answered ${entry.abort}`);
    const after = literalHolds(entry.after, objectNames.filter(other => other !== name || !object), uploadNames,
      upload ? name : null);
    for (const reason of after) reasons.push(`${name} after: ${reason}`);
  }
  return reasons;
}

function judgeMultipartVariant(v, payloads) {
  const where = `${payloads} payloads`;
  if (v?.payloads !== payloads) return [`${where}: missing`];
  if (v.error) return [`${where}: error: ${v.error.error}`];
  const reasons = [];
  if (v.first?.status !== 200 || !v.winner?.sha256 || !v.winner?.etag || !v.winner?.lastModifiedMs)
    reasons.push(`${where}: the first completion was not observed`);
  // A timestamp-only rewrite shows only once the store's clock has passed the second of LastModified, and a loser that
  // takes its own start as LastModified only when it started in a later second than the winner.
  if (!(passedSecond(v.clockTick) && v.clockTick.lastModifiedMs === v.winner?.lastModifiedMs))
    reasons.push(`${where}: the store's clock was never seen past the winner's LastModified`);
  if (!passedSecond({ lastModifiedMs: v.initiation?.winnerStoreDateMs, storeDateMs: v.initiation?.loserStoreDateMs }))
    reasons.push(`${where}: the loser did not start in a later second than the winner`);
  const attempts = Array.isArray(v.attempts) ? v.attempts : [];
  for (const kind of ['repeat', 'other']) {
    const attempt = attempts.find(entry => entry.upload === kind);
    if (!attempt) { reasons.push(`${where}: no ${kind} attempt`); continue; }
    if (!(attempt.refused === true && refusedAs(answer(attempt), kind === 'repeat' ? 'repeat' : 'existingName')))
      reasons.push(`${where}: completing the ${kind} upload answered ${answer(attempt)}`);
    if (!sameFile(attempt.after, v.winner)) {
      const after = attempt.after;
      const changed = !after ? 'the object' : ['sha256', 'etag', 'lastModifiedMs'].filter(field => after[field] !== v.winner?.[field]);
      reasons.push(`${where}: the ${kind} attempt changed ${Array.isArray(changed) ? changed.join(', ') : changed}`);
    }
  }
  if (attempts.length !== 2) reasons.push(`${where}: ${attempts.length} attempts`);
  if (v.present !== true) reasons.push(`${where}: the winner is missing after the attempts`);
  if (!['aborted', 'NoSuchUpload'].includes(v.discard)) reasons.push(`${where}: discarding the loser answered ${v.discard}`);
  if (!sameFile(v.final, v.winner)) reasons.push(`${where}: the winner did not survive the discard`);
  return reasons;
}

function judgeMultipart(c) {
  const variants = Array.isArray(c.variants) ? c.variants : [];
  return [...judgeMultipartVariant(variants[0], 'distinct'), ...judgeMultipartVariant(variants[1], 'equal')];
}

const judges = {
  largeCreate: judgeLargeCreate, rangeIfMatch: judgeRangeIfMatch, abortedUpload: judgeAbortedUpload,
  uploadListing: judgeUploadListing, listingAfterCreate: judgeListingAfterCreate, literalKeys: judgeLiteralKeys,
  multipartCreateIfAbsent: judgeMultipart,
};

// The verdict of each named check from its facts. `expected` names the checks that must be present (all of them by
// default); a probe whose own verdict differs from the facts, or a contract line that is missing or differs, is a
// failure of that check too.
export function judgeFormatChecks({ checks, repeated, dataFormat }, expected = FORMAT_CHECKS) {
  const results = {};
  for (const name of expected) {
    const facts = checks[name];
    let reasons;
    if (!facts) reasons = ['not reported'];
    else {
      reasons = [...judges[name](facts), ...cleanupReasons(facts)];
      if (repeated.includes(name)) reasons.push('reported twice');
      if (facts.ok !== (reasons.length === 0)) reasons.push(`the probe reported ok: ${facts.ok}`);
      if (!dataFormat) reasons.push('no contract line');
      else if (dataFormat[name] !== facts.ok) reasons.push('the contract line disagrees');
    }
    results[name] = { ok: reasons.length === 0, reasons };
  }
  const store = checks.storeFacts;
  return {
    results,
    storeFacts: store ? { lifecycleRule: store.lifecycleRule ?? null, multipartEtag: store.multipartEtag ?? null } : null,
  };
}

// Every check holds, except the known failures of this store, which must still fail with their own reasons alone.
export function formatFailures(backend, { results }) {
  const known = KNOWN_FAILURES[backend] ?? {};
  const failures = [];
  for (const [name, { ok, reasons }] of Object.entries(results)) {
    if (Object.hasOwn(known, name)) {
      const other = reasons.filter(reason => !known[name].reasons.some(pattern => pattern.test(reason)));
      if (ok) failures.push(`${name} now holds on ${backend}: take it out of the known failures`);
      else if (other.length) failures.push(`${name} fails otherwise than known on ${backend}: ${other.join('; ')}`);
    } else if (!ok) {
      failures.push(`${name}: ${reasons.join('; ')}`);
    }
  }
  return failures;
}

// The command's own account (node/storage-probe.c++): exactly one contract line, complete, with every stage's facts.
// Its failed stages and verdict follow from those facts and from a result for every expected check and none other; no
// stage but dataFormat failed; the concurrent create-if-absent round had exactly one winner in every round; and the exit
// status is 0 exactly when the contract held.
export function contractFailures({ contract, contracts }, exit, expected = FORMAT_CHECKS) {
  if (!contract) return [`no contract line (exit status ${exit})`];
  if (contracts !== 1) return [`${contracts} contract lines`];
  const record = value => value !== null && typeof value === 'object' && !Array.isArray(value);
  const missing = ['createIfAbsent', 'listing', 'clock', 'readIdentityLists', 'clusterFormat', 'policy', 'concurrency',
    'dataFormat'].filter(field => !record(contract[field]));
  if (typeof contract.conditionalPutAtomic !== 'boolean') missing.push('conditionalPutAtomic');
  if (!Array.isArray(contract.failedStages)) missing.push('failedStages');
  if (typeof contract.ok !== 'boolean') missing.push('ok');
  if (missing.length) return [`the contract has no ${missing.join(', ')}`];
  const { createIfAbsent, listing, clock, concurrency, dataFormat: format } = contract;
  const reasons = [];
  const named = Object.keys(format).filter(key => key !== 'failed' && key !== 'ok');
  if (!equalLists(sorted(named), sorted(expected))) reasons.push(`the contract names ${JSON.stringify(named)}`);
  const failed = expected.filter(name => format[name] !== true);
  for (const name of expected) if (typeof format[name] !== 'boolean') reasons.push(`the contract has no result for ${name}`);
  if (!(Array.isArray(format.failed) && equalLists(sorted(format.failed), sorted(failed)))) reasons.push(`the contract lists ${JSON.stringify(format.failed)} as failed`);
  if (format.ok !== (failed.length === 0)) reasons.push('the contract\'s dataFormat verdict differs from its results');
  const rounds = concurrency.rounds;
  if (!(contract.conditionalPutAtomic === true && concurrency.conditionalPutAtomic === true && Number.isSafeInteger(rounds) &&
      rounds > 0 && concurrency.roundsWithExactlyOneCreated === rounds))
    reasons.push(`the concurrent create-if-absent round was not atomic (${concurrency.roundsWithExactlyOneCreated} of ${rounds} rounds with one winner)`);
  const held = {
    createIfAbsent: createIfAbsent.ok === true && createIfAbsent.secondFoundTheKey === true && createIfAbsent.firstBytesKept === true,
    listing: listing.dateHeader === true && listing.lastModified === true,
    clock: clock.ok === true,
    concurrency: Array.isArray(concurrency.errors) && concurrency.errors.length === 0,
    dataFormat: failed.length === 0,
  };
  const stages = Object.keys(held).filter(stage => !held[stage]);
  for (const stage of stages) if (stage !== 'dataFormat') reasons.push(`the contract's ${stage} stage failed`);
  if (!equalLists(contract.failedStages, stages)) reasons.push(`the contract's failed stages are ${JSON.stringify(contract.failedStages)}`);
  if (contract.ok !== (stages.length === 0)) reasons.push('the contract\'s verdict differs from its stages');
  const status = stages.length === 0 ? 0 : 1;
  if (exit !== status) reasons.push(`exit status ${exit}, not ${status}`);
  return reasons;
}
