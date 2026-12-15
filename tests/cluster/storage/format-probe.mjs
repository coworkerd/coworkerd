// The storage checks of the 0.7 data format (docs/durable-data-format.md section 12), as `coworkerd check storage`
// reports them with COWORKERD_CHECK_DATA_FORMAT (node/storage-format-probe.c++): one JSON line of facts per check.
// The acceptance judges each check again from those facts and does not take the probe's own verdict on trust.

export const LARGE_CREATE_BYTES = 68 * 1024 * 1024;
export const LITERAL_NAMES = ['a/./x', 'a/../x', 'a//x', 'a/%2E/x', 'a/%2E%2E/x', 'a/x', 'x'];
const PLAIN_NAMES = new Set(['a/x', 'x']);
const LISTING = { writers: 8, keysPerWriter: 200, repeats: 20 };
export const FORMAT_CHECKS = ['largeCreate', 'rangeIfMatch', 'abortedUpload', 'uploadListing', 'listingAfterCreate',
  'literalKeys', 'multipartCreateIfAbsent'];

// Known failures of a pinned store image: each names the report of the failure. The acceptance passes while every
// other check holds and these still fail; a known failure that starts to hold fails the run until it is taken out.
export const KNOWN_FAILURES = {
  seaweedfs: {
    uploadListing: 'https://github.com/coworkerd/coworkerd/issues/563#issuecomment-7724884203',
    listingAfterCreate: 'https://github.com/coworkerd/coworkerd/issues/563#issuecomment-7725351115',
    literalKeys: 'https://github.com/coworkerd/coworkerd/issues/563#issuecomment-7724945294 and #issuecomment-7725351115',
  },
  rustfs: {},
};

// Every check line of the output, by name; a name reported twice keeps its first line, and the second is a failure.
export function readFormatChecks(output) {
  const checks = {};
  const repeated = [];
  let contract = null;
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
      contract = value.contract;
    }
  }
  return { checks, repeated, dataFormat: contract?.dataFormat ?? null };
}

const isRefusal = status => Number.isInteger(status) && status >= 400 && status < 500;
const sameFile = (a, b) => a != null && b != null && a.sha256 === b.sha256 && a.etag === b.etag &&
  a.lastModifiedMs === b.lastModifiedMs;
const sorted = values => [...values].sort((a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b)));
const equalLists = (a, b) => Array.isArray(a) && Array.isArray(b) && a.length === b.length &&
  a.every((value, index) => value === b[index]);

function judgeLargeCreate(c) {
  const reasons = [];
  if (c.error) reasons.push(`error: ${c.error.error}`);
  if (c.bytes !== LARGE_CREATE_BYTES) reasons.push(`size ${c.bytes}, not ${LARGE_CREATE_BYTES}`);
  if (!(c.first?.created === true && c.first?.status === 200)) reasons.push('the first create-if-absent did not create');
  if (!(c.second?.created === false && [409, 412].includes(c.second?.status)))
    reasons.push(`the second create-if-absent answered ${c.second?.status}`);
  if (c.lengthBefore !== LARGE_CREATE_BYTES || c.lengthAfter !== LARGE_CREATE_BYTES) reasons.push('the length changed');
  if (c.etagUnchanged !== true) reasons.push('the ETag changed');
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
  if (c.abort !== 'aborted') reasons.push(`the abort answered ${c.abort}`);
  if (!(c.complete?.refused === true && isRefusal(c.complete?.status)))
    reasons.push(`completion after the abort answered ${c.complete?.status}`);
  if (c.keyExists !== false) reasons.push('the key exists after the abort');
  return reasons;
}

// Decision 41: the returned pair continues by order; every later upload outstanding throughout is listed, the second
// id of the boundary's key included. An explicit refusal of the continuation is allowed and recorded.
function judgeUploadRun(run, action) {
  const reasons = [];
  const where = `${action} run`;
  if (run?.action !== action) return [`${where}: missing`];
  if (run.error) return [`${where}: error: ${run.error.error}`];
  if (!equalLists(run.uploads, ['k1/0', 'k1/1', 'k2/0'])) reasons.push(`${where}: unexpected uploads`);
  const boundary = run.firstMarker;
  if (!(equalLists(run.firstPage, [boundary]) && run.uploads?.includes(boundary)))
    reasons.push(`${where}: the first page did not end at its one upload`);
  if (run.actionResult !== (action === 'complete' ? 'completed' : 'aborted'))
    reasons.push(`${where}: the boundary upload was not ${action === 'complete' ? 'completed' : 'aborted'}`);
  if (run.guard !== null) reasons.push(`${where}: the listing guard stopped the scan: ${run.guard}`);
  const later = (run.uploads ?? []).filter(label => label !== boundary);
  const pages = Array.isArray(run.pages) ? run.pages : [];
  const markers = [boundary, ...pages.map(page => page.marker).filter(marker => marker !== null)];
  if (new Set(markers).size !== markers.length) reasons.push(`${where}: a marker pair repeated`);
  const listed = pages.flatMap(page => page.uploads ?? []);
  if (new Set(listed).size !== listed.length) reasons.push(`${where}: an upload was listed twice`);
  if (listed.some(label => !later.includes(label))) reasons.push(`${where}: an upload outside the later ones was listed`);
  const rejected = run.rejected !== null && run.rejected !== undefined;
  // A 4xx answer refuses; a transport failure, the client's own guard or a 5xx is no refusal.
  if (rejected && !isRefusal(run.rejected.status))
    reasons.push(`${where}: the continuation failed with ${run.rejected.status}, not an explicit refusal`);
  if (!rejected) {
    const missing = later.filter(label => !listed.includes(label));
    if (missing.length) reasons.push(`${where}: the continuation omitted ${missing.join(', ')}`);
    if (pages.at(-1)?.marker !== null) reasons.push(`${where}: the scan did not end`);
  }
  if (run.continuationRejected !== rejected) reasons.push(`${where}: the rejection was not recorded as such`);
  if (!equalLists(sorted(run.freshScan ?? []), sorted(later))) reasons.push(`${where}: a fresh scan missed a survivor`);
  return reasons;
}

function judgeUploadListing(c) {
  const runs = Array.isArray(c.runs) ? c.runs : [];
  return [...judgeUploadRun(runs[0], 'complete'), ...judgeUploadRun(runs[1], 'abort')];
}

function judgeListingAfterCreate(c) {
  const reasons = [];
  const keys = LISTING.writers * LISTING.keysPerWriter;
  if (c.writers !== LISTING.writers || c.keysPerWriter !== LISTING.keysPerWriter) reasons.push('a different workload');
  const repeats = Array.isArray(c.repeats) ? c.repeats : [];
  if (repeats.length !== LISTING.repeats) reasons.push(`${repeats.length} repeats, not ${LISTING.repeats}`);
  for (const r of repeats) {
    const where = `repeat ${r.repeat}`;
    if (r.error) { reasons.push(`${where}: error: ${r.error.error}`); continue; }
    if (r.createFailures !== 0 || r.created !== keys) reasons.push(`${where}: ${r.createFailures} creates failed`);
    if (r.listed !== keys || r.missing !== 0) reasons.push(`${where}: ${r.missing} created keys missing from the listing`);
    if (r.unexpected !== 0 || r.duplicates !== 0) reasons.push(`${where}: unexpected or repeated keys`);
    if (r.byteOrder !== true) reasons.push(`${where}: not in byte order`);
    if (!(r.pages > 1)) reasons.push(`${where}: a single page`);
    for (const [name, suffix] of [['existing', r.afterExisting], ['absent', r.afterAbsent]]) {
      if (!(suffix?.exact === true && suffix.listed === suffix.expected && suffix.expected > 0))
        reasons.push(`${where}: the listing after an ${name} key is not exactly the later keys`);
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

function judgeLiteralKeys(c) {
  const reasons = [];
  if (c.error) return [`error: ${c.error.error}`];
  if (!equalLists(c.names, LITERAL_NAMES)) return ['a different set of names'];
  const objectRefused = c.create?.objectRefused ?? {}, uploadRefused = c.create?.uploadRefused ?? {};
  for (const [kind, refused] of [['object', objectRefused], ['upload', uploadRefused]]) {
    for (const [name, answer] of Object.entries(refused)) {
      if (!LITERAL_NAMES.includes(name) || PLAIN_NAMES.has(name)) reasons.push(`the ${kind} ${name} was refused`);
      if (!isRefusal(Number(String(answer).split(' ')[0]))) reasons.push(`the ${kind} ${name} failed with ${answer}`);
    }
  }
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
    if (entry.error) { reasons.push(`${name}: error: ${entry.error.error}`); continue; }
    for (const reason of literalHolds(entry.before, objectNames, uploadNames, null)) reasons.push(`${name} before: ${reason}`);
    if (object && entry.remove !== 'ok') reasons.push(`${name}: removal answered ${entry.remove}`);
    if (upload && entry.abort !== 'aborted') reasons.push(`${name}: abort answered ${entry.abort}`);
    const after = literalHolds(entry.after, objectNames.filter(other => other !== name || !object), uploadNames,
      upload ? name : null);
    for (const reason of after) reasons.push(`${name} after: ${reason}`);
  }
  if (c.emptyAfter !== true) reasons.push('the directory was not empty afterwards');
  return reasons;
}

function judgeMultipartVariant(v, payloads) {
  const where = `${payloads} payloads`;
  if (v?.payloads !== payloads) return [`${where}: missing`];
  if (v.error) return [`${where}: error: ${v.error.error}`];
  const reasons = [];
  if (v.first?.status !== 200 || !v.winner?.sha256 || !v.winner?.etag || !v.winner?.lastModifiedMs)
    reasons.push(`${where}: the first completion was not observed`);
  // A timestamp-only rewrite shows only once the store's clock has passed the second of LastModified.
  const tick = v.clockTick ?? {};
  if (!(Number.isSafeInteger(tick.storeDateMs) && tick.lastModifiedMs === v.winner?.lastModifiedMs &&
      Math.floor(tick.storeDateMs / 1000) > Math.floor(tick.lastModifiedMs / 1000)))
    reasons.push(`${where}: the store's clock was never seen past the winner's LastModified`);
  const attempts = Array.isArray(v.attempts) ? v.attempts : [];
  for (const kind of ['repeat', 'other']) {
    const attempt = attempts.find(entry => entry.upload === kind);
    if (!attempt) { reasons.push(`${where}: no ${kind} attempt`); continue; }
    if (!(attempt.refused === true && isRefusal(attempt.status)))
      reasons.push(`${where}: completing the ${kind} upload answered ${attempt.status}`);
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
// default); a probe whose own verdict differs from the facts is a failure of that check too.
export function judgeFormatChecks({ checks, repeated, dataFormat }, expected = FORMAT_CHECKS) {
  const results = {};
  for (const name of expected) {
    const facts = checks[name];
    let reasons;
    if (!facts) reasons = ['not reported'];
    else {
      reasons = judges[name](facts);
      if (repeated.includes(name)) reasons.push('reported twice');
      if (facts.ok !== (reasons.length === 0)) reasons.push(`the probe reported ok: ${facts.ok}`);
      if (dataFormat && dataFormat[name] !== facts.ok) reasons.push('the contract line disagrees');
    }
    results[name] = { ok: reasons.length === 0, reasons };
  }
  const store = checks.storeFacts;
  return {
    results,
    storeFacts: store ? { lifecycleRule: store.lifecycleRule ?? null, multipartEtag: store.multipartEtag ?? null } : null,
  };
}

// Every check holds, except the known failures of this store, which must still fail.
export function formatFailures(backend, { results }) {
  const known = KNOWN_FAILURES[backend] ?? {};
  const failures = [];
  for (const [name, { ok, reasons }] of Object.entries(results)) {
    if (Object.hasOwn(known, name)) {
      if (ok) failures.push(`${name} now holds on ${backend}: take it out of the known failures`);
    } else if (!ok) {
      failures.push(`${name}: ${reasons.join('; ')}`);
    }
  }
  return failures;
}
