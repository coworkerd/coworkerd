// The S3 side of tests/cluster/bucket-fill.mjs. It runs in a container on the store's network, writes the names
// of the 0.7 bucket format (docs/durable-data-format.md and docs/bucket-format.md) and times single requests.
import { createHash, randomBytes } from 'node:crypto';
import { request } from 'node:http';
import { pathToFileURL } from 'node:url';
import { requestShape } from './s3-request.mjs';

const sha256 = text => createHash('sha256').update(text).digest('hex');
const hex = (value, width) => value.toString(16).padStart(width, '0');
const generationTerm = `${hex(1, 8)}-${hex(1, 16)}`;

// Every database of the series lies in one namespace.
export const namespaceId = sha256('bucket-fill namespace');
export const objectsPrefix = `do/${namespaceId}/objects/`;

// The two layouts of a database's files: four sub-directories, or the kind as a prefix of the name.
export const layouts = {
  subdirs: { snapshot: 'snapshot/', merged: 'log/1/', small: 'log/0/', cut: 'cut/' },
  prefixed: { snapshot: 'snapshot-', merged: 'log1-', small: 'log0-', cut: 'cut-' },
};

// Database number 0 of its own object (one database per object, as for D1 and for objects without facets).
export const databasePrefix = index => `${objectsPrefix}${sha256(`object/${index}`)}/${hex(0, 8)}/`;

// One snapshot, one merged log, three small logs and one cut marker.
export function databaseKeys(index, layout) {
  const kind = layouts[layout];
  if (!kind) throw new Error(`unknown layout ${layout}`);
  const prefix = databasePrefix(index);
  const log = (name, start, end) => `${prefix}${name}${hex(start, 16)}-${hex(end, 16)}-${generationTerm}.ltx`;
  return [
    `${prefix}${kind.snapshot}${hex(100, 16)}-${generationTerm}.ltx`,
    log(kind.merged, 101, 164),
    ...[165, 166, 167].map(commit => log(kind.small, commit, commit)),
    `${prefix}${kind.cut}${hex(1, 16)}-${generationTerm}-${hex(0, 8)}-${hex(0, 16)}`,
  ];
}

export const tenantId = index => 't' + sha256(`tenant/${index}`).slice(0, 16);
export const tenantPrefix = index => `tenants/${tenantId(index)}/`;

// One object under the flat prefix shared by all tenants, two under the tenant's own directory, and a
// deletion mark beside every tenth flat entry.
export function tenantKeys(index) {
  const id = tenantId(index);
  const keys = [`tenant-ids/${id}`, `tenants/${id}/manifest/${'1'.padStart(20, '0')}`, `tenants/${id}/current`];
  if (index % 10 === 9) keys.push(`tenant-ids/${id}.deleted`);
  return keys;
}

export function unitKeys(series, layout) {
  if (series === 'databases') return index => databaseKeys(index, layout);
  if (series === 'tenants') return tenantKeys;
  throw new Error(`unknown series ${series}`);
}

const entities = { lt: '<', gt: '>', quot: '"', apos: "'", amp: '&' };
const unescapeXml = text => text.replace(/&(lt|gt|quot|apos|amp);/g, (_, name) => entities[name]);

export function parseListing(text) {
  const keys = [...text.matchAll(/<Key>([^<]*)<\/Key>/g)].map(match => unescapeXml(match[1]));
  const token = text.match(/<NextContinuationToken>([^<]*)<\/NextContinuationToken>/)?.[1];
  return { keys, truncated: /<IsTruncated>true<\/IsTruncated>/.test(text),
    token: token === undefined ? undefined : unescapeXml(token) };
}

// A deterministic choice of existing units, so that two runs of a series read the same names.
export function picker(seed, size) {
  let state = (seed ^ 0x9e3779b9) >>> 0 || 1;
  return () => {
    state ^= state << 13; state >>>= 0;
    state ^= state >>> 17;
    state ^= state << 5; state >>>= 0;
    return state % size;
  };
}

// A step's result is the median of its samples; the stop rule compares medians.
export function summary(samples) {
  const sorted = [...samples].sort((a, b) => a - b);
  if (!sorted.length) return null;
  const middle = sorted.length >> 1;
  const median = sorted.length % 2 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
  return { n: sorted.length, median, max: sorted.at(-1) };
}

const body = randomBytes(300);
let credential;

class Refused extends Error {}

function s3(method, key, { query, payload = '', timeoutMs = 60_000 } = {}) {
  const shape = requestShape('storage', method, key, { credential, query, body: payload });
  return new Promise((resolve, reject) => {
    const fail = error => reject(new Refused(`${method} ${key || 'bucket'}: ${error.name === 'AbortError'
      ? `no reply in ${timeoutMs / 1000} s` : error.code || error.message}`));
    // Node's default connection pool keeps connections open and opens one per request in flight.
    const options = { host: 'storage', port: 8333, method, ...shape, signal: AbortSignal.timeout(timeoutMs) };
    const req = request(options, response => {
      const chunks = [];
      response.on('data', chunk => chunks.push(chunk));
      response.on('error', fail);
      response.on('end', () => resolve({ status: response.statusCode, text: Buffer.concat(chunks).toString() }));
    });
    req.on('error', fail);
    req.end(payload);
  });
}

async function expectStatus(method, key, statuses, options) {
  const response = await s3(method, key, options);
  if (!statuses.includes(response.status)) {
    const code = response.text.match(/<Code>([^<]{1,64})<\/Code>/)?.[1];
    throw new Refused(`${method} ${key || 'bucket'}: HTTP ${response.status}${code ? ' ' + code : ''}`);
  }
  return response;
}

const put = key => expectStatus('PUT', key, [200], { payload: body });
const remove = key => expectStatus('DELETE', key, [200, 204]);
async function list(prefix, { maxKeys = 1000, token } = {}) {
  const query = { 'list-type': '2', 'max-keys': String(maxKeys), prefix };
  if (token) query['continuation-token'] = token;
  return parseListing((await expectStatus('GET', '', [200], { query })).text);
}

async function timed(action) {
  const start = performance.now();
  const result = await action();
  return [performance.now() - start, result];
}

async function prepare() {
  const deadline = Date.now() + 180_000;
  for (;;) {
    try {
      const response = await s3('PUT', '', { timeoutMs: 10_000 });
      if (response.status === 200 || /BucketAlreadyOwnedByYou/.test(response.text)) return { ready: true };
      if (Date.now() > deadline) throw new Error(`bucket creation: HTTP ${response.status}`);
    } catch (error) {
      if (Date.now() > deadline) throw error;
    }
    await new Promise(resolve => setTimeout(resolve, 1000));
  }
}

// Writes units [from, to) with `concurrency` requests in flight. A request that fails is sent again up to five
// times; one that still fails stops the fill, and the store counts as having refused it.
async function fill({ series, layout, from, to, concurrency }) {
  const keysOf = unitKeys(series, layout);
  const start = performance.now();
  let next = from, objects = 0, retries = 0, firstRetry, failure;
  let lastReport = start;
  const send = async key => {
    for (let attempt = 0; ; attempt++) {
      try {
        await put(key);
        return;
      } catch (error) {
        if (attempt === 5 || !(error instanceof Refused) || / HTTP 4(?!29)/.test(error.message)) throw error;
        retries++;
        firstRetry ??= error.message;
        await new Promise(resolve => setTimeout(resolve, 250 * 2 ** attempt));
      }
    }
  };
  const worker = async () => {
    while (!failure && next < to) {
      const index = next++;
      try {
        for (const key of keysOf(index)) {
          await send(key);
          objects++;
        }
      } catch (error) {
        failure ??= { unit: index, error: error.message };
      }
      const now = performance.now();
      if (now - lastReport > 30_000) {
        lastReport = now;
        process.stderr.write(`[bucket-fill] ${next - from}/${to - from} units, ` +
          `${Math.round(objects / ((now - start) / 1000))} objects/s, ${retries} retries\n`);
      }
    }
  };
  await Promise.all(Array.from({ length: Math.min(concurrency, to - from) }, worker));
  return { from, to, objects, seconds: (performance.now() - start) / 1000, retries, firstRetry, failure };
}

// The timed requests are sent one at a time, after the fill, so each sample is the latency of one operation.
async function probe({ series, layout, size, samples, pages }) {
  const next = picker(size, size);
  const times = {};
  const lost = [];
  const record = (name, ms) => (times[name] ??= []).push(ms);
  const removePrefix = async prefix => {
    const { keys } = await list(prefix);
    for (const key of keys) await remove(key);
    return keys;
  };
  try {
    if (series === 'databases') {
      for (let sample = 0; sample < samples; sample++) {
        const fresh = databaseKeys(size + sample, layout);
        record('create', (await timed(async () => { for (const key of fresh) await put(key); }))[0]);
        const listed = next();
        const [listMs, page] = await timed(() => list(databasePrefix(listed)));
        record('list', listMs);
        if (page.keys.length !== 6) lost.push(`database ${listed} lists ${page.keys.length} of 6 files`);
        const deleted = next();
        const [deleteMs, keys] = await timed(() => removePrefix(databasePrefix(deleted)));
        record('delete', deleteMs);
        if (keys.length !== 6) lost.push(`database ${deleted} lists ${keys.length} of 6 files before deletion`);
        for (const key of databaseKeys(deleted, layout)) await put(key);
        const [pageMs, first] = await timed(() => list(objectsPrefix));
        record('objectsPage', pageMs);
        if (!first.keys.length) lost.push('the first page of objects/ is empty');
      }
    } else {
      for (let sample = 0; sample < samples; sample++) {
        const read = next();
        record('get', (await timed(() => expectStatus('GET', `tenant-ids/${tenantId(read)}`, [200])))[0]);
        const deleted = next();
        const [deleteMs, keys] = await timed(() => removePrefix(tenantPrefix(deleted)));
        record('delete', deleteMs);
        if (keys.length !== 2) lost.push(`tenant ${deleted} lists ${keys.length} of 2 objects before deletion`);
        for (const key of tenantKeys(deleted).slice(1, 3)) await put(key);
      }
      let token, keys = 0;
      for (let page = 0; page < pages; page++) {
        const [pageMs, listing] = await timed(() => list('tenant-ids/', { token }));
        record('page', pageMs);
        keys += listing.keys.length;
        if (!listing.truncated) break;
        token = listing.token;
      }
      const expected = Math.min(pages * 1000, size + Math.floor(size / 10));
      if (keys < expected) lost.push(`the flat prefix listed ${keys} of ${expected} entries`);
    }
  } catch (error) {
    if (!(error instanceof Refused)) throw error;
    return { times: summaries(times), lost, refused: error.message };
  }
  return { times: summaries(times), lost };
}

const summaries = times => Object.fromEntries(Object.entries(times).map(([name, values]) => [name, summary(values)]));

async function main() {
  const [command, json] = process.argv.slice(2);
  const options = JSON.parse(json ?? '{}');
  credential = { accessKey: process.env.FILL_ACCESS_KEY, secretKey: process.env.FILL_SECRET_KEY };
  if (!credential.accessKey || !credential.secretKey) throw new Error('FILL_ACCESS_KEY and FILL_SECRET_KEY are required');
  const commands = { prepare, fill, probe };
  if (!commands[command]) throw new Error('usage: bucket-fill-client.mjs prepare|fill|probe JSON');
  process.stdout.write(JSON.stringify(await commands[command](options)) + '\n');
}

if (import.meta.url === pathToFileURL(process.argv[1]).href) await main();
