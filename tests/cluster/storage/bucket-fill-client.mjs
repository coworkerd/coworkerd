// The S3 side of tests/cluster/bucket-fill.mjs. It runs in a container on the store's network, writes the names
// of the 0.7 bucket format (docs/durable-data-format.md and docs/bucket-format.md) and times single requests.
import { createHash } from 'node:crypto';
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
// The five named entities and numeric character references, decimal and hexadecimal.
const unescapeXml = text => text.replace(/&(?:(lt|gt|quot|apos|amp)|#(\d+)|#[xX]([0-9a-fA-F]+));/g,
  (_, name, decimal, hex) => name ? entities[name] : String.fromCodePoint(decimal ? Number(decimal) : parseInt(hex, 16)));

export function parseListing(text) {
  const keys = [...text.matchAll(/<Key>([^<]*)<\/Key>/g)].map(match => unescapeXml(match[1]));
  const token = text.match(/<NextContinuationToken>([^<]*)<\/NextContinuationToken>/)?.[1];
  return { keys, truncated: /<IsTruncated>true<\/IsTruncated>/.test(text),
    token: token === undefined ? undefined : unescapeXml(token) };
}

// Each object's 300 bytes follow from its name, so a later read can check them.
export const bodyOf = key => Buffer.alloc(300, createHash('sha256').update(key).digest());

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

export class Refused extends Error {}

// One S3 request to the store on the client's network; the reply body is kept as bytes.
function s3(credential) {
  return (method, key, { query, payload = '', timeoutMs = 60_000 } = {}) => {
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
        response.on('end', () => resolve({ status: response.statusCode, body: Buffer.concat(chunks) }));
      });
      req.on('error', fail);
      req.end(payload);
    });
  };
}

const pause = ms => new Promise(resolve => setTimeout(resolve, ms));

// The fill and the timed requests over `send(method, key, options)`, which answers { status, body }. The tests
// pass a store kept in memory.
export function storeClient(send, { sleep = pause, clock = Date.now } = {}) {
  const check = async (method, key, statuses, options) => {
    const response = await send(method, key, options);
    if (!statuses.includes(response.status)) {
      const code = response.body.toString().match(/<Code>([^<]{1,64})<\/Code>/)?.[1];
      throw new Refused(`${method} ${key || 'bucket'}: HTTP ${response.status}${code ? ' ' + code : ''}`);
    }
    return response;
  };
  const put = key => check('PUT', key, [200], { payload: bodyOf(key) });
  const remove = key => check('DELETE', key, [200, 204]);
  const listPage = async (prefix, token) => {
    const query = { 'list-type': '2', 'max-keys': '1000', prefix };
    if (token !== undefined) query['continuation-token'] = token;
    return parseListing((await check('GET', '', [200], { query })).body.toString());
  };
  // The rest of a listing after `page`, following continuation tokens across short and empty pages. A repeated
  // token, a truncated page without one, or names out of byte order are store failures (section 12 of
  // docs/durable-data-format.md); the scan stops there and says so.
  const scan = async (prefix, page, seen = new Set()) => {
    const keys = [];
    for (;;) {
      keys.push(...page.keys);
      if (!page.truncated) break;
      if (page.token === undefined) return { keys, wrong: `the listing of ${prefix} stopped without a token` };
      if (seen.has(page.token)) return { keys, wrong: `the listing of ${prefix} repeated a continuation token` };
      seen.add(page.token);
      page = await listPage(prefix, page.token);
    }
    if (keys.some((key, index) => index && key <= keys[index - 1])) {
      return { keys, wrong: `the listing of ${prefix} is not in byte order` };
    }
    return { keys };
  };
  const listAll = async prefix => scan(prefix, await listPage(prefix));
  // Whether a listing named exactly the unit's names, once each.
  const mismatch = (listed, expected) => {
    const own = new Set(listed.filter(key => expected.includes(key))).size;
    return listed.length === expected.length && own === expected.length ? undefined
      : `lists ${listed.length} names, ${own} of its ${expected.length}`;
  };

  async function prepare() {
    const deadline = clock() + 180_000;
    for (;;) {
      try {
        const response = await send('PUT', '', { timeoutMs: 10_000 });
        if (response.status === 200 || /BucketAlreadyOwnedByYou/.test(response.body.toString())) break;
        if (clock() > deadline) throw new Error(`bucket creation: HTTP ${response.status}`);
      } catch (error) {
        if (clock() > deadline) throw error;
      }
      await sleep(1000);
    }
    // The series counts every name under its prefixes, so it starts from an empty bucket.
    const { keys } = await listPage('');
    if (keys.length) throw new Error(`the bucket is not empty (it holds ${keys[0]}); use an empty data directory`);
    return { ready: true };
  }

  // Writes units [from, to) with `concurrency` requests in flight and starts no unit after `stopAt` (epoch
  // milliseconds). A write the store refuses with 429, 5xx or no reply is sent again up to five times, after
  // 0.25, 0.5, 1, 2 and 4 seconds; any other refusal, or the sixth, stops the fill. Units are taken in order,
  // so without a failure the complete units are [from, to of the result).
  async function fill({ series, layout, from, to, concurrency, stopAt = Infinity }) {
    const keysOf = unitKeys(series, layout);
    const start = performance.now();
    let next = from, objects = 0, completed = 0, incomplete = 0, partialObjects = 0, retries = 0, firstRetry, failure;
    let lastReport = start, timeUp = false;
    const write = async (unit, key) => {
      for (let attempt = 1; ; attempt++) {
        try {
          return await put(key);
        } catch (error) {
          if (!(error instanceof Refused)) throw error;
          if (attempt === 6 || / HTTP 4(?!29)/.test(error.message)) {
            failure ??= { unit, error: error.message, attempts: attempt };
            throw error;
          }
          retries++;
          firstRetry ??= error.message;
          await sleep(250 * 2 ** (attempt - 1));
        }
      }
    };
    const worker = async () => {
      while (!failure && next < to) {
        if (clock() >= stopAt) {
          timeUp = true;
          break;
        }
        const unit = next++;
        let written = 0;
        try {
          for (const key of keysOf(unit)) {
            await write(unit, key);
            written++;
            objects++;
          }
          completed++;
        } catch (error) {
          if (!(error instanceof Refused)) throw error;
          incomplete++;
          partialObjects += written;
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
    return { from, to: next, completed, incomplete, partialObjects, objects,
      seconds: (performance.now() - start) / 1000, retries, firstRetry, failure, timeUp };
  }

  // The timed requests are sent one at a time, after the fill, so each sample is the latency of one operation.
  // Each sample leaves the store with the names it had before. Answers that do not match what was written are
  // collected in `wrong`.
  async function probe({ series, layout, size, samples, pages }) {
    if (!(size >= 1)) throw new Error('probe needs at least one unit');
    const next = picker(size, size);
    const times = {};
    const wrong = [];
    const record = (name, ms) => (times[name] ??= []).push(ms);
    const note = result => result.wrong && wrong.push(result.wrong);
    // Deletes what the listing names, as ObjectStore::removeListed does, after checking it is the unit's names.
    const removeUnit = async (label, prefix, expected) => {
      const [deleteMs, listing] = await timed(async () => {
        const result = await listAll(prefix);
        for (const key of result.keys) await remove(key);
        return result;
      });
      note(listing);
      const before = mismatch(listing.keys, expected);
      if (before) wrong.push(`${label} ${before} before deletion`);
      const left = await listAll(prefix);
      if (left.keys.length) wrong.push(`${label} still lists ${left.keys.length} names after deletion`);
      for (const key of expected) await put(key);
      return deleteMs;
    };
    try {
      if (series === 'databases') {
        for (let sample = 0; sample < samples; sample++) {
          // One more database, which is deleted again untimed so that the size stays as reported.
          const added = size + sample;
          const fresh = databaseKeys(added, layout);
          const before = await listAll(databasePrefix(added));
          if (before.keys.length) wrong.push(`database ${added} lists ${before.keys.length} names before its creation`);
          record('create', (await timed(async () => { for (const key of fresh) await put(key); }))[0]);
          const created = await listAll(databasePrefix(added));
          note(created);
          const unlike = mismatch(created.keys, fresh);
          if (unlike) wrong.push(`database ${added} ${unlike} after its creation`);
          for (const key of fresh) await remove(key);

          // The first page is timed; the rest of the listing, if any, is read untimed and checked.
          const listed = next();
          const [listMs, page] = await timed(() => listPage(databasePrefix(listed)));
          record('list', listMs);
          const all = await scan(databasePrefix(listed), page);
          note(all);
          const differs = mismatch(all.keys, databaseKeys(listed, layout));
          if (differs) wrong.push(`database ${listed} ${differs}`);

          const deleted = next();
          record('delete', await removeUnit(`database ${deleted}`, databasePrefix(deleted), databaseKeys(deleted, layout)));

          const [pageMs, first] = await timed(() => listPage(objectsPrefix));
          record('objectsPage', pageMs);
          if (!first.keys.length && !first.truncated) wrong.push('the first page of objects/ ends an empty listing');
        }
      } else {
        for (let sample = 0; sample < samples; sample++) {
          const read = next();
          const key = tenantKeys(read)[0];
          const [getMs, response] = await timed(() => check('GET', key, [200]));
          record('get', getMs);
          if (!response.body.equals(bodyOf(key))) wrong.push(`${key} read back ${response.body.length} other bytes`);
          const deleted = next();
          record('delete', await removeUnit(`tenant ${deleted}`, tenantPrefix(deleted), tenantKeys(deleted).slice(1, 3)));
        }
        // Up to `pages` pages of the flat prefix; only pages of exactly 1,000 names are samples of the step.
        const seen = new Set();
        let token, listedKeys = 0, ended = false, previous;
        for (let page = 0; page < pages; page++) {
          const [pageMs, listing] = await timed(() => listPage('tenant-ids/', token));
          if (listing.keys.length === 1000) record('page', pageMs);
          listedKeys += listing.keys.length;
          if (listing.keys.some((name, index) => name <= (index ? listing.keys[index - 1] : previous ?? ''))) {
            wrong.push('the listing of tenant-ids/ is not in byte order');
            break;
          }
          previous = listing.keys.at(-1) ?? previous;
          if (!listing.truncated) {
            ended = true;
            break;
          }
          if (listing.token === undefined || seen.has(listing.token)) {
            wrong.push(`the listing of tenant-ids/ ${listing.token === undefined ? 'stopped without a token'
              : 'repeated a continuation token'}`);
            break;
          }
          seen.add(listing.token);
          token = listing.token;
        }
        // Whether names are missing is known only from a listing that reached its end.
        const expected = size + Math.floor(size / 10);
        if (ended && listedKeys !== expected) wrong.push(`the flat prefix listed ${listedKeys} of ${expected} names`);
      }
    } catch (error) {
      if (!(error instanceof Refused)) throw error;
      return { times: summaries(times), wrong, refused: error.message };
    }
    return { times: summaries(times), wrong };
  }

  return { prepare, fill, probe };
}

async function timed(action) {
  const start = performance.now();
  const result = await action();
  return [performance.now() - start, result];
}

const summaries = times => Object.fromEntries(Object.entries(times).map(([name, values]) => [name, summary(values)]));

async function main() {
  const [command, json] = process.argv.slice(2);
  const options = JSON.parse(json ?? '{}');
  const credential = { accessKey: process.env.FILL_ACCESS_KEY, secretKey: process.env.FILL_SECRET_KEY };
  if (!credential.accessKey || !credential.secretKey) throw new Error('FILL_ACCESS_KEY and FILL_SECRET_KEY are required');
  const client = storeClient(s3(credential));
  if (!['prepare', 'fill', 'probe'].includes(command)) throw new Error('usage: bucket-fill-client.mjs prepare|fill|probe JSON');
  process.stdout.write(JSON.stringify(await client[command](options)) + '\n');
}

if (import.meta.url === pathToFileURL(process.argv[1]).href) await main();
