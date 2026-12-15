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

// A step's result is the median of its samples; the stop rule compares medians. A step without samples has n 0.
export function summary(samples) {
  const sorted = [...samples].sort((a, b) => a - b);
  if (!sorted.length) return { n: 0 };
  const middle = sorted.length >> 1;
  const median = sorted.length % 2 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
  return { n: sorted.length, median, max: sorted.at(-1) };
}

// A refusal of the store. `answered` is false when no HTTP reply came: the store may still apply such a request.
export class Refused extends Error {
  constructor(message, { answered = true } = {}) {
    super(message);
    this.answered = answered;
  }
}

class TimeUp extends Error {}

// One S3 request to the store on the client's network; the reply body is kept as bytes.
function s3(credential) {
  return (method, key, { query, payload = '', timeoutMs = 60_000 } = {}) => {
    const shape = requestShape('storage', method, key, { credential, query, body: payload });
    return new Promise((resolve, reject) => {
      const fail = error => reject(new Refused(`${method} ${key || 'bucket'}: ${error.name === 'AbortError'
        ? `no reply in ${timeoutMs / 1000} s` : error.code || error.message}`, { answered: false }));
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
// pass a store kept in memory. `clock` gives the time for the deadline, `timer` the milliseconds for samples.
export function storeClient(send, { sleep = pause, clock = Date.now, timer = () => performance.now() } = {}) {
  const timed = async action => {
    const start = timer();
    const result = await action();
    return [timer() - start, result];
  };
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
  // Sends a request up to six times: a refusal with 429, 5xx or no reply is sent again after 0.25, 0.5, 1, 2 and
  // 4 seconds; any other refusal, or the sixth, is final. `before(attempt, previous)` runs before each attempt,
  // with the refusal that made it a retry, and `refused(error, attempt, final)` after each refusal.
  const retrying = async (send, { before = () => {}, refused = () => {} } = {}) => {
    let previous;
    for (let attempt = 1; ; attempt++) {
      before(attempt, previous);
      try {
        return await send();
      } catch (error) {
        if (!(error instanceof Refused)) throw error;
        const final = attempt === 6 || / HTTP 4(?!29)/.test(error.message);
        refused(error, attempt, final);
        if (final) throw error;
        previous = error;
        await sleep(250 * 2 ** (attempt - 1));
      }
    }
  };
  // The page after the truncated `page`. A truncated page without a token and a repeated token are store failures
  // (section 12 of docs/durable-data-format.md); the listing cannot go on, and `wrong` says why.
  const follow = async (prefix, page, seen) => {
    const name = prefix || 'the bucket';
    if (page.token === undefined) return { wrong: `the listing of ${name} stopped without a token` };
    if (seen.has(page.token)) return { wrong: `the listing of ${name} repeated a continuation token` };
    seen.add(page.token);
    return { page: await listPage(prefix, page.token) };
  };
  // The rest of a listing after `page`, across short and empty pages. Names out of byte order are also a store
  // failure.
  const scan = async (prefix, page, seen = new Set()) => {
    const keys = [];
    for (;;) {
      keys.push(...page.keys);
      if (!page.truncated) break;
      const next = await follow(prefix, page, seen);
      if (next.wrong) return { keys, wrong: next.wrong };
      page = next.page;
    }
    if (keys.some((key, index) => index && key <= keys[index - 1])) {
      return { keys, wrong: `the listing of ${prefix} is not in byte order` };
    }
    return { keys };
  };
  const listAll = async prefix => scan(prefix, await listPage(prefix));
  // The first name under a prefix, or none when the listing ends first; empty pages may come before it.
  const firstName = async prefix => {
    const seen = new Set();
    let page = await listPage(prefix);
    while (!page.keys.length && page.truncated) {
      const next = await follow(prefix, page, seen);
      if (next.wrong) return next;
      page = next.page;
    }
    return { key: page.keys[0] };
  };
  // Whether a listing named exactly the unit's names, once each.
  const mismatch = (listed, expected) => {
    const own = new Set(listed.filter(key => expected.includes(key))).size;
    return listed.length === expected.length && own === expected.length ? undefined
      : `lists ${listed.length} names, ${own} of its ${expected.length}`;
  };
  // Writes or deletes again the names of a change that a refusal interrupted, each with the retries of `retrying`,
  // and says whether that worked. A name whose own request in the change got no reply (`noReply`) is reported as
  // uncertain, not as written or deleted again: that request can still arrive after the cleanup's.
  const redo = async ({ label, method, keys }, noReply) => {
    let failed = 0, first;
    const uncertain = [];
    for (const key of keys) {
      try {
        await retrying(() => method === 'PUT' ? put(key) : remove(key));
        if (noReply.has(key)) uncertain.push(key);
      } catch (error) {
        if (!(error instanceof Refused)) throw error;
        failed++;
        first ??= error.message;
      }
    }
    const done = method === 'PUT' ? 'written again' : 'deleted again';
    const outcome = failed ? `${label} not ${done}: ${failed} of ${keys.length} requests refused (${first})`
      : `${label} ${done}${uncertain.length ? ` except ${uncertain.length} of ${keys.length} names` : ''}`;
    return uncertain.length ? `${outcome}; uncertain: ${uncertain.join(', ')}, as a ` +
      `${method === 'PUT' ? 'DELETE' : 'PUT'} of the probe that got no reply can still arrive` : outcome;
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
    // The series counts every name under its prefixes, so it starts from an empty bucket. An empty first page
    // does not show that: the listing is followed to its first name or its end.
    const first = await firstName('');
    if (first.wrong) throw new Error(`the bucket cannot be listed: ${first.wrong}`);
    if (first.key !== undefined) {
      throw new Error(`the bucket is not empty (it holds ${first.key}); use an empty data directory`);
    }
    return { ready: true };
  }

  // Writes units [from, to) with `concurrency` requests in flight, each write with the retries of `retrying`; a
  // final refusal stops the fill. No request starts at or after `stopAt` (epoch milliseconds), also not within a
  // unit or as a retry; a unit cut short is incomplete, and a fill that ends at or after `stopAt` reports `timeUp`.
  // Units are taken in order, so when none is incomplete the complete units are [from, to of the result).
  // `unanswered` lists the writes that got no reply as [unit, index of the name in the unit]: the store may still
  // apply such a request later.
  async function fill({ series, layout, from, to, concurrency, stopAt = Infinity }) {
    const keysOf = unitKeys(series, layout);
    const start = timer();
    let next = from, objects = 0, completed = 0, incomplete = 0, partialObjects = 0, retries = 0, firstRetry, failure;
    let lastReport = start, timeUp = false;
    const unanswered = [];
    const write = (unit, index, key) => {
      let lost = false;
      return retrying(() => put(key), {
        before: (attempt, previous) => {
          if (clock() >= stopAt) throw new TimeUp();
          if (previous) {
            retries++;
            firstRetry ??= previous.message;
          }
        },
        refused: (error, attempts, final) => {
          if (!error.answered && !lost) {
            lost = true;
            unanswered.push([unit, index]);
          }
          if (final) failure ??= { unit, error: error.message, attempts };
        },
      });
    };
    const worker = async () => {
      while (!failure && !timeUp && next < to) {
        if (clock() >= stopAt) {
          timeUp = true;
          break;
        }
        const unit = next++;
        let written = 0;
        try {
          for (const [index, key] of keysOf(unit).entries()) {
            await write(unit, index, key);
            written++;
            objects++;
          }
          completed++;
        } catch (error) {
          if (error instanceof TimeUp) timeUp = true;
          else if (!(error instanceof Refused)) throw error;
          incomplete++;
          partialObjects += written;
        }
        const now = timer();
        if (now - lastReport > 30_000) {
          lastReport = now;
          process.stderr.write(`[bucket-fill] ${next - from}/${to - from} units, ` +
            `${Math.round(objects / ((now - start) / 1000))} objects/s, ${retries} retries\n`);
        }
      }
    };
    await Promise.all(Array.from({ length: Math.min(concurrency, to - from) }, worker));
    // The writes of the last unit can end after the deadline, with no unit left to check it before.
    if (clock() >= stopAt) timeUp = true;
    return { from, to: next, completed, incomplete, partialObjects, objects,
      seconds: (timer() - start) / 1000, retries, firstRetry, failure, timeUp,
      unanswered: unanswered.sort((a, b) => a[0] - b[0] || a[1] - b[1]) };
  }

  // The timed requests are sent one at a time, after the fill, so each sample is the latency of one operation.
  // Each sample leaves the store with the names it had. A unit whose names are not the ones the series wrote is
  // left alone and ends the probe. Answers that do not match what was written are collected in `wrong`; a name
  // that a fill write without a reply can explain (`unanswered`: those writes as the fill reports them, or true
  // for any name) in `uncertain`. After a refusal, `cleanup` says whether the change in progress could be undone.
  // No sample and no page of the flat prefix starts at or after `stopAt`; a sample in progress ends, so that the
  // store keeps the names it had, and `timeUp` says the probe was cut short.
  async function probe({ series, layout, size, samples, pages, unanswered = [], stopAt = Infinity }) {
    if (!(size >= 1)) throw new Error('probe needs at least one unit');
    const next = picker(size, size);
    const keysOf = unitKeys(series, layout);
    const steps = series === 'databases' ? ['create', 'list', 'delete', 'objectsPage'] : ['get', 'delete', 'page'];
    const times = Object.fromEntries(steps.map(name => [name, []]));
    const wrong = [], uncertain = [];
    const lateNames = new Set(unanswered === true ? [] : unanswered.map(([unit, index]) => keysOf(unit)[index]));
    const note = result => result.wrong && wrong.push(result.wrong);
    const done = extra => ({ times: summaries(times), wrong, uncertain, ...extra });
    // The names to write or delete again if a refusal interrupts the change in progress, and those of its requests
    // that got no reply: such a request can still arrive, also after the cleanup's request for the same name.
    let undo;
    const noReply = new Set();
    const changing = async (request, key) => {
      try {
        return await request(key);
      } catch (error) {
        if (error instanceof Refused && !error.answered) noReply.add(key);
        throw error;
      }
    };
    // A refusal within a timed step is one of a timed request; any other is one of the checks around them.
    const measure = async action => {
      try {
        return await timed(action);
      } catch (error) {
        if (error instanceof Refused) error.timed = true;
        throw error;
      }
    };
    // Deletes a unit as ObjectStore::removeListed does, by listing its prefix and deleting each name, once the
    // listing shows exactly the unit's names: unknown names are never deleted (sections 1 and 5 of
    // docs/durable-data-format.md). Then writes the unit again. False when the unit was left alone.
    const removeUnit = async (label, prefix, expected) => {
      let listing;
      const [deleteMs, deleted] = await measure(async () => {
        listing = await listAll(prefix);
        if (listing.wrong || mismatch(listing.keys, expected)) return false;
        undo = { label, method: 'PUT', keys: expected };
        for (const key of listing.keys) await changing(remove, key);
        return true;
      });
      if (!deleted) {
        wrong.push(listing.wrong ??
          `${label} ${mismatch(listing.keys, expected)} before its deletion and is left alone`);
        return false;
      }
      times.delete.push(deleteMs);
      const left = await listAll(prefix);
      note(left);
      // A fill write that got no reply can still arrive after the deletion; its name is then back by right.
      const late = left.keys.filter(key => expected.includes(key) && (unanswered === true || lateNames.has(key)));
      if (late.length) {
        uncertain.push(`${label} lists ${late.length} of its names again after its deletion, each written by a fill ` +
          'request that got no reply');
      }
      if (left.keys.length > late.length) {
        wrong.push(`${label} still lists ${left.keys.length - late.length} names after its deletion`);
      }
      for (const key of expected) await put(key);
      undo = undefined;
      return true;
    };
    try {
      if (series === 'databases') {
        for (let sample = 0; sample < samples; sample++) {
          if (clock() >= stopAt) return done({ timeUp: true });
          // One more database, which is deleted again untimed so that the size stays as reported. Its prefix must
          // be empty: names there are not the series' to overwrite or delete.
          const added = size + sample;
          const prefix = databasePrefix(added);
          const fresh = databaseKeys(added, layout);
          const before = await firstName(prefix);
          if (before.wrong || before.key !== undefined) {
            wrong.push(before.wrong ?? `database ${added} lists ${before.key} before its creation and is left alone`);
            return done();
          }
          undo = { label: `database ${added}`, method: 'DELETE', keys: fresh };
          times.create.push((await measure(async () => { for (const key of fresh) await changing(put, key); }))[0]);
          const created = await listAll(prefix);
          note(created);
          const unlike = mismatch(created.keys, fresh);
          if (unlike) wrong.push(`database ${added} ${unlike} after its creation`);
          for (const key of fresh) await remove(key);
          const after = await firstName(prefix);
          note(after);
          if (after.key !== undefined) wrong.push(`database ${added} lists ${after.key} after its deletion`);
          undo = undefined;

          // The first page is timed; the rest of the listing, if any, is read untimed and checked.
          const listed = next();
          const [listMs, page] = await measure(() => listPage(databasePrefix(listed)));
          times.list.push(listMs);
          const all = await scan(databasePrefix(listed), page);
          note(all);
          const differs = mismatch(all.keys, databaseKeys(listed, layout));
          if (differs) wrong.push(`database ${listed} ${differs}`);

          const deleted = next();
          const removed = await removeUnit(`database ${deleted}`, databasePrefix(deleted),
            databaseKeys(deleted, layout));
          if (!removed) return done();

          const [pageMs, first] = await measure(() => listPage(objectsPrefix));
          times.objectsPage.push(pageMs);
          if (!first.keys.length && !first.truncated) wrong.push('the first page of objects/ ends an empty listing');
        }
      } else {
        for (let sample = 0; sample < samples; sample++) {
          if (clock() >= stopAt) return done({ timeUp: true });
          const read = next();
          const key = tenantKeys(read)[0];
          const [getMs, response] = await measure(() => check('GET', key, [200]));
          times.get.push(getMs);
          if (!response.body.equals(bodyOf(key))) wrong.push(`${key} read back ${response.body.length} other bytes`);
          const deleted = next();
          if (!await removeUnit(`tenant ${deleted}`, tenantPrefix(deleted), tenantKeys(deleted).slice(1, 3))) {
            return done();
          }
        }
        // Up to `pages` pages of the flat prefix, a limit of its own; only pages of exactly 1,000 names are
        // samples of the step.
        const seen = new Set();
        let token, listedKeys = 0, ended = false, previous;
        for (let page = 0; page < pages; page++) {
          if (clock() >= stopAt) return done({ timeUp: true });
          const [pageMs, listing] = await measure(() => listPage('tenant-ids/', token));
          if (listing.keys.length === 1000) times.page.push(pageMs);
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
      return done({ refused: { error: error.message, timed: Boolean(error.timed) },
        cleanup: undo && await redo(undo, noReply) });
    }
    return done();
  }

  return { prepare, fill, probe };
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
