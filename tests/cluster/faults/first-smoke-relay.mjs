import { createHash } from 'node:crypto';
import { createServer, request } from 'node:http';
import { text } from 'node:stream/consumers';
import { fileURLToPath } from 'node:url';

// The relay is mounted as a single file. Keep the fixture's bucket names
// together here, corresponding to common/state/keys.c++.
const number = value => value.padStart(10, '0');
export const keys = {
  feature: 'cluster/features/change-recovery',
  marker: 'cluster/bucket', system: 'tenant-ids/default', registration: 'tenant-ids/smoke',
  deleted: 'tenant-ids/smoke.deleted', changes: 'cluster/changes/',
  credential: id => 'credentials/smoke/' + id,
  manifests: 'tenants/smoke/manifest/',
  manifest: (revision, tenant = 'smoke') => 'tenants/' + tenant + '/manifest/' + number(revision),
  pending: fact => keys.changes + 'pending/' + fact,
  position: (writer, sequence) => keys.changes + writer + '/' + number(sequence),
  definitions: 'tenants/smoke/definitions/', packages: 'tenants/smoke/packages/', modules: 'tenants/smoke/modules/',
};
export const upload = '/v1/tenants/smoke/workers/hello/versions/v1?activate=true';
export const route = '/smoke/hello';

// URL.pathname folds literal dot segments, including %2E%2E. Split the raw
// request target before decoding. Always forward the original signed target.
function target(client, method, url) {
  if (client === 'upload' || client === 'ingress') return { method, key: url };
  const [path, query] = url.split('?', 2);
  if (client === 'trial') return { method, key: path };
  if (method === 'GET' && /^\/coworkerd\/?$/.test(path)) {
    const params = new URLSearchParams(query);
    const key = params.get('prefix') ?? '';
    return { method: 'LIST', key, ...(key === keys.manifests && { after: params.get('start-after') }) };
  }
  return { method, key: decodeURIComponent(path.replace(/^\/coworkerd\//, '')) };
}

// Inspect only the small records used as evidence. Never save the body,
// a request header, a credential, or the diagnostic text of a trial.
function inspect(stream, accept) {
  const chunks = [];
  let bytes = 0;
  stream.on('data', chunk => {
    bytes += chunk.length;
    if (bytes <= 1 << 20) chunks.push(chunk); // exchangeTrial's response limit
  });
  stream.on('end', () => {
    if (bytes <= 1 << 20) accept(Buffer.concat(chunks));
  });
}

// Inspect the number token before rounding can turn a different format
// into 2. Equivalent spellings such as 2.0 and 20e-1 still name version 2.
function exactFormat(name, value, context) {
  if (name !== 'format' || value !== 2) return value;
  const [mantissa, exponent = '0'] = context.source.toLowerCase().split('e');
  const [whole, fraction = ''] = mantissa.split('.');
  const digits = (whole + fraction).replace(/^0+/, '');
  return /^20*$/.test(digits) && Number(exponent) === fraction.length + 1 - digits.length ? 2 : null;
}

function decoded(bytes) {
  try { return JSON.parse(bytes.toString(), exactFormat); } catch { return null; }
}

// Hash the bytes on the wire. A range must itself cover the full object
// before it can confirm a create or a code load. Never keep the content.
function digest(stream, event) {
  const hash = createHash('sha256');
  let bytes = 0;
  stream.on('data', chunk => {
    bytes += chunk.length;
    hash.update(chunk);
  });
  stream.on('end', () => {
    if (stream.statusCode === 206 && stream.headers['content-range'] !== `bytes 0-${bytes - 1}/${bytes}`) return;
    event.digest = hash.digest('hex');
  });
}

function observeWrite(stream, event) {
  digest(stream, event);
  if (event.key === keys.marker) {
    // Check the setup writer's canonical bytes without recording the cluster id.
    inspect(stream, bytes => {
      event.sharedMarker = /^\{"format":2,"clusterId":"[0-9a-f]{32}"\}$/.test(bytes.toString());
    });
    return;
  }
  if (!event.key.startsWith(keys.changes) || event.key.startsWith(keys.changes + 'pending/')) return;
  inspect(stream, bytes => {
    const value = decoded(bytes);
    if (value?.format !== 2) return;
    // A single path-routed Worker claims no hostname and deletes no namespace.
    if (!Array.isArray(value.deletedNamespaces) || value.deletedNamespaces.length ||
        !Array.isArray(value.claimedHostnames) || value.claimedHostnames.length ||
        Object.keys(value.revisions ?? {}).length !== 1) return;
    const revision = value.revisions.smoke;
    if (typeof revision === 'string' && /^[1-9][0-9]{0,19}$/.test(revision)) event.revision = revision;
  });
}

function observeRead(response, event) {
  const { key, method, client } = event;
  if (method === 'GET' && [200, 206].includes(response.statusCode)) digest(response, event);
  if (response.statusCode === 404 && method === 'GET') {
    inspect(response, bytes => {
      // Accept a single direct Code in a complete S3 Error document.
      const xml = bytes.toString().trim().replace(/^<\?xml[^?]*\?>\s*/, '');
      const fields = /^<Error(?:\s+[^>]*)?>([^]*)<\/Error>$/.exec(xml)?.[1];
      if (!fields || !/^\s*(?:<([\w:-]+)>[^<]*<\/\1>\s*)+$/.test(fields)) return;
      const codes = fields.match(/<Code>[^<]*<\/Code>/g);
      if (codes?.length === 1 && codes[0] === '<Code>NoSuchKey</Code>') event.missing = true;
    });
  } else if (client === 'trial' && response.statusCode === 200) {
    inspect(response, bytes => {
      const verdict = decoded(bytes);
      if (verdict?.ok === true && verdict.nodeId === 'node-1' && verdict.workerId === 'smoke/hello' &&
          verdict.versionId === 'v1' && verdict.requestedRevision === '1' && verdict.viewRevision === '1' &&
          typeof verdict.definitionHash === 'string' && /^[0-9a-f]{64}$/.test(verdict.definitionHash)) {
        event.definition = verdict.definitionHash;
      }
    });
  } else if (method === 'GET' && key === keys.registration) {
    inspect(response, bytes => { event.registered = decoded(bytes)?.tenantId === 'smoke'; });
  } else if (method === 'GET' && key.startsWith(keys.manifests)) {
    inspect(response, bytes => {
      const value = decoded(bytes);
      event.active = value?.tenantId === 'smoke' && value.status === 'active' &&
        typeof value.revision === 'string' && keys.manifest(value.revision) === key;
    });
  } else if (method === 'LIST' && key.startsWith(keys.manifests)) {
    inspect(response, bytes => {
      const xml = bytes.toString();
      if (xml.includes('<IsTruncated>false</IsTruncated>')) {
        event.successors = xml.match(/<Key>/g)?.length ?? 0;
      }
    });
  }
}

export function observer(limit = 2048) {
  const events = [];
  let order = 0, overflow = false;
  function relay(client, host, port) {
    return createServer((incoming, outgoing) => {
      const { method, url, headers } = incoming;
      const event = { client, ...target(client, method, url), start: ++order };
      // Bound each target as well as the count, well inside the runner's
      // 4 MiB buffer even after adding fixed-size response evidence.
      if (events.length >= limit || Buffer.byteLength(JSON.stringify(event)) > 1024) overflow = true;
      if (!overflow) events.push(event);
      if (method === 'PUT' && client !== 'upload') {
        event.conditional = headers['if-none-match'] === '*';
        observeWrite(incoming, event);
      }
      function finish(status) {
        if (event.end) return;
        event.status = status;
        event.end = ++order;
      }
      function lost() {
        finish(0);
        outgoing.destroy();
      }
      const upstream = request({ host, port, method, path: url, headers }, response => {
        // An outer success is visible from its headers. Inner requests
        // count only once the complete response has arrived.
        if (client === 'upload' || client === 'ingress') finish(response.statusCode);
        else {
          observeRead(response, event);
          response.on('end', () => finish(response.statusCode));
        }
        response.on('error', lost);
        outgoing.writeHead(response.statusCode, response.headers);
        response.pipe(outgoing);
      });
      upstream.on('error', lost);
      outgoing.on('close', () => {
        if (!outgoing.writableFinished) upstream.destroy();
      });
      incoming.pipe(upstream);
    });
  }
  return { relay, snapshot: () => overflow ? { overflow } : { order, events } };
}

// Run the two observed clients inside the private relay. No published
// ports, no redirects or retries, and no token or archive on argv.
export function send(operation, port, env) {
  const body = operation === 'upload' ? Buffer.from(env.SMOKE_TAR, 'base64') : undefined;
  const headers = body ? {
    host: 'apiserver:8940', authorization: 'Bearer ' + env.COWCTL_TOKEN,
    'content-type': 'application/x-tar', 'content-length': body.length,
  } : { host: 'localhost' };
  return new Promise((resolve, reject) => {
    request({
      host: '127.0.0.1', port, method: body ? 'PUT' : 'GET', path: body ? upload : route,
      headers, agent: false, signal: AbortSignal.timeout(30_000),
    }, response => {
      text(response).then(text => resolve({ status: response.statusCode, text }), reject);
    }).on('error', reject).end(body);
  });
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const operation = process.argv[2];
  if (operation === 'read') {
    console.log(await (await fetch('http://127.0.0.1:8080')).text());
  } else if (operation === 'upload' || operation === 'ingress') {
    console.log(JSON.stringify(await send(operation, operation === 'upload' ? 8940 : 8930, process.env)));
  } else {
    const { relay, snapshot } = observer();
    relay('init', 'storage', 8333).listen(8333);
    relay('api', 'storage', 8333).listen(8334);
    relay('node', 'storage', 8333).listen(8335);
    relay('trial', 'node-1-peer', 8934).listen(8934);
    relay('upload', 'apiserver', 8940).listen(8940, '127.0.0.1');
    relay('ingress', 'node-1', 8930).listen(8930, '127.0.0.1');
    createServer((req, res) => res.end(JSON.stringify(snapshot()))).listen(8080, '127.0.0.1');
  }
}
