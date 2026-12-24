import { createHash } from 'node:crypto';
import { request } from 'node:http';
import { buffer } from 'node:stream/consumers';

// I3: omit the exact key from a real LIST. Leave the store, GET responses,
// adjacent entries and opaque continuation tokens unchanged.
function omitEnd(xml, key) {
  let removed = 0;
  const page = xml.replace(/<Contents>.*?<\/Contents>/gs, entry => {
    const name = entry.match(/<Key>([^<]*)<\/Key>/)?.[1];
    if (!name || decodeURIComponent(name) !== key) return entry;
    ++removed;
    return '';
  });
  if (!removed) return null;
  return page.replace(/<KeyCount>(\d+)<\/KeyCount>/, (_, count) =>
    '<KeyCount>' + (Number(count) - removed) + '</KeyCount>');
}

// Only the first PUT to an armed key triggers a fault. Retain the
// original signed request in memory, never in the trace. Independent GETs
// still reach the store while the first create is waiting for a retry.
export function ownershipRelay(storage) {
  const plans = new Map();
  const blocked = new Map();
  const pending = new Map();
  let hidden, repaired, deletionKey, replay, listing;
  const events = [];
  let seq = 0, overflow = false;
  function control(req, res) {
    if (req.method === 'POST') {
      const { searchParams } = new URL(req.url, 'http://localhost');
      const key = searchParams.get('key'), fault = searchParams.get('fault');
      if (fault === 'hold-list' && !listing &&
          /^do\/[0-9a-f]{64}\/objects\/[0-9a-f]{64}\/[0-9a-f]{8}\/$/.test(key)) {
        listing = { key, ...Promise.withResolvers() };
        return res.writeHead(204).end();
      }
      if (fault === 'release-list' && listing?.key === key) {
        listing.resolve();
        listing = undefined;
        return res.writeHead(204).end();
      }
      const term = /^do\/[0-9a-f]{64}\/shards\/\d+\/terms\/[0-9a-f]{8}(\.end)?$/.test(key);
      const facet = /^do\/[0-9a-f]{64}\/objects\/[0-9a-f]{64}\/facets\/[0-9a-f]{8}\.deleted$/.test(key);
      if (plans.has(key) || !(term || (facet && ['landed', 'resume'].includes(fault)))) {
        return res.writeHead(400).end();
      }
      const held = pending.get(key);
      if (held && ['deliver', 'retry', 'race'].includes(fault)) {
        // The client has already lost its reply. Delivery is independent
        // of its retries, connection and even the lifetime of the daemon.
        if (fault === 'retry') held.retry = true;
        else if (fault === 'race') held.first = true;
        else {
          pending.delete(key);
          held.deliver().then(() => res.writeHead(204).end(), () => res.writeHead(502).end());
          return;
        }
      } else if (fault === 'resume' && blocked.has(key)) {
        for (const response of blocked.get(key)) response.destroy();
        blocked.delete(key);
      } else if (blocked.has(key)) return res.writeHead(400).end();
      else if (fault === 'repair' && key.endsWith('.end') && !repaired && searchParams.has('body')) {
        repaired = { key, body: searchParams.get('body') };
      } else if (fault === 'restore' && key === repaired?.key) repaired = undefined;
      else if (fault === 'omit' && key.endsWith('.end') && !hidden) hidden = key;
      else if (fault === 'restore' && key === hidden) hidden = undefined;
      else if (fault === 'dispatch' && key === replay?.key) {
        replay.release();
        replay = undefined;
      } else if (fault === 'withdraw' && !replay && !key.endsWith('.end')) {
        const namespaceId = key.split('/')[1];
        deletionKey = 'namespaces/' + namespaceId + '.deleted';
        plans.set(key, { fault });
      } else if (['lost', 'late', 'landed', 'absent', 'defer'].includes(fault)) plans.set(key, { fault });
      else return res.writeHead(400).end();
      return res.writeHead(204).end();
    }
    res.end(JSON.stringify({ events, overflow, seq }));
  }

  function listener(node) {
    return async (incoming, outgoing) => {
      const { headers, method, url } = incoming;
      const [path, query] = url.split('?', 2);
      const params = new URLSearchParams(query);
      const key = params.get('prefix') ?? decodeURIComponent(path.replace(/^\/coworkerd\//, ''));
      const event = { node, method: params.has('list-type') ? 'LIST' : method, key, start: ++seq };
      const keep = key.startsWith('do/') || key === deletionKey;
      if (keep && event.method === 'LIST' && params.has('start-after')) {
        event.after = params.get('start-after');
      }
      if (keep) {
        if (events.length < 4096) events.push(event);
        else overflow = true;
      }
      function digest(stream) {
        const hash = createHash('sha256');
        stream.on('data', part => hash.update(part));
        stream.on('end', () => { event.digest = hash.digest('hex'); });
      }
      function forward(bytes, drop) {
        return new Promise((resolve, reject) => {
          const upstream = request({ ...storage, method, path: url, headers }, reply => {
            event.status = reply.statusCode;
            if (repaired?.key === key && event.method === 'GET' && reply.statusCode === 200) {
              // E4: simulate repair only on read, without overwriting the invalid mark.
              reply.resume();
              event.repaired = repaired.body;
              event.end = ++seq;
              outgoing.writeHead(200, { 'content-type': 'application/json' }).end(repaired.body);
              resolve();
              return;
            }
            if (hidden && event.method === 'LIST' && hidden.startsWith(key) && reply.statusCode === 200) {
              const omit = hidden;
              buffer(reply).then(bytes => {
                const changed = omitEnd(bytes.toString(), omit);
                if (changed !== null) event.omitted = omit;
                event.end = ++seq;
                outgoing.writeHead(200, { 'content-type': 'application/xml' });
                outgoing.end(changed ?? bytes);
                resolve();
              }).catch(reject);
              return;
            }
            if (keep && method === 'GET') digest(reply);
            reply.on('error', reject);
            reply.on('end', () => {
              event.end = ++seq;
              if (drop === 'hold') event.held = ++seq;
              else if (drop && !event.lost) {
                event.lost = ++seq;
                outgoing.destroy();
              }
              resolve();
            });
            if (drop) reply.resume();
            else {
              outgoing.writeHead(reply.statusCode, reply.headers);
              reply.pipe(outgoing);
            }
          });
          upstream.on('error', reject);
          if (bytes) upstream.end(bytes);
          else incoming.pipe(upstream);
        });
      }

      try {
        if (event.method === 'LIST' && listing?.key === key) {
          event.held = ++seq;
          await listing.promise;
          if (outgoing.destroyed) return;
        }
        // R1: until the fixture has stopped the old daemon, no reply,
        // including one to a timeout retry, may resolve its receipt.
        if (blocked.has(key)) {
          incoming.resume();
          blocked.get(key).push(outgoing);
          event.blocked = true;
          return;
        }
        if (replay?.key === key && method === 'PUT') {
          incoming.resume();
          event.retry = true;
          outgoing.destroy();
          return;
        }
        const plan = method === 'PUT' && plans.get(key);
        if (keep && method === 'PUT') event.conditional = headers['if-none-match'] === '*';
        if (keep && method === 'PUT' && (plan?.fault === 'defer' || pending.has(key))) {
          const bytes = await buffer(incoming);
          event.digest = createHash('sha256').update(bytes).digest('hex');
          const held = pending.get(key);
          if (!held) {
            plans.delete(key);
            event.fault = 'defer';
            pending.set(key, { node, deliver: () => forward(bytes, true) });
          } else if (held.retry || held.node !== node) {
            event.competitor = ++seq;
            if (held.first) {
              pending.delete(key);
              await held.deliver();
            }
            await forward(bytes);
            return;
          }
          event.lost = ++seq;
          outgoing.destroy();
          return;
        }
        if (!plan) {
          if (keep && method === 'PUT') digest(incoming);
          await forward();
          return;
        }
        plans.delete(key);
        const stop = plan.fault === 'landed' || plan.fault === 'absent';
        if (stop) blocked.set(key, [outgoing]);
        const bytes = await buffer(incoming);
        event.digest = createHash('sha256').update(bytes).digest('hex');
        if (plan.fault === 'withdraw') {
          // T3: the real signed PUT is in flight. Let the permanent mark
          // win first, then deliver both the PUT and its actual reply.
          event.paused = ++seq;
          await new Promise(release => { replay = { key, release }; });
          event.resumed = ++seq;
          await forward(bytes);
        } else if (stop) {
          event.fault = plan.fault;
          if (plan.fault === 'landed') await forward(bytes, 'hold');
          else event.held = ++seq;
        } else if (plan.pending) {
          await plan.pending(); // Land the first create before dispatching its retry.
          await forward(bytes);
        } else {
          event.fault = plan.fault;
          if (plan.fault === 'late') {
            plans.set(key, { pending: () => forward(bytes, true) });
            event.lost = ++seq;
            outgoing.destroy();
          } else {
            await forward(bytes, true);
          }
        }
      } catch {
        event.failed = true;
        outgoing.destroy();
      }
    };
  }
  return { control, listener };
}
