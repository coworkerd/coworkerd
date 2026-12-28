// A store that can stop answering. It keeps taking requests, like a paused
// process: what arrives while it stands still reaches the real store after the
// release, even if the client has gone by then.
import { createServer, request } from 'node:http';
import { buffer } from 'node:stream/consumers';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';

export function frozenStore(storage) {
  const events = [];
  let answerAfterMs = 0;
  let frozen;   // { since, released: Promise, release }
  let trigger;  // { matches, reached }

  function freeze() {
    frozen ??= { since: Date.now(), ...Promise.withResolvers() };
    return frozen.since;
  }
  function release() {
    frozen?.resolve();
    frozen = undefined;
    return Date.now();
  }

  // The control plane is only watched: it keeps its answers.
  function listener(node, { watched = false } = {}) {
    const running = async () => { while (frozen && !watched) await frozen.promise; };
    return async (incoming, outgoing) => {
      const { method, url, headers } = incoming;
      const [path, query] = url.split('?', 2);
      const params = new URLSearchParams(query);
      const listing = params.has('list-type');
      const event = { node, method: listing ? 'LIST' : method, start: Date.now(),
        key: listing ? params.get('prefix') ?? '' : decodeURIComponent(path.replace(/^\/coworkerd\/?/, '')) };
      events.push(event);
      // The request that starts the standstill is the first one held.
      if (trigger?.matches(event)) {
        trigger.reached(freeze());
        trigger = undefined;
      }
      incoming.on('error', () => {});
      outgoing.on('error', () => {});
      try {
        const body = await buffer(incoming);
        await running();
        const { status, reply, bytes } = await new Promise((resolve, reject) => {
          request({ ...storage, method, path: url, headers }, reply => {
            buffer(reply).then(bytes => resolve({ status: reply.statusCode, reply, bytes }), reject);
          }).on('error', reject).end(body);
        });
        if (answerAfterMs && !watched) await delay(answerAfterMs);
        await running();
        event.status = status;
        event.end = Date.now();
        outgoing.writeHead(status, reply.headers).end(bytes);
      } catch {
        event.failed = true;
        outgoing.destroy();
      }
    };
  }

  // /freeze                                 stand still now
  // /freeze?node=node-1&method=LIST&key=^p  stand still when such a request arrives
  // /release, /delay?ms=n, /events?since=ms
  async function control(incoming, outgoing) {
    const { pathname, searchParams } = new URL(incoming.url, 'http://localhost');
    const answer = value => outgoing.end(JSON.stringify(value));
    if (pathname === '/freeze' && searchParams.has('key')) {
      const [node, method] = ['node', 'method'].map(name => searchParams.get(name));
      const key = new RegExp(searchParams.get('key'));
      const reached = new Promise(resolve => {
        trigger = { reached: resolve,
          matches: event => event.node === node && event.method === method && key.test(event.key) };
      });
      answer({ at: await reached });
    } else if (pathname === '/freeze') answer({ at: freeze() });
    else if (pathname === '/release') answer({ at: release() });
    else if (pathname === '/delay') {
      answerAfterMs = Number(searchParams.get('ms'));
      answer({ at: Date.now() });
    } else if (pathname === '/events') {
      const since = Number(searchParams.get('since') ?? 0);
      answer({ at: Date.now(), events: events.filter(event => event.start >= since) });
    } else outgoing.writeHead(404).end();
  }
  return { listener, control };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const store = frozenStore({ host: 'storage', port: 8333 });
  for (const index of [1, 2, 3]) createServer(store.listener('node-' + index)).listen(8334 + index);
  createServer(store.listener('apiserver', { watched: true })).listen(8338);
  createServer(store.control).listen(8765);
}
