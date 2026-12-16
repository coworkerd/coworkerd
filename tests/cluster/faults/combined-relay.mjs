import { createServer } from 'node:http';
import { fileURLToPath } from 'node:url';
import { keys, observer } from './first-smoke-relay.mjs';

// Hold exactly one create before it reaches storage. The deleting writer
// can compete for the same slot, commit, and remove it during the hold.
// Keep the signed request intact and record no headers or manifest bytes.
export function delayedCreate(host, port) {
  const { relay, snapshot } = observer();
  const api = relay('api', host, port);
  const arrival = Promise.withResolvers();
  const resume = Promise.withResolvers();
  let target, held = false, released = false;
  const proxy = createServer(async (req, res) => {
    if (target && !held && req.method === 'PUT' && req.url === '/coworkerd/' + target) {
      held = true;
      arrival.resolve({ key: target, conditional: req.headers['if-none-match'] === '*' });
      await resume.promise;
    }
    // Pass the original streams to the smoke observer. Its start sequence
    // is the forwarding order, independently of the earlier arrival.
    api.emit('request', req, res);
  });
  const control = createServer(async (req, res) => {
    const reply = value => res.end(JSON.stringify(value));
    const revision = /^\/arm\/([1-9][0-9]{0,19})$/.exec(req.url);
    if (revision && !target && !released) {
      target = keys.manifest(revision[1]);
      return reply({ key: target });
    }
    if (req.url === '/held' && target) return reply(await arrival.promise);
    if (req.url === '/release') {
      released = true;
      const { order } = snapshot();
      resume.resolve();
      arrival.resolve(null);
      return reply({ order, held });
    }
    if (req.url === '/trace') return reply(snapshot());
    res.writeHead(400).end();
  });
  return { proxy, control };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const operation = process.argv[2];
  if (operation) {
    const result = await fetch('http://127.0.0.1:8080/' + operation, { signal: AbortSignal.timeout(15000) });
    if (!result.ok) throw new Error('relay command failed ' + result.status);
    console.log(await result.text());
  } else {
    const { proxy, control } = delayedCreate('storage', 8333);
    proxy.listen(8334);
    control.listen(8080, '127.0.0.1');
  }
}
