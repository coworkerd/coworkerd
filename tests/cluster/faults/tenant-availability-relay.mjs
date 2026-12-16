import { createServer } from 'node:http';
import { observer } from './first-smoke-relay.mjs';

// Five confirmed publications, a restart and repeated polling exceed the
// smoke project's trace size. Keep the command output within the runner's
// buffer and reject either overflow instead of dropping relevant events.
const { relay, snapshot } = observer(32_768);
relay('api', 'storage', 8333).listen(8334);
relay('node', 'storage', 8333).listen(8335);

function relevant({ client, method, key }) {
  if (['PUT', 'POST', 'DELETE'].includes(method)) {
    return /^(tenants|tenant-ids|definitions|packages|modules|cluster\/changes)\//.test(key);
  }
  return client === 'node' && method === 'GET' && /(^|\/)(manifest|definitions|packages|modules)\//.test(key);
}

createServer((req, res) => {
  const { order, events } = snapshot();
  const selected = events?.filter(relevant);
  res.end(JSON.stringify(selected?.length <= 2048 ? { order, events: selected } : { overflow: true }));
}).listen(8080, '127.0.0.1');
