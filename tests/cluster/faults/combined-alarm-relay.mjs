import { createServer } from 'node:http';
import { fileURLToPath } from 'node:url';
import { observer } from './first-smoke-relay.mjs';

// Cold discovery revisits the bucket while the alarm is pending. Keep
// a bounded trace and preserve its sequence numbers across all traffic.
// Return only the mutations inspected by the native key reader.
export function alarmTrace(trace) {
  if (trace.overflow) return { overflow: true };
  const events = trace.events.filter(e => ['PUT', 'DELETE'].includes(e.method) &&
    (e.key.startsWith('do/') || e.key.startsWith('alarm-wake/')));
  return { order: trace.order, total: trace.events.length, events };
}

export function alarmRelay(host, port) {
  const { relay, snapshot } = observer(16384);
  const storage = client => relay(client, host, port);
  return {
    init: storage('init'), api: storage('api'), node: storage('node'),
    trial: relay('trial', 'node-1-peer', 8934),
    control: createServer((req, res) => res.end(JSON.stringify(alarmTrace(snapshot())))),
  };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const { init, api, node, trial, control } = alarmRelay('storage', 8333);
  init.listen(8333);
  api.listen(8334);
  node.listen(8335);
  trial.listen(8934);
  control.listen(8080, '127.0.0.1');
}
