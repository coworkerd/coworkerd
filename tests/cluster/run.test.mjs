import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mock, test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { main } from './run.mjs';
import { frameReservationCheck } from './websocket-maximum-message.mjs';

const prefix = 'websocket-maximum-message-';
const local = prefix + 'local';
const forwarded = prefix + 'forwarded';
const twoPeers = prefix + 'two-peers';
const homePeer = prefix + 'home-peer';

// One invocation of the suite executor starts one cluster. Keep the real
// registration, named selection and shard assignment in these tests.
async function projects(...args) {
  const starts = [];
  // Use one shard to exclude archive-only repetitions. Suppress the CLI
  // summary because this records selection without running live cases.
  const log = mock.method(console, 'log', () => {});
  try {
    await main(['kernel', ...(args.length ? args : ['--shard', '1/1'])], async selected => {
      starts.push(selected.map(([name]) => name));
      return 0;
    });
  } finally {
    log.mock.restore();
  }
  return starts;
}

test('maximum messages share only the two ingress-placement routes', async () => {
  const all = await projects();
  const routes = all.filter(names => names.some(name => name.startsWith(prefix)));
  assert.deepEqual(routes, [[local], [forwarded, twoPeers], [homePeer]]);
  for (const name of routes.flat()) assert.deepEqual(await projects(name), [[name]]);
  const index = all.findIndex(names => names.includes(forwarded)) + 1;
  assert.deepEqual(await projects('--shard', index + '/' + all.length), [[forwarded, twoPeers]]);
});

test('the shard count is bounded by project starts, including shared projects', async () => {
  const count = (await projects()).length;
  const list = n => spawnSync(process.execPath, [
    fileURLToPath(new URL('./run.mjs', import.meta.url)), '--list', '--shard', '1/' + n,
  ], { encoding: 'utf8' });
  const last = list(count);
  assert.equal(last.status, 0, last.stderr);
  assert.ok(last.stdout.trim());
  const tooMany = list(count + 1);
  assert.equal(tooMany.status, 2);
  assert.match(tooMany.stderr, /Usage:/);
});

test('a refusal in forwarded fails only forwarded on a shared cluster', async () => {
  const nodes = ['node-1', 'node-2', 'node-3'];
  const frames = new Map(nodes.map((node, i) =>
    [node, { limitBytes: 128 * 1024 * 1024, reservedBytes: 0, refused: i }]));
  const cluster = {
    nodes,
    async state(node) { return { webSockets: { parked: 0, homeFrames: frames.get(node) } }; },
  };
  const first = await frameReservationCheck(cluster);
  frames.get('node-2').refused++;
  await assert.rejects(first(), { code: 'ERR_ASSERTION', message: /node-2/ });
  const second = await frameReservationCheck(cluster);
  await second();
  frames.get('node-3').reservedBytes++;
  await assert.rejects(second(), { code: 'ERR_ASSERTION', message: /node-3/ });
});
