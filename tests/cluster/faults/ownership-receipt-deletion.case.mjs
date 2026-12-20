import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import { eventually, request } from '../cluster.mjs';
import { historyOf, readChains, termName } from './ownership-chain.mjs';
import receipts, { receipt, soleHolder } from './ownership-receipts.case.mjs';

// R1/T3: after SIGKILL the real route must replay the saved proposal through
// NamespaceDispatch. Let the replay land after the namespace mark, without
// sending a change hint. Only a fresh check can see the deletion.
async function run(cluster, barriers) {
  const { owner, crash, restart, command, snapshot, active } =
    await soleHolder(cluster, barriers, 'withdrawal');
  const stopped = await crash('absent');
  const { root, held } = stopped;
  const one = termName(root, 1);
  const mark = 'namespaces/' + root.namespaceId + '.deleted';
  const before = await snapshot();
  assert.ok(!before.entries.some(e => e.key === one), 'R1: first attempt landed');
  await command('arm', one, 'withdraw');
  await restart(stopped, [owner]);
  async function withdraw() {
    await eventually('T3: replay dispatched', async () => {
      const { events } = JSON.parse(await command('trace'));
      assert.ok(events.some(e => e.node === owner && e.key === one && e.paused));
    });
    try {
      await cluster.compose(['exec', '-T', 'deletion-store', 'node', '/deletion-store.mjs', 'mark', root.namespaceId]);
    } finally {
      await command('arm', one, 'dispatch');
    }
  }
  const [result] = await Promise.all([request(cluster.urls[owner], root.route, { timeout: 20000 }), withdraw()]);
  const after = await snapshot();
  const events = after.traffic.events.filter(e => e.node === owner && e.start > before.traffic.seq);
  const replay = events.find(e => e.key === one && e.method === 'PUT');
  assert.ok(replay?.conditional && replay.digest === held.digest, 'R1: replay changed the proposal');
  assert.ok(replay.start < replay.paused && replay.paused < replay.resumed && replay.resumed < replay.end &&
    replay.status === 200,
    'T3: the deletion must precede the successful create');
  const seen = (key, status, start, end) => events.some(e => e.method === 'GET' &&
    e.key === key && e.status === status && e.start > start && e.end < end);
  assert.ok(seen(one, 404, before.traffic.seq, replay.start), 'R1: no negative read before replay');
  assert.ok(seen(mark, 404, before.traffic.seq, replay.start), 'T3: no check before dispatch');
  assert.ok(seen(mark, 200, replay.end, Infinity), 'T3: no check after dispatch');
  assert.equal(result.status, 503, 'T3: late create granted service');

  // Drive the daemon's own departure inventory and reclamation. The fixture
  // never unlinks a file or fills in a successful reclaim response.
  await cluster.compose(['stop', '--timeout', '45', owner], { timeout: 70000 });
  await cluster.compose(['start', owner]);
  await cluster.refreshUrl(owner);
  await active(owner, [owner]);
  assert.equal(await receipt(cluster, owner, one), '', 'R1: deleted namespace kept its receipt');
  const final = await snapshot();
  const chain = historyOf(readChains(final.entries), root);
  assert.equal(chain.length, 1, 'T3: successor created in deleted namespace');
  assert.equal(chain[0].end, undefined, 'T3: ended a deleted namespace');
  assert.equal(final.entries.find(e => e.key === one)?.body, stopped.saved.slice(1),
    'R1: stored bytes differ from the old receipt');
}

export default {
  name: 'ownership-receipt-deletion',
  options: {
    ...receipts.options,
    composeOverlay: [receipts.options.composeOverlay, fileURLToPath(new URL('./deletion-store.yml', import.meta.url))],
  },
  run, timeoutMs: 180000,
};
