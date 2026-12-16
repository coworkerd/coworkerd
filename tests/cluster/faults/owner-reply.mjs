import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer, request } from 'node:http';
import { text } from 'node:stream/consumers';

// Forward one numbered request. Only the proxy sees the complete server
// response. The caller records the socket outcome independently.
export async function loseReply(b, step, row, write, check) {
  const gate = b.hold(step);
  const failed = Promise.withResolvers();
  const relay = createServer(async (incoming, outgoing) => {
    try {
      const received = JSON.parse(await text(incoming));
      assert.deepEqual(received, row);
      await b.afterWrite(step, () => write(received));
    } catch (error) {
      failed.reject(error);
    } finally {
      outgoing.destroy();
    }
  });
  relay.listen(0, '127.0.0.1');
  try {
    await once(relay, 'listening');
    const outcome = new Promise(resolve => {
      const client = request({ hostname: '127.0.0.1', port: relay.address().port,
        method: 'POST', agent: false, signal: b.signal }, reply => {
        reply.resume();
        resolve(reply.statusCode);
      });
      client.on('error', error => resolve(error.code));
      client.end(JSON.stringify(row));
    }).then(result => {
      assert.equal(result, 'ECONNRESET', 'expected a lost reply');
      b.clientResult(b.step(step.node, 'write', row.id, step.attempt),
        { database: 0, ...row, outcome: 'uncertain', error: result });
    });
    // A transport failure before the hold must fail promptly, including
    // when the request never reached the proxy.
    const receipt = await Promise.race([gate.reached, failed.promise, outcome]);
    assert.ok(receipt, 'premature disconnect');
    await gate.stop();
    check(receipt);
    gate.release();
    await outcome;
    await gate.restore();
  } finally {
    relay.close();
    relay.closeAllConnections();
  }
}
