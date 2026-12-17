import { once } from 'node:events';
import { existsSync } from 'node:fs';
import { createConnection, createServer } from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';

relayPeers();

function relayPeers() {
  // Keep CONNECT and traffic to the holder flowing. A file pauses traffic
  // from that holder after the HTTP handshake. The store and its heartbeats
  // are on a different connection.
  for (const index of [1, 2, 3]) {
    createServer(client => {
      const upstream = createConnection(8934, `node-${index}-peer`);
      const hold = `/gates/node-${index}`;
      client.on('error', () => upstream.destroy());
      client.on('close', () => upstream.destroy());
      upstream.on('error', () => client.destroy());
      client.pipe(upstream);
      (async () => {
        let handshake = Buffer.alloc(0);
        for await (let bytes of upstream) {
          if (handshake) {
            handshake = Buffer.concat([handshake, bytes]);
            const end = handshake.indexOf('\r\n\r\n');
            if (end < 0) continue;
            client.write(handshake.subarray(0, end + 4));
            bytes = handshake.subarray(end + 4);
            handshake = null;
          }
          if (!bytes.length) continue;
          while (!client.destroyed && existsSync(hold)) await delay(20);
          if (client.destroyed) return;
          if (!client.write(bytes)) await once(client, 'drain');
        }
        client.end();
      })().catch(() => client.destroy());
    }).listen(18000 + index, '0.0.0.0');
  }
}
