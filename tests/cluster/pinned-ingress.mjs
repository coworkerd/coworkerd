import assert from 'node:assert/strict';
import { Agent, request } from 'node:http';

// One actual TCP connection, including after an idle period. A reconnect must
// fail the fixture instead of silently choosing another SO_REUSEPORT owner.
export function pinnedIngress(base, loops) {
  const agent = new Agent({ keepAlive: true, maxSockets: 1, maxFreeSockets: 1 });
  let socket;
  let owner;
  return {
    get owner() { return owner; },
    close() { agent.destroy(); },
    request(path, { signal = AbortSignal.timeout(5000), headers } = {}) {
      return new Promise((resolve, reject) => {
        const req = request(new URL(path, base), { agent, signal, headers }, response => {
          const chunks = [];
          response.on('error', reject);
          response.on('data', chunk => chunks.push(chunk));
          response.on('end', () => {
            try {
              const header = response.headers['x-coworkerd-forwarding-loop'];
              if (loops) {
                const received = Number(header) + 1;
                assert.ok(Number.isInteger(received) && received >= 1 && received <= loops, 'receiving owner header');
                if (owner === undefined) owner = received;
                else assert.equal(received, owner, 'the pinned connection retained its ingress owner');
              } else {
                assert.equal(header, undefined, 'an implicit count or explicit zero has no owner header');
                if (loops === 0) owner = 0;
              }
              resolve({ status: response.statusCode, text: Buffer.concat(chunks).toString(), owner });
            } catch (error) { reject(error); }
          });
        });
        req.on('error', reject);
        req.on('socket', current => {
          if (socket && current !== socket) {
            req.destroy(new Error('pinned ingress connection was replaced'));
          } else socket = current;
        });
        req.end();
      });
    },
  };
}
