const fs = require('node:fs');
const net = require('node:net');

const [socket, mode] = process.argv.slice(2);
const backend = socket + '.node';
fs.renameSync(socket, backend);
const report = (event, entry) => console.log(JSON.stringify({ event, ...entry, atUnixMs: Date.now() }));

const server = net.createServer(client => {
  let buffer = Buffer.alloc(0);
  let upstream;
  let held;

  function forward() {
    upstream = net.createConnection(backend);
    upstream.on('error', () => client.destroy());
    upstream.pipe(client);
    upstream.write(buffer);
    buffer = Buffer.alloc(0);
  }

  client.on('data', chunk => {
    if (upstream) {
      upstream.write(chunk);
      return;
    }
    if (held) return;
    buffer = Buffer.concat([buffer, chunk]);
    const lineEnd = buffer.indexOf('\r\n');
    if (lineEnd < 0) return;
    if (!/^POST \/v1\/log[? ]/.test(buffer.toString('utf8', 0, lineEnd))) {
      forward();
      return;
    }
    const headerEnd = buffer.indexOf('\r\n\r\n');
    if (headerEnd < 0) return;
    const length = Number(/^content-length: (\d+)\r?$/im.exec(buffer.toString('utf8', 0, headerEnd))?.[1]);
    const bodyOffset = headerEnd + 4;
    if (!Number.isSafeInteger(length) || length <= 0) {
      report('invalid-log-request', {});
      client.destroy();
      return;
    }
    if (buffer.length < bodyOffset + length) return;
    const post = JSON.parse(buffer.toString('utf8', bodyOffset, bodyOffset + length));
    held = { workerId: post.workerId, invocationId: post.invocationId, receivedAtUnixMs: Date.now() };
    report('held', held);
    if (mode === 'never') return;
    setTimeout(() => {
      if (client.destroyed || client.readableEnded) {
        report('client-gone-before-handoff', held);
      } else {
        report('handoff', held);
        forward();
      }
    }, 300);
  });
  client.on('error', () => {});
  client.on('close', () => {
    if (held) report('client-close', held);
    upstream?.destroy();
  });
});
server.listen(socket, () => {
  fs.chmodSync(socket, 0o770);
  console.log('ready');
});
