const { chmodSync, renameSync } = require('node:fs');
const { createConnection, createServer } = require('node:net');

const [socketPath, workerId] = process.argv.slice(2);
const sourcePath = socketPath + '.node';
renameSync(socketPath, sourcePath);
// Held posts of the cancel mode are forwarded when the test sends SIGUSR2.
const released = new Set();
process.on('SIGUSR2', () => {
  for (const release of released) release();
  released.clear();
});

const server = createServer(client => {
  let buffer = Buffer.alloc(0);
  let source;
  let invocationId;
  const report = event => console.log(JSON.stringify({ event, invocationId, atMs: performance.now() }));

  function forward() {
    source = createConnection(sourcePath);
    source.on('error', () => client.destroy());
    source.pipe(client);
    source.write(buffer);
    buffer = Buffer.alloc(0);
  }

  client.on('data', chunk => {
    if (source) {
      source.write(chunk);
      return;
    }
    if (invocationId) return;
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
    if (!Number.isSafeInteger(length) || length <= 0) {
      client.destroy(new Error('log POST requires Content-Length'));
      return;
    }
    const bodyOffset = headerEnd + 4;
    if (buffer.length < bodyOffset + length) return;
    const post = JSON.parse(buffer.toString('utf8', bodyOffset, bodyOffset + length));
    const marker = post.lines.find(line => line.message?.startsWith('delivery:'))?.message;
    if (post.workerId !== workerId || !marker) {
      forward();
      return;
    }
    invocationId = post.invocationId;
    report('held');
    // A stalled post stays unanswered until workerd closes its socket.
    if (marker.startsWith('delivery:stalled:')) return;
    const release = () => {
      if (client.destroyed || client.readableEnded) {
        report('closed-before-forwarding');
      } else {
        report('forwarded');
        forward();
      }
    };
    if (marker.startsWith('delivery:delayed:')) setTimeout(release, 300);
    else released.add(release);
  });
  client.on('error', error => console.error(error));
  client.on('close', () => {
    if (invocationId) report('closed');
    source?.destroy();
  });
});
server.listen(socketPath, () => {
  chmodSync(socketPath, 0o770);
  console.log('ready');
});
