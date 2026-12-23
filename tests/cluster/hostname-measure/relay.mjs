// Delay both clients without changing signed requests. Only export timings,
// HTTP status and object class. No object names, query strings or credentials.
import assert from 'node:assert/strict';
import { createServer, request } from 'node:http';
import { pipeline } from 'node:stream';
import { setTimeout as sleep } from 'node:timers/promises';

const mode = process.argv[2];
if (['read','ping','measure'].includes(mode)) {
  const res = await fetch('http://127.0.0.1:8334/' + mode);
  assert.ok(res.ok);
  console.log(await res.text());
} else {
  const target = Number(mode);
  let latency = Number(process.argv[3]);
  assert.ok([5,15,30].includes(latency) && [5,15,30].includes(target));
  const events = [];
  const modules = new Map();
  createServer((req, res) => {
    const from = /^(node|api)-delay:8333$/.exec(req.headers.host)?.[1];
    if (!from) return res.writeHead(400).end();
    const key = req.url.split('?')[0];
    const type = /\/tenants\/[^/]+\/(modules|definitions|packages|manifest)\//.exec(key)?.[1] ??
      (key.includes('/hostnames/') ? 'claim' : 'other');
    const delay = latency;
    const record = { from, type, delay, method: req.method, at: Date.now() };
    if (type === 'modules') {
      if (!modules.has(key)) modules.set(key, modules.size);
      record.id = modules.get(key);
    }
    const start = performance.now();
    events.push(record);
    async function forward() {
      do { await sleep(delay - (performance.now() - start)); } while (performance.now() - start < delay);
      record.wait = performance.now() - start;
      const output = request({ host: 'storage', port: 8333, method: req.method,
        headers: req.headers, path: req.url }, upstream => {
        record.status = upstream.statusCode;
        record.reply = performance.now() - start;
        res.writeHead(upstream.statusCode, upstream.headers);
        pipeline(upstream, res, () => {});
      });
      output.on('error', () => { record.failed = true; res.destroy(); });
      pipeline(req, output, error => { if (error) res.destroy(); });
    }
    forward().catch(() => { record.failed = true; res.destroy(); });
  }).listen(8333, '0.0.0.0');
  createServer((req,res) => {
    if (req.url === '/measure') {
      latency = target;
      return res.end(String(latency));
    }
    res.end(req.url === '/read' ? JSON.stringify(events) : 'ok');
  }).listen(8334,'127.0.0.1');
}
