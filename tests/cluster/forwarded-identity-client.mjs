import assert from 'node:assert/strict';
import { Agent, request } from 'node:http';
import { writeFileSync } from 'node:fs';

const [url, window, output] = process.argv.slice(2);
const agent = new Agent({ keepAlive: true, maxSockets: 32 });
const requests = [];
const lateEvents = [];
let next = 0;
let instance;
let stop = false;
const MAX_REQUESTS = 90000;

async function send(operation, phase, lane) {
  const id = window + '-' + (++next);
  assert.ok(next <= MAX_REQUESTS, 'bounded identity ledger');
  const row = { id, operation, phase, lane, sentMs: performance.now(), complete: false, valid: false };
  requests.push(row);
  return new Promise(resolve => {
    let done = false;
    const finish = error => {
      if (done) { if (error) lateEvents.push({ id, error: error.message }); return; }
      done = true;
      row.finishedMs = performance.now();
      if (error) row.error = error.message;
      resolve(row);
    };
    const req = request(url, { agent, headers: {
      'x-diagnostic-id': id, 'x-diagnostic-window': window, 'x-diagnostic-operation': operation,
    } }, res => {
      row.status = res.statusCode;
      row.headers = Object.fromEntries(Object.entries(res.headers).filter(([k]) => k.startsWith('x-diagnostic-')));
      let body = '';
      res.setEncoding('utf8');
      res.on('data', chunk => {
        body += chunk;
        if (body.length > 8 * 1024 * 1024) req.destroy(new Error('bounded response exceeded'));
      });
      res.on('error', finish);
      res.on('end', () => {
        row.complete = true;
        row.reusedSocket = req.reusedSocket;
        try {
          assert.equal(res.statusCode, 200);
          assert.equal(res.headers['x-diagnostic-id'], id);
          assert.equal(res.headers['x-diagnostic-count'], '1');
          assert.equal(res.headers['x-diagnostic-node'], 'node-1');
          assert.ok(res.headers['x-diagnostic-invocation']);
          instance ??= res.headers['x-diagnostic-instance'];
          assert.equal(res.headers['x-diagnostic-instance'], instance);
          if (operation === 'audit') row.audit = JSON.parse(body);
          else assert.equal(body, '[{"value":1}]');
          row.valid = true;
          finish();
        } catch (error) { row.body = body.slice(0, 500); finish(error); }
      });
    });
    req.on('error', finish);
    req.setTimeout(10000, () => req.destroy(new Error('request timed out')));
    req.end();
  });
}
async function drive(phase, duration) {
  const start = performance.now();
  await Promise.all(Array.from({ length: 32 }, async (_, lane) => {
    while (!stop && performance.now() - start < duration) {
      const result = await send('load', phase, lane);
      if (!result.valid) stop = true;
    }
  }));
  return { phase, elapsedMs: performance.now() - start };
}
let result;
try {
  const begin = await send('begin', 'control', null);
  assert.ok(begin.valid, 'begin response validates');
  const warm = await drive('warm', 2000);
  const timed = await drive('timed', 6000);
  const audit = await send('audit', 'control', null);
  result = { window, clients: 32, maxRequests: MAX_REQUESTS, instance, warm, timed, requests, lateEvents,
    clientFailures: requests.filter(r => !r.valid).length, audit: audit.audit };
} finally {
  agent.destroy();
  writeFileSync(output, JSON.stringify(result || { window, requests, lateEvents, failedBeforeAudit: true }) + '\n');
}
console.log(JSON.stringify({ window, sent: requests.length, clientFailures: result.clientFailures,
  workerCalls: result.audit?.total, instance }));
process.exitCode = result.clientFailures || !result.audit ? 1 : 0;
