import assert from 'node:assert/strict';
import { get, Agent } from 'node:http';
import { setTimeout as sleep } from 'node:timers/promises';

export const claimed = 'probe.test';
export const path = '/alfa/probe';
export const hosts = { hostname: claimed, path: 'localhost' };
export const interval = 50;
export const duration = 300000;

export function probe(url, agent, route, index, start) {
  const sent = performance.now() - start;
  const at = Date.now();
  return new Promise(resolve => {
    const done = data => resolve({ route, index, sent, at, elapsed: performance.now()-start-sent, ...data });
    const fail = cause => done({ status: 0, code: cause.code ?? cause.name });
    get(url + path, { agent, headers: { Host: hosts[route] }, signal: AbortSignal.timeout(20000) }, res => {
      let text = '';
      res.setEncoding('utf8');
      res.on('data', data => { text += data; });
      res.on('error', fail);
      res.on('end', () => {
        const status = res.statusCode;
        if (status === 200) return done({ status, matched: text === 'alfa/probe:v1' });
        let body;
        try { body = JSON.parse(text); } catch {}
        done({ status, code: body?.code, retryable: body?.retryable, retryAfter: res.headers['retry-after'] });
      });
    }).on('error', fail);
  });
}

// Never wait for the previous HTTP response. Alternate ordering inside
// each pair and use separate connection pools for the two Host values.
export async function traffic(url, emit) {
  const agents = Object.fromEntries(Object.keys(hosts).map(k => [k, new Agent({ keepAlive: true })]));
  const requests = [];
  const at = Date.now();
  const start = performance.now();
  emit('begin', { at, duration, interval });
  try {
    for (let i = 0; i < duration / interval; ++i) {
      const due = start + i * interval;
      while (performance.now() < due) await sleep(due - performance.now());
      const order = Object.keys(hosts);
      if (i % 2) order.reverse();
      for (const route of order) requests.push(probe(url, agents[route], route, i, start));
      if (i && i % 1200 === 0) emit('minute', { sentPairs: i+1, elapsed: performance.now()-start });
    }
    while (performance.now() < start+duration) await sleep(start+duration-performance.now());
    const rows = await Promise.all(requests);
    return { at, elapsed: performance.now()-start, rows };
  } finally { for (const agent of Object.values(agents)) agent.destroy(); }
}

export function summarize(rows, expected = duration / interval) {
  assert.equal(rows.length, expected * 2);
  const result = {};
  for (const route of Object.keys(hosts)) {
    const entries = rows.filter(r => r.route === route);
    assert.equal(entries.length, expected);
    const stats = { replies: {}, bySecond: {}, bad: 0, maxLag: 0, first: entries[0].sent, last: entries.at(-1).sent };
    entries.forEach((r,i) => {
      assert.equal(r.index, i);
      stats.maxLag = Math.max(stats.maxLag, r.sent - i * interval);
      const key = r.status === 200 ? '200' : [r.status,r.code,r.retryable].join('/');
      stats.replies[key] = (stats.replies[key] ?? 0) + 1;
      if (r.status === 503) {
        const second = Math.floor(r.sent/1000);
        stats.bySecond[second] = (stats.bySecond[second] ?? 0) + 1;
      } else if (r.status !== 200 || !r.matched) stats.bad++;
    });
    result[route] = stats;
  }
  return result;
}
