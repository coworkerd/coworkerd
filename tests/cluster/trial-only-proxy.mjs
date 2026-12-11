import { createServer, request as httpRequest } from 'node:http';

const targets = [
  { port: 18001, host: 'node-1-peer', targetPort: 8934 },
  { port: 18002, host: 'node-2-peer', targetPort: 8934 },
  { port: 18003, host: 'node-3-peer', targetPort: 8934 },
];

const stats = {
  trialRequests: 0,
  blockedRequests: 0,
  blocked: [],
};

for (const { port, host, targetPort } of targets) {
  const server = createServer((req, res) => {
    const pathname = (req.url ?? '').split('?')[0];
    if (req.method !== 'POST' || pathname !== '/__coworkerd/trial-load') {
      ++stats.blockedRequests;
      stats.blocked.push({ target: host, method: req.method, url: req.url });
      res.writeHead(403, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ code: 'TRIAL_ONLY_PROXY', reason: `blocked ${req.method} ${req.url}` }));
      return;
    }
    ++stats.trialRequests;
    const headers = { ...req.headers, host: `${host}:${targetPort}` };
    const upstream = httpRequest({ host, port: targetPort, method: req.method, path: req.url, headers }, upRes => {
      res.writeHead(upRes.statusCode ?? 502, upRes.headers);
      upRes.pipe(res);
    });
    upstream.on('error', error => {
      if (!res.headersSent) res.writeHead(502, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ code: 'UPSTREAM_ERROR', reason: error.message }));
    });
    req.pipe(upstream);
  });
  server.listen(port, '0.0.0.0');
}

const statsServer = createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'application/json' });
  res.end(JSON.stringify(stats));
});
statsServer.listen(18000, '0.0.0.0');
