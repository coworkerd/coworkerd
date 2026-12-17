// Trace only the Coworkerd test control plane. Requests, headers and error
// bodies stay in memory. Write only the route category and allowlisted facts.
const target = new URL(process.env.COWORKERD_TRIAL_CONTROL);
const realFetch = globalThis.fetch;
const categories = [
  ['read-back', /read-back|read back/i],
  ['conditional-create', /object create failed/i],
  ['object-head', /object HEAD failed/i],
  ['object-read', /object store read failed|(?:object|revision) read failed/i],
  ['object-put', /object PUT failed/i],
  ['object-list', /object (?:existence |page )?listing failed/i],
  ['connect', /connect(?:ion)? refused|disconnected|connection reset/i],
  ['timeout', /timed out|timeout/i],
  ['store-transport', /object store request failed/i],
];
const scopes = [
  ['tenant-id', /tenant-ids\//i],
  ['publication', /cluster\/changes\//i],
  ['tenant-manifest', /tenants\/[^/ ]+\/manifest(?:\/|\b)|tenant manifest/i],
  ['worker-definition', /definitions\/|worker definition/i],
  ['code', /packages\/|modules\/|bundles\//i],
];

globalThis.fetch = async (input, init) => {
  const url = new URL(typeof input === 'object' && 'url' in input ? input.url : input);
  if (url.origin !== target.origin) return realFetch(input, init);
  const method = init?.method ?? 'GET';
  const route = /\/versions\/[^/]+$/.test(url.pathname) ? 'worker-version' :
    /\/workers\/[^/]+$/.test(url.pathname) ? 'worker-state' :
      /\/versions$/.test(url.pathname) ? 'worker-versions' : 'other';
  const startedAtMs = Date.now();
  const record = fields => console.error('cow318-control ' + JSON.stringify({
    method, route, startedAtMs, endedAtMs: Date.now(), ...fields,
  }));
  let response;
  try {
    response = await realFetch(input, init);
  } catch (error) {
    const code = error.cause?.code;
    record({ transport: /^[A-Z_0-9]{2,40}$/.test(code ?? '') ? code : 'failed' });
    throw error;
  }
  let details;
  if (!response.ok && response.headers.get('content-type')?.includes('json')) {
    try { details = await response.clone().json(); } catch { /* A partial error body is possible. */ }
  }
  const reason = typeof details?.reason === 'string' ? details.reason : '';
  const operation = categories.find(([, pattern]) => pattern.test(reason))?.[0];
  const scope = scopes.find(([, pattern]) => pattern.test(reason))?.[0];
  const upstream = reason.match(/\bHTTP ([1-5][0-9]{2})\s*(SlowDown|ServiceUnavailable|InternalError|AccessDenied|NoSuchKey)?\b/);
  const timeoutPhase = reason.match(/object store request timeout \((connect|write|answer|read|operation)\)/)?.[1];
  record({
    status: response.status,
    code: /^[A-Z_0-9]{2,60}$/.test(details?.code ?? '') ? details.code : undefined,
    operation, scope, timeoutPhase,
    upstreamStatus: upstream && Number(upstream[1]) || undefined,
    upstreamCode: upstream?.[2],
  });
  return response;
};
