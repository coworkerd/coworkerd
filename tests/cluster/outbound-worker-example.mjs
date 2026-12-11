import assert from 'node:assert/strict';
import {cp, readFile, writeFile} from 'node:fs/promises';
import {join} from 'node:path';
import {eventually, json, request} from './cluster.mjs';

export const outboundExampleOptions = {
  configureNode: () => ({
    processPool: {count: 1},
    egress: {defaultPolicy: 'deny', timeoutMs: 5000, clusterAddresses: ['apiserver:8940']},
  }),
};

export async function outboundWorkerExample(cluster) {
  const peer = `${cluster.project}-policy-example-origin`;
  const origin = 'http://policy-example-origin:8080';
  const deniedOrigin = 'http://policy-example-other:8080';
  await cluster.command('docker', ['run', '--detach', '--rm', '--name', peer,
    '--network', `${cluster.project}_backend`, '--network-alias', 'policy-example-origin',
    '--network-alias', 'policy-example-other', 'node:22-trixie', 'node', '-e', `
      let requests = 0;
      require('node:http').createServer(async (req, res) => {
        res.setHeader('Connection', 'close');
        if (req.url === '/ready') return res.end('ready');
        if (req.url === '/count') return res.end(String(requests));
        requests++;
        if (req.url === '/redirect') {
          res.writeHead(302, {location: '${deniedOrigin}/unexpected'});
          return res.end();
        }
        let body = '';
        for await (const part of req) body += part;
        res.end(JSON.stringify({method: req.method, body, header: req.headers['x-example']}));
      }).listen(8080, '0.0.0.0');
    `]);
  try {
    const control = path => cluster.command('docker', ['exec', peer, 'node', '-e', `
      fetch('http://127.0.0.1:8080' + process.argv[1]).then(async r => console.log(await r.text()));
    `, path]);
    await eventually('the example origin is ready', async () => assert.equal(await control('/ready'), 'ready'));
    const cli = args => cluster.runCowctl(args, {
      cwd: cluster.directory, token: cluster.admin,
      env: {COWCTL_CONTROL_PLANE: cluster.urls.apiserver},
    });
    const observed = async () => {
      const revision = BigInt((await cluster.api('/v1/status')).storage.tenantsRevision);
      await eventually('every node observed the example configuration', async () => {
        for (const node of cluster.nodes) {
          assert.ok(BigInt((await cluster.state(node)).storage.appliedTenantsRevision) >= revision);
        }
      });
    };

    await cli(['tenant', 'create', 'example-platform']);
    const platform = {name: 'example-platform', path: '/v1/tenants/example-platform'};
    platform.token = (await cluster.api(`${platform.path}/credentials`, {method: 'POST', body: {}})).credential;
    const customer = await cluster.tenant('example-customer');
    const direct = await cluster.tenant('example-direct');
    const example = new URL('../../examples/outbound-allowlist/', import.meta.url);
    const wrangler = JSON.parse(await readFile(new URL('wrangler.jsonc', example), 'utf8'));
    const exampleProject = join(cluster.directory, 'checked-in-outbound-example');
    await cp(example, exampleProject, {recursive: true});
    await writeFile(join(exampleProject, 'cowctl.json'), JSON.stringify({
      tenant: platform.name, controlPlane: cluster.urls.apiserver,
      ingress: cluster.urls[cluster.nodes[0]], worker: wrangler.name,
    }));
    console.log(await cluster.runCowctl(['deploy', '--version', 'v1'],
      {cwd: exampleProject, token: platform.token}));
    const caller = `export default {async fetch(request) {
      const target = new URL(request.url).searchParams.get('target');
      try {
        const response = await fetch(target, {method: 'POST', body: 'example body', headers: {'x-example': 'kept'}});
        return Response.json({status: response.status, body: await response.text()});
      } catch (error) {return Response.json({error: error.message});}
    }};`;
    await cluster.deploy(customer, 'caller', caller);
    await cluster.deploy(direct, 'caller', caller);
    await cli(['tenant', 'update', platform.name, '--private-network']);
    await writeFile(join(cluster.directory, 'example-params.json'), JSON.stringify({ALLOWED_ORIGINS: [origin]}));
    await cli(['tenant', 'update', customer.name, '--outbound-worker', `${platform.name}/${wrangler.name}`,
      '--outbound-params-file', 'example-params.json']);
    await observed();
    const record = JSON.parse(await cli(['tenant', 'get', customer.name, '--json']));
    assert.equal(record.tenant.outbound.worker, `${platform.name}/${wrangler.name}`);
    assert.deepEqual(record.tenant.outbound.params, {ALLOWED_ORIGINS: [origin]});
    assert.equal(record.tenant.egress.privateNetwork, false, 'the customer does not receive the policy tenant grant');
    const call = async (node, tenant, target) => json(await request(cluster.urls[node],
      `/${tenant.name}/caller?target=${encodeURIComponent(target)}`, {timeout: 10000}), 200, 'outbound example');
    let received = 0;
    for (const node of cluster.nodes) {
      const allowed = await call(node, customer, `${origin}/echo`);
      assert.equal(allowed.status, 200, JSON.stringify(allowed));
      assert.deepEqual(JSON.parse(allowed.body), {method: 'POST', body: 'example body', header: 'kept'});
      received++;
      assert.match((await call(node, direct, `${origin}/echo`)).error, /^EGRESS_DENIED:/);
      assert.deepEqual(await call(node, customer, `${deniedOrigin}/echo`),
        {status: 403, body: 'Destination is not allowed'});
      assert.deepEqual(await call(node, customer, `${origin}/redirect`),
        {status: 403, body: 'Destination is not allowed'});
      received++;
      assert.equal(Number(await control('/count')), received, 'denied requests and redirect hops never reach the origin');
    }

    await cli(['tenant', 'update', platform.name, '--no-private-network']);
    await observed();
    assert.equal((await call(cluster.nodes[0], customer, `${origin}/echo`)).error, 'EGRESS_FAILED: outbound-error',
      'the example does not catch its denied physical fetch, so the caller sees the policy failure');
    assert.equal(Number(await control('/count')), received, 'revoking the policy grant takes effect');
    await cli(['tenant', 'update', platform.name, '--private-network']);
    await cluster.deploy(platform, wrangler.name,
      `export default {fetch() {return new Response('Policy updated', {status: 403});}};`, {version: 'v2'});
    await observed();
    for (const node of cluster.nodes) {
      assert.deepEqual(await call(node, customer, `${origin}/echo`), {status: 403, body: 'Policy updated'});
    }
    assert.equal(Number(await control('/count')), received, 'the activated policy version refuses before network access');
    await cli(['tenant', 'update', customer.name, '--no-outbound']);
    await observed();
    assert.match((await call(cluster.nodes[0], customer, `${origin}/echo`)).error, /^EGRESS_DENIED:/);
    assert.equal(Number(await control('/count')), received, 'clearing the attachment restores the direct node policy');
  } finally {
    await cluster.command('docker', ['stop', '--time', '2', peer], {cleanup: true});
  }
}
