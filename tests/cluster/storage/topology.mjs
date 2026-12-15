import { randomBytes } from 'node:crypto';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

export const rustfsImage = 'rustfs/rustfs:1.0.7@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c';
export const seaweedImage = 'chrislusf/seaweedfs:4.48@sha256:4e61d15fd35994cb1e43e1e553dff106794841fd9a99ade2fc8c8bfce4d7872d';
export const clientImage = 'node:22-trixie-slim@sha256:f0960f8dc047f358e3fb428f36ccba21732194fa5f0cac849f401e63e62fb9e6';
const assets = fileURLToPath(new URL('.', import.meta.url));
export const storeHosts = ['storage', 'rustfs-2', 'rustfs-3', 'rustfs-4'];
export const productGateways = {
  'node-1': storeHosts[0], 'node-2': storeHosts[1], 'node-3': storeHosts[2], apiserver: storeHosts[3],
};

export async function writeOverlay(directory, backend, measure, probeMode = 'relay') {
  const services = {
    init: {
      environment: { COWORKERD_STORAGE_ENDPOINT: nativeProbeEndpoint(probeMode) },
      depends_on: {},
    },
    'storage-client': {
      image: clientImage, user: '10001:10001', profiles: ['storage-check'],
      networks: ['backend'], entrypoint: ['node', '/acceptance/s3.mjs'],
      volumes: [
        { type: 'bind', source: assets, target: '/acceptance', read_only: true },
        { type: 'volume', source: 'secrets', target: '/secrets', read_only: true },
      ],
      ...(measure && { cpus: 1, mem_limit: '512m' }),
    },
  };
  if (probeMode === 'relay') {
    services.init.depends_on['storage-probe'] = { condition: 'service_started' };
    services['storage-probe'] = {
      image: clientImage, user: '10001:10001', networks: ['backend'],
      entrypoint: ['node', '/acceptance/probe-relay.mjs'],
      volumes: [{ type: 'bind', source: assets, target: '/acceptance', read_only: true }],
      depends_on: { storage: { condition: 'service_started' } },
    };
  }
  const volumes = {};
  if (measure) {
    // The packaged defaults derive call and generation budgets from the node's cgroup memory.
    for (const node of ['node-1', 'node-2', 'node-3']) services[node] = { cpus: 1, mem_limit: '2g' };
    services.apiserver = { cpus: 1, mem_limit: '768m' };
  }
  const storeLimits = backend === 'rustfs' ? { cpus: 0.5, mem_limit: '768m' } : { cpus: 2, mem_limit: '3072m' };
  if (backend === 'rustfs') {
    for (const [service, gateway] of Object.entries(productGateways)) {
      services[service] = { ...services[service],
        environment: { COWORKERD_STORAGE_ENDPOINT: `http://${gateway}:8333` } };
    }
    const credentials = join(directory, 'rustfs.env');
    await writeFile(credentials, [
      'RUSTFS_ACCESS_KEY=' + randomBytes(16).toString('hex'),
      'RUSTFS_SECRET_KEY=' + randomBytes(32).toString('hex'),
      '',
    ].join('\n'), { mode: 0o600 });
    for (const [index, host] of storeHosts.entries()) {
      const volume = index === 0 ? 'storage-data' : `rustfs-${index + 1}-data`;
      if (index > 0) volumes[volume] = {};
      services[host] = {
        image: rustfsImage, env_file: [credentials], hostname: host,
        user: '10001:10001', init: true, restart: 'no',
        networks: ['backend'],
        environment: {
          RUSTFS_ADDRESS: ':8333',
          RUSTFS_VOLUMES: storeHosts.map(peer => `http://${peer}:8333/data/store`).join(' '),
          RUSTFS_CONSOLE_ENABLE: 'false', RUSTFS_OBS_LOGGER_LEVEL: 'error',
        },
        ...(measure && storeLimits),
      };
      if (index > 0) services[host].volumes = [`${volume}:/data`];
    }
    services.init.depends_on['storage-setup'] = { condition: 'service_completed_successfully' };
    services['storage-setup'] = {
      image: rustfsImage, env_file: [credentials], user: '10001:10001',
      entrypoint: ['/bin/sh', '/acceptance/rustfs-setup.sh'], networks: ['backend'],
      depends_on: {
        secrets: { condition: 'service_completed_successfully' },
        ...Object.fromEntries(storeHosts.map(host => [host, { condition: 'service_started' }])),
      },
      volumes: [
        { type: 'bind', source: assets, target: '/acceptance', read_only: true },
        { type: 'volume', source: 'secrets', target: '/secrets', read_only: true },
      ],
    };
  } else services.storage = { image: seaweedImage, ...(measure && storeLimits) };

  const yaml = ['services:'];
  for (const [name, fields] of Object.entries(services)) {
    yaml.push(`  ${name}:`);
    if (name === 'storage' && backend === 'rustfs') {
      // Replace the packaged SeaweedFS entrypoint and its credential mount.
      yaml.push('    entrypoint: !reset null', '    volumes: !override [storage-data:/data]');
    }
    for (const [key, value] of Object.entries(fields)) yaml.push(`    ${key}: ${JSON.stringify(value)}`);
  }
  const file = join(directory, 'storage.yml');
  await writeFile(file, [...yaml, `volumes: ${JSON.stringify(volumes)}`, ''].join('\n'));
  return file;
}

export function nativeProbeEndpoint(probeMode) {
  if (probeMode === 'direct') return `http://${storeHosts[0]}:8333`;
  if (probeMode === 'relay') return 'http://storage-probe:8333';
  throw new Error('unknown native probe mode');
}
