import { fileURLToPath } from 'node:url';

// Run inside the isolated cluster. Only fixture results leave the secret mount.
export async function fixtureStore(cluster, action, prefix = '') {
  const { apiserver } = await cluster.api('/v1/status');
  const host = new URL(apiserver.storageEndpoint).hostname;
  return JSON.parse(await cluster.command('docker', [
    'run', '--rm', '--network', `${cluster.project}_backend`, '--user', '10001:10001',
    '--mount', `type=volume,source=${cluster.project}_secrets,target=/var/lib/coworkerd-secrets,volume-subpath=apiserver,readonly`,
    '-v', `${fileURLToPath(new URL('./fixture-store-client.mjs', import.meta.url))}:/fixture-store-client.mjs:ro`,
    '-v', `${fileURLToPath(new URL('./storage/s3-request.mjs', import.meta.url))}:/s3-request.mjs:ro`,
    'node:22-trixie', 'node', '/fixture-store-client.mjs', action, prefix, host,
  ]));
}
