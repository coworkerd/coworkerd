import { join } from 'node:path';
import { build } from 'esbuild';

export async function bundle(name, outfile) {
  const flags = ['nodejs_compat'];
  if (name === 'mysql2') flags.push('no_throw_on_not_implemented_tls_options');
  await build({
    absWorkingDir: import.meta.dirname,
    entryPoints: ['worker.mjs'], bundle: true, outfile,
    platform: 'node', format: 'esm', conditions: ['workerd'], external: ['cloudflare:*', 'pg-native'],
    plugins: [{
      name: 'fixture',
      setup(b) {
        b.onResolve({ filter: /^\.\/client\.mjs$/ }, () => ({ path: join(import.meta.dirname, name + '.mjs') }));
        // mysql2's pool module requires "process". Workerd provides it as a global.
        b.onResolve({ filter: /^process$/ }, () => ({ path: 'process', namespace: 'global' }));
        b.onLoad({ filter: /.*/, namespace: 'global' }, () => ({ contents: 'module.exports = globalThis.process' }));
      },
    }],
    banner: { js: 'import { createRequire } from "node:module"; const require = createRequire("/worker.mjs");' },
  });
  return { date: '2026-07-01', flags };
}
