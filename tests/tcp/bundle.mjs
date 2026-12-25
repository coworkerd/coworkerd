import { copyFileSync, mkdirSync, symlinkSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { adapt } from '../../cli/adapter.mjs';

// Build one normal Wrangler project per client, with the same adapter as cowctl deploy.
export async function bundle(name, outfile) {
  const project = join(dirname(outfile), 'project-' + name);
  const output = join(dirname(outfile), 'built-' + name);
  mkdirSync(project);
  symlinkSync(join(import.meta.dirname, 'node_modules'), join(project, 'node_modules'), 'dir');
  copyFileSync(join(import.meta.dirname, 'worker.mjs'), join(project, 'worker.mjs'));
  copyFileSync(join(import.meta.dirname, name + '.mjs'), join(project, 'client.mjs'));

  const date = '2026-07-01';
  const flags = ['nodejs_compat'];
  if (name === 'mysql2') flags.push('no_throw_on_not_implemented_tls_options');
  const config = join(project, 'wrangler.json');
  writeFileSync(config, JSON.stringify({
    name: 'client', main: 'worker.mjs', compatibility_date: date, compatibility_flags: flags,
    durable_objects: { bindings: [{ name: 'PROBE', class_name: 'Probe' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Probe'] }],
  }));
  await adapt({ config, output });
  copyFileSync(join(output, 'client/v1/worker.js'), outfile);
  return { date, flags };
}
