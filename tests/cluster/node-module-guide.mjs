import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { eventually, json, request } from './cluster.mjs';

export async function nodeModuleGuide(cluster) {
  const guide = await readFile(new URL('../../docs/guide/compat.md', import.meta.url), 'utf8');
  const section = guide.split('### Node.js modules\n')[1]?.split('\n## ')[0];
  assert.ok(section, 'the guide has a Node.js module section');
  const block = section.match(/```text\n([^`]+)\n```/);
  assert.ok(block, 'the guide has a builtin import list');
  const documented = block[1].trim().split(/\s+/).sort();
  assert.ok(documented.length > 0);
  assert.equal(new Set(documented).size, documented.length, 'the guide contains no duplicate module');
  for (const name of documented) assert.match(name, /^node:[a-z0-9_]+(?:\/[a-z0-9_]+)?$/);

  // builtinModules omits mandatory node: names. Keep these probes independent of the guide,
  // so removing an available prefix-only module from the guide still fails the comparison.
  const prefixOnly = ['node:quic', 'node:sea', 'node:sqlite', 'node:test', 'node:test/reporters'];

  const tenant = await cluster.tenant('node-module-guide');
  for (const registry of ['legacy', 'new']) {
    const source = `
      import { builtinModules, createRequire } from 'node:module';
      import { spawn } from 'node:child_process';
      import * as buffer from 'node:buffer';
      import * as stream from 'node:stream';
      const require = createRequire(import.meta.url ?? 'file:///bundle/index.js');
      export default {
        async fetch() {
          const inventory = [...new Set(builtinModules.map(name =>
            name.startsWith('node:') ? name : 'node:' + name))].sort();
          const imported = [], refused = [];
          for (const name of [...new Set([
            ...inventory, ...${JSON.stringify(prefixOnly)}, ...${JSON.stringify(documented)},
          ])].sort()) {
            try { await import(name); imported.push(name); }
            catch (error) { refused.push({ name, message: String(error) }); }
          }
          let childProcessError = null;
          try { spawn('coworkerd-module-guide-unused'); }
          catch (error) { childProcessError = { code: error.code, message: error.message }; }
          return Response.json({
            registry: ${JSON.stringify(registry)}, inventory, imported, refused,
            childProcessError,
            metaUrl: import.meta.url ?? null,
            requireDefault: require('node:buffer') === buffer.default && require('node:stream') === stream.default,
            requireNamespace: require('node:buffer') === buffer || require('node:stream') === stream,
          });
        }
      };
    `;
    await cluster.deploy(tenant, 'builtins', source, { version: registry, wrangler: {
      no_bundle: true, compatibility_date: '2026-11-17',
      compatibility_flags: ['nodejs_compat', `${registry}_module_registry`],
    } });
    let answers;
    await eventually(`${registry} builtin probe serves on every ingress`, async () => {
      answers = await Promise.all(cluster.nodes.map(async node => {
        const answer = json(await request(cluster.urls[node], `/${tenant.name}/builtins`), 200, node);
        assert.equal(answer.registry, registry, `${node} has applied the selected version`);
        return [node, answer];
      }));
    });
    // Only version application can lag; a mismatch in the module inventory fails immediately.
    for (const [node, answer] of answers) {
      assert.ok(answer.inventory.includes('node:module'), `${node}: runtime builtin inventory is present`);
      const missing = documented.filter(name => !answer.imported.includes(name));
      const undocumented = answer.imported.filter(name => !documented.includes(name));
      assert.deepEqual({ missing, undocumented }, { missing: [], undocumented: [] },
        `${node}/${registry}: guide differs from runtime; refusals=${JSON.stringify(answer.refused)}`);
      assert.equal(answer.requireDefault, true, `${node}/${registry}: require returns CommonJS defaults`);
      assert.equal(answer.requireNamespace, false, `${node}/${registry}: require does not return ESM namespaces`);
      assert.deepEqual(answer.childProcessError, {
        code: 'ERR_METHOD_NOT_IMPLEMENTED',
        message: 'The child_process.spawn method is not implemented',
      }, `${node}/${registry}: child_process imports but spawn throws synchronously`);
      if (registry === 'legacy') assert.equal(answer.metaUrl, null);
      else assert.match(answer.metaUrl, /^file:\/\/\/bundle\/[^/]+\.js$/);
    }
    console.log(`Node module guide: ${documented.length} imports match on ${registry}, ${answers.length} ingresses.`);
    console.log(`Runtime inventory on ${registry}: ${answers[0][1].inventory.length} names; ` +
      `not importable: ${JSON.stringify(answers[0][1].refused.map(item => item.name))}.`);
  }
}
