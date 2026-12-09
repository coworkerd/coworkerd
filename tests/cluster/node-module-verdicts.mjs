import assert from 'node:assert/strict';

export async function nodeModuleVerdicts(cluster) {
  const tenant = await cluster.tenant('node-module-verdicts');
  const missing = 'node:coworkerd_missing_builtin';
  const source = `import '${missing}'; export default { fetch() { return new Response('unreachable'); } };`;
  for (const [registry, registryFlag] of [['legacy', 'legacy_module_registry'], ['new', 'new_module_registry']]) {
    for (const [mode, date, flags, category] of [
      ['disabled', '2026-01-01', [], 'COMPATIBILITY_FLAG'],
      ['enabled', '2026-01-01', ['nodejs_compat'], 'UNSUPPORTED_NODE_MODULE'],
      ['date-default', '2026-08-04', [], 'UNSUPPORTED_NODE_MODULE'],
      ['date-disabled', '2026-08-04', ['no_nodejs_compat', 'no_nodejs_compat_v2'], 'COMPATIBILITY_FLAG'],
    ]) {
      const worker = `${registry}-${mode}`;
      // Leave the import intact: this checks the runtime's verdict, not the bundler's module resolution.
      await cluster.deploy(tenant, worker, source, { activate: false, wrangler: {
        no_bundle: true, compatibility_date: date, compatibility_flags: [...flags, registryFlag],
      } });
      const refused = await cluster.api(`${tenant.path}/workers/${worker}/versions/v1:activate`, {
        method: 'POST', token: tenant.token, body: {}, status: 422,
      });
      assert.equal(refused.code, 'LOAD_FAILED', worker);
      assert.equal(refused.category, category, JSON.stringify(refused));
      assert.ok(refused.message.includes(missing), JSON.stringify(refused));
      assert.equal(refused.message.includes('need the nodejs_compat'), category === 'COMPATIBILITY_FLAG');
      const state = await cluster.api(`${tenant.path}/workers/${worker}`, { token: tenant.token });
      assert.equal(state.activeVersion, null, 'a refused load must remain staged');
    }
  }
}
