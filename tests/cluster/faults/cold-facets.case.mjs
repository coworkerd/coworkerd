import { crashChild, request, json } from '../cluster.mjs';
import { fixtureStore } from '../fixture-store.mjs';
import { checkColdFacets, coldFacetWorker } from './ox-facets.mjs';

async function run(cluster) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('cold-facets');
  await cluster.deploy(tenant, 'notes', coldFacetWorker, { wrangler: {
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Note'] }],
    durable_objects: { bindings: [{ name: 'NOTES', class_name: 'Note' }] },
  } });
  const { namespaceId } = await cluster.api(tenant.path + '/workers/notes/namespaces/Note', { token: tenant.token });
  await checkColdFacets({
    url: () => cluster.urls[node] + '/cold-facets/notes',
    namespaceId,
    admin: async (path, method) => json(await request(cluster.urls[node], '/__coworkerd/' + path,
      { method, token: cluster.management }), 200, path),
    crash: child => crashChild(cluster, node, child),
    restart: async () => {
      // Let the daemon flush the current term, then keep the same container and volume.
      await cluster.compose(['stop', '-t', '45', node], { timeout: 90_000 });
      await cluster.compose(['start', node], { timeout: 90_000 });
      await cluster.refreshUrl(node);
    },
    getObject: async key => {
      const { status, body } = await fixtureStore(cluster, 'get', key);
      return new Response(body, { status });
    },
  });
}

export default {
  name: 'cold-facets', run,
  options: {
    singleNode: true, nodeComposeResources: { cpus: 2 },
    configureNode: () => ({ durableObjects: { processes: 1, peers: 0 } }),
  },
};
