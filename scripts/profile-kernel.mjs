// Trace from outside the child namespaces while the real launcher sets them up and execs the threaded binary.
import { chmod, copyFile, mkdir, mkdtemp, readFile, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const [kernelArg, outputArg, selection, ...extra] = process.argv.slice(2);
if (!kernelArg || !outputArg || (selection && selection !== '--smoke') || extra.length) {
  throw new Error('Usage: node scripts/profile-kernel.mjs <kernel-directory> <output> [--smoke]');
}
const [kernel, output] = [kernelArg, outputArg].map(path => resolve(path));
const { Cluster } = await import(pathToFileURL(resolve('tests/cluster/cluster.mjs')));
const { cases } = await import(pathToFileURL(resolve('tests/cluster/cases.mjs')));
const { assertLauncherProcesses, syscallRequests } = await import(pathToFileURL(resolve('tests/cluster/syscall-cases.mjs')));

class ProfiledCluster extends Cluster {
  async command(program, args, options) {
    if (program === 'docker' && args[0] === 'build') {
      const context = args.at(-1);
      const dockerfile = join(context, 'docker/Dockerfile');
      const product = (await readFile(dockerfile, 'utf8')).replace('FROM ${BASE}', `FROM \${BASE} AS wrapper
RUN apt-get -o Acquire::Retries=3 update && apt-get -o Acquire::Retries=3 install -y --no-install-recommends gcc libc6-dev
COPY profile-launcher.c /tmp/
RUN cc -O2 -Wall -Wextra -Werror /tmp/profile-launcher.c -o /tmp/profile-launcher

FROM \${BASE}`);
      await copyFile(new URL('./profile-launcher.c', import.meta.url), join(context, 'profile-launcher.c'));
      await writeFile(dockerfile, `${product}
USER root
RUN apt-get -o Acquire::Retries=3 update \\
 && apt-get -o Acquire::Retries=3 install -y --no-install-recommends strace \\
 && rm -rf /var/lib/apt/lists/*
COPY --from=wrapper /tmp/profile-launcher /opt/coworkerd/bin/profile-launcher
USER coworkerd:coworkerd
`);
    }
    return super.command(program, args, options);
  }

  async compose(args, options) {
    if (args[0] === 'up') {
      const override = JSON.parse(await readFile(this.override, 'utf8'));
      for (const node of this.nodes) {
        const directory = join(output, node);
        await mkdir(directory);
        await chmod(directory, 0o733);
        const service = override.services[node];
        service.volumes.push({ type: 'bind', source: directory, target: '/profiles' });
      }
      await writeFile(this.override, JSON.stringify(override));
    }
    return super.compose(args, options);
  }
}

await mkdir(output, { recursive: true, mode: 0o700 });
const controller = new AbortController();
for (const signal of ['SIGTERM', 'SIGINT']) {
  process.once(signal, () => controller.abort(new Error(`Interrupted by ${signal}`)));
}
const cluster = new ProfiledCluster(await mkdtemp(join(tmpdir(), 'coworkerd-profile-')), kernel, controller.signal, {
  launcherSandbox: true,
  // Generate the tables with the namespaces and privileges in place. Verify the filters on an untraced cluster.
  configureNode: () => ({
    sandbox: { launcherPath: '/opt/coworkerd/bin/profile-launcher', syscalls: { mode: 'off' } },
    processPool: { count: 1, inFlightLimit: 512 },
  }),
});
if (cluster.releaseImage) throw new Error('Profiling requires a build context with the launcher and kernel binaries');
const windows = [];
try {
  await cluster.start();
  await assertLauncherProcesses(cluster, 'off', 'off');
  const workloads = { 'syscall-requests': syscallRequests, ...(selection ? {} : {
    ...cases,
    // The profiled calls traverse hundreds of traced subrequests.
    'invocation-budgets': cluster => cases['invocation-budgets'](cluster, { timeout: 30000 }),
  }) };
  // One run names every workload that fails. The profile and the archive still require all of them.
  const failed = [];
  for (const [name, test] of Object.entries(workloads)) {
    controller.signal.throwIfAborted();
    const startUnixMs = Date.now();
    try {
      await test(cluster);
    } catch (error) {
      if (controller.signal.aborted) throw error;
      failed.push(name);
      console.log(`FAIL profile workload ${name}`);
      console.log(error?.stack ?? String(error));
      continue;
    }
    windows.push({ name, startUnixMs, endUnixMs: Date.now() });
    console.log(`PASS profile workload ${name}`);
  }
  if (failed.length) {
    throw new Error(`${failed.length} of ${Object.keys(workloads).length} profile workloads failed: ${failed.join(', ')}`);
  }
  for (const node of cluster.nodes) {
    const logs = await cluster.compose(['logs', '--no-color', '--no-log-prefix', node], { cleanup: true });
    await writeFile(join(output, node, 'node.log'), logs);
  }
  await writeFile(join(output, 'windows.json'), JSON.stringify(windows));
} catch (error) {
  await cluster.diagnostics();
  throw error;
} finally {
  await cluster.close();
}
