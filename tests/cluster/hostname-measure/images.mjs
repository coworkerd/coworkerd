import assert from 'node:assert/strict';
import { chmod, copyFile, mkdir, readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { Cluster } from '../cluster.mjs';

const files = ['coworkerd', 'coworkerd-launcher', 'coworkerd-apiserver', 'coworkerd-threaded',
  'coworkerd-syscalls-startup.txt', 'coworkerd-syscalls-steady.txt'];

// Both services use the same image. Keep the client, Compose fixture and
// request generator constant across versions. Never install the release.
export class MeasuredCluster extends Cluster {
  async prepareImage() {
    assert.ok(!this.releaseImage && !this.cowctl && !process.env.COWORKERD_CLUSTER_BIN_DIR);
    if (!this.release) return super.prepareImage();
    assert.match(await readFile(join(this.release, 'VERSION'), 'utf8'), /\b0\.7\.2\b/);
    const context = join(this.directory, 'image');
    await mkdir(join(context, 'bin'), { recursive:true });
    await mkdir(join(context, 'docker'));
    for (const file of [...files.map(f=>'bin/'+f), 'docker/Dockerfile', 'docker/entrypoint.sh']) {
      const dest = join(context, file);
      await copyFile(join(this.release, file), dest);
      await chmod(dest, file.endsWith('.txt') || file.endsWith('Dockerfile') ? 0o644 : 0o755);
    }
    await this.command('docker', ['build', '--tag', this.image, '--build-arg', 'COWORKERD_VERSION=0.7.2',
      '-f', join(context, 'docker/Dockerfile'), context], { timeout:240000 });
  }

  async verifyImages(source) {
    const checksum = lines => lines.split('\n').map(s=>s.slice(0,64));
    const expected = checksum(await this.command('sha256sum',
      files.map(f=>join(this.directory,'image/bin',f))));
    const versions = {};
    for (const [service,program] of [[this.nodes[0],'coworkerd'], ['apiserver','coworkerd-apiserver']]) {
      const exec = args => this.compose(['exec','-T',service,...args]);
      const actual = checksum(await exec(['sha256sum', ...files.map(f=>'/opt/coworkerd/bin/'+f)]));
      assert.deepEqual(actual, expected, service+' package mismatch');
      versions[service] = await exec([program,'--version']);
      assert.ok(versions[service].includes('source '+source), service+' source mismatch');
      if (this.release) assert.match(versions[service], /\b0\.7\.2\b/);
    }
    return { versions, files, hashes:expected };
  }

  // Allow the harness to observe the complete PUT and confirmation. The
  // client, the API and the node retain their own unmodified deadlines.
  runCowctl(args, options) {
    return super.runCowctl(args, { timeout:180000, ...options });
  }
}
