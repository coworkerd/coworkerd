import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { copyFile, chmod, mkdir, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { Cluster, waitForDurableMembership } from '../cluster.mjs';
import { removeFixtureImage } from '../image-cleanup.mjs';
import { stablePeers, waitForCurrent, waitForPartners } from './partners.mjs';
import { candidate, release } from './proof.mjs';

const binaries = ['coworkerd', 'coworkerd-launcher', 'coworkerd-apiserver', 'coworkerd-threaded',
  'coworkerd-syscalls-startup.txt', 'coworkerd-syscalls-steady.txt'];
const digest = async path => createHash('sha256').update(await readFile(path)).digest('hex');

export class RollingCluster extends Cluster {
  constructor(dir, { old, kernel, logs, emit }) {
    const overlay = join(dir, 'versions.json');
    super(dir, kernel, AbortSignal.timeout(4 * 3600000), {
      composeOverlay: overlay,
      configureNode: node => ({ storage: { endpoint: 'http://u5-' + node + ':8333',
        credentialsFile: '/var/lib/coworkerd-secrets/server.json' } }),
    });
    assert.ok(!this.releaseImage && !process.env.COWORKERD_CLUSTER_BIN_DIR && !this.cowctl,
      'use a local candidate build and the release package argument');
    this.old = old;
    this.logs = logs;
    this.emit = emit;
    this.overlay = overlay;
    this.oldImage = this.image + '-072';
    this.versions = Object.fromEntries(this.nodes.map(n => [n,release]));
    this.volumes = new Map();
    this.generations = new Map();
    this.deletes = [];
  }

  async configuration() {
    // Only the compute nodes roll. Initialization and control stay at the release.
    const services = Object.fromEntries(['secrets','init','apiserver','tool', ...this.nodes]
      .map(n => [n,{ image: this.versions[n] === candidate ? this.image : this.oldImage }]));
    services['u5-audit'] = {
      image: 'node:22-trixie', user: '10001:10001', command: ['node','/audit.mjs'],
      networks: { backend: { aliases: this.nodes.map(n => 'u5-' + n) } },
      volumes: [{ type:'bind', source:join(import.meta.dirname,'audit.mjs'), target:'/audit.mjs',
        read_only:true, bind:{create_host_path:false} }],
      depends_on: { init: { condition:'service_completed_successfully' } },
      healthcheck: { test:['CMD','node','/audit.mjs','ping'], interval:'5s', timeout:'3s', retries:12 },
    };
    for (const n of this.nodes) {
      services[n].depends_on = { 'u5-audit': { condition:'service_healthy' } };
    }
    await writeFile(this.overlay, JSON.stringify({services}));
  }

  async prepareImage() {
    const oldDir = join(this.directory,'old');
    await mkdir(join(oldDir,'bin'),{recursive:true});
    await mkdir(join(oldDir,'docker'));
    for (const path of [...binaries.map(f=>'bin/'+f),'docker/entrypoint.sh','docker/Dockerfile']) {
      const to = join(oldDir,path);
      await copyFile(join(this.old,path),to);
      await chmod(to, path.endsWith('.txt') || path.endsWith('Dockerfile') ? 0o644 : 0o755);
    }
    const version = await readFile(join(this.old,'VERSION'),'utf8');
    assert.match(version,/\b0\.7\.2\b/);
    await this.command('docker',['build','-t',this.oldImage,'--build-arg','COWORKERD_VERSION=0.7.2',
      '-f',join(oldDir,'docker/Dockerfile'),oldDir],{timeout:240000});
    this.oldBuilt=true;
    await super.prepareImage();
    this.hashes = {};
    for (const [tag,base] of [[release,oldDir],[candidate,join(this.directory,'image')]]) {
      this.hashes[tag]=await Promise.all(binaries.map(f=>digest(join(base,'bin',f))));
    }
    assert.notEqual(this.hashes[release][0],this.hashes[candidate][0]);
    this.emit('packages',{binaries,hashes:this.hashes});
    await this.configuration();
  }

  async container(node) {
    assert.ok(this.nodes.includes(node));
    const id = await this.compose(['ps','-a','-q',node],{cleanup:true});
    assert.match(id,/^[a-f0-9]{12,64}$/);
    return id;
  }

  async inspectNode(node) {
    const id = await this.container(node);
    const mounts = JSON.parse(await this.command('docker',
      ['inspect','--format','{{json .Mounts}}',id],{cleanup:true}));
    const data = mounts.find(m=>m.Destination==='/var/lib/coworkerd');
    assert.ok(data?.Name?.includes(this.project) && data.Name.includes(node), 'node data mount');
    if (this.volumes.has(node)) assert.equal(data.Name,this.volumes.get(node), 'data volume changed');
    this.volumes.set(node,data.Name);
    return id;
  }

  async verify(node) {
    const id = await this.inspectNode(node);
    const tag = this.versions[node];
    const version = await this.compose(['exec','-T',node,'coworkerd','--version']);
    if (tag === release) assert.match(version,/\b0\.7\.2\b/);
    const list = await this.compose(['exec','-T',node,'sha256sum',
      ...binaries.map(b=>'/opt/coworkerd/bin/'+b)]);
    assert.deepEqual(list.split('\n').map(s=>s.slice(0,64)),this.hashes[tag],node+' package mismatch');
    const {membership} = await this.state(node);
    const {instance,epoch} = membership;
    assert.ok(instance && BigInt(epoch)>0n);
    const prior=this.generations.get(node);
    if (prior) {
      assert.notEqual(id,prior.id);
      assert.notEqual(instance,prior.instance);
      assert.ok(BigInt(epoch)>BigInt(prior.epoch));
    }
    this.generations.set(node,{id,instance,epoch});
    this.emit('boot',{node,tag,version,epoch,from:prior?.epoch,volume:this.volumes.get(node),id});
  }

  async readAudit() {
    const requests=JSON.parse(await this.compose(['exec','-T','u5-audit','node','/audit.mjs','read'],
      {maxBuffer:16<<20,cleanup:true}));
    assert.ok(requests.length>=this.deletes.length,'DELETE trace truncated');
    if (this.deletes.length) {
      const {version,...last}=this.deletes.at(-1);
      assert.deepEqual(requests[this.deletes.length-1], last, 'DELETE trace reset');
    }
    for (const row of requests.slice(this.deletes.length)) {
      assert.ok(this.nodes.includes(row.node));
      this.deletes.push({...row,version:this.versions[row.node]});
    }
    return this.deletes.length;
  }

  async stopAndCount(node) {
    const id=await this.container(node);
    const at=Date.now();
    this.emit('drain',{node,at,tag:this.versions[node]});
    let span;
    try {
      await this.compose(['stop','--timeout','55',node],{timeout:85000,cleanup:true});
    } finally {
      span=await this.logs.save(this,node,id,at);
    }
    const code=await this.command('docker',['inspect','--format','{{.State.ExitCode}}',id],{cleanup:true});
    assert.equal(code,'0',node+' normal stop');
    return span;
  }

  async roll(node,tag,step='503-normal-stop') {
    assert.ok(this.nodes.includes(node) && [release,candidate].includes(tag));
    await stablePeers(this,step,node,this.emit);
    await waitForPartners(this,step+'-before',this.emit);
    const span=await this.stopAndCount(node);
    await this.readAudit(); // Fix the departing node's last DELETE to the old package.
    this.versions[node]=tag;
    await this.configuration();
    await this.compose(['up','-d','--no-deps','--force-recreate','--wait','--wait-timeout','150',node],
      {timeout:190000});
    await this.refreshUrl(node);
    await waitForDurableMembership(this);
    await this.verify(node);
    await waitForCurrent(this,step,this.emit);
    span.end=Date.now();
    // The authenticated state reply and current generation establish
    // membership and liveness. Start the shortfall clock immediately.
    await waitForPartners(this,step+'-rejoined',this.emit);
  }

  async finish() {
    const errors=[];
    for (const node of this.nodes) {
      try { await this.stopAndCount(node); }
      catch(e) { errors.push(e); }
    }
    try { await this.readAudit(); } catch(e) { errors.push(e); }
    const summary=this.logs.count(true);
    const current = await Promise.all(this.nodes.map(node=>this.container(node)));
    this.allCounted = current.every(id=>this.logs.seen.has(id));
    assert.ok(this.allCounted, 'missing final node stream');
    if (errors.length) throw new AggregateError(errors,'could not drain or count every node');
    return summary;
  }

  async close() {
    if (this.started && !this.allCounted) {
      this.emit('retained',{project:this.project,reason:'incomplete log capture'});
      return;
    }
    try { await super.close(); }
    finally {
      if (this.oldBuilt) {
        // super.close() already removed the temporary working directory.
        const command = (program, args, options) =>
          this.command(program, args, { ...options, cwd: import.meta.dirname });
        await removeFixtureImage(command, this.oldImage, this.project);
      }
    }
  }
}
