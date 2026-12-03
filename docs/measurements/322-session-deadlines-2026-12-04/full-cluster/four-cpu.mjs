import assert from 'node:assert/strict';
import {appendFile} from 'node:fs/promises';
import {Cluster} from 'LOCAL_ROOT/codes/coworkerd-322-full-cluster/tests/cluster/cluster.mjs';
const originalStart = Cluster.prototype.start;
Cluster.prototype.start = async function (...args) {
  const configured = Number(this.nodeComposeResources?.cpus ?? 4);
  const cpus = configured > 0 ? Math.min(4, configured) : 4;
  this.nodeComposeResources = {...this.nodeComposeResources, cpus};
  await originalStart.apply(this, args);
  const records = [];
  for (const node of this.nodes) {
    const id = await this.compose(['ps','-q',node]);
    const nanoCpus = Number(await this.command('docker',['inspect','--format','{{.HostConfig.NanoCpus}}',id]));
    const cpuMax = await this.compose(['exec','-T',node,'cat','/sys/fs/cgroup/cpu.max']);
    assert.equal(nanoCpus, cpus * 1e9);
    assert.equal(cpuMax.trim(), String(cpus * 100000) + ' 100000');
    records.push({node,nanoCpus,cpuMax:cpuMax.trim()});
  }
  await appendFile(process.env.COW296_QUOTA_RECORD, JSON.stringify({project:this.project,records})+'\n');
};
