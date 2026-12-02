from pathlib import Path
r=Path(__file__).parent
s=(r/'http-targeted.mjs').read_text()
s=s.replace("import { appendFile, mkdir, mkdtemp, readFile, writeFile }", "import { appendFile, mkdir, mkdtemp, readFile, writeFile, open }")
s="import { spawn } from 'node:child_process';\n"+s
s=s.replace("const widths = [8, 32];", "const widths = [8, 32];\nconst fixedCopy = inputs.fixedCopy === true;")
s=s.replace('const { processId, generation, pid, dispatchedCount, state: phase, binarySha256 } = ordinary[0];','const { processId, generation, pid, dispatchedCount, state: phase, binarySha256, lifecycle } = ordinary[0];\n  await appendFile(join(globalThis.trialEvidence, node + "-states.jsonl"), JSON.stringify({atHostMs: Date.now(), state}) + "\\n");')
s=s.replace('generation, pid }, dispatchedCount };','generation, pid }, dispatchedCount, lifecycle };')
s=s.replace("assert.equal(measured.clientCpuMax, '600000 100000');", """if (fixedCopy) {
      const a = before[owner].lifecycle, b = after[owner].lifecycle;
      for (const x of [a, b]) {
        assert.equal(x.copyCpuCapacityPermille, 700);
        assert.equal(x.copyThreads, 1);
        assert.equal(x.copyOwners.length, 1);
      }
      assert.equal(a.copyThreadStarts, b.copyThreadStarts, 'no copy starts during warm or measured load');
      assert.equal(a.copyOwners[0].instance, b.copyOwners[0].instance);
    }
    assert.equal(measured.clientCpuMax, '600000 100000');""")
s=s.replace('async function trial(side, round) {\n  const input', '''async function trial(side, round) {
  globalThis.trialEvidence = join(state, 'trial-' + round + '-' + side);
  await mkdir(globalThis.trialEvidence);
  const input''')
s=s.replace('  } finally {\n    await cluster.close();', '''  } finally {
    try {
      const log = await open(join(globalThis.trialEvidence, 'cluster.log'), 'wx');
      try {
        await new Promise((resolve, reject) => {
          const proc = spawn('docker', cluster.composeArgs(['logs', '--no-color']), {
            cwd: cluster.directory, env: cluster.env, stdio: ['ignore', log.fd, log.fd] });
          proc.on('error', reject);
          proc.on('close', code => code === 0 ? resolve() : reject(new Error('log export ' + code)));
        });
      } finally { await log.close(); }
      await cluster.compose(['cp', owner + ':/var/lib/coworkerd/logs', join(globalThis.trialEvidence, 'child-logs')]);
    } finally { await cluster.close(); }''')
(r/'http-experiments.mjs').write_text(s)
c=(r/'client.mjs').read_text().replace('main, busiest };','main, busiest, threads };')
assert c!=(r/'client.mjs').read_text()
(r/'client-experiments.mjs').write_text(c)
