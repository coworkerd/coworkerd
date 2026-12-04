import assert from 'node:assert/strict';
import { test } from 'node:test';
import { seccompAuditSince } from './seccomp-audit.mjs';

test('retains kernel and journal seccomp records from the cluster window', async () => {
  const output = await seccompAuditSince(async (program, args) => {
    assert.equal(program, 'sudo');
    assert.equal(args[0], '-n');
    assert.equal(args[args.indexOf('--since') + 1], '@1796332458');
    if (args[1] === 'dmesg') {
      return 'audit: type=1326 pid=321 arch=c000003e syscall=12 sig=31\naudit: type=1400 apparmor="STATUS"';
    }
    assert.equal(args[1], 'journalctl');
    assert.ok(args.includes('_TRANSPORT=audit'));
    return 'audit[456]: SECCOMP arch=c00000b7 syscall=214 sig=31\naudit[789]: unrelated';
  }, 1796332458939);
  assert.match(output, /type=1326 pid=321 arch=c000003e syscall=12 sig=31/);
  assert.match(output, /SECCOMP arch=c00000b7 syscall=214 sig=31/);
  assert.doesNotMatch(output, /apparmor|unrelated/);
});

test('distinguishes an accessible empty source from an unavailable source', async () => {
  const output = await seccompAuditSince(async (program) => {
    if (program === 'dmesg') return '';
    throw new Error(`${program} unavailable\nunfiltered output`);
  }, 1796332458939);
  assert.match(output, /dmesg: 0 seccomp records/);
  assert.match(output, /journalctl unavailable/);
  assert.doesNotMatch(output, /unfiltered output/);
});
