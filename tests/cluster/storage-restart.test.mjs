import assert from 'node:assert/strict';
import { test } from 'node:test';
import { startStoppedStorage } from './storage-restart.mjs';

function stateJson({
  status = 'running',
  running = status === 'running',
  exitCode = 0,
  startedAt = '2026-12-12T22:15:37Z',
  finishedAt = '2026-12-12T22:15:35Z',
  error = '',
} = {}) {
  return JSON.stringify({
    Status: status,
    Running: running,
    ExitCode: exitCode,
    StartedAt: startedAt,
    FinishedAt: finishedAt,
    Error: error,
  });
}

test('starts storage without dependencies, verifies running state, and waits for S3 readiness', async () => {
  const calls = [];
  const warnings = [];
  let probeAttempts = 0;
  const runner = {
    async compose(args, opts) {
      calls.push(['compose', args, opts]);
      if (args[0] === 'up') return { stdout: '', stderr: 'Container test-storage-1 Started' };
      if (args[0] === 'ps') return { stdout: 'cid-storage-1', stderr: '' };
      if (args[0] === 'exec') {
        probeAttempts += 1;
        if (probeAttempts < 3) throw new Error('connect: Connection refused');
        return { stdout: '', stderr: '' };
      }
      assert.fail(`unexpected compose call: ${args.join(' ')}`);
    },
    async command(program, args, opts) {
      calls.push([program, args, opts]);
      assert.equal(program, 'docker');
      assert.equal(args[0], 'inspect');
      return { stdout: stateJson({ status: 'running' }), stderr: '' };
    },
  };

  let fakeNow = 0;
  const result = await startStoppedStorage(runner, {
    readyTimeoutMs: 500,
    pollIntervalMs: 250,
    warn: message => warnings.push(message),
    now: () => fakeNow,
    sleep: async ms => { fakeNow += ms; },
  });

  assert.equal(result.containerId, 'cid-storage-1');
  assert.equal(result.retried, false);
  assert.deepEqual(warnings, []);
  assert.deepEqual(calls[0], ['compose', ['up', '-d', '--no-deps', 'storage'], { cleanup: true }]);
  assert.deepEqual(calls[1], ['compose', ['ps', '-a', '-q', 'storage'], { cleanup: true }]);
  assert.deepEqual(calls[2], ['docker', ['inspect', '--format', '{{json .State}}', 'cid-storage-1'], { cleanup: true }]);
  assert.equal(probeAttempts, 3);
});

test('retries once via docker start and logs Compose output when storage stays stopped', async () => {
  const warnings = [];
  const dockerCalls = [];
  let startedByRetry = false;
  const runner = {
    async compose(args) {
      if (args[0] === 'up') return { stdout: 'up-stdout', stderr: 'Container test-storage-1 Running' };
      if (args[0] === 'ps') return { stdout: 'cid-storage-2', stderr: '' };
      if (args[0] === 'exec') return { stdout: '', stderr: '' };
      assert.fail(`unexpected compose call: ${args.join(' ')}`);
    },
    async command(program, args) {
      dockerCalls.push([program, args]);
      if (args[0] === 'inspect') {
        return {
          stdout: stateJson(startedByRetry
            ? { status: 'running', running: true }
            : { status: 'exited', running: false, exitCode: 0 }),
          stderr: '',
        };
      }
      if (args[0] === 'start') {
        startedByRetry = true;
        return { stdout: 'cid-storage-2', stderr: '' };
      }
      assert.fail(`unexpected docker call: ${args.join(' ')}`);
    },
  };

  let fakeNow = 0;
  const result = await startStoppedStorage(runner, {
    readyTimeoutMs: 500,
    pollIntervalMs: 250,
    warn: message => warnings.push(message),
    now: () => fakeNow,
    sleep: async ms => { fakeNow += ms; },
  });

  assert.equal(result.retried, true);
  assert.equal(warnings.length, 1);
  assert.match(warnings[0], /storage container cid-storage-2 is not running/);
  assert.match(warnings[0], /status=exited running=false exitCode=0/);
  assert.match(warnings[0], /Container test-storage-1 Running/);
  assert.match(warnings[0], /up-stdout/);
  assert.deepEqual(dockerCalls.filter(([, args]) => args[0] === 'start'), [
    ['docker', ['start', 'cid-storage-2']],
  ]);
});

test('detects a container exiting mid-startup during readiness polling and recovers on single retry', async () => {
  const warnings = [];
  let inspectCount = 0;
  let retried = false;
  let execCount = 0;
  const runner = {
    async compose(args) {
      if (args[0] === 'up') return { stdout: '', stderr: 'compose-up-msg' };
      if (args[0] === 'ps') return { stdout: 'cid-storage-3', stderr: '' };
      if (args[0] === 'exec') {
        execCount += 1;
        if (!retried) throw new Error('Connection refused');
        return { stdout: '', stderr: '' };
      }
      assert.fail(`unexpected compose call: ${args.join(' ')}`);
    },
    async command(_program, args) {
      if (args[0] === 'inspect') {
        inspectCount += 1;
        // First inspect right after compose up sees running; second inspect after probe fails sees exited.
        const running = inspectCount === 1 || retried;
        return { stdout: stateJson({ status: running ? 'running' : 'exited', running }), stderr: '' };
      }
      if (args[0] === 'start') {
        retried = true;
        return { stdout: 'cid-storage-3', stderr: '' };
      }
      assert.fail(`unexpected docker call: ${args.join(' ')}`);
    },
  };

  let fakeNow = 0;
  const result = await startStoppedStorage(runner, {
    readyTimeoutMs: 500,
    pollIntervalMs: 250,
    warn: message => warnings.push(message),
    now: () => fakeNow,
    sleep: async ms => { fakeNow += ms; },
  });

  assert.equal(result.retried, true);
  assert.equal(execCount, 2);
  assert.equal(warnings.length, 1);
  assert.match(warnings[0], /storage:8333 readiness probe/);
  assert.match(warnings[0], /compose-up-msg/);
});

test('fails immediately with both Compose and docker start diagnostics if storage stays stopped after retry', async () => {
  const warnings = [];
  let execCalled = false;
  const runner = {
    async compose(args) {
      if (args[0] === 'up') return { stdout: '', stderr: 'compose-silent-noop' };
      if (args[0] === 'ps') return { stdout: 'cid-storage-4', stderr: '' };
      if (args[0] === 'exec') {
        execCalled = true;
        return { stdout: '', stderr: '' };
      }
      assert.fail(`unexpected compose call: ${args.join(' ')}`);
    },
    async command(_program, args) {
      if (args[0] === 'inspect') {
        return { stdout: stateJson({ status: 'exited', running: false, exitCode: 1, error: 'startup error' }), stderr: '' };
      }
      if (args[0] === 'start') {
        return { stdout: 'cid-storage-4', stderr: 'docker-start-stderr' };
      }
      assert.fail(`unexpected docker call: ${args.join(' ')}`);
    },
  };

  await assert.rejects(
    startStoppedStorage(runner, { warn: message => warnings.push(message), sleep: async () => {} }),
    error => {
      assert.match(error.message, /cid-storage-4 stayed stopped/);
      assert.match(error.message, /status=exited running=false exitCode=1/);
      assert.match(error.message, /error=startup error/);
      assert.match(error.message, /compose-silent-noop/);
      assert.match(error.message, /docker-start-stderr/);
      return true;
    },
  );
  assert.equal(execCalled, false);
  assert.equal(warnings.length, 1);
});

test('reports timeout diagnostics when container stays running but S3 port never opens', async () => {
  let fakeNow = 0;
  const runner = {
    async compose(args) {
      if (args[0] === 'up') return { stdout: '', stderr: 'compose-up-ok' };
      if (args[0] === 'ps') return { stdout: 'cid-storage-5', stderr: '' };
      if (args[0] === 'exec') throw new Error('tcp connect failed');
      assert.fail(`unexpected compose call: ${args.join(' ')}`);
    },
    async command(_program, args) {
      assert.equal(args[0], 'inspect');
      return { stdout: stateJson({ status: 'running', running: true }), stderr: '' };
    },
  };

  await assert.rejects(
    startStoppedStorage(runner, {
      readyTimeoutMs: 500,
      pollIntervalMs: 250,
      now: () => fakeNow,
      sleep: async ms => { fakeNow += ms; },
    }),
    error => {
      assert.match(error.message, /storage did not accept connections on storage:8333 within 500 ms/);
      assert.match(error.message, /status=running running=true/);
      assert.match(error.message, /tcp connect failed/);
      assert.match(error.message, /compose-up-ok/);
      return true;
    },
  );
});

test('supports waitForReady: false for cleanup restarts without probing apiserver', async () => {
  let execCalled = false;
  const runner = {
    async compose(args) {
      if (args[0] === 'up') return { stdout: '', stderr: '' };
      if (args[0] === 'ps') return { stdout: 'cid-storage-6', stderr: '' };
      if (args[0] === 'exec') {
        execCalled = true;
        return { stdout: '', stderr: '' };
      }
      assert.fail(`unexpected compose call: ${args.join(' ')}`);
    },
    async command(_program, args) {
      assert.equal(args[0], 'inspect');
      return { stdout: stateJson({ status: 'running', running: true }), stderr: '' };
    },
  };

  const result = await startStoppedStorage(runner, { waitForReady: false });
  assert.equal(result.containerId, 'cid-storage-6');
  assert.equal(execCalled, false);
});

test('fails with Compose output if storage container id cannot be resolved', async () => {
  const runner = {
    async compose(args) {
      if (args[0] === 'up') return { stdout: '', stderr: 'no such service' };
      if (args[0] === 'ps') return { stdout: '', stderr: '' };
      assert.fail(`unexpected compose call: ${args.join(' ')}`);
    },
    async command() {
      assert.fail('must not inspect without a container id');
    },
  };

  await assert.rejects(
    startStoppedStorage(runner),
    error => {
      assert.match(error.message, /storage container not found after restart/);
      assert.match(error.message, /no such service/);
      return true;
    },
  );
});

test('rejects invalid storage host or port before invoking Compose', async () => {
  const runner = {
    async compose() { assert.fail('must not invoke compose'); },
    async command() { assert.fail('must not invoke docker'); },
  };
  await assert.rejects(startStoppedStorage(runner, { storageHost: 'storage; rm -rf /' }), /invalid storage host/);
  await assert.rejects(startStoppedStorage(runner, { storagePort: 70000 }), /invalid storage port/);
});
