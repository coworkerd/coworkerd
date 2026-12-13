import { setTimeout as delay } from 'node:timers/promises';

function formatOutput(label, result) {
  const parts = [];
  if (result?.stdout) parts.push(`stdout:\n${result.stdout}`);
  if (result?.stderr) parts.push(`stderr:\n${result.stderr}`);
  return `${label}:\n${parts.length > 0 ? parts.join('\n') : '(no output)'}`;
}

function parseContainerState(raw) {
  let state;
  try {
    state = JSON.parse(raw);
  } catch (error) {
    throw new Error(`Could not parse container state JSON (${error.message}): ${raw}`, { cause: error });
  }
  return {
    status: state.Status ?? 'unknown',
    running: state.Running === true,
    exitCode: state.ExitCode,
    startedAt: state.StartedAt ?? '',
    finishedAt: state.FinishedAt ?? '',
    error: state.Error ?? '',
  };
}

function summarizeState(state) {
  const fields = [
    `status=${state.status}`,
    `running=${state.running}`,
    `exitCode=${state.exitCode}`,
    `startedAt=${state.startedAt}`,
    `finishedAt=${state.finishedAt}`,
  ];
  if (state.error) fields.push(`error=${state.error}`);
  return fields.join(' ');
}

async function resolveContainerId(runner, service) {
  const ps = await runner.compose(['ps', '-a', '-q', service], { cleanup: true });
  return ps.stdout.split(/\s+/).find(Boolean) ?? '';
}

async function inspectContainer(runner, containerId) {
  const result = await runner.command('docker', ['inspect', '--format', '{{json .State}}', containerId],
    { cleanup: true });
  return parseContainerState(result.stdout);
}

// `docker compose start storage` re-runs the one-shot `secrets` dependency
// (`condition: service_completed_successfully`) and has been observed to exit 0
// while leaving `storage` stopped. Start only the storage service without
// dependencies, verify container state (retrying once via `docker start` with
// full Compose output logged), and wait until its S3 port accepts connections
// (SeaweedFS 4.48's resumed single-node master waits a randomized Raft
// election timeout of 10-20 s without `-master.peers=none`).
export async function startStoppedStorage(runner, {
  service = 'storage',
  probeService = 'apiserver',
  storageHost = service,
  storagePort = 8333,
  waitForReady = true,
  readyTimeoutMs = 45000,
  pollIntervalMs = 250,
  warn = console.warn,
  sleep = delay,
  now = () => performance.now(),
} = {}) {
  if (!/^[A-Za-z0-9._-]+$/.test(storageHost)) {
    throw new Error(`invalid storage host: ${storageHost}`);
  }
  if (!Number.isInteger(storagePort) || storagePort <= 0 || storagePort > 65535) {
    throw new Error(`invalid storage port: ${storagePort}`);
  }

  const composeResult = await runner.compose(['up', '-d', '--no-deps', service], { cleanup: true });
  const outputs = [formatOutput(`docker compose up -d --no-deps ${service}`, composeResult)];

  const containerId = await resolveContainerId(runner, service);
  if (!containerId) {
    throw new Error(`${service} container not found after restart\n${outputs.join('\n')}`);
  }

  let retried = false;
  const ensureRunning = async reason => {
    let state = await inspectContainer(runner, containerId);
    if (state.running) return state;

    if (!retried) {
      retried = true;
      warn(`${service} container ${containerId} is not running after ${reason} (${summarizeState(state)}); ` +
        `retrying once with docker start\n${outputs.join('\n')}`);
      const retryResult = await runner.command('docker', ['start', containerId], { cleanup: true });
      outputs.push(formatOutput(`docker start ${containerId}`, retryResult));
      state = await inspectContainer(runner, containerId);
      if (state.running) return state;
    }

    throw new Error(`${service} container ${containerId} stayed stopped after ${reason} ` +
      `(${summarizeState(state)})\n${outputs.join('\n')}`);
  };

  await ensureRunning(`compose up -d --no-deps ${service}`);
  if (!waitForReady) return { containerId, retried, outputs };

  const deadline = now() + readyTimeoutMs;
  let lastProbeError;
  for (;;) {
    try {
      await runner.compose(
        ['exec', '-T', probeService, 'bash', '-c', `exec 3<>/dev/tcp/${storageHost}/${storagePort} && exec 3>&-`],
        { cleanup: true, timeout: 5000 },
      );
      return { containerId, retried, outputs };
    } catch (error) {
      lastProbeError = error;
    }
    const state = await ensureRunning(`${storageHost}:${storagePort} readiness probe`);
    if (now() >= deadline) {
      throw new Error(`${service} did not accept connections on ${storageHost}:${storagePort} within ` +
        `${readyTimeoutMs} ms (${summarizeState(state)}; last probe: ${lastProbeError.message})\n${outputs.join('\n')}`);
    }
    await sleep(pollIntervalMs);
  }
}
