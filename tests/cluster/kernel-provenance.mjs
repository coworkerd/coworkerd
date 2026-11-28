import { readFile } from 'node:fs/promises';
import { join } from 'node:path';

const legacyRelease = 'kernel-v1.20261114.1-74e5fd2112ec-run-46151891893-1';

export async function readKernelPin(checkout) {
  try {
    return JSON.parse(await readFile(join(checkout, 'kernel/artifacts.json'), 'utf8'));
  } catch (error) {
    if (error.code !== 'ENOENT') throw error;
    // Comparison runs can still point at a product checkout from before the fork pin.
    return JSON.parse(await readFile(join(checkout, 'patches/workerd/artifacts.json'), 'utf8'));
  }
}

export function matchesKernelPin(archive, pin) {
  if (pin.workerdCommit === undefined) {
    return archive.patchSeriesSha256 === pin.patchSeriesSha256 && archive.upstreamCommit === pin.upstreamCommit;
  }
  return archive.workerdTree === pin.workerdTree && (archive.workerdCommit === pin.workerdCommit ||
    (archive.workerdCommit === undefined && pin.releaseTag === legacyRelease &&
      archive.releaseTag === legacyRelease.split('-run-')[0]));
}
