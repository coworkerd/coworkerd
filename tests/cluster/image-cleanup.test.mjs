import assert from 'node:assert/strict';
import { test } from 'node:test';
import { removeFixtureImage } from './image-cleanup.mjs';

test('removes an unused fixture image without inspecting or deleting containers', async () => {
  const calls = [];
  assert.equal(await removeFixtureImage(async (...args) => { calls.push(args); }, 'fixture:one', 'project-one'), true);
  assert.deepEqual(calls, [['docker', ['image', 'rm', 'fixture:one'], { cleanup: true }]]);
});

for (const message of ['image is in use by a container', 'image is being used by running container abc']) {
  test(`retains shared image only after confirming fixture teardown: ${message}`, async () => {
    const calls = [], warnings = [];
    const result = await removeFixtureImage(async (program, args, options) => {
      calls.push([program, args, options]);
      if (args[0] === 'image') throw new Error(message);
      return '';
    }, 'fixture:one', 'project-one', warning => warnings.push(warning));
    assert.equal(result, false);
    assert.deepEqual(calls, [
      ['docker', ['image', 'rm', 'fixture:one'], { cleanup: true }],
      ['docker', ['ps', '-a', '-q', '--filter', 'label=com.docker.compose.project=project-one'], { cleanup: true }],
    ]);
    assert.equal(warnings.length, 1);
    assert.match(warnings[0], /Retained image artifact fixture:one/);
  });
}

test('a surviving fixture container still fails cleanup', async () => {
  const error = new Error('image is in use by a container');
  await assert.rejects(removeFixtureImage(async (_program, args) => {
    if (args[0] === 'image') throw error;
    return 'owned-container\n';
  }, 'fixture:one', 'project-one', () => assert.fail('must not warn and continue')), e => e === error);
});

test('failure to inspect fixture containers is not treated as complete teardown', async () => {
  const inspectError = new Error('daemon unavailable');
  await assert.rejects(removeFixtureImage(async (_program, args) => {
    if (args[0] === 'image') throw new Error('image is in use by a container');
    throw inspectError;
  }, 'fixture:one', 'project-one'), e => e === inspectError);
});

test('unrelated image-removal errors remain failures', async () => {
  const error = new Error('permission denied');
  await assert.rejects(removeFixtureImage(async (_program, args) => {
    assert.equal(args[0], 'image');
    throw error;
  }, 'fixture:one', 'project-one'), e => e === error);
});
