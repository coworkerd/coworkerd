import assert from 'node:assert/strict';
import test from 'node:test';
import { withBarriers } from './barriers.mjs';
import { checkPages } from './takeover.mjs';

// A single indispensable partner. Each successor must begin a new scan.
// The page producer and the independent expected set use different inputs.
for (const notice of ['before retry', 'during retry']) {
  test('interrupt a hint, retire the first root ' + notice, async () => {
    let stopped = false;
    let paused = false;
    const processes = new Map([['x', {
      stop() { stopped = true; },
      restore() { stopped = false; },
    }], ['y', {
      stop() { paused = true; },
      restore() { paused = false; },
    }]]);
    await withBarriers('takeover', async b => {
      const held = new Set(['a', 'b', 'c', 'd', 'e', 'f']);
      const hints = [];
      const atCreate = new Map();
      const terms = new Map([[1, 'old']]);
      const first = b.hold(b.step('x', 'hint', 'd', 1));
      const boundary = b.hold(b.step('y', 'hint', 'b', 1));
      const final = b.hold(b.step('y', 'hint', 'f', 1));
      const write = b.hold(b.step('y', 'hint-write', 'f', 1));
      const required = ['b', 'c', 'd', 'e', 'f'];

      async function finish(node, candidate) {
        const pages = [];
        let cursor = '';
        do {
          const remaining = [...held].filter(object => object > cursor);
          const { names, nextAfter } = await b.listPage(
            b.step(node, 'finish', candidate, pages.length + 1), remaining, 2);
          const databases = names.map(object => ({ object, number: 0 }));
          pages.push({ cursor, next: nextAfter ?? '', databases });
          for (const object of names) {
            await b.reach(b.step(node, 'hint', object, 1), { candidate });
            if (stopped && node === 'x') return pages;
            await b.reach(b.step(node, 'hint-write', object, 1), { candidate });
            assert.ok(!paused);
            hints.push({ object, term: candidate, commit: 0, due: 0 });
          }
          cursor = nextAfter;
        } while (cursor);
        assert.ok(!terms.has(candidate));
        terms.set(candidate, node);
        atCreate.set(candidate, structuredClone(hints));
        return pages;
      }

      const interrupted = finish('x', 2);
      assert.deepEqual(await first.reached, { candidate: 2 });
      await first.stop('kill');
      first.release();
      const partial = await interrupted;
      assert.equal(partial.length, 2);
      assert.ok(!terms.has(2));
      // No create was sent. The next proposer still competes for slot 2.
      if (notice === 'before retry') held.delete('a');
      const retry = finish('y', 2);
      await boundary.reached;
      if (notice === 'during retry') {
        assert.ok(held.has('a'));
        held.delete('a');
      }
      assert.deepEqual([...held], required);
      boundary.release();
      await final.reached;
      assert.ok(!terms.has(2), 'opened during final hint create');
      final.release();
      assert.deepEqual(await write.reached, { candidate: 2 });
      await write.stop();
      assert.ok(paused && !terms.has(2), 'opened before the final hint reached storage');
      assert.ok(!hints.some(h => h.term === 2 && h.object === 'f'));
      await write.restore();
      write.release();
      const pages = await retry;
      assert.equal(terms.get(2), 'y');
      assert.deepEqual(pages[0].databases.map(db => db.object),
        notice === 'before retry' ? ['b', 'c'] : ['a', 'b']);
      checkPages(pages, required, 2, atCreate.get(2));

      const wrongCursor = pages.map((page, i) => i === 1 ? { ...page, cursor: 'stale' } : page);
      assert.throws(() => checkPages(wrongCursor, required, 2, hints), /skipped finish page/);
      const missing = pages.map(page => ({ ...page, databases: page.databases.filter(db => db.object !== 'd') }));
      assert.throws(() => checkPages(missing, required, 2, hints), /omitted root d/);
      for (const object of required) {
        // Neither an earlier term's hint nor a normal upload hint suffices.
        const incomplete = hints.filter(h => h.term !== 2 || h.object !== object);
        incomplete.push({ object, term: 2, commit: 1, due: 0 }, { object, term: 2, commit: 0, due: 42 });
        assert.throws(() => checkPages(pages, required, 2, incomplete), /OPEN before hint/);
      }
    }, { processes });
    assert.equal(stopped, false);
  });
}
