import assert from 'node:assert/strict';
import test from 'node:test';
import { checkOpening, covers } from './takeover.mjs';

const partners = ['a', 'b', 'c'];
const term = { number: 1, owner: 'old', partners, confirmations: 2, start: 'open' };

// One independently confirmed root per minimum disk set. Each partner
// uploads its own actual records, even if its reply never arrives.
const disks = { a: ['ab', 'ac'], b: ['ab', 'bc'], c: ['ac', 'bc'] };
const confirmed = ['ab', 'ac', 'bc'];

function proposal(owner, number) {
  return { owner, number, partners: ['b', 'c', 'd'], confirmations: 2 };
}

function attempt(owner, number) {
  return { owner, number, op: 'term', cursor: number - 1, uploaded: [], delivered: [], replies: [], hints: [] };
}

function verify(s, lane) {
  const history = s.terms.slice(0, lane.number - 1);
  const answers = lane.replies.map(node => ({
    node, databases: records(s, lane.cursor, node).map(object => ({ object, number: 0 })),
  }));
  checkOpening({ history, candidate: lane.number, asked: lane.asked, answers,
    confirmed: s.confirmed, bucket: new Set(s.bucket), hints: lane.hints });
}

// The first successor can itself confirm a new write before it stops.
// Its partner set differs from the original owner's.
function records(s, number, node) {
  if (number === 1) return disks[node];
  return node !== 'd' && s.confirmed.includes('bc-new') ? ['bc-new'] : [];
}

function insert(list, ...items) {
  for (const item of items) if (!list.includes(item)) list.push(item);
  list.sort();
}

// A stop leaves a dispatched conditional create in flight. Only its store
// effect survives. An already requested finish can still publish data.
function* moves(s, i) {
  const lane = s.lanes[i];
  if (lane.asked) {
    const old = s.terms[lane.cursor - 1];
    for (const id of old.partners) {
      if (!lane.uploaded.includes(id)) yield ['upload', id];
      else if (!lane.delivered.includes(id)) yield ['reply', id];
    }
  }
  if (['term', 'void', 'hints', 'open'].includes(lane.op)) {
    yield [lane.op];
  }
}

function advance(s, i, op, id, seen) {
  const lane = s.lanes[i];
  const late = i === 0 && s.lanes.length === 2;
  if (late) seen.add('late ' + op);
  const old = s.terms[lane.cursor - 1];
  switch (op) {
    case 'term': {
      const winner = s.terms[lane.number - 1] ??= proposal(lane.owner, lane.number);
      if (winner.owner !== lane.owner) {
        seen.add('term conflict');
        if (late) lane.op = 'done';
        else s.lanes[i] = attempt(lane.owner, s.terms.length + 1);
        return;
      }
      lane.op = 'void';
      break;
    }
    case 'void':
      old.start ??= 'void';
      if (old.start === 'open') {
        lane.op = 'finish';
        if (!late) lane.asked = lane.cursor;
      } else --lane.cursor;
      break;
    case 'upload':
      insert(s.bucket, ...records(s, old.number, id));
      insert(lane.uploaded, id);
      return;
    case 'reply':
      insert(lane.delivered, id);
      for (const write of records(s, old.number, id)) {
        assert.ok(s.bucket.includes(write), 'reply before upload');
      }
      if (late || lane.op !== 'finish') return;
      insert(lane.replies, id);
      if (lane.replies.length === old.partners.length - old.confirmations + 1) lane.op = 'hints';
      return;
    case 'hints':
      if (late) break;
      for (const node of lane.replies) {
        for (const object of records(s, old.number, node)) {
          lane.hints.push({ object, term: lane.number, commit: 0, due: 0 });
        }
      }
      lane.op = 'open';
      break;
    case 'open': {
      const mine = s.terms[lane.number - 1];
      mine.start ??= 'open';
      if (mine.start === 'open') {
        verify(s, lane);
        seen.add('recovered ' + lane.cursor);
      } else {
        seen.add('open lost');
      }
      // Deliver the delayed result to a resuming process. A stopped
      // owner cannot serve even when its request won before the VOID.
      lane.op = mine.start === 'void' ? 'superseded' : late ? 'done' : 'served';
      return;
    }
  }
  if (late) lane.op = 'done';
}

test('two successors, three independent uploads and replies, late term, VOID and OPEN', t => {
  const visited = new Set();
  const seen = new Set();
  let edges = 0;
  function visit(s) {
    // Equal prefixes have the same durable files, process state and pending
    // operations. Check every OPEN edge before merging equivalent states.
    const key = JSON.stringify(s);
    if (visited.has(key)) return;
    visited.add(key);
    if (s.lanes.length === 1) {
      const next = structuredClone(s);
      next.lanes.push(attempt('y', s.terms.length + 1));
      if (s.lanes[0].op === 'served') {
        ++edges;
        visit(structuredClone(next)); // stopped immediately after OPEN
        next.confirmed.push('bc-new');
      }
      ++edges;
      visit(next);
    }
    let enabled = false;
    for (const i of s.lanes.keys()) {
      for (const [op, id] of moves(s, i)) {
        const next = structuredClone(s);
        advance(next, i, op, id, seen);
        if (op === 'open' && next.terms[next.lanes[i].number - 1].start === 'void') {
          assert.equal(next.lanes[i].op, 'superseded', 'ignored VOID');
        }
        enabled = true;
        ++edges;
        visit(next);
      }
    }
    if (!enabled && s.lanes.length === 2) {
      const winner = s.terms.at(-1);
      assert.equal(winner.owner, 'y');
      assert.equal(winner.start, 'open');
    }
  }
  visit({ terms: [term, proposal('abandoned', 2)], lanes: [attempt('x', 3)], bucket: [], confirmed });
  for (const event of ['late term', 'late void', 'late open', 'late upload', 'late reply',
    'open lost', 'term conflict', 'recovered 1', 'recovered 3']) assert.ok(seen.has(event), event);
  t.diagnostic(visited.size + ' states, ' + edges + ' transitions');
});

test('all recorded partner subsets, including a local answer, a duplicate and an outsider', () => {
  for (const [count, confirmations, needed] of [[1, 1, 1], [2, 1, 2], [3, 2, 2], [3, 1, 3], [3, 3, 1]]) {
    const old = { ...term, partners: partners.slice(0, count), confirmations };
    for (let mask = 0; mask < 1 << count; ++mask) {
      const replies = old.partners.filter((_, i) => mask & 1 << i);
      assert.equal(covers(old, new Set(['outsider', ...replies, ...replies])), replies.length >= needed);
    }
  }
});
