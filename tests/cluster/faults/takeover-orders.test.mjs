import assert from 'node:assert/strict';
import test from 'node:test';
import { checkOpening, covers } from './takeover.mjs';

const partners = ['a', 'b', 'c'];
const term = { number: 1, owner: 'old', partners, confirmations: 2 };

// One independently confirmed root per minimum disk set. Each partner
// uploads its own actual records, even if its reply never arrives.
const disks = { a: ['ab', 'ac'], b: ['ab', 'bc'], c: ['ac', 'bc'] };
const confirmed = ['ab', 'ac', 'bc'];

function proposal(owner, number, shrink) {
  // Membership shrinks to x and b, then grows again before y takes over.
  // Using the candidate's threshold would both open too early and wait too long.
  if (shrink && owner === 'x') return { owner, number, partners: ['b'], confirmations: 1 };
  return { owner, number, partners: ['b', 'c', 'd'], confirmations: 2 };
}

function attempt(owner, number) {
  return { owner, number, op: 'end', cursor: number - 1, uploaded: [], delivered: [], replies: [] };
}

// The scheduler records delivery on the original request. The active
// successor may see a delayed reply from a different pair of terms.
function countReply(s, { node, term, candidate, requester }) {
  const lane = s.lanes.at(-1);
  if (lane.owner !== requester || lane.op !== 'finish' || lane.asked !== term || lane.number !== candidate) return;
  const old = s.terms[term - 1];
  insert(lane.replies, node);
  if (lane.replies.length === old.partners.length - old.confirmations + 1) lane.op = 'hints';
}

function verifyVotes(s) {
  for (const lane of s.lanes) {
    if (!lane.asked) continue;
    const old = s.terms[lane.asked - 1];
    const delivered = new Set(lane.delivered.filter(r =>
      r.term === old.number && r.candidate === lane.number).map(r => r.node));
    for (const node of lane.replies) assert.ok(delivered.has(node), 'vote without matching delivery');
    if (lane !== s.lanes.at(-1)) continue;
    assert.equal(lane.op !== 'finish', covers(old, delivered), 'wrong first sufficient reply');
  }
}

function verify(s, lane) {
  const history = s.terms.slice(0, lane.number - 1);
  const answers = lane.replies.map(node => ({
    node, databases: records(s, lane.cursor, node).map(object => ({ object, number: 0 })),
  }));
  checkOpening({ history, candidate: s.terms[lane.number - 1], asked: lane.asked, answers,
    confirmed: s.confirmed, bucket: new Set(s.bucket), hints: s.hints });
}

// The first successor can itself confirm a new write before it stops.
// Its partner set differs from the original owner's.
function records(s, number, node) {
  if (number === 1) return disks[node];
  const write = s.shrink ? 'b-new' : 'bc-new';
  const holds = node === 'b' || (!s.shrink && node === 'c');
  return holds && s.confirmed.includes(write) ? [write] : [];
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
      else if (!lane.delivered.some(r => r.node === id)) yield ['reply', id];
    }
  }
  if (['end', 'hints', 'term'].includes(lane.op)) {
    yield [lane.op];
  }
}

function advance(s, i, op, id, seen) {
  const lane = s.lanes[i];
  const late = i === 0 && s.lanes.length === 2;
  if (late) seen.add('late ' + op);
  const old = s.terms[lane.cursor - 1];
  switch (op) {
    case 'end':
      old.end ??= { kind: 'taken', nodeId: lane.owner };
      if (old.end.nodeId !== lane.owner) seen.add('end conflict');
      if (s.terms.length >= lane.number) {
        if (late) lane.op = 'done';
        else s.lanes[i] = attempt(lane.owner, s.terms.length + 1);
        return;
      }
      if (late) break;
      lane.op = 'finish';
      lane.asked = lane.cursor;
      return;
    case 'upload':
      insert(s.bucket, ...records(s, old.number, id));
      insert(lane.uploaded, id);
      return;
    case 'reply': {
      const receipt = { node: id, requester: lane.owner, term: old.number, candidate: lane.number };
      lane.delivered.push({ ...receipt });
      lane.delivered.sort((a, b) => a.node.localeCompare(b.node));
      for (const write of records(s, old.number, id)) {
        assert.ok(s.bucket.includes(write), 'reply before upload');
      }
      countReply(s, receipt);
      return;
    }
    case 'hints':
      if (late) break;
      for (const node of lane.replies) {
        for (const object of records(s, old.number, node)) {
          s.hints.push({ object, term: lane.number, commit: 0, due: 0 });
        }
      }
      lane.op = 'term';
      break;
    case 'term': {
      const winner = s.terms[lane.number - 1] ??= proposal(lane.owner, lane.number, s.shrink);
      if (winner.owner !== lane.owner) {
        seen.add('term conflict');
        if (late) lane.op = 'done';
        else s.lanes[i] = attempt(lane.owner, s.terms.length + 1);
        return;
      }
      verify(s, lane);
      seen.add('recovered ' + lane.cursor);
      if (late) seen.add('late term won');
      lane.op = late ? 'done' : 'served';
      if (i === 1 && lane.number === 3) {
        assert.equal(lane.asked, 2, 'wrong predecessor after late create');
        assert.ok(s.hints.some(h => h.object === 'ab' && h.term === 2 &&
          h.commit === 0 && h.due === 0), 'lost cold alarm on next term');
        if (s.lanes[0].op === 'served') {
          seen.add(s.confirmed.length > confirmed.length ? 'stop after write' : 'stop after create');
        }
      }
      return;
    }
  }
  if (late) lane.op = 'done';
}

test('two successors race the same end and term, with late uploads and answers', t => {
  const visited = new Set();
  const seen = new Set();
  let edges = 0;
  function visit(s) {
    // Equal prefixes have the same durable files, process state and pending
    // operations. Check every create before merging equivalent states.
    const key = JSON.stringify(s);
    if (visited.has(key)) return;
    visited.add(key);
    if (s.lanes.length === 1) {
      const next = structuredClone(s);
      next.lanes.push(attempt('y', s.terms.length + 1));
      if (s.lanes[0].op === 'served') {
        ++edges;
        visit(structuredClone(next)); // stopped immediately after term creation
        next.confirmed.push(s.shrink ? 'b-new' : 'bc-new');
      }
      ++edges;
      visit(next);
    }
    let enabled = false;
    for (const i of s.lanes.keys()) {
      for (const [op, id] of moves(s, i)) {
        const next = structuredClone(s);
        advance(next, i, op, id, seen);
        verifyVotes(next);
        enabled = true;
        ++edges;
        visit(next);
      }
    }
    if (!enabled && s.lanes.length === 2) {
      const winner = s.terms.at(-1);
      assert.equal(winner.owner, 'y');
      assert.equal(winner.end, undefined);
      assert.equal(s.lanes[1].op, 'served', 'second successor never served');
    }
  }
  for (const shrink of [false, true]) {
    visit({ shrink, terms: [term], lanes: [attempt('x', 2)],
      bucket: [], hints: [], confirmed });
  }
  for (const event of ['late term', 'late end', 'late hints', 'late upload', 'late reply',
    'end conflict', 'late term won', 'term conflict', 'recovered 1', 'recovered 2',
    'stop after write', 'stop after create']) assert.ok(seen.has(event), event);
  t.diagnostic(visited.size + ' states, ' + edges + ' transitions');
});

test('a delayed reply for the same slot cannot supply another proposer with a vote', () => {
  const s = { shrink: true, terms: [structuredClone(term)], lanes: [attempt('x', 2)],
    bucket: [], hints: [], confirmed };
  const seen = new Set();
  const step = (i, op, id) => advance(s, i, op, id, seen);
  step(0, 'end');
  step(0, 'upload', 'b');
  s.lanes.push(attempt('y', 2));
  step(1, 'end');
  step(1, 'upload', 'a');
  step(1, 'reply', 'a');
  step(0, 'reply', 'b');
  countReply(s, { requester: 'y', node: 'b', term: 1, candidate: 3 });
  countReply(s, { requester: 'y', node: 'b', term: 2, candidate: 2 });
  const y = s.lanes[1];
  assert.deepEqual(y.replies, ['a']);
  assert.equal(y.op, 'finish');
  assert.equal(s.terms.length, 1);
  step(1, 'upload', 'b');
  step(1, 'reply', 'b');
  assert.equal(y.op, 'hints');
});

test('all recorded partner subsets, including a local answer, a duplicate and an outsider', () => {
  for (const [count, confirmations, needed] of [[1, 1, 1], [2, 1, 2], [2, 2, 1], [3, 2, 2], [3, 1, 3], [3, 3, 1]]) {
    const old = { ...term, partners: partners.slice(0, count), confirmations };
    for (let mask = 0; mask < 1 << count; ++mask) {
      const replies = old.partners.filter((_, i) => mask & 1 << i);
      assert.equal(covers(old, new Set(['outsider', ...replies, ...replies])), replies.length >= needed);
    }
  }
});
