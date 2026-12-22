import assert from 'node:assert/strict';
import { mkdtemp, readFile, rename, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { withBarriers } from './barriers.mjs';
import { oxOpen } from './ox-open.mjs';
import { oxPartnerRestart } from './ox-partner.mjs';
import { checkCommits } from './owner-history.mjs';

async function writeFixture(directory, image, database) {
  const writer = join(directory, 'writer.sqlite');
  await writeFile(writer, image);
  const sql = new DatabaseSync(writer);
  const pageSize = 4096;
  try {
    assert.equal(sql.prepare('PRAGMA page_size').get().page_size, pageSize);
    const previous = sql.prepare('PRAGMA page_count').get().page_count;
    sql.exec('PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0;');
    sql.exec('BEGIN; CREATE TABLE partner_proof(value INTEGER); INSERT INTO partner_proof VALUES (73); COMMIT;');
    const final = sql.prepare('PRAGMA page_count').get().page_count;
    const wal = await readFile(writer + '-wal');
    const frames = wal.subarray(32);
    const bytesPerFrame = 24 + pageSize;
    assert.ok(frames.length > 0 && frames.length % bytesPerFrame === 0);
    assert.equal(frames.readUInt32BE(frames.length - bytesPerFrame + 4), final, 'last frame must commit the image');
    const offer = [database.namespaceId, database.objectId, 0, 1, 1, pageSize, previous, final, 1,
      frames.length / bytesPerFrame];
    await writeFile(join(directory, 'next.offer'), offer.join(' ') + '\n');
    await writeFile(join(directory, 'next.result'), '1 1 committed\n');
    await writeFile(join(directory, 'next.frames'), frames);
    return frames;
  } finally {
    sql.close();
  }
}

export async function checkPartnerRestart({ binary, keys, image, database, bucket, list, shards, signal, owner }) {
  const ownerDirectory = await mkdtemp(join(tmpdir(), 'coworkerd-ox-owner-'));
  const partnerDirectory = await mkdtemp(join(tmpdir(), 'coworkerd-ox-partner-'));
  const verifyDirectory = await mkdtemp(join(tmpdir(), 'coworkerd-ox-restored-'));
  const requestId = 'partner-restart';
  const work = { node: 'owner', requestId, database, attempt: 1, instance: 'owner-fixture', term: 1n, bucket, shards };
  try {
    const frames = await writeFixture(ownerDirectory, image, database);
    const commit = await withBarriers('partner-restart-orphan', async barriers => {
      const commits = [];
      await oxOpen(binary, barriers, { ...work, directory: ownerDirectory, write: 'orphan',
        async onCommitObservation({ op, partner, record, live }) {
          const file = op === 'commit' ? 'next.frames'
            : ['flush', 'partner-send'].includes(op) ? 'delivered.frames' : 'partner.frames';
          const actual = await readFile(join(ownerDirectory, file));
          assert.deepEqual(actual, frames, 'different WAL frames at ' + op);
          if (op === 'partner-flush') {
            const [flush, ack] = await Promise.all(['partner.flush-ns', 'owner.ack-ns']
              .map(name => readFile(join(ownerDirectory, name), 'utf8').then(BigInt)));
            assert.ok(flush > 0n && ack >= flush, 'partner reply preceded its reopened durable journal');
          }
          assert.equal(record.size, 4096);
          assert.equal(record.bytes, actual.length);
          const stride = 24 + record.size;
          const changes = new Map();
          for (let i = 0; i < actual.length; i += stride) {
            changes.set(actual.readUInt32BE(i), actual.subarray(i + 24, i + stride));
          }
          const count = actual.readUInt32BE(actual.length - stride + 4);
          commits.push({ op, partner, live, record: { ...record, database, count, changes } });
        },
      });
      const served = barriers.events.find(event => event.action === 'reach' && event.step.operation === 'serve');
      assert.equal(served.detail.through, 2n);
      checkCommits({ term: BigInt(owner.term), partners: owner.partners, required: owner.confirmations,
        start: served.detail.through + 1n }, commits);
      console.log('PASS native bucket owner commit ordering');
      const flushed = barriers.events.filter(event => event.action === 'reach' && event.step.operation === 'commit');
      const confirmed = barriers.events.filter(event => event.action === 'reach' && event.step.operation === 'confirmed');
      assert.equal(flushed.length, 1);
      assert.equal(confirmed.length, 1);
      assert.ok(flushed[0].sequence < confirmed[0].sequence);
      assert.equal(flushed[0].detail.number, confirmed[0].detail.number);
      assert.equal(confirmed[0].detail.number, 3n);
      assert.deepEqual(await readFile(join(ownerDirectory, 'partner.frames')), frames);
      await assert.rejects(readFile(join(ownerDirectory, 'partner.notice')), { code: 'ENOENT' });
      return flushed[0].detail;
    }, { signal });
    await rename(join(ownerDirectory, 'partner-records'), join(partnerDirectory, 'partner-records'));
    await oxPartnerRestart(binary, { keys, list, database, requestId, directory: partnerDirectory,
      bucket, term: 1n, commit, attempt: 1, retry: 2 });
    await withBarriers('partner-restart-replay', barriers => oxOpen(binary, barriers,
      { ...work, attempt: 2, directory: verifyDirectory }), { signal });
    const sql = new DatabaseSync(join(verifyDirectory, 'opened.sqlite'), { readOnly: true });
    try {
      assert.equal(sql.prepare('PRAGMA integrity_check').get().integrity_check, 'ok');
      assert.equal(sql.prepare('SELECT value FROM proof').get().value, 42);
      assert.equal(sql.prepare('SELECT value FROM partner_proof').get().value, 73);
    } finally {
      sql.close();
    }
  } finally {
    await Promise.all([ownerDirectory, partnerDirectory, verifyDirectory].map(directory =>
      rm(directory, { recursive: true, force: true })));
  }
}
