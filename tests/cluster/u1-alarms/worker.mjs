import { DurableObject } from 'cloudflare:workers';

export class Ticker extends DurableObject {
  async fetch(request) {
    const store = this.ctx.storage;
    const sql = store.sql;
    if (request.method === 'POST') {
      const input = await request.json();
      if (input.kind === 'seed') {
        if (input.n === 1) {
          sql.exec('CREATE TABLE history (n INTEGER PRIMARY KEY, value TEXT NOT NULL)');
          sql.exec('CREATE TABLE schedule (firstDue INTEGER, period INTEGER)');
          sql.exec('CREATE TABLE ticks (n INTEGER PRIMARY KEY, due INTEGER, fired INTEGER, nextDue INTEGER)');
          sql.exec('CREATE TABLE scratch (id INTEGER PRIMARY KEY, data BLOB)');
        }
        const row = sql.exec('INSERT INTO history VALUES (?, ?) RETURNING n, value', input.n, input.value).one();
        return Response.json(row);
      }
      if (input.kind === 'arm') {
        if (sql.exec('SELECT count(*) AS n FROM schedule').one().n !== 0) return new Response(null, { status: 409 });
        const firstDue = Date.now() + input.period;
        sql.exec('INSERT INTO schedule VALUES (?, ?)', firstDue, input.period);
        await store.setAlarm(firstDue);
        return Response.json({ firstDue, pending: await store.getAlarm(), databaseBytes: sql.databaseSize });
      }
      return new Response(null, { status: 400 });
    }
    return Response.json({
      databaseBytes: sql.databaseSize,
      pending: await store.getAlarm(),
      schedule: sql.exec('SELECT * FROM schedule').one(),
      history: sql.exec('SELECT * FROM history ORDER BY n').toArray(),
      ticks: sql.exec('SELECT * FROM ticks ORDER BY n').toArray(),
    });
  }

  async alarm() {
    const store = this.ctx.storage;
    const sql = store.sql;
    const fired = Date.now();
    const { firstDue, period } = sql.exec('SELECT * FROM schedule').one();
    const [prior] = sql.exec('SELECT n, nextDue FROM ticks ORDER BY n DESC LIMIT 1').toArray();
    const nextDue = fired + period;
    sql.exec('INSERT INTO ticks VALUES (?, ?, ?, ?)', (prior?.n ?? 0) + 1, prior?.nextDue ?? firstDue, fired, nextDue);
    // Overwrite one incompressible page range to grow the log faster than the database.
    sql.exec('INSERT OR REPLACE INTO scratch VALUES (1, ?)', crypto.getRandomValues(new Uint8Array(49152)).buffer);
    // No yield between the counter, the scratch write and setting the next alarm.
    await store.setAlarm(nextDue);
  }
}

export default {
  fetch(request, env) {
    const name = new URL(request.url).searchParams.get('name');
    return env.TICKERS.getByName(name).fetch(request);
  },
};
