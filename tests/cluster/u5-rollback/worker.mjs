import { DurableObject } from 'cloudflare:workers';

const schema = 'CREATE TABLE ledger(n INTEGER PRIMARY KEY, value TEXT NOT NULL)';
const append = 'INSERT INTO ledger(n,value) VALUES (?,?)';
const last = 'SELECT n,value FROM ledger WHERE n=?';
const all = 'SELECT n,value FROM ledger ORDER BY n';

async function handle(storage, request) {
  const sql = storage.sql;
  if (request.method === 'GET') return Response.json(sql.exec(all).toArray());
  const { n, value } = await request.json();
  storage.transactionSync(() => {
    if (n === 1) sql.exec(schema);
    sql.exec(append, n, value);
  });
  await storage.sync();
  return Response.json(sql.exec(last, n).one());
}

export class Child extends DurableObject {
  fetch(request) { return handle(this.ctx.storage, request); }
}

export class Ledger extends DurableObject {
  fetch(request) {
    if (new URL(request.url).searchParams.get('db') === 'child') {
      const child = this.ctx.facets.get('child', () => ({ class: this.ctx.exports.Child }));
      return child.fetch(request);
    }
    return handle(this.ctx.storage, request);
  }
}

export default {
  async fetch(request, env) {
    const params = new URL(request.url).searchParams;
    if (params.get('db') !== 'd1') return env.ROOT.getByName(params.get('name')).fetch(request);
    const db = env.DB;
    if (request.method === 'GET') return Response.json((await db.prepare(all).all()).results);
    const { n, value } = await request.json();
    const commands = n === 1 ? [db.prepare(schema)] : [];
    commands.push(db.prepare(append).bind(n, value));
    await db.batch(commands);
    return Response.json(await db.prepare(last).bind(n).first());
  },
};
