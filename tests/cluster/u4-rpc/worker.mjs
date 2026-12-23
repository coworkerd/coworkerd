import { DurableObject } from 'cloudflare:workers';

export class History extends DurableObject {
  last() {
    return this.ctx.storage.sql.exec('SELECT seq, value FROM history ORDER BY seq DESC LIMIT 1').one();
  }

  contents() {
    return this.ctx.storage.sql.exec('SELECT seq, value FROM history ORDER BY seq').toArray();
  }
}

export class Root extends DurableObject {
  async writeThenRead(token, attempt) {
    const { storage } = this.ctx;
    storage.transactionSync(() => {
      const sql = storage.sql;
      sql.exec('CREATE TABLE IF NOT EXISTS operations(token TEXT PRIMARY KEY, marker TEXT NOT NULL)');
      sql.exec('CREATE TABLE IF NOT EXISTS calls(id INTEGER PRIMARY KEY, token TEXT, attempt INTEGER)');
      // Retrying a possibly committed call must leave just one logical operation.
      // A separate row records every dispatch, including the one refused at SELECT.
      sql.exec('INSERT OR IGNORE INTO operations VALUES(?, ?)', token, 'submitted-' + token);
      sql.exec('INSERT INTO calls(token, attempt) VALUES(?, ?)', token, attempt);
    });
    await storage.sync();
    const child = this.ctx.facets.get('history', () => ({ class: this.ctx.exports.History }));
    return await child.last();
  }

  async inspectContents() {
    const { sql } = this.ctx.storage;
    const operations = sql.exec('SELECT token, marker FROM operations ORDER BY token').toArray();
    const calls = sql.exec('SELECT id, token, attempt FROM calls ORDER BY id').toArray();
    const child = this.ctx.facets.get('history', () => ({ class: this.ctx.exports.History }));
    return { operations, calls, rows: await child.contents() };
  }
}

// Preserve absent properties separately from false and null. The client
// receives the exception observed by the Worker at the root RPC boundary.
export default {
  async fetch(request, env) {
    const { name, token, attempt, inspect } = await request.json();
    const root = env.ROOT.getByName(name);
    try {
      const result = inspect ? await root.inspectContents() : await root.writeThenRead(token, attempt);
      return Response.json({ ok: true, result });
    } catch (e) {
      const error = { name: e.name, message: e.message };
      for (const key of ['code', 'retryable', 'dispatched', 'remote']) {
        error[key] = e[key] === undefined ? '<undefined>' : e[key];
      }
      return Response.json({ ok: false, error });
    }
  },
};
