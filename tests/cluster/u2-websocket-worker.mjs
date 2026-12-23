// The release acceptance driver deploys this source unchanged on both versions.
export const worker = `
  import { DurableObject } from 'cloudflare:workers';

  export class Ledger extends DurableObject {
    actor = crypto.randomUUID();

    constructor(ctx, env) {
      super(ctx, env);
      this.sql = ctx.storage.sql;
      this.sql.exec('CREATE TABLE IF NOT EXISTS ledger (number INTEGER PRIMARY KEY AUTOINCREMENT, token TEXT NOT NULL UNIQUE, content TEXT NOT NULL)');
    }

    async fetch(request) {
      if (request.headers.get('Upgrade')?.toLowerCase() === 'websocket') {
        const [client, server] = Object.values(new WebSocketPair());
        this.ctx.acceptWebSocket(server);
        return new Response(null, { status: 101, webSocket: client });
      }
      if (new URL(request.url).pathname.endsWith('/rows')) {
        return Response.json({ id: this.ctx.id.toString(), actor: this.actor, databaseBytes: this.sql.databaseSize,
          rows: this.sql.exec('SELECT number, token, content FROM ledger ORDER BY number').toArray() });
      }
      return new Response('Not found', { status: 404 });
    }

    async webSocketMessage(socket, message) {
      if (typeof message !== 'string') throw new Error('Expected JSON text');
      const { token, content } = JSON.parse(message);
      if (typeof token !== 'string' || typeof content !== 'string') throw new Error('Invalid ledger message');
      const row = this.sql.exec('INSERT INTO ledger (token, content) VALUES (?, ?) RETURNING number', token, content).one();
      socket.send(JSON.stringify({ number: row.number, token, objectId: this.ctx.id.toString(), actor: this.actor,
        databaseBytes: this.sql.databaseSize }));
    }
  }

  export default {
    fetch(request, env) {
      const url = new URL(request.url);
      const name = url.searchParams.get('name');
      if (!name) return new Response('Object name required', { status: 400 });
      return env.LEDGER.getByName(name).fetch(request);
    }
  };
`;

export const deployment = { wrangler: {
  migrations: [{ tag: 'v1', new_sqlite_classes: ['Ledger'] }],
  durable_objects: { bindings: [{ name: 'LEDGER', class_name: 'Ledger' }] },
} };
