import { Client } from 'pg';

export async function query(env, tls) {
  const client = new Client({
    host: env.HOST, port: Number(env.PORT), database: 'fixture',
    user: 'fixture', password: env.PASSWORD, ssl: tls,
  });
  try {
    await client.connect();
    const result = await client.query(
      'SELECT 42 AS value, ssl AS encrypted FROM pg_stat_ssl WHERE pid = pg_backend_pid()');
    return result.rows[0];
  } finally {
    await client.end();
  }
}
