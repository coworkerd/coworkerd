import mysql from 'mysql2/promise';

export async function query(env, tls) {
  const client = await mysql.createConnection({
    host: env.HOST, port: Number(env.PORT), user: 'fixture', password: env.PASSWORD,
    database: 'fixture', disableEval: true,
    ssl: tls ? { rejectUnauthorized: true } : undefined,
    serverPublicKey: env.PUBLIC_KEY,
  });
  try {
    const [[{ value }]] = await client.query('SELECT 42 AS value');
    const [[status]] = await client.query("SHOW SESSION STATUS LIKE 'Ssl_cipher'");
    return { value, encrypted: status.Value.length > 0 };
  } finally {
    await client.end();
  }
}
