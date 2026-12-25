import Redis from 'ioredis';

export async function query(env, tls) {
  const client = new Redis({
    host: env.HOST,
    port: Number(tls ? env.TLS_PORT : env.PORT),
    password: env.PASSWORD,
    tls: tls ? { servername: env.HOST } : undefined,
    lazyConnect: true,
    retryStrategy: () => null,
  });
  try {
    await client.connect();
    const value = Number(await client.echo('42'));
    // The server listens on different ports for cleartext and TLS.
    const info = await client.client('INFO');
    const port = /\bladdr=\S+:(\d+)\s/.exec(info)?.[1];
    if (!['6379', '6380'].includes(port)) throw new Error('Missing Redis listener');
    return { value, encrypted: port === '6380' };
  } finally {
    if (client.status === 'ready') await client.quit();
    else client.disconnect();
  }
}
