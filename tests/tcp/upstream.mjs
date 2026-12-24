import { execFileSync, spawnSync } from 'node:child_process';
import { mkdtempSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { randomBytes } from 'node:crypto';
import workerd from 'workerd';
import { bundle } from './bundle.mjs';

const network = 'workerd-tcp-' + randomBytes(8).toString('hex');
const dir = mkdtempSync(join(tmpdir(), 'workerd-tcp-'));
const password = randomBytes(24).toString('hex');
const run = (bin, ...args) => execFileSync(bin, args, { cwd: dir, encoding: 'utf8', stdio: 'pipe', timeout: 90000 });
const pod = (...args) => run('podman', ...args).trim();
const images = {
  ioredis: ['redis:7-alpine', 'redis', 6379, 6380],
  pg: ['postgres:16-alpine', 'postgres', 5432],
  mysql2: ['mysql:8.4', 'mysql', 3306],
};

function certificates() {
  run('openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
      '-subj', '/CN=fixture CA', '-keyout', 'ca.key', '-out', 'ca.pem');
  run('openssl', 'req', '-new', '-newkey', 'rsa:2048', '-nodes', '-subj', '/CN=localhost',
      '-keyout', 'server.key', '-out', 'server.csr');
  writeFileSync(join(dir, 'extensions'), 'subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n');
  run('openssl', 'x509', '-req', '-in', 'server.csr', '-CA', 'ca.pem', '-CAkey', 'ca.key',
      '-CAcreateserial', '-days', '1', '-extfile', 'extensions', '-out', 'server.pem');
}

// Read only aggregate counts. Server logs can contain connection details.
function endings(name, id) {
  const { status, stdout, stderr } = spawnSync('podman', ['logs', id], {
    encoding: 'utf8', timeout: 10000,
  });
  if (status !== 0) throw new Error('Cannot read server logs');
  const lines = (stdout + '\n' + stderr).split('\n');
  const broken = lines.filter(line =>
    /aborted connection|reset by peer|unexpected eof|broken pipe|error reading from client/i.test(line)).length;
  if (name === 'pg') {
    const ended = lines.filter(line =>
      line.includes('disconnection:') && line.includes('user=fixture ') && !line.includes('host=127.0.0.1 ')).length;
    return { ended, broken };
  }
  if (name === 'ioredis') {
    const stats = pod('exec', id, 'redis-cli', 'INFO', 'commandstats');
    return { ended: Number(/^cmdstat_quit:calls=(\d+),/m.exec(stats)?.[1] ?? 0), broken };
  }
  // Count only the fixture user's QUITs. The observer uses its own local connection.
  const sql = `SELECT COALESCE(SUM(COUNT_STAR),0) FROM performance_schema.events_statements_summary_by_user_by_event_name
    WHERE USER='fixture' AND EVENT_NAME='statement/com/Quit'; SHOW GLOBAL STATUS LIKE 'Aborted_clients';`;
  const result = pod('exec', id, 'sh', '-ec', 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -u root -Nse "$1"', 'stats', sql);
  const match = /^(\d+)\s+Aborted_clients\s+(\d+)$/.exec(result);
  if (!match) throw new Error('Missing MySQL connection counts');
  return { ended: Number(match[1]), broken, aborted: Number(match[2]) };
}

async function test(name) {
  const [image, user, port, secure] = images[name];
  const options = {
    pg: ['postgres', '-c', 'ssl=on', '-c', 'log_disconnections=on', '-c', 'ssl_cert_file=/tmp/server.pem',
         '-c', 'ssl_key_file=/tmp/server.key'],
    mysql2: ['mysqld', '--log-error-verbosity=3', '--ssl-ca=/tmp/ca.pem', '--ssl-cert=/tmp/server.pem', '--ssl-key=/tmp/server.key'],
    ioredis: ['redis-server', '/tmp/redis.conf'],
  };
  const env = {
    pg: { POSTGRES_USER: 'fixture', POSTGRES_PASSWORD: password },
    mysql2: { MYSQL_DATABASE: 'fixture', MYSQL_USER: 'fixture', MYSQL_PASSWORD: password,
              MYSQL_ROOT_PASSWORD: randomBytes(24).toString('hex') },
    ioredis: { REDISCLI_AUTH: password },
  }[name];
  writeFileSync(join(dir, 'server.env'), Object.entries(env).map(([k, v]) => k + '=' + v).join('\n'));
  if (name === 'ioredis') writeFileSync(join(dir, 'redis.conf'), [
    'requirepass ' + password, 'loglevel verbose', 'tls-port 6380', 'tls-cert-file /tmp/server.pem',
    'tls-key-file /tmp/server.key', 'tls-ca-cert-file /tmp/ca.pem', 'tls-auth-clients no',
  ].join('\n'));
  const published = [port, secure].filter(Boolean).flatMap(p => ['-p', '127.0.0.1::' + p]);
  const id = pod('create', '--network', network, ...published, '--env-file', 'server.env', '--entrypoint', 'sh',
    'docker.io/library/' + image, '-ec',
    `chmod 600 /tmp/server.key
     chmod 644 /tmp/server.pem /tmp/ca.pem
     chown "$1" /tmp/server.key
     if [ -f /tmp/redis.conf ]; then chmod 600 /tmp/redis.conf; chown "$1" /tmp/redis.conf; fi
     shift
     exec docker-entrypoint.sh "$@"`,
    'setup', user, ...options[name]);
  try {
    const files = ['server.key', 'server.pem', 'ca.pem'];
    if (name === 'ioredis') files.push('redis.conf');
    for (const f of files) pod('cp', f, id + ':/tmp/' + f);
    pod('start', id);
    const ready = {
      pg: ['sh', '-ec', 'PGPASSWORD="$POSTGRES_PASSWORD" psql -h 127.0.0.1 -U fixture -Atc "SELECT 1"'],
      mysql2: ['sh', '-ec', 'MYSQL_PWD="$MYSQL_PASSWORD" mysql --protocol=tcp -u fixture -Nse "SELECT 1"'],
      ioredis: ['redis-cli', 'ping'],
    }[name];
    for (let i = 0; ; i++) {
      try {
        const reply = pod('exec', id, ...ready);
        if (reply !== (name === 'ioredis' ? 'PONG' : '1')) throw new Error('Server not ready');
        break;
      } catch {
        if (i === 60 || pod('inspect', '--format', '{{.State.Running}}', id) !== 'true') {
          throw new Error(image + ' failed to start');
        }
        await sleep(500);
      }
    }
    const mapped = p => {
      const match = /^127\.0\.0\.1:(\d+)$/.exec(pod('port', id, p + '/tcp'));
      if (!match) throw new Error('Expected one loopback port');
      return match[1];
    };
    const bindings = { HOST: 'localhost', PORT: mapped(port), PASSWORD: password };
    if (secure) bindings.TLS_PORT = mapped(secure);
    if (name === 'mysql2') bindings.PUBLIC_KEY = pod('exec', id, 'cat', '/var/lib/mysql/public_key.pem');
    for (const [k, v] of Object.entries(bindings)) writeFileSync(join(dir, k), v);
    const { date, flags } = await bundle(name, join(dir, 'worker.mjs'));
    writeFileSync(join(dir, 'config.capnp'), `using W = import "/workerd/workerd.capnp";
const config :W.Config = (services = [
  (name = "client", worker = (
    compatibilityDate = "${date}",
    compatibilityFlags = ${JSON.stringify(flags)},
    modules = [(name = "worker.mjs", esModule = embed "worker.mjs")],
    durableObjectNamespaces = [(className = "Probe", uniqueKey = "tcp-fixture")],
    durableObjectStorage = (inMemory = void),
    bindings = [(name = "PROBE", durableObjectNamespace = (className = "Probe")),
      ${Object.keys(bindings).map(k => `(name = "${k}", text = embed "${k}")`).join(',\n')}]
  )),
  (name = "internet", network = (allow = ["127.0.0.1/32"], tlsOptions = (
    trustedCertificates = [embed "ca.pem"])))
]);`);
    console.log(name, image, pod('inspect', '--format', '{{.Image}}', id));
    const before = endings(name, id);
    execFileSync(workerd.default, ['test', 'config.capnp'], {
      cwd: dir, timeout: 30000, stdio: 'inherit',
    });
    // Wait for server-side accounting without repeating any connection.
    for (let i = 0; ; i++) {
      const after = endings(name, id);
      const delta = Object.fromEntries(Object.keys(after).map(k => [k, after[k] - before[k]]));
      if (delta.ended >= 4 || delta.broken || delta.aborted || i === 10) {
        console.log(name, 'server', delta);
        if (delta.ended !== 4 || delta.broken || delta.aborted) throw new Error('Unexpected client shutdown');
        break;
      }
      await sleep(100);
    }
  } finally {
    pod('rm', '-fv', id);
  }
}

try {
  const names = process.argv.slice(2);
  if (names.some(n => !Object.hasOwn(images, n))) throw new Error('Expected pg, mysql2 or ioredis');
  certificates();
  console.log(run(workerd.default, '--version').trim());
  pod('network', 'create', '--internal', network);
  try {
    for (const name of names.length ? names : Object.keys(images)) {
      try {
        await test(name);
      } catch (error) {
        console.error(name, error.message.replaceAll(password, '<redacted>'));
        process.exitCode = 1;
      }
    }
  } finally {
    pod('network', 'rm', network);
  }
} finally {
  rmSync(dir, { recursive: true, force: true });
}
