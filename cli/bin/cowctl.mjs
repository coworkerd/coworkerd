#!/usr/bin/env node
// cowctl: deploy a Wrangler project to a Coworkerd cluster and look
// after it, through the control plane's /v1 API (`coworkerd-apiserver`, docs/control-plane-api.md). Run it in the
// project's directory. Every command acts within one tenant: --tenant, else cowctl.json's `tenant`.
//
// The control plane's address comes from cowctl.json (`cowctl init` writes it); the credential (a tenant's, or the
// administrator's for the tenant, credential, node and usage commands) only from the environment variable COWCTL_TOKEN
// or the file cowctl.json names (tokenFile), never from the command line. A failure prints one sentence and the control
// plane's reason (already cleaned there).
import { existsSync, readFileSync } from "node:fs";
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { createHash, randomUUID } from "node:crypto";
import { homedir, tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

// Node.js 22.5 or newer: the Wrangler this package pins needs 22, and the adapter path.matchesGlob, new in 22.5.
const [NODE_MAJOR, NODE_MINOR] = process.versions.node.split(".").map(Number);
if (NODE_MAJOR < 22 || (NODE_MAJOR === 22 && NODE_MINOR < 5)) {
  console.error(`cowctl: Node.js 22.5 or newer is needed (this is ${process.version})`);
  process.exit(1);
}
const VERSION = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8")).version;
// The Wrangler adapter (adapter.mjs) of this package, in the repository and in a release.
const ADAPTER = new URL("../adapter.mjs", import.meta.url);
const CONFIG_FILE = "cowctl.json";
const DEFAULTS = { controlPlane: "http://127.0.0.1:18090", ingress: "http://127.0.0.1:18080", tokenFile: "~/.cowctl/token" };
const WRANGLER_CONFIGS = ["wrangler.json", "wrangler.jsonc", "wrangler.toml"];
// Worker and database names retain their own grammar.
const TENANT_ID = /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/;
function checkTenantId(id, { allowSystem = false } = {}) {
  if (typeof id !== "string" || !TENANT_ID.test(id) || (id === "default" && !allowSystem))
    throw usage("tenant id must be 1–63 lowercase letters, digits or interior hyphens (default is reserved)");
  return id;
}
const NAME = /^[a-z0-9][a-z0-9-]{0,62}$/;
const VERSION_NAME = /^[A-Za-z0-9._-]{1,255}$/;
const SECRET_NAME = /^[A-Za-z_$][A-Za-z0-9_$]*$/;

const USAGE = `cowctl ${VERSION}: deploy a Wrangler project to a Coworkerd cluster

usage: cowctl <command> [options]              (in the project's directory)

  init --tenant T [--url URL] [--ingress URL] [--token-file FILE] [--worker NAME] [--route PREFIX] [--force]
                              write cowctl.json: the tenant, the control plane, the ingress, where the credential is
  deploy [--no-activate] [--version ID] [--route PREFIX] [--secret NAME]... [--memory-mib N] [--no-wait]
                              build with Wrangler, upload as a new version, trial-load it and make it active; then
                              wait (at most 15 s) until every node serves it. --no-activate only uploads (no route,
                              no trial load: both come with the activation, cowctl rollback <version>)
                              limits.cpu_ms and --memory-mib replace both Worker limits; either one alone resets
                              the other to inheritance. --no-activate refuses limits.cpu_ms; stage through the API.
  versions                    the Worker's versions, the active one marked
  versions delete <version> [--yes]
                              delete an inactive version and report deleted, kept and deferred stored objects
  rollback <version> [--no-wait]
                              make an earlier version active again (and wait until every node serves it)
  remove [--versions] [--yes] stop serving the Worker; --versions also deletes its versions
  secret put <NAME> [--from-file FILE] [--no-wait]
                              set a secret: the value from standard input (typed without echo) or the file
  secret list                 the secrets' names and lengths
  secret delete <NAME>
  status                      the cluster's nodes, their processes and versions
  logs [--follow] [--since 10m|2h|<ISO time>|<unix ms>] [--limit N] [--json]
                              the Worker's console output from every node, merged by time
  do list [--json]            the Worker's Durable Object namespaces
  do inspect <class> [--json] one namespace: its shards, the owner of each shard taken, objects and bytes
  d1 time-travel info <database> [--timestamp T] [--json]
     time-travel restore <database> (--bookmark B | --timestamp T) --to NAME [--yes] [--operation-id ID]
                              preview a published revision, then restore into a new database; the source is unchanged
  d1 create <name> [--no-wait] | list | delete <name> [--yes] [--no-wait]
     execute <name> (--sql SQL [--param V]... | --file FILE [--yes]) [--json]
                              the tenant's databases; execute sends SQL or imports a UTF-8 file in atomic chunks. A created database
                              is waited for until every node serves it (at most 15 s)
     export <name> --output FILE [--no-schema | --no-data] [--table NAME]... [--force] [--allow-writes] [--json]
                              export SQL using quoted database values; large results are paginated
     migrations create <database> <description> | list <database> | apply <database> [--yes]
                              versioned SQL files; --dir DIR and --table TABLE override Wrangler configuration;
                              one file and its ledger row in one transaction (--json for structured results)

  administrator (the administrator's credential):
  tenant create [id] [--note TEXT] [--hostname HOST]... [--quota NAME=N]... [--default-cpu-ms N] [--default-memory-mib N]
                       [--default-subrequests N] [--default-d1-queries N]
  tenant list [--limit N] [--cursor C] [--json] | get <id> | delete <id> [--yes]
  tenant update <id> [--hostname HOST]... [--no-hostnames] [--quota NAME=N]... [--default-cpu-ms N] [--default-memory-mib N]
                       [--default-subrequests N] [--default-d1-queries N]
     create/update also take --outbound-worker TENANT/WORKER [--outbound-entrypoint NAME]
                       [--outbound-params-file FILE], or --no-outbound;
                       --private-network or --no-private-network changes the tenant's network grant
  credential create [--description TEXT] [--expires-in 30d]
                              a credential of the tenant (printed once; give it to the tenant)
  credential list [--limit N] [--cursor C] [--json] | revoke <keyId>   (a tenant revokes its own credentials too)
  node list                   every node's state, processes, sandbox, suspects
  usage [--all] [--since 24h] [--until <time>] [--json]
                              hourly usage: requests, CPU ms, egress bytes, log lines, isolate time

  --tenant T selects the tenant id (default: cowctl.json's tenant); --worker NAME the Worker (default: cowctl.json, else
  the Wrangler configuration's name). Names are [a-z0-9][a-z0-9-]{0,62}.
  The credential: COWCTL_TOKEN, else the file named by cowctl.json's tokenFile (default ~/.cowctl/token).
  COWCTL_CONTROL_PLANE overrides cowctl.json's controlPlane.`;

class Failure extends Error {
  constructor(message, { code = 1, detail } = {}) { super(message); this.exitCode = code; this.detail = detail; }
}
const usage = message => new Failure(message + "\n\n" + USAGE.split("\n").slice(2).join("\n"), { code: 2 });

// ---- options -----------------------------------------------------------------------------------------------
function parse(args, spec) {
  const options = {}, positional = [];
  for (let i = 0; i < args.length; i++) {
    const arg = args[i];
    if (!arg.startsWith("--")) { positional.push(arg); continue; }
    const [name, inline] = arg.slice(2).split(/=(.*)/s, 2);
    const kind = spec[name];
    if (!kind) throw usage(`unknown option --${name}`);
    if (kind === "flag") { if (inline !== undefined) throw usage(`--${name} takes no value`); options[name] = true; continue; }
    const value = inline ?? args[++i];
    if (value === undefined) throw usage(`--${name} needs a value`);
    if (kind === "list") (options[name] ??= []).push(value); else options[name] = value;
  }
  return { options, positional };
}

// ---- configuration ----------------------------------------------------------------------------------------
function findConfig(start = process.cwd()) {
  for (let directory = resolve(start); ; directory = dirname(directory)) {
    const file = join(directory, CONFIG_FILE);
    if (existsSync(file)) return file;
    if (dirname(directory) === directory) return null;
  }
}
function loadConfig() {
  const file = findConfig();
  let config = { ...DEFAULTS };
  if (file) {
    try { config = { ...config, ...JSON.parse(readFileSync(file, "utf8")) }; } catch (error) {
      throw new Failure(`cannot read ${file}: ${error.message}`);
    }
    config.file = file;
  }
  if (process.env.COWCTL_CONTROL_PLANE) config.controlPlane = process.env.COWCTL_CONTROL_PLANE;
  config.controlPlane = String(config.controlPlane).replace(/\/+$/, "");
  config.ingress = String(config.ingress ?? DEFAULTS.ingress).replace(/\/+$/, "");
  return config;
}
const expandHome = path => path === "~" ? homedir() : path.startsWith("~/") ? join(homedir(), path.slice(2)) : path;
function tokenOf(config) {
  if (process.env.COWCTL_TOKEN) return process.env.COWCTL_TOKEN.trim();
  const file = expandHome(String(config.tokenFile ?? DEFAULTS.tokenFile));
  const path = config.file && !file.startsWith("/") ? resolve(dirname(config.file), file) : file;
  try {
    const token = readFileSync(path, "utf8").trim();
    if (token) return token;
  } catch {}
  throw new Failure(`no credential: set COWCTL_TOKEN or put it in ${path}` +
    ` (the administrator's on the compose cluster: docker compose run --rm tool admin-credential > ${path}; a tenant's: cowctl credential create)`);
}
// The project's Wrangler configuration (as Wrangler looks for it) and the name it gives the Worker.
function wranglerConfig(directory = process.cwd()) {
  for (const name of WRANGLER_CONFIGS) {
    const file = join(directory, name);
    if (existsSync(file)) return file;
  }
  return null;
}
// A JSON or JSONC text (comments and trailing commas, as Wrangler reads wrangler.jsonc), parsed; null when it does not
// parse. Strings are kept as they are: "//" inside one (a URL) is not a comment.
function parseJsonc(text) {
  let out = "";
  for (let i = 0; i < text.length; i++) {
    const c = text[i];
    if (c === '"') {
      let end = i + 1;
      while (end < text.length && text[end] !== '"') end += text[end] === "\\" ? 2 : 1;
      out += text.slice(i, end + 1);
      i = end;
    } else if (c === "/" && text[i + 1] === "/") {
      while (i < text.length && text[i] !== "\n") i++;
      out += "\n";
    } else if (c === "/" && text[i + 1] === "*") {
      const end = text.indexOf("*/", i + 2);
      i = end < 0 ? text.length : end + 1;
      out += " ";
    } else if (c === ",") {
      // A trailing comma: the next character that is not white space or a comment closes an object or an array.
      let next = i + 1;
      for (;;) {
        while (next < text.length && /\s/.test(text[next])) next++;
        if (text.startsWith("//", next)) { while (next < text.length && text[next] !== "\n") next++; continue; }
        if (text.startsWith("/*", next)) { const end = text.indexOf("*/", next + 2); next = end < 0 ? text.length : end + 2; continue; }
        break;
      }
      if (text[next] !== "}" && text[next] !== "]") out += c;
    } else {
      out += c;
    }
  }
  try { return JSON.parse(out); } catch { return null; }
}
function wranglerName(file) {
  if (!file) return null;
  const text = readFileSync(file, "utf8");
  if (file.endsWith(".toml")) {
    // The top-level name: before the first [table].
    for (const line of text.split(/\r?\n/)) {
      if (/^\s*\[/.test(line)) break;
      const match = /^\s*name\s*=\s*["']([^"']+)["']/.exec(line);
      if (match) return match[1];
    }
    return null;
  }
  // The top-level name only (vars and other objects may hold a "name" of their own).
  const config = parseJsonc(text);
  return config && typeof config === "object" && typeof config.name === "string" ? config.name : null;
}
function workerOf(options, config) {
  const worker = options.worker ?? config.worker ?? wranglerName(wranglerConfig(config.file ? dirname(config.file) : process.cwd()));
  if (!worker) throw new Failure("no Worker: run this in a Wrangler project's directory (a wrangler.json, .jsonc or .toml with a name), or pass --worker NAME");
  if (!NAME.test(worker)) throw new Failure(`not a Worker name: ${worker} (lowercase letters, digits and '-', at most 63; set another with --worker)`);
  return worker;
}
function tenantOf(options, config, policy) {
  const tenant = options.tenant ?? config.tenant;
  if (!tenant) throw new Failure("no tenant: pass --tenant T, or name it in cowctl.json (cowctl init --tenant T)");
  return checkTenantId(tenant, policy);
}
const tenantPath = (tenant) => `/v1/tenants/${tenant}`;
const workerPath = (tenant, worker) => `${tenantPath(tenant)}/workers/${worker}`;

// ---- the control plane ------------------------------------------------------------------------------------
// Only failures known to precede sending HTTP prove that a deployment was not applied.
// In particular, a reset/timeout is not evidence that the control plane rejected the write.
function failedBeforeSend(error) {
  if (error instanceof AggregateError) return error.errors.length > 0 && error.errors.every(failedBeforeSend);
  if (error?.cause) return failedBeforeSend(error.cause);
  return ["ECONNREFUSED", "ENOTFOUND", "EAI_AGAIN", "ENETUNREACH", "EHOSTUNREACH", "UND_ERR_CONNECT_TIMEOUT"].includes(error?.code);
}

async function call(config, method, path, { body, headers = {}, expect = [200], signal, deploymentWrite = false, reviver } = {}) {
  const token = tokenOf(config);
  let response;
  try {
    response = await fetch(config.controlPlane + path, { method, body, signal, headers: { authorization: `Bearer ${token}`, ...headers } });
  } catch (error) {
    const failure = new Failure(`cannot reach the control plane at ${config.controlPlane} (${error.cause?.code ?? error.message}); ` +
      `is the cluster running? (docker compose up -d --wait)`);
    failure.cause = error;
    if (deploymentWrite && !failedBeforeSend(error)) {
      failure.code = "DEPLOYMENT_OUTCOME_UNKNOWN";
      failure.outcomeCause = error.cause?.code ?? error.code ?? error.message;
    }
    throw failure;
  }
  let text;
  try {
    text = await response.text();
  } catch (error) {
    if (!deploymentWrite) throw error;
    const failure = new Failure("the control plane's reply was interrupted");
    failure.code = "DEPLOYMENT_OUTCOME_UNKNOWN";
    failure.outcomeCause = "reply interrupted";
    failure.cause = error;
    throw failure;
  }
  let json = null;
  try { json = text ? JSON.parse(text, reviver) : null; } catch {}
  if (expect.includes(response.status)) return { status: response.status, json, text };
  const reason = json?.reason ?? (text.slice(0, 400) || `HTTP ${response.status}`);
  // A gateway can lose the upstream reply after applying a write. A structured API
  // refusal still takes precedence (for example STORAGE_UNAVAILABLE).
  const code = json?.code ?? (deploymentWrite && [502, 504].includes(response.status)
    ? "DEPLOYMENT_OUTCOME_UNKNOWN" : `HTTP_${response.status}`);
  if (response.status === 401) throw new Failure(`the control plane refused the credential (${code}): check COWCTL_TOKEN or ${config.tokenFile}`, { detail: json });
  const failure = new Failure(`${code}: ${reason}`, { detail: json });
  failure.status = response.status;
  failure.code = code;
  if (deploymentWrite && !json?.code && [502, 504].includes(response.status))
    failure.outcomeCause = `gateway HTTP ${response.status}`;
  throw failure;
}

// Only the writer's own position can identify an acknowledged change. The
// tenant revision, another writer's progress and local generations cannot.
const WAIT_MS = 15000;
async function waitForNodes(config, tenant, change, { quiet = false, noWait = false } = {}) {
  if (change === null) return; // An unchanged operation published nothing.
  const report = quiet ? console.error : console.log;
  const { writer, sequence } = change ?? {};
  if (typeof writer !== "string" || !/^[0-9a-f]{16}$/.test(writer) ||
      typeof sequence !== "string" || !/^[1-9][0-9]{0,19}$/.test(sequence) ||
      BigInt(sequence) > 18446744073709551615n) {
    report("  deployment unconfirmed (the change is made but has no usable writer position)");
    return;
  }

  if (noWait) {
    report(`  published (writer ${writer}, sequence ${sequence})`);
    return;
  }
  const path = tenantPath(tenant) + "/deployment?writer=" + writer + "&sequence=" + sequence;
  const started = performance.now();
  const deadline = started + WAIT_MS;
  const signal = AbortSignal.timeout(WAIT_MS);
  let seen;
  while (performance.now() < deadline) {
    try {
      const { json } = await call(config, "GET", path, { signal });
      if (performance.now() >= deadline) break;
      const { confirmed, unconfirmed, complete, unconfirmedNodes } = json ?? {};
      if (Number.isSafeInteger(confirmed) && confirmed >= 0 &&
          Number.isSafeInteger(unconfirmed) && unconfirmed >= 0) {
        if (complete === true && confirmed > 0 && unconfirmed === 0) {
          if (!quiet) console.log("  confirmed by " + confirmed + (confirmed === 1 ? " node" : " nodes") +
            " (writer " + writer + ", sequence " + sequence + ") in " +
            ((performance.now() - started) / 1000).toFixed(1) + " s");
          return;
        }
        if (complete === false) {
          seen = unconfirmed ? unconfirmed + (unconfirmed === 1 ? " node" : " nodes") + " unconfirmed" :
            "membership unconfirmed";
          if (unconfirmed && Array.isArray(unconfirmedNodes) && unconfirmedNodes.length === unconfirmed)
            seen += " (" + unconfirmedNodes.map(id => JSON.stringify(id)).join(", ") + ")";
        }
      }
    } catch {
      // Only retry the observation. Even an interrupted reply cannot
      // reverse a successful write or authorize another one.
    }
    const remaining = deadline - performance.now();
    if (remaining <= 0 || signal.aborted) break;
    await new Promise(done => setTimeout(done, Math.min(250, remaining)));
  }
  report("  deployment unconfirmed after " + WAIT_MS / 1000 + " s (the change is made)" +
    (seen ? ". Last report showed " + seen : ". No current membership report"));
}

// The Worker as the control plane has it (versions, active version, routes, secrets), or null when it has none.
async function workerState(config, tenant, worker) {
  try {
    return (await call(config, "GET", workerPath(tenant, worker))).json;
  } catch (error) {
    if (error.code === "WORKER_NOT_FOUND") return null;
    throw error;
  }
}
function versionNumber(id) { const match = /^v([0-9]{1,9})$/.exec(id); return match ? Number(match[1]) : 0; }

// ---- the package: a deterministic tar (ustar, pax "path" records for long names) ------------------------------
function tarHeader(name, size, type) {
  const header = Buffer.alloc(512);
  header.write(name, 0, 100, "utf8");
  header.write("0000644\0", 100, "ascii");
  header.write("0000000\0", 108, "ascii");
  header.write("0000000\0", 116, "ascii");
  header.write(size.toString(8).padStart(11, "0") + "\0", 124, "ascii");
  header.write("00000000000\0", 136, "ascii");
  header.fill(" ", 148, 156);
  header.write(type, 156, "ascii");
  header.write("ustar\0", 257, "ascii");
  header.write("00", 263, "ascii");
  let sum = 0;
  for (const byte of header) sum += byte;
  header.write(sum.toString(8).padStart(6, "0") + "\0 ", 148, "ascii");
  return header;
}
const pad = size => Buffer.alloc((512 - (size % 512)) % 512);
function tar(entries) {
  const parts = [];
  for (const { name, content } of [...entries].sort((a, b) => Buffer.compare(Buffer.from(a.name), Buffer.from(b.name)))) {
    if (Buffer.byteLength(name) > 100 || /[^\x20-\x7e]/.test(name)) {
      let record = "";
      for (let length = 0; ; ) {
        record = `${length} path=${name}\n`;
        const actual = Buffer.byteLength(record);
        if (actual === length) break;
        length = actual;
      }
      const body = Buffer.from(record);
      parts.push(tarHeader("PaxHeader", body.length, "x"), body, pad(body.length));
      parts.push(tarHeader(name.slice(-90).replace(/[^\x20-\x7e]/g, "_"), content.length, "0"), content, pad(content.length));
    } else {
      parts.push(tarHeader(name, content.length, "0"), content, pad(content.length));
    }
  }
  parts.push(Buffer.alloc(1024));
  return Buffer.concat(parts);
}
async function filesBelow(root, prefix = "") {
  const result = [];
  for (const entry of await readdir(join(root, prefix), { withFileTypes: true })) {
    const path = prefix ? `${prefix}/${entry.name}` : entry.name;
    if (entry.isDirectory()) result.push(...await filesBelow(root, path));
    else if (entry.isFile()) result.push(path);
    else throw new Failure(`the converted project holds something that is not a file: ${path}`);
  }
  return result;
}
// The adapter's output as the control plane takes it: manifest.json and <worker>/<version>/..., with the version
// (and its manifest) renamed when the number the adapter built under is already taken, and the route the
// command line names (a <host>/<prefix> route: the adapter itself only takes a path prefix). An upload without activation
// names no route (routes come with the activation).
async function packageOf(output, worker, built, version, route, activate = true, memoryMiB) {
  const manifest = JSON.parse(await readFile(join(output, "manifest.json"), "utf8"));
  for (const entry of manifest.workers) {
    if (memoryMiB !== undefined) entry.limits = { ...entry.limits, memoryMiB };
    if (!activate && entry.limits !== undefined)
      throw usage("an upload without activation takes no limits; deploy with activation or name limits in POST .../versions/{v}:activate");
    if (entry.activeVersion === built) entry.activeVersion = version;
    for (const v of entry.versions) if (v.versionId === built) v.versionId = version;
  }
  if (route !== undefined && !route.startsWith("/")) {
    const slash = route.indexOf("/");
    manifest.routes = [{ host: route.slice(0, slash), pathPrefix: route.slice(slash), workerId: worker }];
  }
  if (!activate) manifest.routes = [];
  const entries = [{ name: "manifest.json", content: Buffer.from(JSON.stringify(manifest, null, 2) + "\n") }];
  const root = join(output, worker, built);
  for (const file of await filesBelow(root)) entries.push({ name: `${worker}/${version}/${file}`, content: await readFile(join(root, file)) });
  return { archive: tar(entries), manifest, files: entries.length };
}

// ---- commands ---------------------------------------------------------------------------------------------
async function init(args) {
  const { options, positional } = parse(args, { url: "value", ingress: "value", "token-file": "value", worker: "value", route: "value",
    tenant: "value", force: "flag" });
  if (positional.length) throw usage(`init takes no arguments: ${positional.join(" ")}`);
  const file = resolve(CONFIG_FILE);
  if (existsSync(file) && !options.force) throw new Failure(`${file} exists (--force replaces it)`);
  if (!options.tenant) throw usage("init takes the tenant: cowctl init --tenant T");
  checkTenantId(options.tenant);
  const name = options.worker ?? wranglerName(wranglerConfig());
  if (name !== null && name !== undefined && !NAME.test(name))
    throw new Failure(`not a Worker name: ${name} (lowercase letters, digits and '-', at most 63; pass --worker NAME)`);
  if (options.route && !/^(\/|[^/\s]+\/)/.test(options.route)) throw usage("--route takes /<prefix> or <host>/<prefix>");
  const config = { tenant: options.tenant, controlPlane: (options.url ?? DEFAULTS.controlPlane).replace(/\/+$/, ""),
    ingress: (options.ingress ?? DEFAULTS.ingress).replace(/\/+$/, ""), tokenFile: options["token-file"] ?? DEFAULTS.tokenFile,
    ...(name ? { worker: name } : {}), ...(options.route ? { route: options.route } : {}) };
  await writeFile(file, JSON.stringify(config, null, 2) + "\n");
  console.log(`wrote ${file} (tenant ${config.tenant}${name ? `, Worker ${name}` : ""})`);
  // A check, not a condition: the cluster may start later.
  try {
    const loaded = { ...config, file };
    const status = (await call(loaded, "GET", "/v1/status")).json;
    const nodes = status.nodes ?? [];
    console.log(`control plane ${config.controlPlane}: ${nodes.length} node${nodes.length === 1 ? "" : "s"} (${nodes.map(m => m.nodeId).join(", ") || "none yet"})` +
      (status.caller?.admin ? ", the administrator's credential" : `, a credential of tenant ${status.caller?.tenant}`));
  } catch (error) {
    console.log(`not checked: ${error.message}`);
  }
}

async function deploy(args) {
  const { options, positional } = parse(args, { "no-activate": "flag", version: "value", route: "value", secret: "list", worker: "value",
    config: "value", tenant: "value", "memory-mib": "value", "no-wait": "flag" });
  if (positional.length) throw usage(`deploy takes no arguments: ${positional.join(" ")}`);
  const memoryMiB = options["memory-mib"] === undefined ? undefined : Number(options["memory-mib"]);
  if (memoryMiB !== undefined && (!/^\d+$/.test(options["memory-mib"]) || !Number.isInteger(memoryMiB) || memoryMiB < 1 || memoryMiB > 0xffffffff))
    throw usage("--memory-mib must be a positive whole number of MiB, at most 4294967295");
  if (options["no-activate"] && memoryMiB !== undefined)
    throw usage("--memory-mib takes effect on activation; an upload without activation takes no limits");
  if (options["no-activate"] && options.route !== undefined)
    throw usage("--route takes effect when a version is activated: an upload without activation (--no-activate) takes no route");
  const config = loadConfig();
  const tenant = tenantOf(options, config);
  const projectDirectory = config.file ? dirname(config.file) : process.cwd();
  const wrangler = options.config ? resolve(options.config) : wranglerConfig(projectDirectory) ?? wranglerConfig();
  if (!wrangler || !existsSync(wrangler)) throw new Failure("no Wrangler configuration here (wrangler.json, wrangler.jsonc or wrangler.toml)");
  const worker = options.worker ?? config.worker ?? wranglerName(wrangler);
  if (!worker || !NAME.test(worker))
    throw new Failure(`no usable Worker name (${worker ?? "none"}): lowercase letters, digits and '-'; name it in the Wrangler configuration or pass --worker`);
  if (options.version !== undefined && !VERSION_NAME.test(options.version)) throw usage(`not a version name: ${options.version}`);
  const route = options.route ?? config.route;
  if (route !== undefined && !/^(\/|[^/\s]+\/)/.test(route)) throw usage("--route takes /<prefix> or <host>/<prefix>");
  for (const name of options.secret ?? []) if (!SECRET_NAME.test(name)) throw usage("--secret takes a name (a JavaScript identifier), never a value");
  tokenOf(config);
  const traceStarted = performance.now();
  // Emit before each wait so an interrupted command leaves its current stage.
  const progress = process.env.COWCTL_DEPLOY_PROGRESS === "1"
    ? phase => console.error(`cowctl deploy phase: ${phase} (+${Math.round(performance.now() - traceStarted)} ms)`)
    : () => {};

  // The next free number among the Worker's versions (v1, v2, ...), unless named.
  progress("read-worker-state");
  const known = await workerState(config, tenant, worker);
  let number = Math.max(0, ...(known?.versions ?? []).map(v => versionNumber(v.versionId))) + 1;
  let version = options.version ?? `v${number}`;
  const started = performance.now();
  progress("prepare-project");
  const temporary = await mkdtemp(join(tmpdir(), "coworkerd-deploy-"));
  try {
    const { adapt } = await import(ADAPTER.href).catch(error => {
      throw new Failure(`cannot load the Wrangler adapter (${fileURLToPath(ADAPTER)}): ${error.message}`);
    });
    const output = join(temporary, "out");
    let converted;
    try {
      // The default route is under the cluster's default host, /<tenant>/<worker>.
      converted = await adapt({ config: wrangler, output, workerId: worker, versionId: version, secrets: options.secret ?? [],
        pathPrefix: route?.startsWith("/") ? route : `/${tenant}/${worker}`,
        onIgnored: item => console.error(`ignored Wrangler configuration: ${item.key} (${item.reason}: ${item.detail})`) });
    } catch (error) {
      throw new Failure(`the project does not convert: ${error.message.split("\n").slice(0, 12).join("\n")}`);
    }
    const built = version;
    const builtMs = performance.now() - started;
    for (let attempt = 0; ; attempt++) {
      progress("assemble-archive");
      const { archive: body, manifest, files } = await packageOf(output, worker, built, version, route, !options["no-activate"], memoryMiB);
      try {
        progress("submit-version");
        const answer = await call(config, "PUT", `${workerPath(tenant, worker)}/versions/${version}${options["no-activate"] ? "" : "?activate=true"}`,
          { body, headers: { "content-type": "application/x-tar" }, deploymentWrite: true });
        report(config, `${tenant}/${worker}`, version, manifest, answer.json, { files, bytes: body.length, builtMs, totalMs: performance.now() - started,
          activated: !options["no-activate"], secrets: converted.record.secrets?.names ?? [] });
        if (!options["no-activate"]) {
          if (!options["no-wait"]) progress("wait-for-nodes");
          await waitForNodes(config, tenant, answer.json?.change, { noWait: options["no-wait"] });
        }
        return;
      } catch (error) {
        // Someone else took this number in the meantime: the next one (a version named with --version is never renumbered).
        if (error.code === "VERSION_EXISTS" && !options.version && attempt < 5) { version = `v${++number}`; continue; }
        if (error.code === "DEPLOYMENT_OUTCOME_UNKNOWN") {
          throw new Failure(`deploy outcome unknown: version ${version} may have been applied.\n` +
            `Cause: ${error.outcomeCause ?? error.message}\n` +
            `It is safe to repeat the same package and options with cowctl deploy --version ${version} --tenant ${tenant} --worker ${worker}.\n` +
            `Keep the same version. Check cowctl versions. A write can finish late, so an absent entry does not prove the write failed.`,
          { code: 3, detail: error.detail });
        }
        if (error.code === "QUOTA_EXCEEDED") throw new Failure(`deploy refused: tenant ${tenant}'s quota: ${error.message.replace(/^QUOTA_EXCEEDED: /, "")}`);
        if (error.code === "HOSTNAME_NOT_OWNED") throw new Failure(`deploy refused: ${error.message.replace(/^HOSTNAME_NOT_OWNED: /, "")}`);
        if (error.code === "DEPLOYMENT_REFUSED" && /secret/i.test(error.message) && /without a value|missing secret/i.test(error.message)) {
          const names = converted.record.secrets?.names ?? [];
          throw new Failure(`deploy refused: ${error.message.replace(/^DEPLOYMENT_REFUSED: /, "")}\n` +
            `set ${names.length > 1 ? "them" : "it"} first: ${names.map(n => `cowctl secret put ${n}`).join("; ") || "cowctl secret put <NAME>"}`);
        }
        if (error.code === "LOAD_FAILED") {
          const detail = error.detail ?? {};
          throw new Failure(`deploy refused: version ${version} does not load (${detail.category ?? "LOAD_FAILED"}): ${detail.message ?? error.message}` +
            `\nnothing changed: the active version is still ${known?.activeVersion ?? "none"}`);
        }
        throw new Failure(`deploy failed: ${error.message}`, { detail: error.detail });
      }
    }
  } finally {
    progress("remove-temporary-files");
    await rm(temporary, { recursive: true, force: true });
  }
}
function urlOf(config, route) {
  if (route.host === "*") return config.ingress + route.pathPrefix;
  const ingress = new URL(config.ingress);
  return `${ingress.protocol}//${route.host}${ingress.port ? ":" + ingress.port : ""}${route.pathPrefix}`;
}
function report(config, worker, version, manifest, answer, facts) {
  const record = answer.record ?? {};
  const trial = (record.trial?.versions ?? [])[0];
  console.log(`${facts.activated ? "deployed" : "uploaded"} ${worker} ${version}${facts.activated ? " (active)" : " (not active: cowctl rollback " + version + " makes it active)"}`);
  console.log(`  package: ${facts.files} files, ${facts.bytes} bytes; built in ${(facts.builtMs / 1000).toFixed(1)} s, deployed in ${(facts.totalMs / 1000).toFixed(1)} s`);
  if (trial) console.log(`  trial load: ${trial.server} (its quarantine process), ${Math.round(trial.elapsedMs)} ms`);
  else if (record.trial?.atActivation) console.log("  trial load: when it is activated");
  else if (record.trial?.enabled === false) console.log("  trial load: off");
  if (facts.activated) for (const route of manifest.routes ?? []) console.log(`  route ${route.host}${route.pathPrefix}  ->  ${urlOf(config, route)}`);
  if (facts.secrets.length) console.log(`  secrets declared: ${facts.secrets.join(", ")}`);
}

async function versions(args) {
  if (args[0] === "delete") return deleteVersion(args.slice(1));
  const { options, positional } = parse(args, { worker: "value", json: "flag", tenant: "value" });
  if (positional.length) throw usage("versions takes no arguments");
  const config = loadConfig(), tenant = tenantOf(options, config), worker = workerOf(options, config);
  const found = await workerState(config, tenant, worker);
  if (!found) throw new Failure(`Worker ${worker} has never been deployed in tenant ${tenant}`);
  if (options.json) { console.log(JSON.stringify(found, null, 2)); return; }
  const limits = Object.entries(found.limits ?? {}).map(([name, value]) => `${name} ${value}`).join(", ");
  console.log(`${tenant}/${worker}: active ${found.activeVersion ?? "none"}${found.valid ? "" : ` (not serving: ${found.reason})`}${limits ? `; limits ${limits}` : ""}`);
  for (const v of found.versions) {
    console.log(`${v.versionId === found.activeVersion ? "*" : " "} ${v.versionId.padEnd(8)} uploaded at revision ${v.uploadedRevision.padEnd(8)} ` +
      `package ${(v.contentHash ?? "").slice(0, 12)}${v.secrets?.length ? `  secrets ${v.secrets.join(",")}` : ""}${v.problem ? `  problem: ${v.problem}` : ""}`);
  }
  for (const r of found.routes) console.log(`  route ${r.host}${r.pathPrefix}${r.effective ? "" : " (not effective)"}  ->  ${urlOf(config, r)}`);
}

function checkVersionName(version) {
  if (!VERSION_NAME.test(version) || version === "." || version === "..") throw usage(`not a version name: ${version}`);
}

async function deleteStoredVersion(config, tenant, worker, version) {
  checkVersionName(version);
  const answer = (await call(config, "DELETE", `${workerPath(tenant, worker)}/versions/${version}`)).json;
  const objects = answer?.objects;
  console.log(`${worker}: deleted version ${version}; objects: ${objects?.deletedObjects ?? "unknown"} deleted, ` +
    `${objects?.keptObjects ?? "unknown"} kept, ${objects?.deferredObjects ?? "unknown"} deferred`);
}

async function deleteVersion(args) {
  const { options, positional } = parse(args, { worker: "value", yes: "flag", tenant: "value" });
  if (positional.length !== 1) throw usage("versions delete takes a version: cowctl versions delete <version> [--yes]");
  const [version] = positional;
  checkVersionName(version);
  const config = loadConfig(), tenant = tenantOf(options, config), worker = workerOf(options, config);
  const found = await workerState(config, tenant, worker);
  if (!found) throw new Failure(`Worker ${worker} has never been deployed in tenant ${tenant}`);
  if (found.activeVersion === version) {
    throw new Failure(`${worker}: ${version} is active. Activate another version with cowctl rollback <version>, ` +
      "or stop serving the Worker with cowctl remove, then delete the version.");
  }
  if (!options.yes) {
    if (!process.stdin.isTTY) throw new Failure(`delete version ${version} of ${worker}: pass --yes to confirm`);
    const answer = await prompt(`delete version ${version} of ${worker}? type the version to confirm: `);
    if (answer.trim() !== version) throw new Failure("not deleted");
  }
  try {
    await deleteStoredVersion(config, tenant, worker, version);
  } catch (error) {
    throw new Failure(`delete version ${version} failed: ${error.message}\n` +
      "Use cowctl versions to check the active version; cowctl rollback <version> activates another version.");
  }
}

async function rollback(args) {
  const { options, positional } = parse(args, { worker: "value", tenant: "value", "no-wait": "flag" });
  if (positional.length !== 1) throw usage("rollback takes the version: cowctl rollback <version>");
  const [version] = positional;
  if (!VERSION_NAME.test(version)) throw usage(`not a version name: ${version}`);
  const config = loadConfig(), tenant = tenantOf(options, config), worker = workerOf(options, config);
  const before = await workerState(config, tenant, worker);
  try {
    const answer = (await call(config, "POST", `${workerPath(tenant, worker)}/versions/${version}:activate`, { deploymentWrite: true })).json;
    if (answer.unchanged) {
      console.log(`${worker}: ${version} is already the active version`);
    } else {
      console.log(`${worker}: ${version} is active (was ${before?.activeVersion ?? "none"})`);
      // An activation keeps the Worker's routes: one that never had any answers only through Service Bindings.
      if (!(before?.routes ?? []).length) console.log("  it has no route: cowctl deploy --route ... (or PUT .../routes) gives it one");
    }
    if (!options["no-wait"]) await waitForNodes(config, tenant, answer.change);
  } catch (error) {
    if (error.code === "DEPLOYMENT_OUTCOME_UNKNOWN") {
      throw new Failure(`rollback outcome unknown: version ${version} may be active.\n` +
        `Cause: ${error.outcomeCause ?? error.message}\n` +
        `It is safe to repeat cowctl rollback ${version} --tenant ${tenant} --worker ${worker}.\n` +
        `Check cowctl versions. A write can finish late, so an absent entry does not prove the activation failed.`,
      { code: 3, detail: error.detail });
    }
    if (error.code === "LOAD_FAILED") throw new Failure(`rollback refused: ${version} does not load: ${error.detail?.message ?? error.message}`);
    throw new Failure(`rollback failed: ${error.message}`);
  }
}

async function remove(args) {
  const { options, positional } = parse(args, { worker: "value", yes: "flag", tenant: "value", versions: "flag" });
  if (positional.length) throw usage("remove takes no arguments");
  const config = loadConfig(), tenant = tenantOf(options, config), worker = workerOf(options, config);
  const action = `stop serving ${worker}${options.versions ? " and delete its versions" : ""}`;
  if (!options.yes) {
    if (!process.stdin.isTTY) throw new Failure(`${action}: pass --yes to confirm`);
    const answer = await prompt(`${action}? type its name to confirm: `);
    if (answer.trim() !== worker) throw new Failure("not removed");
  }
  if (options.versions) {
    const retry = `Run cowctl remove --versions --yes --tenant ${tenant} --worker ${worker} again to continue.`;
    let found;
    try {
      found = await workerState(config, tenant, worker);
      // The removal API refuses an already stopped Worker. Read its state so
      // a repeated cleanup resumes with its remaining versions instead.
      if (found && (found.activeVersion || found.routes.length)) {
        await call(config, "DELETE", workerPath(tenant, worker));
        found = await workerState(config, tenant, worker);
      }
    } catch (error) {
      throw new Failure(`remove with versions stopped: ${error.message}\n` +
        `Version cleanup has not started; remaining versions could not be confirmed.\n${retry}`);
    }
    const remaining = (found?.versions ?? []).map(version => version.versionId);
    for (let i = 0; i < remaining.length; ++i) {
      try {
        await deleteStoredVersion(config, tenant, worker, remaining[i]);
      } catch (error) {
        throw new Failure(`version cleanup stopped at ${remaining[i]}: ${error.message}\n` +
          `Not confirmed deleted: ${remaining.slice(i).join(", ")}.\n${retry}`);
      }
    }
    console.log(`${worker}: removed; deleted ${remaining.length} version${remaining.length === 1 ? "" : "s"} (secrets and Durable Object namespaces stay)`);
    return;
  }
  try {
    await call(config, "DELETE", workerPath(tenant, worker));
  } catch (error) {
    throw new Failure(`remove failed: ${error.message}`);
  }
  console.log(`${worker}: removed (its versions stay; cowctl deploy serves it again)`);
}

async function secret(args) {
  const [operation, ...rest] = args;
  if (!["put", "list", "delete"].includes(operation)) throw usage("secret put <NAME> | secret list | secret delete <NAME>");
  const { options, positional } = parse(rest, { worker: "value", "from-file": "value", tenant: "value", "no-wait": "flag" });
  const config = loadConfig(), tenant = tenantOf(options, config), worker = workerOf(options, config);
  if (operation === "list") {
    if (positional.length) throw usage("secret list takes no arguments");
    const answer = (await call(config, "GET", `${workerPath(tenant, worker)}/secrets`)).json;
    if (!answer.secrets.length) console.log(`${worker}: no secrets`);
    for (const s of answer.secrets)
      console.log(`${s.name}  ${s.bytes ?? "?"} bytes, set ${s.setAtUnixMs ? new Date(s.setAtUnixMs).toISOString() : "(unusable: " + s.problem + ")"}`);
    return;
  }
  // Never echo an argument: a value typed in place of the name must not reach the screen or a log.
  if (positional.length !== 1 || !SECRET_NAME.test(positional[0]))
    throw usage(`secret ${operation} takes one name (a JavaScript identifier); a secret's value comes from standard input or --from-file, never from the command line`);
  const [name] = positional;
  if (operation === "delete") {
    try {
      await call(config, "DELETE", `${workerPath(tenant, worker)}/secrets/${name}`);
    } catch (error) {
      throw new Failure(`secret delete failed: ${error.message}`);
    }
    console.log(`${worker}: secret ${name} deleted`);
    return;
  }
  let value;
  if (options["from-file"]) value = readFileSync(resolve(options["from-file"]), "utf8");
  else if (process.stdin.isTTY) value = await prompt(`value of ${name}: `, { hidden: true });
  else value = await readStdin();
  // As `coworkerd-apiserver tool secret put` and `wrangler secret put` read it: trailing whitespace removed.
  value = value.replace(/[ \t\r\n\v\f]+$/, "");
  if (!value) throw new Failure("the value is empty");
  let answer;
  try {
    answer = (await call(config, "PUT", `${workerPath(tenant, worker)}/secrets/${name}`, { body: value, headers: { "content-type": "application/octet-stream" } })).json;
  } catch (error) {
    if (error.code === "QUOTA_EXCEEDED") throw new Failure(`secret put refused: tenant ${tenant}'s quota: ${error.message.replace(/^QUOTA_EXCEEDED: /, "")}`);
    throw new Failure(`secret put failed: ${error.message}`);
  }
  console.log(`${worker}: secret ${name} ${answer.created ? "set" : "replaced"} (${answer.bytes} bytes)`);
  if (!answer.declaredByActiveVersion)
    console.log(`  no active version declares ${name} yet: list it in .dev.vars.example (or deploy --secret ${name}), then cowctl deploy`);
  else console.log("  isolates loaded from now on read the new value (loaded ones keep theirs until they are recycled)");
  if (!options["no-wait"]) await waitForNodes(config, tenant, answer.change);
}

// cowctl do list | do inspect <class>: the Worker's Durable Object namespaces, and one namespace's numbers (the
// shards' owners come from the store, the objects and bytes from the nodes, so they are a summary of a moment).
async function durable(args) {
  const [operation, ...rest] = args;
  if (!["list", "inspect"].includes(operation ?? "")) throw usage("do list | do inspect <class>");
  const { options, positional } = parse(rest, { worker: "value", tenant: "value", json: "flag" });
  const config = loadConfig(), tenant = tenantOf(options, config), worker = workerOf(options, config);
  if (operation === "list") {
    if (positional.length) throw usage("do list takes no arguments");
    const answer = (await call(config, "GET", `${workerPath(tenant, worker)}/namespaces`)).json;
    if (options.json) { console.log(JSON.stringify(answer, null, 2)); return; }
    console.log(`${tenant}/${worker}: ${answer.namespaces.length} Durable Object namespace${answer.namespaces.length === 1 ? "" : "s"}`);
    for (const space of answer.namespaces)
      console.log(`  ${space.name.padEnd(24)} ${space.namespaceId.slice(0, 12)}  ${space.shards} shards  ${space.status}`);
    return;
  }
  if (positional.length !== 1) throw usage("do inspect takes the class: cowctl do inspect <class>");
  const [className] = positional;
  const answer = (await call(config, "GET", `${workerPath(tenant, worker)}/namespaces/${encodeURIComponent(className)}`)).json;
  if (options.json) { console.log(JSON.stringify(answer, null, 2)); return; }
  console.log(`${tenant}/${worker} class ${answer.className}: namespace ${answer.namespaceId.slice(0, 12)}, ${answer.shards} shards, ${answer.status}`);
  console.log(`  ${answer.objects} object${answer.objects === 1 ? "" : "s"}, ${bytesText(answer.bytes)} held` +
    `${answer.approximate ? " (a summary of " + new Date(answer.atUnixMs).toISOString() + ", from " + answer.nodesAnswered + " of " + answer.nodes + " nodes)" : ""}`);
  console.log(`  ${answer.shardsTaken} shard${answer.shardsTaken === 1 ? "" : "s"} taken` + (answer.problem ? `; problem: ${answer.problem}` : ""));
  for (const owner of answer.owners)
    console.log(`    shard ${String(owner.shard).padEnd(6)} ${owner.nodeId.padEnd(16)} epoch ${owner.epoch}${owner.released ? " (released)" : ""}`);
}

function bytesText(value) {
  const bytes = Number(value ?? 0);
  if (bytes < 1024) return `${bytes} B`;
  const units = ["KiB", "MiB", "GiB", "TiB"];
  let scaled = bytes / 1024, unit = 0;
  while (scaled >= 1024 && unit < units.length - 1) { scaled /= 1024; unit++; }
  return `${scaled.toFixed(scaled < 10 ? 2 : 1)} ${units[unit]}`;
}

// Resolve once, save the exact bookmark and operation id before starting. A
// restarted CLI never re-resolves a timestamp against a later publication.
function show(answer) { console.log(JSON.stringify(answer, null, 2)); }

async function d1TimeTravel(args) {
  const [action, ...rest] = args;
  if (!["info", "restore"].includes(action)) throw usage("d1 time-travel info <database> | restore <database> (--bookmark B | --timestamp T) --to NAME");
  const { options, positional } = parse(rest, { tenant: "value", json: "flag", timestamp: "value", bookmark: "value", to: "value", yes: "flag", "operation-id": "value", "timeout-ms": "value" });
  if (positional.length !== 1 || !NAME.test(positional[0])) throw usage("time-travel requires one database name");
  const config = loadConfig(), tenant = tenantOf(options, config), database = positional[0];
  const path = `${tenantPath(tenant)}/databases/${database}/time-travel`;
  if (options.timestamp !== undefined) {
    if (!/^[0-9]+$/.test(options.timestamp) && !/(Z|[+-][0-9]{2}:[0-9]{2})$/i.test(options.timestamp)) throw usage("--timestamp ISO time must include a timezone");
    const at = /^[0-9]+$/.test(options.timestamp) ? Number(options.timestamp) : Date.parse(options.timestamp);
    if (!Number.isSafeInteger(at) || at < 0) throw usage("--timestamp must be an ISO time with timezone or Unix milliseconds");
    options.timestamp = String(at);
  }
  if (action === "info") {
    if (options.bookmark !== undefined || options.to !== undefined || options["operation-id"] !== undefined) throw usage("time-travel info accepts --timestamp");
    const answer = (await call(config, "GET", `${path}/info${options.timestamp === undefined ? "" : `?timestamp=${options.timestamp}`}`)).json;
    if (options.json) return show(answer);
    console.log(`${tenant}/${database}: published revision ${answer.point.revision}, ${new Date(Number(answer.point.writtenAtUnixMs)).toISOString()}`);
    console.log(`bookmark: ${answer.point.bookmark}`); return;
  }
  if (!NAME.test(options.to ?? "") || (options.bookmark === undefined) === (options.timestamp === undefined))
    throw usage("restore requires --to NAME and exactly one of --bookmark or --timestamp");
  if (options["operation-id"] !== undefined && !/^[a-zA-Z0-9-]{16,128}$/.test(options["operation-id"])) throw usage("--operation-id must have 16-128 alphanumeric/hyphen characters");
  const selector = options.bookmark === undefined ? { timestamp: options.timestamp } : { bookmark: options.bookmark };
  const command = { controlPlane: config.controlPlane, tenant, database, name: options.to, selector, operationId: options["operation-id"] ?? null };
  const digest = createHash("sha256").update(JSON.stringify(command)).digest("hex");
  const directory = join(homedir(), ".cowctl", "restore-operations"), file = join(directory, `${digest}.json`);
  let saved;
  try { saved = JSON.parse(await readFile(file, "utf8")); } catch (error) { if (error.code !== "ENOENT") throw new Failure(`cannot read restore retry state: ${error.message}`); }
  if (saved && JSON.stringify(saved.command) !== JSON.stringify(command)) throw new Failure("restore retry state does not match this command");
  const point = saved?.point ?? (await call(config, "GET", `${path}/info?${options.bookmark === undefined ? `timestamp=${options.timestamp}` : `bookmark=${encodeURIComponent(options.bookmark)}`}`)).json.point;
  // Human preview always precedes confirmation and the POST, also with --yes.
  const preview = `restore ${tenant}/${database} to new database ${options.to}: revision ${point.revision}, ${new Date(Number(point.writtenAtUnixMs)).toISOString()}`;
  if (options.json) console.error(preview); else console.log(preview);
  if (!options.yes) {
    if (!process.stdin.isTTY) throw new Failure("confirm this restore with --yes in a non-interactive command");
    const reply = await prompt("create this restored database? [y/N] ");
    if (!/^y(es)?$/i.test(reply.trim())) throw new Failure("not restored");
  }
  if (!saved) {
    saved = { command, point, operationId: options["operation-id"] ?? randomUUID() };
    await mkdir(directory, { recursive: true, mode: 0o700 });
    try { await writeFile(file, JSON.stringify(saved) + "\n", { flag: "wx", mode: 0o600 }); }
    catch (error) { if (error.code !== "EEXIST") throw error; saved = JSON.parse(await readFile(file, "utf8")); }
  }
  console.error(`operation id: ${saved.operationId}`);
  const started = Date.now(), limit = Number(options["timeout-ms"] ?? 600000);
  if (!Number.isSafeInteger(limit) || limit < 1) throw usage("--timeout-ms must be a positive integer");
  let answer = (await call(config, "POST", `${path}/restore`, { body: JSON.stringify({ name: options.to, bookmark: saved.point.bookmark, operationId: saved.operationId }), headers: { "content-type": "application/json" } })).json;
  const destination = answer.namespaceId;
  for (;;) {
    if (answer.phase === "failed") throw new Failure(`restore failed: ${answer.node?.errorCode ?? "RESTORE_FAILED"}: ${answer.node?.error ?? "unknown reason"}`);
    // A released operation id can belong to a different destination now.
    if (answer.known !== true || answer.operationId !== saved.operationId || answer.database !== options.to ||
        !/^[0-9a-f]{64}$/.test(destination) || answer.namespaceId !== destination ||
        answer.point?.bookmark !== saved.point.bookmark || answer.point?.revision !== saved.point.revision)
      throw new Failure("restore no longer matches the requested database and bookmark");
    if (answer.phase === "completed") break;
    if (Date.now() - started >= limit) throw new Failure(`restore is still pending; rerun this command (operation ${saved.operationId})`);
    await new Promise(done => setTimeout(done, 200));
    answer = (await call(config, "GET", `${tenantPath(tenant)}/database-restores/${saved.operationId}`)).json;
  }
  // Only the source preview carries the source file's time.
  answer.point = saved.point;
  answer.elapsedSeconds = Number(((Date.now() - started) / 1000).toFixed(3));
  if (options.json) show(answer);
  else console.log(`database ${tenant}/${answer.database}: restored revision ${answer.point.revision}, ${new Date(Number(answer.point.writtenAtUnixMs)).toISOString()}, ${answer.elapsedSeconds}s`);
  await rm(file, { force: true });
}

// cowctl d1 create|list|delete|execute: the tenant's databases. `execute` goes through the HTTP SQL interface, which
// takes D1's own request and gives D1's own answer.
async function d1(args) {
  if (args[0] === "time-travel") return d1TimeTravel(args.slice(1));
  const [operation, ...rest] = args;
  if (operation === "migrations") return databaseMigrations(rest);
  if (operation === "export") return databaseExport(rest);
  if (!["create", "list", "delete", "execute"].includes(operation ?? ""))
    throw usage("d1 create <name> | d1 list | d1 delete <name> | d1 execute <name> (--sql SQL | --file FILE)");
  const { options, positional } = parse(rest, { tenant: "value", json: "flag", yes: "flag", sql: "value", file: "value", param: "list",
    "no-wait": "flag" });
  const config = loadConfig(), tenant = tenantOf(options, config);
  if (operation === "list") {
    if (positional.length) throw usage("d1 list takes no arguments");
    const answer = (await call(config, "GET", `${tenantPath(tenant)}/databases`)).json;
    if (options.json) return show(answer);
    console.log(`tenant ${tenant}: ${answer.databases.length} database${answer.databases.length === 1 ? "" : "s"}`);
    for (const database of answer.databases)
      console.log(`  ${database.name.padEnd(24)} ${database.namespaceId.slice(0, 12)}  ${database.status}`);
    return;
  }
  if (positional.length !== 1) throw usage(`d1 ${operation} takes the database's name`);
  const [name] = positional;
  if (!/^[a-z0-9][a-z0-9-]{0,62}$/.test(name)) throw usage(`not a database name: ${name}`);
  if (operation === "create") {
    const answer = (await call(config, "POST", `${tenantPath(tenant)}/databases/${name}`, { expect: [200, 201] })).json;
    if (!options.json)
      console.log(`database ${tenant}/${name}: namespace ${answer.database.namespaceId.slice(0, 12)}, ${answer.database.status}`);
    // Wait for the catalog to reach the nodes, then check that the database can serve a query.
    if (!options["no-wait"]) {
      await waitForNodes(config, tenant, answer.change, { quiet: options.json });
      const until = Date.now() + 15000;
      for (;;) {
        let served = false;
        try {
          await call(config, "POST", `${tenantPath(tenant)}/databases/${name}/query`,
            { body: JSON.stringify({ sql: "SELECT 1" }), headers: { "content-type": "application/json" } });
          served = true;
        } catch (error) {
          if (!(error instanceof Failure)) throw error;
        }
        if (served) break;
        if (Date.now() >= until) throw new Failure(`database ${tenant}/${name} was created but no node serves it yet`);
        await new Promise((done) => setTimeout(done, 200));
      }
    }
    if (options.json) return show(answer);
    console.log(`  bind it with d1_databases = [{ binding = "DB", database_name = "${name}" }] in the Wrangler configuration`);
    return;
  }
  if (operation === "delete") {
    if (!options.yes) {
      const reply = await prompt(`delete database ${tenant}/${name}? its objects stop being reachable [y/N] `);
      if (!/^y(es)?$/i.test(reply.trim())) throw new Failure("not deleted", { code: 1 });
    }
    const answer = (await call(config, "DELETE", `${tenantPath(tenant)}/databases/${name}`)).json;
    if (!options["no-wait"]) await waitForNodes(config, tenant, answer.change, { quiet: options.json });
    if (options.json) return show(answer);
    console.log(`database ${tenant}/${name}: ${answer.database.status}`);
    return;
  }
  if (options.file !== undefined) {
    if (options.sql !== undefined || options.param !== undefined) throw usage("--file cannot be combined with --sql or --param");
    if (!options.yes && process.stdin.isTTY && !process.env.CI) {
      const reply = await prompt(`import ${options.file} into ${tenant}/${name}? each chunk commits separately [y/N] `);
      if (!/^y(es)?$/i.test(reply.trim())) throw new Failure("not imported", { code: 1 });
    }
    const { importSql } = await import(ADAPTER.href);
    try {
      const answer = await importSql({ file: options.file,
        query: async body => (await call(config, "POST", `${tenantPath(tenant)}/databases/${name}/query`,
          { body, headers: { "content-type": "application/json" }, signal: AbortSignal.timeout(20000) })).json,
        onProgress: progress => console.error(`import: committed through byte ${progress.committedOffset}; ${progress.statementCount} statements; ${progress.chunks} chunks`),
      });
      if (options.json) return show({ success: true, ...answer });
      console.log(`imported ${answer.file}: ${answer.statementCount} statements, ${answer.committedOffset} bytes committed`);
    } catch (error) {
      if (options.json && error.import) show({ success: false, ...error.import });
      throw new Failure(error.message);
    }
    return;
  }
  if (typeof options.sql !== "string" || !options.sql.trim()) throw usage("d1 execute takes --sql SQL or --file FILE");
  const body = JSON.stringify({ sql: options.sql, params: options.param ?? [] });
  const answer = (await call(config, "POST", `${tenantPath(tenant)}/databases/${name}/query`,
    { body, headers: { "content-type": "application/json" } })).json;
  if (options.json) return show(answer);
  const one = Array.isArray(answer) ? answer[0] : answer;
  if (!one?.success) throw new Failure(`the statement failed: ${one?.error ?? "no answer"}`);
  const rows = Array.isArray(one.results) ? one.results : [];
  console.log(`${rows.length} row${rows.length === 1 ? "" : "s"}; ${one.meta?.rows_read ?? 0} read, ` +
    `${one.meta?.rows_written ?? 0} written, ${one.meta?.changes ?? 0} change${one.meta?.changes === 1 ? "" : "s"}`);
  for (const row of rows.slice(0, 100)) console.log(`  ${JSON.stringify(row)}`);
  if (rows.length > 100) console.log(`  ... ${rows.length - 100} more (--json for all of them)`);
}

async function databaseExport(args) {
  const { options, positional } = parse(args, { tenant: "value", json: "flag", output: "value", table: "list",
    "no-schema": "flag", "no-data": "flag", force: "flag", "allow-writes": "flag" });
  if (positional.length !== 1 || !NAME.test(positional[0]) || !options.output)
    throw usage("d1 export <name> --output FILE [--no-schema | --no-data] [--table NAME]... [--force] [--allow-writes]");
  const config = loadConfig(), tenant = tenantOf(options, config), [name] = positional;
  try {
    const { exportSql } = await import(ADAPTER);
    const result = await exportSql({ file: options.output, noSchema: options["no-schema"], noData: options["no-data"],
      tables: options.table, force: options.force, allowWrites: options["allow-writes"],
      query: async body => (await call(config, "POST", `${tenantPath(tenant)}/databases/${name}/query`,
        { body, headers: { "content-type": "application/json" }, signal: AbortSignal.timeout(20000) })).json,
      onProgress: p => console.error(`export: ${p.phase}; ${p.table ?? "database"}; ${p.rows ?? 0} rows; page ${p.pageRows ?? "all"}`),
    });
    if (result.consistency.changesDetected) console.error("export: WARNING: database changed; --allow-writes accepted a potentially inconsistent file");
    if (result.oversizedStatements) console.error(`export: WARNING: ${result.oversizedStatements} INSERT statements exceed 100000 bytes in ${Object.entries(result.oversizedTables).map(([t, n]) => `${t} (${n})`).join(", ")}; cowctl d1 execute --file cannot import those statements`);
    console.log(options.json ? JSON.stringify({ success: true, ...result }, null, 2) : `exported ${result.rows} rows to ${result.file} (${result.mode})`);
  } catch (error) {
    if (options.json && error.export) console.log(JSON.stringify({ success: false, ...error.export }, null, 2));
    throw new Failure(error.message);
  }
}

async function databaseMigrations(args) {
  const [operation, ...rest] = args;
  if (!["create", "list", "apply"].includes(operation)) throw usage("d1 migrations create <database> <description> | list <database> | apply <database> [--yes]");
  const { options, positional } = parse(rest, { tenant: "value", json: "flag", yes: "flag", dir: "value", table: "value" });
  if (positional.length !== (operation === "create" ? 2 : 1) || !NAME.test(positional[0]))
    throw usage(`d1 migrations ${operation} takes the database's name${operation === "create" ? " and a description" : ""}`);
  const [name, description] = positional;
  try {
    const migrations = await import(ADAPTER);
    const settings = await migrations.migrationSettings({ database: name, configPath: wranglerConfig(), dir: options.dir, table: options.table });
    const result = { database: name, ...settings };
    if (operation === "create") {
      result.created = await migrations.createMigration(settings.directory, description);
      console.log(options.json ? JSON.stringify(result, null, 2) : `created ${join(settings.directory, result.created)}`);
      return;
    }
    const config = loadConfig(), tenant = tenantOf(options, config);
    const query = async body => (await call(config, "POST", `${tenantPath(tenant)}/databases/${name}/query`,
      { body, headers: { "content-type": "application/json" }, signal: AbortSignal.timeout(20000) })).json;
    const pending = await migrations.pendingMigrations({ ...settings, query, initialize: operation === "apply" });
    result.pending = pending;
    if (operation === "list") {
      if (options.json) console.log(JSON.stringify(result, null, 2));
      else if (!pending.length) console.log("no pending migrations");
      else for (const file of pending) console.log(file);
      return;
    }
    if (pending.length && !options.yes && process.stdin.isTTY && !process.env.CI) {
      console.log(pending.join("\n"));
      const reply = await prompt(`apply ${pending.length} migration(s) to ${tenant}/${name}? [y/N] `);
      if (!/^y(es)?$/i.test(reply.trim())) throw new Error("migrations not applied");
    }
    result.applied = await migrations.applyMigrations({ ...settings, query, files: pending,
      onApplied: (file, { recovered }) => { if (!options.json) console.log(`applied ${file}${recovered ? " (confirmed in the ledger after an uncertain reply)" : ""}`); } });
    result.pending = [];
    if (options.json) console.log(JSON.stringify(result, null, 2));
    else if (!pending.length) console.log("no pending migrations");
  } catch (error) { if (error instanceof Failure) throw error; throw new Failure(error.message); }
}

function formatAge(ms) {
  if (typeof ms !== "number" || !Number.isFinite(ms) || ms < 0) return null;
  if (ms < 1000) return `${Math.round(ms)} ms`;
  const seconds = ms / 1000;
  if (seconds < 60) return `${seconds < 10 ? seconds.toFixed(1) : Math.round(seconds)} s`;
  const minutes = Math.floor(seconds / 60);
  const remS = Math.round(seconds % 60);
  if (minutes < 60) return remS ? `${minutes}m ${remS}s` : `${minutes}m`;
  const hours = Math.floor(minutes / 60);
  const remM = minutes % 60;
  return remM ? `${hours}h ${remM}m` : `${hours}h`;
}

// An administrator can see this node's catalog, including first reads in
// progress. Worker statistics may be omitted to fit the member summary.
function catalogStatus(progress) {
  if (progress?.coverage !== "loaded") return "";
  const { tenants, workers } = progress;
  const tracked = `  ${tenants} ${tenants === 1 ? "tenant" : "tenants"} tracked`;
  return workers === undefined ? tracked : tracked + `, ${workers} Worker ${workers === 1 ? "entry" : "entries"}`;
}

async function status(args) {
  const { options, positional } = parse(args, { json: "flag" });
  if (positional.length) throw usage("status takes no arguments");
  const config = loadConfig();
  const answer = (await call(config, "GET", "/v1/status")).json;
  if (options.json) { console.log(JSON.stringify(answer, null, 2)); return; }
  const control = answer.apiserver?.version ?? {};
  console.log(`control plane ${config.controlPlane}: coworkerd-apiserver ${control.server ?? "?"} (source ${control.source ?? "?"})` +
    (answer.caller?.admin ? "" : `; tenant ${answer.caller?.tenant}`));
  if (!answer.nodes.length) console.log("no node has registered");
  for (const m of answer.nodes) {
    const age = formatAge(m.summaryAgeMs);
    const ageText = age ? ` (summary ${age} old)` : "";
    const catalog = catalogStatus(m.deployment?.progress);
    if (!m.reachable) {
      console.log(`${m.nodeId}  ${m.state}  unreachable${m.address ? ` at ${m.address}` : ""}${m.problem ? `: ${m.problem}` : ""}`);
      if (!m.version && !m.processes) continue;
      if (!m.processes) { console.log(`  last known${ageText}: coworkerd ${m.version?.server ?? "?"}`); continue; }
      const processes = (m.processes ?? []).map(p => `${p.processId} ${p.state ?? "?"} (pid ${p.pid}, generation ${p.generation})`);
      console.log(`  last known${ageText}: coworkerd ${m.version?.server ?? "?"}${m.drain?.draining ? " (draining)" : ""}${catalog}`);
      console.log(`  processes: ${processes.join(", ") || "none"}`);
      continue;
    }
    if (!m.processes) { console.log(`${m.nodeId}  ${m.state}  coworkerd ${m.version?.server ?? "?"}${ageText}`); continue; }
    const processes = (m.processes ?? []).map(p => `${p.processId} ${p.state ?? "?"} (pid ${p.pid}, generation ${p.generation})`);
    console.log(`${m.nodeId}  ${m.state}${m.drain?.draining ? " (draining)" : ""}  coworkerd ${m.version?.server ?? "?"}${catalog}${ageText}`);
    console.log(`  processes: ${processes.join(", ") || "none"}`);
  }
}

function sinceOf(text) {
  if (text === undefined) return 0;
  const relative = /^([0-9]+)(s|m|h|d)$/.exec(text);
  if (relative) return Date.now() - Number(relative[1]) * { s: 1e3, m: 6e4, h: 3.6e6, d: 8.64e7 }[relative[2]];
  if (/^[0-9]{10,16}$/.test(text)) return Number(text);
  const parsed = Date.parse(text);
  if (Number.isNaN(parsed)) throw usage(`--since takes 10m, 2h, 1d, an ISO time or Unix milliseconds: ${text}`);
  return parsed;
}
function printLine(line, json) {
  if (json) { console.log(JSON.stringify(line)); return; }
  const at = new Date(line.atUnixMs ?? 0).toISOString().replace("T", " ").replace("Z", "");
  if (line.dropped !== undefined) {
    console.log(`${at} ${line.nodeId} [dropped] ${line.dropped} line${line.dropped === 1 ? "" : "s"} of tenant ${line.tenant} over ${line.linesPerSecond} lines/s`);
    return;
  }
  console.log(`${at} ${line.nodeId} ${(line.level ?? "log").padEnd(5)} ${line.versionId} ${line.message}${line.truncated ? ` [truncated from ${line.messageBytes} bytes]` : ""}`);
}
async function logs(args) {
  const { options, positional } = parse(args, { follow: "flag", since: "value", limit: "value", worker: "value", json: "flag", tenant: "value" });
  if (positional.length) throw usage("logs takes no arguments");
  const config = loadConfig(), tenant = tenantOf(options, config), worker = workerOf(options, config);
  const since = sinceOf(options.since);
  const limit = options.limit === undefined ? 200 : Number(options.limit);
  if (!Number.isInteger(limit) || limit < 1 || limit > 5000) throw usage("--limit takes 1..5000");
  const query = `limit=${limit}${since ? `&since=${Math.floor(since)}` : ""}`;
  const path = `${workerPath(tenant, worker)}/logs`;
  if (!options.follow) {
    const answer = (await call(config, "GET", `${path}?${query}`)).json;
    for (const s of answer.nodes) if (!s.reachable) console.error(`(${s.nodeId} unreachable: ${s.problem})`);
    for (const line of answer.lines) printLine(line, options.json);
    if (!answer.lines.length && !options.json) console.error(`(no lines of ${worker}${since ? " since " + new Date(since).toISOString() : ""})`);
    return;
  }
  const token = tokenOf(config);
  let response;
  try {
    response = await fetch(`${config.controlPlane}${path}?${query}&follow=1`, { headers: { authorization: `Bearer ${token}` } });
  } catch (error) {
    throw new Failure(`cannot reach the control plane at ${config.controlPlane} (${error.cause?.code ?? error.message})`);
  }
  if (response.status !== 200) {
    const text = await response.text();
    let json = null; try { json = JSON.parse(text); } catch {}
    throw new Failure(`logs failed: ${json?.code ?? response.status}: ${json?.reason ?? text.slice(0, 400)}`);
  }
  const decoder = new TextDecoder();
  let pending = "", event = "message";
  for await (const chunk of response.body) {
    pending += decoder.decode(chunk, { stream: true });
    for (let end; (end = pending.indexOf("\n")) >= 0; ) {
      const line = pending.slice(0, end);
      pending = pending.slice(end + 1);
      if (line.startsWith("event: ")) { event = line.slice(7); continue; }
      if (!line.startsWith("data: ")) { if (line === "") event = "message"; continue; }
      const data = JSON.parse(line.slice(6));
      if (event === "nodes") { for (const s of data) if (!s.reachable) console.error(`(${s.nodeId} unreachable: ${s.problem})`); continue; }
      printLine(data, options.json);
    }
  }
  throw new Failure("the control plane closed the stream");
}

// ---- the administrator's commands -------------------------------------------------------------------------
function quotaFields(list = []) {
  const quotas = {};
  for (const item of list) {
    const match = /^([A-Za-z]+)=([0-9]+)$/.exec(item);
    if (!match) throw usage(`--quota takes NAME=N (for example workers=10): ${item}`);
    const digits = match[2].replace(/^0+/, "");
    if (!digits || digits.length > 20 || BigInt(digits) > 0xffffffffffffffffn)
      throw usage("quota must be a positive unsigned 64-bit integer");
    if (Object.hasOwn(quotas, match[1])) throw usage("duplicate quota " + match[1]);
    quotas[match[1]] = JSON.rawJSON(digits);
  }
  return quotas;
}
function tenantBody(options, creating) {
  const body = {};
  const policyOptions = ["outbound-worker", "outbound-entrypoint", "outbound-params-file"];
  if (options["no-outbound"] && policyOptions.some(name => options[name] !== undefined))
    throw usage("--no-outbound cannot be combined with outbound Worker options");
  if ((options["outbound-entrypoint"] !== undefined || options["outbound-params-file"] !== undefined) &&
      options["outbound-worker"] === undefined)
    throw usage("--outbound-entrypoint and --outbound-params-file require --outbound-worker; the whole attachment is replaced");
  if (options["outbound-worker"] !== undefined) {
    body.outbound = { worker: options["outbound-worker"] };
    if (options["outbound-entrypoint"] !== undefined) body.outbound.entrypoint = options["outbound-entrypoint"];
    if (options["outbound-params-file"] !== undefined) {
      let params;
      try { params = JSON.parse(readFileSync(resolve(options["outbound-params-file"]), "utf8")); }
      catch { throw usage("--outbound-params-file must name a readable JSON object file"); }
      if (params === null || Array.isArray(params) || typeof params !== "object")
        throw usage("--outbound-params-file must contain a JSON object");
      body.outbound.params = params;
    }
  } else if (options["no-outbound"]) body.outbound = null;
  if (options["private-network"] && options["no-private-network"])
    throw usage("choose either --private-network or --no-private-network");
  if (options["private-network"] || options["no-private-network"])
    body.egress = { privateNetwork: !!options["private-network"] };
  if (options["no-hostnames"]) body.hostnames = [];
  if (options.hostname) body.hostnames = options.hostname;
  const quotas = quotaFields(options.quota);
  if (Object.keys(quotas).length) body.quotas = quotas;
  for (const [flag, name] of [["default-cpu-ms", "cpuMs"], ["default-memory-mib", "memoryMiB"],
    ["default-subrequests", "subrequests"], ["default-d1-queries", "d1Queries"]]) {
    if (options[flag] === undefined) continue;
    if (!/^[0-9]+$/.test(options[flag])) throw usage(`--${flag} takes a number`);
    (body.defaultLimits ??= {})[name] = Number(options[flag]);
  }
  if (!creating && !Object.keys(body).length)
    throw usage("tenant update takes hostname, quota, default limit, outbound Worker or network grant options");
  return body;
}
// Keep integers beyond binary64's safe range as their original JSON tokens.
// This also preserves large quotas in the pretty-printed --json response.
function tenantCall(config, method, path, options) {
  return call(config, method, path, { ...options, reviver(key, value, context) {
    return typeof value === "number" && Number.isInteger(value) && !Number.isSafeInteger(value)
      ? JSON.rawJSON(context.source) : value;
  } });
}
function numberToken(value) {
  return JSON.isRawJSON(value) ? value.rawJSON : value;
}
function printTenant(tenant, extra = {}) {
  const id = tenant.id ?? tenant.name;
  const quotas = Object.entries(tenant.quotas ?? {}).map(([k, v]) => `${k}=${numberToken(v)}`).join(" ");
  console.log(`${id}  ${tenant.status}  created ${new Date(tenant.createdAtUnixMs).toISOString()}`);
  console.log(`  hostnames: ${(tenant.hostnames ?? []).join(", ") || "none (path routes under * /" + id + "/ only)"}`);
  console.log(`  quotas: ${quotas}`);
  const limits = Object.entries(tenant.defaultLimits ?? {}).map(([k, v]) => `${k} ${v}`).join(", ");
  console.log(`  default limits: ${limits || "the nodes' own"}`);
  if ("outbound" in tenant) {
    const policy = tenant.outbound;
    console.log(`  outbound: ${policy?.worker ? policy.worker + (policy.entrypoint ? ` (${policy.entrypoint})` : "") :
      policy?.attached ? "attached (configuration visible to the administrator)" : "none"}`);
  }
  if (tenant.egress) console.log(`  private network: ${tenant.egress.privateNetwork ? "allowed" : "not granted"}`);
  if (extra.counts) console.log(`  holds: ${extra.counts.workers} Workers, ${extra.counts.versions} versions, ${extra.counts.secrets} secrets`);
  if (extra.usageLast24h) console.log(`  last 24 h: ${usageText(extra.usageLast24h)}`);
  if (tenant.deletion) console.log(`  deletion: ${JSON.stringify(tenant.deletion)}`);
}
// Plain output walks pages. JSON and explicitly paged commands return
// one page, including its continuation. Validate before printing any row.
async function listInventory(config, options, tenant) {
  const kind = tenant ? "credential" : "tenant";
  const path = tenant ? `${tenantPath(tenant)}/credentials` : "/v1/tenants";
  const explicit = options.limit !== undefined || options.cursor !== undefined;
  const query = new URLSearchParams();
  if (options.limit !== undefined) {
    if (!/^[0-9]+$/.test(options.limit) || Number(options.limit) < 1 || Number(options.limit) > 1000)
      throw usage("--limit takes an integer from 1 to 1000");
    query.set("limit", options.limit);
  }
  const seen = new Set();
  let cursor = options.cursor ?? "", printed = false;
  do {
    if (cursor) {
      seen.add(cursor);
      query.set("cursor", cursor);
    }
    const answer = (await tenantCall(config, "GET", path + (query.size ? "?" + query : ""))).json;
    cursor = answer?.cursor;
    if (typeof cursor !== "string" || seen.has(cursor)) throw new Failure(`invalid ${kind} list cursor`);
    const rows = tenant ? answer.credentials : answer.tenants;
    if (!Array.isArray(rows) || (tenant && (answer.tenant !== tenant || rows.some(c => c?.scope !== "tenant:" + tenant))))
      throw new Failure(`invalid ${kind} list page`);
    if (options.json) { console.log(JSON.stringify(answer, null, 2)); return; }
    for (const t of rows) {
      if (tenant) printCredential(t);
      else console.log(`${(t.id ?? t.name).padEnd(20)} ${t.status.padEnd(9)} ${(t.hostnames ?? []).join(",")}`);
      printed = true;
    }
    if (explicit && cursor) console.log("next cursor: " + cursor);
  } while (cursor && !explicit);
  if (!printed && !cursor) console.log(tenant ? `tenant ${tenant}: no credentials` : "no tenants");
}

async function tenant(args) {
  const [operation, ...rest] = args;
  const spec = { hostname: "list", quota: "list", "default-cpu-ms": "value", "default-memory-mib": "value",
    "default-subrequests": "value", "default-d1-queries": "value", "no-hostnames": "flag", json: "flag", yes: "flag",
    "outbound-worker": "value", "outbound-entrypoint": "value", "outbound-params-file": "value", "no-outbound": "flag",
    "private-network": "flag", "no-private-network": "flag" };
  if (!["create", "list", "get", "update", "delete"].includes(operation)) throw usage("tenant create|list|get|update|delete");
  if (operation === "create") spec.note = "value";
  if (operation === "list") Object.assign(spec, { limit: "value", cursor: "value" });
  const { options, positional } = parse(rest, spec);
  const config = loadConfig();
  if (operation === "list") {
    if (positional.length) throw usage("tenant list takes no arguments");
    return listInventory(config, options);
  }
  if (operation === "create") {
    if (positional.length > 1) throw usage("tenant create takes at most one id");
    const id = positional.length ? checkTenantId(positional[0]) : undefined;
    // A plain supplied id still works with a pre-cutover /v1 server.
    const identity = options.note === undefined ? { name: id } : { id, note: options.note };
    const answer = (await tenantCall(config, "POST", "/v1/tenants", {
      body: JSON.stringify({ ...identity, ...tenantBody(options, true) }),
      headers: { "content-type": "application/json" }, expect: [200, 201] })).json;
    if (options.json) { console.log(JSON.stringify(answer, null, 2)); return; }
    const assigned = checkTenantId(answer.tenant.id ?? answer.tenant.name);
    printTenant(answer.tenant);
    console.log(`  next: cowctl credential create --tenant ${assigned} (its credential, printed once)`);
    return;
  }
  if (positional.length !== 1) throw usage(`tenant ${operation} takes one tenant id`);
  const id = checkTenantId(positional[0], { allowSystem: operation === "get" });
  if (operation === "get") {
    const answer = (await tenantCall(config, "GET", tenantPath(id))).json;
    if (options.json) { console.log(JSON.stringify(answer, null, 2)); return; }
    printTenant(answer.tenant, answer);
    return;
  }
  if (operation === "update") {
    const answer = (await tenantCall(config, "PATCH", tenantPath(id), { body: JSON.stringify(tenantBody(options, false)),
      headers: { "content-type": "application/json" } })).json;
    if (options.json) { console.log(JSON.stringify(answer, null, 2)); return; }
    printTenant(answer.tenant);
    return;
  }
  if (!options.yes) {
    if (!process.stdin.isTTY) throw new Failure(`tenant delete removes tenant ${id} with every Worker, version, secret and credential: pass --yes to confirm`);
    const typed = await prompt(`delete tenant ${id} and everything of it? type its id to confirm: `);
    if (typed.trim() !== id) throw new Failure("not deleted");
  }
  const answer = (await tenantCall(config, "DELETE", tenantPath(id))).json;
  if (options.json) { console.log(JSON.stringify(answer, null, 2)); return; }
  console.log(`tenant ${id} deleted`);
  for (const step of answer.steps ?? []) console.log(`  ${step.step}: ${JSON.stringify(step.result)}`);
}
function durationMs(text) {
  const match = /^([0-9]+)(s|m|h|d)$/.exec(text ?? "");
  if (!match) throw usage(`--expires-in takes 30d, 12h, 90m or 600s: ${text}`);
  return Number(match[1]) * { s: 1e3, m: 6e4, h: 3.6e6, d: 8.64e7 }[match[2]];
}
function credentialTime(timestamp) {
  const value = numberToken(timestamp);
  const date = new Date(Number(value));
  return Number.isNaN(date.getTime()) ? `${value} ms since the Unix epoch` : date.toISOString();
}

function printCredential(c) {
  const state = c.revokedAtUnixMs ? `revoked ${credentialTime(c.revokedAtUnixMs)}`
    : c.expiresAtUnixMs ? `expires ${credentialTime(c.expiresAtUnixMs)}` : "no expiry";
  console.log(`${c.keyId}  ${c.scope}  created ${credentialTime(c.createdAtUnixMs)}  ${state}${c.description ? `  ${c.description}` : ""}`);
}

async function credential(args) {
  const [operation, ...rest] = args;
  if (!["create", "list", "revoke"].includes(operation)) throw usage("credential create|list|revoke <keyId>");
  const spec = { tenant: "value", description: "value", "expires-in": "value", json: "flag" };
  if (operation === "list") Object.assign(spec, { limit: "value", cursor: "value" });
  const { options, positional } = parse(rest, spec);
  const config = loadConfig(), tenant = tenantOf(options, config);
  if (operation === "create") {
    if (positional.length) throw usage("credential create takes no arguments");
    const body = { ...(options.description ? { description: options.description } : {}),
      ...(options["expires-in"] ? { expiresAtUnixMs: Date.now() + durationMs(options["expires-in"]) } : {}) };
    const answer = (await call(config, "POST", `${tenantPath(tenant)}/credentials`, { body: JSON.stringify(body),
      headers: { "content-type": "application/json" } })).json;
    if (options.json) { console.log(JSON.stringify(answer, null, 2)); return; }
    // The only time the credential is shown: the control plane keeps its hash.
    console.log(answer.credential);
    console.error(`credential ${answer.keyId} of tenant ${tenant}${answer.expiresAtUnixMs ? `, expires ${new Date(answer.expiresAtUnixMs).toISOString()}` : ""}: ` +
      "shown once. Save it to a new file with mode 600 and pass the file path to cowctl init --token-file.");
    return;
  }
  if (operation === "list") {
    if (positional.length) throw usage("credential list takes no arguments");
    return listInventory(config, options, tenant);
  }
  if (positional.length !== 1 || !/^[0-9a-f]{16}$/.test(positional[0])) throw usage("credential revoke takes the key id (16 hex characters)");
  const answer = (await call(config, "DELETE", `${tenantPath(tenant)}/credentials/${positional[0]}`)).json;
  if (options.json) { console.log(JSON.stringify(answer, null, 2)); return; }
  console.log(`credential ${answer.keyId} of tenant ${tenant}: ${answer.unchanged ? "already revoked" : "revoked"}`);
}
async function node(args) {
  const [operation, ...rest] = args;
  if (operation !== "list") throw usage("node list");
  const { options, positional } = parse(rest, { json: "flag" });
  if (positional.length) throw usage("node list takes no arguments");
  const config = loadConfig();
  const answer = (await call(config, "GET", "/v1/nodes")).json;
  if (options.json) { console.log(JSON.stringify(answer, null, 2)); return; }
  if (!answer.nodes.length) console.log("no node has registered");
  for (const m of answer.nodes) {
    const age = formatAge(m.summaryAgeMs);
    const ageText = age ? ` (summary ${age} old)` : "";
    if (!m.reachable) {
      console.log(`${m.nodeId}  ${m.state}  unreachable${m.address ? ` at ${m.address}` : ""}${m.problem ? `: ${m.problem}` : ""}`);
      if (!m.version && !m.processes) continue;
      const c = m.configuration ?? {};
      console.log(`  last known${ageText}: coworkerd ${m.version?.server ?? "?"}  ${c.count ?? "?"} processes + ${c.quarantineProcesses ?? "?"} quarantine, ` +
        `limits ${c.cpuLimitMs ?? "?"} ms / ${c.memoryLimitMiB ?? "?"} MiB, sandbox ${m.sandbox?.mode ?? "?"}${m.sandbox?.active ? " (on)" : ""}`);
      for (const p of m.processes ?? []) console.log(`  ${p.processId} ${p.processClass} ${p.state} pid ${p.pid} generation ${p.generation} rotations ${p.rotationCount ?? 0}`);
      if (m.suspects === null) console.log("  suspects: unavailable");
      else for (const s of m.suspects ?? []) console.log(`  suspect: tenant ${s.tenant} (${s.workerId}) until ${new Date(s.expiresAtUnixMs).toISOString()}`);
      continue;
    }
    const c = m.configuration ?? {};
    console.log(`${m.nodeId}  ${m.state}  coworkerd ${m.version?.server ?? "?"}  ${c.count ?? "?"} processes + ${c.quarantineProcesses ?? "?"} quarantine, ` +
      `limits ${c.cpuLimitMs ?? "?"} ms / ${c.memoryLimitMiB ?? "?"} MiB, sandbox ${m.sandbox?.mode ?? "?"}${m.sandbox?.active ? " (on)" : ""}${ageText}`);
    for (const p of m.processes ?? []) console.log(`  ${p.processId} ${p.processClass} ${p.state} pid ${p.pid} generation ${p.generation} rotations ${p.rotationCount ?? 0}`);
    if (m.suspects === null) console.log("  suspects: unavailable");
    else for (const s of m.suspects ?? []) console.log(`  suspect: tenant ${s.tenant} (${s.workerId}) until ${new Date(s.expiresAtUnixMs).toISOString()}`);
  }
}
function usageText(row) {
  if (row.unavailable === true) return "unavailable";
  if (row.complete === true && row.requests == null) return "no recorded hours";
  return `${numberToken(row.requests)} requests, ${Number(numberToken(row.cpuMs)).toFixed(1)} CPU ms, ` +
    `${numberToken(row.egressBytes)} egress bytes, ${numberToken(row.logLines)} log lines, ` +
    `${(Number(numberToken(row.isolateMs)) / 1000).toFixed(1)} isolate-seconds` +
    (row.complete === false ? " (incomplete)" : "");
}
async function usage_(args) {
  const { options, positional } = parse(args, { tenant: "value", all: "flag", since: "value", until: "value", json: "flag" });
  if (positional.length) throw usage("usage takes no arguments");
  const config = loadConfig();
  const to = options.until ? sinceOf(options.until) : Date.now(), from = sinceOf(options.since ?? "24h");
  const query = `from=${Math.floor(from)}&to=${Math.ceil(to)}&by=hour`;
  const all = options.all, tenant = all ? null : tenantOf(options, config, { allowSystem: true });
  let answer;
  try {
    answer = (await tenantCall(config, "GET", all ? `/v1/usage?${query}` : `${tenantPath(tenant)}/usage?${query}`)).json;
  } catch (error) {
    if (all && error.status === 422 && error.code === "USAGE_TENANT_REQUIRED")
      throw new Failure(`${error.message}\nUse cowctl usage --tenant <id> for each tenant.`);
    throw error;
  }
  if (options.json) { console.log(JSON.stringify(answer, null, 2)); return; }
  console.log(`${all ? "every tenant" : `tenant ${tenant}`}, ${new Date(answer.from).toISOString()} to ${new Date(answer.to).toISOString()} ` +
    `(${answer.nodes.length} node${answer.nodes.length === 1 ? "" : "s"})`);
  for (const row of answer.rows) console.log(`  ${row.hour}${row.tenant ? ` ${row.tenant}` : ""}  ${usageText(row)}`);
  console.log(`  total  ${usageText(answer.total)}`);
}

// ---- terminal input ---------------------------------------------------------------------------------------
async function readStdin() {
  const chunks = [];
  let size = 0;
  for await (const chunk of process.stdin) {
    size += chunk.length;
    if (size > 64 * 1024) throw new Failure("the value is larger than 64 KiB (a secret is at most 5 KiB)");
    chunks.push(chunk);
  }
  return Buffer.concat(chunks).toString("utf8");
}
function prompt(question, { hidden = false } = {}) {
  return new Promise((done, failed) => {
    process.stderr.write(question);
    const stdin = process.stdin;
    let value = "";
    if (hidden) stdin.setRawMode(true);
    stdin.setEncoding("utf8");
    stdin.resume();
    const onData = text => {
      for (const ch of text) {
        if (ch === "\u0003") { cleanup(); process.stderr.write("\n"); failed(new Failure("interrupted", { code: 130 })); return; }
        if (ch === "\r" || ch === "\n") { cleanup(); process.stderr.write("\n"); done(value); return; }
        if (ch === "\u007f" || ch === "\b") { value = value.slice(0, -1); continue; }
        value += ch;
        if (!hidden) process.stderr.write(ch);
      }
    };
    const cleanup = () => { stdin.off("data", onData); if (hidden) stdin.setRawMode(false); stdin.pause(); };
    stdin.on("data", onData);
  });
}

// ---- main -------------------------------------------------------------------------------------------------
const COMMANDS = { init, deploy, versions, rollback, remove, secret, status, logs, tenant, credential, node, usage: usage_,
  do: durable, d1 };
async function main(argv) {
  const [command, ...args] = argv;
  if (!command || command === "--help" || command === "-h" || command === "help") { console.log(USAGE); return 0; }
  if (command === "--version" || command === "version") { console.log(`cowctl ${VERSION}`); return 0; }
  const run = COMMANDS[command];
  if (!run) throw usage(`unknown command: ${command}`);
  await run(args);
  return 0;
}
// Let Node drain pending pipe writes before a successful exit.
main(process.argv.slice(2)).then(code => { process.exitCode = code; }, error => {
  if (error instanceof Failure) {
    console.error(`cowctl ${process.argv[2] ?? ""}: ${error.message}`.replace(/^cowctl\s+: /, "cowctl: "));
    process.exit(error.exitCode);
  }
  console.error(`cowctl ${process.argv[2] ?? ""}: unexpected error: ${error?.stack ?? error}`);
  process.exit(1);
});
