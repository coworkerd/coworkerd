import { execFileSync } from 'node:child_process';
import { mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { basename, dirname, join, relative, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
const require = createRequire(new URL('../cli/package.json', import.meta.url));
const { init, parse } = require('es-module-lexer');

const root = fileURLToPath(new URL('../', import.meta.url));
const cluster = 'tests/cluster';
const runner = cluster + '/run.mjs';
const workflows = '.github/workflows';
const ordinaryPair = 'scripts/test-ordinary-pair.sh';

const read = file => readFileSync(join(root, file), 'utf8');
const list = (program, ...args) => execFileSync(program, args, { cwd: root, encoding: 'utf8' }).trim().split('\n').filter(Boolean);
const modulePaths = new Set(readdirSync(join(root, cluster), { recursive: true })
  .filter(file => file.endsWith('.mjs')).map(file => join(cluster, file)));
const moduleByBasename = new Map();
for (const file of modulePaths) {
  const name = basename(file);
  moduleByBasename.set(name, moduleByBasename.has(name) ? null : file);
}

// Read literal commands in GitHub Actions run steps and in the shell scripts they call.
function workflowCommands(source) {
  const commands = [];
  let runIndent = Infinity;
  for (const line of source.split('\n')) {
    const step = /^(\s*)(?:- )?run:\s*(.*)$/.exec(line);
    if (step) {
      runIndent = step[1].length + (line.trimStart().startsWith('- ') ? 2 : 0);
      const command = step[2].trim();
      if (command && !/^[|>][-+]?$/.test(command)) {
        commands.push(command);
        runIndent = Infinity;
      }
    } else if (line.trim()) {
      if (line.length - line.trimStart().length <= runIndent) runIndent = Infinity;
      else commands.push(line);
    }
  }
  return commands.join('\n');
}

const shellScripts = new Set();
const reachableCommands = [];
function visitCommands(source) {
  const lines = source.replace(/\\\n/g, ' ').split('\n').map(line => line.trim());
  for (const line of lines) {
    if (!line || line.startsWith('#')) continue;
    reachableCommands.push(line);
    // Scripts run from the source root or the kernel workflow's separate control checkout.
    for (const [, name] of line.matchAll(/\bbash\s+"?(?:scripts\/|(?:\$control|\.\.\/control\/scripts)\/)([\w-]+\.sh)/g)) {
      const path = 'scripts/' + name;
      if (shellScripts.has(path)) continue;
      shellScripts.add(path);
      visitCommands(read(path));
    }
  }
}

for (const file of readdirSync(join(root, workflows)).filter(file => /\.ya?ml$/.test(file))) {
  visitCommands(workflowCommands(read(join(workflows, file))));
}

const liveRoots = new Set();
const named = new Set();
let defaultRoute = false;
for (const line of reachableCommands) {
  // Unit steps use node --test and cannot make a module reachable here.
  const command = line.replace(/^(?:if|exec)\s+/, '')
    .replace(/^(?:\w+=(?:"[^"]*"|'[^']*'|\S+)\s+)*/, '')
    .replace(/^timeout(?:\s+-k\s+\d+)?\s+\d+\s+/, '')
    .replace(/^bash\s+"?(?:scripts\/|\$control\/)with-launcher-sandbox\.sh"?\s+/, '');
  const invocation = /^node\s+(tests\/cluster\/[\w/.-]+\.mjs)(?:\s+(.*))?$/.exec(command);
  if (!invocation || invocation[1].endsWith('.test.mjs')) continue;
  const [, file, args = ''] = invocation;
  if (file !== runner) {
    liveRoots.add(file);
    continue;
  }
  const [directory, selection] = args.split(/\s+/);
  if (!directory || directory.startsWith('--')) continue;
  if (!selection || selection === '--shard' || /^(?:[|&]|\d*>)/.test(selection)) {
    defaultRoute = true;
  } else if (/^[a-z0-9-]+$/.test(selection)) {
    named.add(selection);
  }
}
if (shellScripts.has(ordinaryPair)) {
  // Run the selector with an isolated PATH. The recording Node command
  // cannot start the cluster, and only the selector's actual calls count.
  const path = mkdtempSync(join(tmpdir(), 'cluster-coverage-'));
  try {
    const record = join(path, 'cases');
    writeFileSync(record, '');
    writeFileSync(join(path, 'node'), '#!/bin/bash\n' +
      '[[ $# == 3 && $1 == tests/cluster/run.mjs && $2 == coverage-kernel ]] || exit 1\n' +
      'printf "%s\\n" "$3" >> "$COWORKERD_LINT_CASE_RECORD"\n', { mode: 0o700 });
    execFileSync('/bin/bash', [ordinaryPair, 'coverage-kernel', process.execPath],
      { cwd: root, env: { PATH: path, COWORKERD_LINT_CASE_RECORD: record }, timeout: 5000 });
    for (const name of readFileSync(record, 'utf8').split('\n').filter(Boolean)) named.add(name);
  } finally {
    rmSync(path, { recursive: true });
  }
}

const defaults = list(process.execPath, runner, '--list');
const namedOnly = list(process.execPath, runner, '--list-named-only');
const missingCases = [...(defaultRoute ? [] : defaults), ...namedOnly.filter(name => !named.has(name))];
if (defaultRoute || namedOnly.some(name => named.has(name))) liveRoots.add(runner);
// The runner registers each faults/*.case.mjs through a computed dynamic import.
if (defaultRoute) {
  for (const file of modulePaths) {
    if (dirname(file) === cluster + '/faults' && file.endsWith('.case.mjs')) liveRoots.add(file);
  }
}
// Standalone developer tools also use shared helpers. Only a documented
// command that launches the tool itself counts here. Case names still need workflows.
for (const file of readdirSync(join(root, cluster), { recursive: true }).filter(file => file.endsWith('.md'))) {
  for (const [, tool] of read(join(cluster, file)).matchAll(/^\s*(?:\w+=\S+\s+)*node\s+(tests\/cluster\/[\w/.-]+\.mjs)\s+/gm)) {
    if (modulePaths.has(tool) && tool !== runner && !tool.endsWith('.test.mjs')) liveRoots.add(tool);
  }
}

await init;
const imports = new Map();
function containerEntries(source) {
  // Compose and the runner launch bind-mounted scripts by absolute paths.
  // Only count an unambiguous script name at a Node command position.
  const entries = source.matchAll(/(?:['"]node['"]|\[node)\s*,\s*['"]?\/[\w/.-]*?([\w.-]+\.mjs)\b/g);
  return [...entries].map(([, name]) => moduleByBasename.get(name)).filter(Boolean);
}
for (const file of modulePaths) {
  const source = read(file);
  const [specifiers] = parse(source, file);
  const local = specifiers.flatMap(({ n }) => {
    if (!n?.startsWith('.')) return [];
    const target = relative(root, resolve(root, dirname(file), n));
    return modulePaths.has(target) ? [target] : [];
  });
  const overlays = [...source.matchAll(/new URL\(['"](\.\.?\/[\w/.-]+\.yml)['"]\s*,\s*import\.meta\.url\)/g)]
    .map(([, path]) => join(dirname(file), path));
  imports.set(file, [...local, ...containerEntries(source), ...overlays.flatMap(path => containerEntries(read(path)))]);
}
function reached(roots) {
  const visited = new Set(roots);
  for (const file of visited) {
    for (const target of imports.get(file) ?? []) visited.add(target);
  }
  return visited;
}
const live = reached(liveRoots);
const unit = reached([...modulePaths].filter(file => file.endsWith('.test.mjs')));
const orphaned = [...unit].filter(file => !file.endsWith('.test.mjs') && !live.has(file)).sort();
for (const name of missingCases) console.error('Cluster case has no workflow route: ' + name);
for (const file of orphaned) console.error('Cluster module is reached only by unit tests: ' + file);
if (missingCases.length || orphaned.length) process.exitCode = 1;
else console.log('Workflow routes found for ' + (defaults.length + namedOnly.length) + ' cluster cases.');
