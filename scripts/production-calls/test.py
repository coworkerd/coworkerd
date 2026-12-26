"""Run the checker against real compiled and linked examples."""
from pathlib import Path
from tempfile import TemporaryDirectory
import os
import subprocess
import sys
import unittest

import check

PLUGIN = Path(sys.argv.pop(1)).resolve()


class ProductionCalls(unittest.TestCase):
    def test_linker(self):
        with TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            (root / 'CMakeFiles').mkdir()
            (root / 'node').mkdir()
            header = root / 'node' / 'calls-test-support.h'
            fixture = root / 'node' / 'other.h'
            fixture.write_text('namespace coworkerd { inline int helper() { return 0; } }')
            header.write_text('''namespace coworkerd {
inline int pick(int) { return 1; }
inline int pick(double) { return 2; }
template<class T> int shared(T) { return 3; }
inline int never() { return 4; }
int leaf() { return 5; }
int discarded() { return leaf(); }
inline int control() { return 6; }
template<class T> int testInstantiation(T) { return 7; }
#ifdef ONLY_IN_TEST
inline int testHook() { return 8; }
#endif
}
''')
            binaries = {'coworkerd': 'pick(1) + shared(1)', 'coworkerd-apiserver': 'control()',
                        'coworkerd-test': 'pick(1.0) + shared(1.0) + discarded() + testInstantiation(1) + testHook() + helper()'}
            (root / 'targets').write_text('\n'.join(binaries))
            graph = ['rule link', '  command = c++ $in -o $out', 'build check: phony ' + ' '.join(binaries)]
            cxx = os.getenv('CXX', 'clang++-19')
            gc = '-Wl,-dead_strip' if sys.platform == 'darwin' else '-Wl,--gc-sections'
            for exe, call in binaries.items():
                obj = f'CMakeFiles/{exe}.c++.o'
                graph.append(f'build {exe}: link {obj}')
                src = f'#include "{header}"\nusing namespace coworkerd;\nint main() {{ return {call}; }}\n'
                if exe == 'coworkerd-test':
                    src = f'#define ONLY_IN_TEST\n#include "{fixture}"\n' + src
                subprocess.run([cxx, '-O0', '-ffunction-sections', f'-fplugin={PLUGIN}',
                                '-x', 'c++', '-c', '-', '-o', obj], cwd=root, input=src, text=True, check=True)
                subprocess.run([cxx, gc, obj, '-o', exe], cwd=root, check=True)
            (root / 'build.ninja').write_text('\n'.join(graph) + '\n')
            states, included = check.declarations(root, [header, fixture])
            self.assertEqual(included, {header})
            self.assertEqual({row: state for (_, row, _), (_, state) in states.items()}, {
                2: 'production', 3: 'test only', 4: 'production', 5: 'unused',
                6: 'test only', 7: 'test only', 8: 'production', 9: 'test only'})
            (root / (obj + '.calls')).unlink()
            with self.assertRaises(FileNotFoundError):
                check.declarations(root, [header, fixture])

    def test_limit(self):
        state = {('a.h', 1, 1): ('f', 'test only'), ('b.js', 2, 1): ('g', 'unused export')}
        recorded = ['a.h f', 'b.js g']
        missing, errors = check.check(state, {}, recorded)
        self.assertEqual(missing, ['a.h:1:1: f: test only', 'b.js:2:1: g: unused export'])
        self.assertEqual(errors, [])
        self.assertIn('above', check.check(state, {}, recorded[:1])[1][0])
        self.assertIn('below', check.check({}, {}, recorded)[1][0])
        self.assertIn('sorted', check.check(state, {}, recorded[::-1])[1][0])
        self.assertEqual(check.check(state, {}, ['a.h old', 'b.js g'])[1],
                         ['new missing caller: a.h f', 'no longer measured: a.h old'])
        state['a.h', 3, 1] = ('f', 'unused')
        self.assertIn('new missing caller: a.h f', check.check(state, {}, recorded)[1])
        self.assertEqual(check.check(state, {}, ['a.h f', *recorded])[1], [])

    def test_exceptions(self):
        marked = {'file.h': '// not yet used: #123\nvoid f();'}
        state = {('file.h', 2, 6): ('f', 'test only')}
        self.assertEqual(check.check(state, marked, [], lambda n: n == '123'), ([], []))
        self.assertIn('not an open issue', check.check(state, marked, [], lambda n: False)[1][0])
        self.assertIn('no declaration', check.check({}, marked, [])[1][0])
        state['file.h', 2, 6] = ('f', 'production')
        self.assertIn('stale', check.check(state, marked, [], lambda n: True)[1][0])

    def test_javascript(self):
        with TemporaryDirectory() as temp:
            files = {
                'runtime/platform.js': 'export { SqlDatabase } from "./db.js";',
                'runtime/db.js': '''import * as store from "./store.js";
export class SqlDatabase { query() { return store.read(); } }
export class Orphan {}''',
                'runtime/store.js': '''export function read() {}
export function helperForDeadCode() {}
function unused() { helperForDeadCode(); }''',
                'runtime/r2/example.js': 'export function vendored() {}',
                'node/main.c++': 'PlatformClassRef{platformDefinitions.product.name, "SqlDatabase"}',
                'cli/bin/cowctl.mjs': '''const ADAPTER = new URL("../adapter.mjs", import.meta.url);
const { run } = await import(ADAPTER.href);
run();
const api = await import(ADAPTER);
api.migrate();''',
                'cli/test/sample.mjs': 'import { orphan } from "../adapter.mjs"; orphan();',
                'cli/adapter.mjs': '''export function run() { helper(); }
export function helper() {}
export function migrate() {}
export function orphan() { orphan(); }
export const standalone = 42;
// standalone
const other = { standalone: 1 };'''}
            for name, source in files.items():
                path = Path(temp) / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(source)
            cwd = os.getcwd()
            try:
                os.chdir(temp)
                exports = check.exports()
            finally:
                os.chdir(cwd)
            self.assertEqual(len(exports), 10)
            self.assertEqual(sorted(name for name, status in exports.values() if status != 'production'),
                             ['Orphan', 'helperForDeadCode', 'orphan', 'standalone'])


if __name__ == '__main__':
    unittest.main()
