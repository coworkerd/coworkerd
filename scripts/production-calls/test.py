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
            header = root / 'node' / 'calls.h'
            header.write_text('''namespace coworkerd {
inline int pick(int) { return 1; }
inline int pick(double) { return 2; }
template<class T> int shared(T) { return 3; }
inline int never() { return 4; }
int leaf() { return 5; }
int discarded() { return leaf(); }
inline int control() { return 6; }
}
''')
            binaries = {'coworkerd': 'pick(1) + shared(1)', 'coworkerd-apiserver': 'control()',
                        'coworkerd-test': 'pick(1.0) + shared(1.0) + discarded()'}
            (root / 'targets').write_text('\n'.join(binaries))
            cxx = os.getenv('CXX', 'clang++-19')
            gc = '-Wl,-dead_strip' if sys.platform == 'darwin' else '-Wl,--gc-sections'
            for exe, call in binaries.items():
                obj = f'CMakeFiles/{exe}.o'
                src = f'#include "{header}"\nusing namespace coworkerd;\nint main() {{ return {call}; }}\n'
                subprocess.run([cxx, '-O0', '-ffunction-sections', f'-fplugin={PLUGIN}',
                                '-x', 'c++', '-c', '-', '-o', obj], cwd=root, input=src, text=True, check=True)
                subprocess.run([cxx, gc, obj, '-o', exe], cwd=root, check=True)
            states, _ = check.declarations(root, [header])
            self.assertEqual({row: state for (_, row, _), (_, state) in states.items()}, {
                2: 'production', 3: 'test only', 4: 'production', 5: 'unused',
                6: 'test only', 7: 'test only', 8: 'production'})

    def test_exceptions(self):
        marked = {'file.h': '// not yet used: #123\nvoid f();'}
        state = {('file.h', 2, 6): ('f', 'test only')}
        self.assertEqual(check.check(state, marked, lambda n: n == '123'), [])
        self.assertIn('not an open issue', check.check(state, marked, lambda n: False)[0])
        self.assertIn('test only', check.check(state, {'file.h': ''})[0])
        self.assertIn('no declaration', check.check({}, marked)[0])
        state['file.h', 2, 6] = ('f', 'production')
        self.assertIn('stale', check.check(state, marked, lambda n: True)[0])

    def test_javascript(self):
        with TemporaryDirectory() as temp:
            files = {
                'runtime/platform.js': 'export { SqlDatabase } from "./db.js";',
                'runtime/db.js': 'export class SqlDatabase {}\nexport class Orphan {}',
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
            self.assertEqual(len(exports), 8)
            self.assertEqual(sorted(name for name, status in exports.values() if status != 'production'),
                             ['Orphan', 'orphan', 'standalone'])


if __name__ == '__main__':
    unittest.main()
