#!/usr/bin/env python3
"""Print the key of the compiler cache for a configured build directory.

usage: compile-cache-key.py BUILD_DIRECTORY KERNEL_SHA256

The key names the compiler, the flags and the kernel pin. The flags are the distinct sets of options and definitions
in compile_commands.json, so a new source or test program that is compiled like the others keeps the key. ccache
itself compares the compiler, the whole command and the content of every source and header for each object.
"""
import hashlib
import json
import pathlib
import shlex
import subprocess
import sys

build, kernel = pathlib.Path(sys.argv[1]), sys.argv[2]
flags, compilers = set(), set()
for entry in json.loads((build / 'compile_commands.json').read_text()):
    words = iter(shlex.split(entry['command']))
    compiler = next(words)
    if pathlib.Path(compiler).name == 'ccache':
        compiler = next(words)
    compilers.add(compiler)
    kept = []
    for word in words:
        if word in ('-o', '-c', '-I', '-isystem'):
            next(words)
        elif not word.startswith('-I'):
            kept.append(word)
    flags.add(' '.join(kept))
parts = sorted(flags) + [subprocess.run([compiler, '--version'], check=True, capture_output=True, text=True).stdout
                         for compiler in sorted(compilers)]
print('\n'.join(parts), file=sys.stderr)
print(f'ccache-linux-x86_64-{hashlib.sha256(chr(0).join(parts).encode()).hexdigest()[:16]}-{kernel[:16]}-')
