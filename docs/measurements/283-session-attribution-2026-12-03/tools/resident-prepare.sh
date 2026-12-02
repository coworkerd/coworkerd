#!/bin/bash
set -euo pipefail
ROOT=${COWORKERD_283_EVIDENCE:?set an absolute evidence directory}
docker run --rm --cpus=2 --memory=1g -v "$ROOT:/evidence" cow-b/283-profiler bash -ec '
clang-19 -shared -fPIC -fno-builtin -O2 -g -o /evidence/heap-libs/lib283resident-child.so /evidence/resident-hook.c -ldl
clang-19 -shared -fPIC -fno-builtin -O2 -g -DNODE_PROFILE -o /evidence/heap-libs/lib283resident-node.so /evidence/resident-hook.c -ldl
'
