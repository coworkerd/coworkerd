#!/usr/bin/env bash
# Run the bounded #207 cluster checks from the selected product checkout.
set -euo pipefail

if [[ ! -f tests/cluster/stateless-placement-receipt.mjs ]]; then
  echo 'Skipping #207 paired checks on product source without the ordinary owner fixture.'
  exit 0
fi

kernel=${1:?Kernel build directory is required}
test_binary=${2:?Ordinary functional test child path is required}
if [[ ! -x $test_binary ]]; then
  printf 'Missing ordinary functional test child: %s\n' "$test_binary" >&2
  exit 1
fi

export COWORKERD_CLUSTER_ORDINARY_TEST_BINARY="$test_binary"
for test_case in websocket-admission-accounting stateless-owner-handoff stateless-thread-rotation; do
  node tests/cluster/run.mjs "$kernel" "$test_case"
done
