#!/usr/bin/env bash
# Check stateless admission, owner handoff and rotation in the selected product checkout.
set -euo pipefail

# This file was introduced with the stateless owner handoff fixture. Keep the
# skip for older product checkouts until the product pin includes the test child.
if [[ ! -f tests/cluster/stateless-placement-receipt.mjs ]]; then
  echo 'Skipping stateless admission, owner handoff and rotation on product source without the owner handoff fixture.'
  exit 0
fi

kernel=${1:?Kernel build directory is required}
test_binary=${2:?Ordinary functional test child path is required}
if [[ ! -x $test_binary ]]; then
  printf 'Missing ordinary functional test child: %s\n' "$test_binary" >&2
  exit 1
fi

export COWORKERD_CLUSTER_ORDINARY_TEST_BINARY="$test_binary"
# The bounded handoff selector checks named, pre-dispatch memory and descriptor
# refusals using injected decisions. The full placement-receipt fixture also
# stops a child and pauses a Compose service to check outcome-unknown behavior.
# Run that full fixture separately in a controlled test environment.
for test_case in websocket-admission-accounting stateless-owner-handoff stateless-thread-rotation; do
  node tests/cluster/run.mjs "$kernel" "$test_case"
done
