#!/usr/bin/env bash
# Check stateless admission, owner handoff and rotation in the selected product checkout.
set -euo pipefail

cases=(websocket-admission-accounting stateless-placement-receipt stateless-owner-handoff
  stateless-thread-rotation stateless-cold-wait stateless-cold-cancel outbound-worker-cold-cancel)
if [[ ${1-} == --list ]]; then
  printf '%s\n' "${cases[@]}"
  exit 0
fi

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
# The receipt fixture injects named refusals and withholds receipts in the
# test child to exercise peer rerouting and timeout without stopping services.
for test_case in "${cases[@]}"; do
  node tests/cluster/run.mjs "$kernel" "$test_case"
done
