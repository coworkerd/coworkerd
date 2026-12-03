#!/bin/bash
set -euo pipefail
R=LOCAL_ROOT/.local/share/cow-b/pre-review/283-evidence
export COWORKERD_CLUSTER_BIN_DIR="$R/production/node-bin" WRANGLER_SEND_METRICS=false
export COW296_QUOTA_RECORD="$R/clock-322-full/quotas.jsonl"
cd LOCAL_ROOT/codes/coworkerd-322-full-cluster
NODE=LOCAL_ROOT/.nvm/versions/node/v26.2.0/bin/node
"$NODE" tests/cluster/run.mjs --list > "$R/clock-322-full/inventory.txt"
bash scripts/with-launcher-sandbox.sh "$NODE" --import "$R/four-cpu-322.mjs" tests/cluster/run.mjs "$R/clock-322-full/kernel"
