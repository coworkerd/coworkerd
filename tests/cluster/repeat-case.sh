#!/usr/bin/env bash
set -euo pipefail
if [[ $# != 4 || ! "$3" =~ ^[1-9][0-9]*$ ]]; then
  printf 'Usage: %s KERNEL_DIR CASE_NAME REPEAT_COUNT EVIDENCE_DIR\n' "$0" >&2
  exit 2
fi
kernel="$1" scenario="$2" count="$3" output="$4"
mkdir -p "$output"
if [[ -e "$output/process-exits.tsv" ]]; then printf 'Use a fresh evidence directory\n' >&2; exit 2; fi
{
  printf 'Hosted product source 5270056beb1233571241006dafdf45434bbc2a27\n'
  printf 'Hosted checkout %s\n' "$(git rev-parse HEAD)"
  printf 'Hosted checkout tree %s\n' "$(git rev-parse HEAD^{tree})"
  uname -sm
  docker version --format 'Docker Engine {{.Server.Version}}'
  docker compose version
  sha256sum "${COWORKERD_CLUSTER_BIN_DIR:-build}"/{coworkerd,coworkerd-apiserver,coworkerd-launcher} "$kernel"/{workerd,coworkerd-threaded}
} | tee "$output/provenance.txt"
for ((attempt=1; attempt<=count; attempt++)); do
  status=0
  printf -v log '%s/run-%03d.log' "$output" "$attempt"
  node tests/cluster/run.mjs "$kernel" "$scenario" >"$log" 2>&1 || status=$?
  printf '%s\t%s\n' "$attempt" "$status" >>"$output/process-exits.tsv"
  printf 'Forwarded hosted attempt %s exit %s\n' "$attempt" "$status"
  if (( status != 0 )); then sed -n '1,110p' "$log"; exit "$status"; fi
  awk '/^Native completion|^Peer transport loss|^Ingress drain|^PASS|executed, 0 failed/' "$log"
done
printf '%s consecutive first-attempt passes of %s\n' "$count" "$scenario" | tee "$output/result.txt"
