#!/usr/bin/env bash
# Trial only: build a kernel without running its unit tests, hand it over, then profile and package it.
# Not for a release. The verified build is test-hosted-kernel.sh.
set -euo pipefail

control=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
export CC=clang-19 CXX=clang++-19 CMAKE_BUILD_PARALLEL_LEVEL=3 WRANGLER_SEND_METRICS=false


stage=build/kernel-ci
raw="$stage/raw"
fatal_test="$PWD/workerd/bazel-bin/src/workerd/threaded/coworkerd-threaded-fatal-test"
if [[ $1 == build ]]; then
  export KERNEL_COMPILE_TESTS_ONLY=true
  bash "$control/build-kernel.sh"
  test -x "$fatal_test"
  mkdir -p "$raw/allowlist"
  install -m 0755 workerd/bazel-bin/src/workerd/server/workerd "$raw/workerd"
  install -m 0755 workerd/bazel-bin/src/workerd/threaded/coworkerd-threaded "$raw/coworkerd-threaded"
  touch "$raw/allowlist/coworkerd-syscalls-"{startup,steady}.txt
  exit 0
fi

sudo apt-get install -y --no-install-recommends clang-19 libstdc++-14-dev cmake ninja-build libssl-dev
npm ci --prefix cli --registry=https://registry.npmjs.org
bash scripts/build.sh -DCOWORKERD_TEST_WORKERD=

bash "$control/with-launcher-sandbox.sh" node "$control/profile-kernel.mjs" "$raw" "$stage/traces" \
  2>&1 | tee "$stage/cluster.log"
python3 "$control/summarise-kernel-profile.py" "$stage/traces" "$raw" "$stage/profiles"
profiles=()
for profile in "$stage/profiles/"*.json; do
  profiles+=(--profile "$profile")
done
python3 "$control/syscall-allowlist.py" \
  --workerd "$raw/coworkerd-threaded" --out "$stage/allowlist" "${profiles[@]}"
digest=$(sha256sum "$raw/coworkerd-threaded" | cut -d' ' -f1)
python3 "$control/syscall-allowlist-check.py" "$stage/allowlist" "$digest"

# Gate the generated tables on the same binaries before assembling the archive.
install -m 0644 "$stage/allowlist/coworkerd-syscalls-"{startup,steady}.txt "$raw/allowlist/"
bash "$control/with-launcher-sandbox.sh" node tests/cluster/run.mjs "$raw" syscalls-observe \
  2>&1 | tee -a "$stage/cluster.log"
bash "$control/with-launcher-sandbox.sh" node tests/cluster/run.mjs "$raw" syscalls-enforce \
  2>&1 | tee -a "$stage/cluster.log"

# These functional fixtures use standard Compose. Handoff reads its gate
# outside the launcher namespace with the separate test child. The production
# launcher and host AppArmor setup are exercised by the checks above.
bash "$control/test-ordinary-pair.sh" "$raw" \
  "$PWD/workerd/bazel-bin/src/workerd/threaded/coworkerd-threaded-ordinary-test" \
  2>&1 | tee -a "$stage/cluster.log"

python3 "$control/package-kernel.py" --github-run --toolchain "$RUNNER_TEMP/kernel-toolchain.json" \
  --arch "$KERNEL_ARCH" --workerd-commit "$KERNEL_COMMIT" --source "$PWD" --checkout workerd \
  --workerd "$raw/workerd" --threaded "$raw/coworkerd-threaded" --allowlist "$stage/allowlist" --out "$stage/archive"
(cd "$stage/archive" && sha256sum --check --strict SHA256SUMS)
