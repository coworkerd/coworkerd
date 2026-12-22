#!/usr/bin/env bash
# Materialize only the functional test child for the pinned kernel on a Linux CI runner.
set -euo pipefail

output=${1:?Directory for the ordinary test child is required}
pin=$(python3 scripts/workerd-source.py pin)
python3 scripts/workerd-source.py checkout --commit "$pin"
test "$(git -C workerd rev-parse HEAD)" = "$pin"

sudo apt-get update
sudo apt-get install -y --no-install-recommends libxml2
tools="$RUNNER_TEMP/ordinary-child-tools"
cache="$RUNNER_TEMP/ordinary-child-actions"
bazel_root="$RUNNER_TEMP/ordinary-child-bazel"
mkdir -p "$tools" "$cache" "$output"
curl --fail --silent --show-error --location --retry 3 \
  https://github.com/bazelbuild/bazelisk/releases/download/v1.30.0/bazelisk-linux-amd64 -o "$tools/bazel"
printf '%s  %s\n' "$BAZELISK_SHA256" "$tools/bazel" | sha256sum --check --strict
chmod 0755 "$tools/bazel"

# A default-branch kernel build can supply verified Bazel action outputs.
# Missing or expired cache entries cause Bazel to build the required outputs.
seed="$RUNNER_TEMP/ordinary-child-seed/actions.tar.zst"
if [[ -f $seed ]]; then
  if ! tar --zstd --no-same-owner --no-same-permissions -xf "$seed" -C "$cache" ac cas; then
    rm -rf "$cache"
    mkdir -p "$cache"
  fi
  rm "$seed"
fi

(
  cd workerd
  env -i HOME="$HOME" PATH="$tools:/usr/bin:/bin" LANG=C.UTF-8 "$tools/bazel" \
    --nosystem_rc --nohome_rc --output_user_root="$bazel_root" build --config=release --jobs=2 \
    --nostamp --disk_cache="$cache" --remote_verify_downloads \
    //src/workerd/threaded:coworkerd-threaded-ordinary-test
)
install -m 0755 workerd/bazel-bin/src/workerd/threaded/coworkerd-threaded-ordinary-test \
  "$output/coworkerd-threaded-ordinary-test"
printf '%s\n' "$pin" > "$output/workerd-commit"
(cd "$output" && sha256sum coworkerd-threaded-ordinary-test > SHA256SUMS)
rm -rf "$cache"
