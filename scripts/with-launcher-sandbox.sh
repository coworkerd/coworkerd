#!/usr/bin/env bash
# Run a launcher check on a Linux Docker host with a temporary profile when Ubuntu requires one.
set -euo pipefail

if [[ -z ${COWORKERD_SANDBOX_APPARMOR_PROFILE:-} &&
      -r /proc/sys/kernel/apparmor_restrict_unprivileged_userns &&
      $(cat /proc/sys/kernel/apparmor_restrict_unprivileged_userns) == 1 ]]; then
  profile_name=coworkerd-launcher-check-$$
  profile_file=$(mktemp)
  trap 'unlink "$profile_file"' EXIT
  cat > "$profile_file" <<EOF
abi <abi/4.0>,
include <tunables/global>
profile $profile_name flags=(unconfined) {
  userns,
}
EOF
  sudo apparmor_parser -a "$profile_file"
  trap 'sudo apparmor_parser -R "$profile_file"; unlink "$profile_file"' EXIT
  export COWORKERD_SANDBOX_APPARMOR_PROFILE=$profile_name
fi

"$@"
