#!/bin/sh
set -eu
umask 077
export HOME=/tmp
trap 'rm -rf /tmp/.rc /tmp/iam.json' EXIT

run() {
  label=$1
  shift
  if ! "$@" >/dev/null 2>&1; then
    printf '%s\n' "RustFS setup failed: $label" >&2
    exit 1
  fi
}

for host in storage rustfs-2 rustfs-3 rustfs-4; do
  attempt=0
  until rc alias set "$host" "http://$host:8333" "$RUSTFS_ACCESS_KEY" "$RUSTFS_SECRET_KEY" >/dev/null 2>&1 &&
        rc ls "$host/" >/dev/null 2>&1; do
    attempt=$((attempt + 1))
    [ "$attempt" -lt 60 ] || { printf '%s\n' "RustFS S3 endpoint unavailable: $host" >&2; exit 1; }
    sleep 1
  done
done
run 'create the unrelated IAM control bucket' rc mb --ignore-existing storage/coworkerd-acceptance-control

install_user() {
  name=$1
  file=$2
  access=$(jq -er .accessKey "$file")
  secret=$(jq -er .secretKey "$file")
  run "create $name policy" rc admin policy create storage "$name" /tmp/iam.json
  # A restarted Compose project retains its users and keys in its own volumes.
  if ! rc admin user info storage "$access" >/dev/null 2>&1; then
    run "create $name user" rc admin user add storage "$access" "$secret"
  fi
  run "attach $name policy" rc admin policy attach storage "$name" --user "$access"
}

cp /acceptance/rustfs-deploy-policy.json /tmp/iam.json
install_user coworkerd-deploy /secrets/apiserver/deploy.json
for node in node-1 node-2 node-3; do
  sed "s/NODE_ID/$node/g" /acceptance/rustfs-node-policy.json >/tmp/iam.json
  install_user "coworkerd-$node" "/secrets/nodes/$node/server.json"
done
printf '%s\n' 'Installed bucket-scoped deploy and three node identities'
