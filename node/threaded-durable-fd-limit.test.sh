#!/bin/sh
set -eu
ulimit -n 512
exec "$(readlink -f "$0").target" "$@"
