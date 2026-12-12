#!/usr/bin/env bash
# Shared heavy-I/O lock (cross-repo contract C2; ordering C2a: take this lock BEFORE quant-gdrive.lock).
#   Run:    vps-heavy-io.sh <label> <command> [args...]   -> exec the command holding the lock; busy -> exit 75
#   Source: vps_heavy_io_lock <label> <fd>                 -> lock on an fd the caller keeps open; busy -> return 75
# VPS_HEAVY_IO_WAIT_S (default 3600) bounds the wait; VPS_HEAVY_IO_LOCK overrides the path (tests only).

vps_heavy_io_lock_path() {
  printf '%s\n' "${VPS_HEAVY_IO_LOCK:-/run/user/$(id -u)/vps-heavy-io.lock}"
}

vps_heavy_io_lock() {
  local label="$1" fd="$2" wait_s="${VPS_HEAVY_IO_WAIT_S:-3600}" lock started
  lock="$(vps_heavy_io_lock_path)"
  mkdir -p "$(dirname "$lock")"
  eval "exec ${fd}>>\"\$lock\""
  started=$SECONDS
  if ! flock -w "$wait_s" "$fd"; then
    printf '[SYS] stage=%s status=heavy_io_busy wait_s=%s lock=%s\n' "$label" "$((SECONDS - started))" "$lock"
    return 75
  fi
  return 0
}

if [ "${BASH_SOURCE[0]}" = "$0" ]; then
  set -u
  if [ "$#" -lt 2 ]; then
    echo "usage: vps-heavy-io.sh <label> <command> [args...]" >&2
    exit 2
  fi
  label="$1"
  shift
  vps_heavy_io_lock "$label" 9 || exit 75
  exec "$@"
fi
