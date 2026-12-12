#!/usr/bin/env bash
# Manual one-shot L1 re-encode (krx-l1-reencode.service): classify by parquet footers outside the
# shared heavy-I/O lock (C2), and take the lock only when a rewrite is pending.
#   Usage: krx-l1-reencode.sh <budget-minutes>
#   Scan exit 0 -> nothing to rewrite (exit 0); 10 -> rewrite under the lock; anything else is returned.
# KRX_L1_REENCODE_DOCKER overrides the docker binary (tests only).
set -u
if [ "$#" -ne 1 ]; then
  echo "usage: krx-l1-reencode.sh <budget-minutes>" >&2
  exit 2
fi
budget_minutes="$1"
docker_bin="${KRX_L1_REENCODE_DOCKER:-/usr/bin/docker}"
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cli=(exec krx-collector nice -n 10 ionice -c3 /app/.venv/bin/python -m src.cli.main l1-reencode)

"$docker_bin" "${cli[@]}" --scan-only
rc=$?
case "$rc" in
  0) exit 0 ;;
  10) ;;
  *) exit "$rc" ;;
esac
exec "$here/vps-heavy-io.sh" l1_reencode "$docker_bin" "${cli[@]}" --budget-minutes "$budget_minutes"
