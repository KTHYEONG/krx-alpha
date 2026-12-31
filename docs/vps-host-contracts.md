# Shared VPS host contracts (or-vps)

Canonical home of the cross-repo host contracts. krx-alpha owns the shared host tooling (`deploy/host/`);
every repo on or-vps (krx-alpha, k-closing-alpha, k-stock-engine, crypto-pilot, quant-ops) follows these
names and paths byte for byte.

## C1. Exit codes of host units (systemd --user oneshot)
| Exit | Meaning | systemd |
|---|---|---|
| 0 | done, nothing for a human | success |
| 75 | DEFERRED / expected no-action: upstream data not yet published, lock busy, outside window, NO_DECISION by design | `SuccessExitStatus=75`, so `OnFailure=kca-alert@%n.service` does not fire |
| other non-zero | actionable failure | OnFailure alert |

- One root cause, one alert: a unit whose prerequisite is missing must not start (`ExecCondition=` returning 1 skips it without failure) instead of failing again.
- WARN-level findings never fail a unit; they go to the project's digest or report.
- A unit that must retry on 75 adds `RestartForceExitStatus=75` (krx-host-backup); exhausting its start limit is the one alert.

## C2. Shared heavy-I/O lock
- Path `/run/user/$(id -u)/vps-heavy-io.lock` (tmpfs, created on demand).
- Wrap only batch work that walks large trees, rereads big files, or does bulk backup/upload (backups, audits, disk watch, EOD probe parquet step, catalog export, L1 re-encode). Never wrap 24/7 services, the crypto-pilot daily cycle, order/market-session jobs, or the all-day archive mirror.
- Acquire with `flock -w "${VPS_HEAVY_IO_WAIT_S:-3600}" <fd>`; on timeout log `[SYS] ... status=heavy_io_busy` and exit 75.
- Hold it only around the heavy step, not the whole unit.
- krx helper: `deploy/host/vps-heavy-io.sh <label> <cmd...>` (exec under the lock) or `source` it and call `vps_heavy_io_lock <label> <fd>`.

## C2a. Lock order (deadlock rule)
- The Drive lock is `/run/user/$(id -u)/quant-gdrive.lock` (`QUANT_GDRIVE_LOCK`).
- Acquire `vps-heavy-io.lock` FIRST, then `quant-gdrive.lock`. Never acquire `vps-heavy-io.lock` while holding `quant-gdrive.lock`. Releasing heavy-io early while keeping the Drive lock is fine.
- A pure Drive upload without a large local walk takes only the Drive lock. The crypto-pilot archive mirror takes only the Drive lock (per upload, <=30 min).

## C3. Deploy critical-window calendar
- Each repo publishes `~/.config/vps-windows/<project>.json` at deploy time:
  `{"project": "<name>", "windows": [{"name": "...", "tz": "UTC" | "Asia/Seoul", "days": "daily" | "weekdays", "start": "HH:MM", "end": "HH:MM"}]}`.
  Wall clock in `tz`, half-open `[start, end)`; `end < start` wraps midnight and belongs to the day it starts.
- Optional top-level `"closed_dates": ["YYYY-MM-DD", ...]` lists KRX full-day closures (KST). It applies only to that file's `weekdays` windows, which are inactive on those dates; `daily` windows ignore it. Absent key or an unlisted date = blocked as before. Dates are never shared across files, so each publisher owns its own list.
- Optional top-level `"late_dates": {"YYYY-MM-DD": <minutes 1..240>}` lists late-open KRX sessions (KST). On those dates the end of that file's same-day `weekdays` windows moves later by that many minutes; other windows and other files are unaffected. A project's own gate excludes its own file, so the entry protects the other repos' deploys. krx-alpha publishes it (krx itself defers its recreate to 22:00); add the CSAT date when KRX announces it.
- Reader: `deploy/host/vps_window_gate.py`, installed by the krx deploy to `~/.local/lib/vps-host/vps_window_gate.py` (stdlib only).
  `vps_window_gate.py --exclude-project <self> [--wait --max-wait-s N]`: 0 clear, 3 inside another project's window, 75 `--wait` timed out or deferred, 2 malformed file (named on stderr; never waits).
  With `--wait` it prints `status=waiting` at most every 5 min; exit 75 also covers "deferred": the blocking windows end after the remaining budget, so it returns at once with `status=deferred until=`. The `status=inside` line ends with `until=` (projected clear time, `na` if unbounded).
- Every repo's CI deploy step runs, after its own gate:
  `if [ -x ~/.local/lib/vps-host/vps_window_gate.py ] || [ -f ~/.local/lib/vps-host/vps_window_gate.py ]; then python3 ~/.local/lib/vps-host/vps_window_gate.py --exclude-project <self> --wait --max-wait-s 5400; fi`
  (absent file = no-op, so deploy order between repos does not matter).
- Published windows: crypto-pilot `daily_cycle` UTC daily 22:45-23:45; krx-alpha `market_open` Asia/Seoul weekdays 08:10-09:40 and `market_close` Asia/Seoul weekdays 15:10-15:45 (`deploy/host/vps-windows/krx-alpha.json`, the §1 no-deploy windows).

## krx-alpha units
| Unit | C1 | C2 |
|---|---|---|
| `vps-disk-watch` | 75 = heavy-io busy (quick free-space check still ran); 1 = CRIT page | lock around the weekly full walk only |
| `krx-host-backup` | 75 = heavy-io or Drive lock busy, retried 3x30 min via `RestartForceExitStatus=75` | heavy-io (first) around the data copy, then Drive lock |
| `krx-l1-reencode` (manual only, no timer) | 75 = heavy-io busy | whole `docker exec` re-encode |
| P-EOD probe (`ops/probes/p_eod.sh`, run by quant-ops) | probe rc 75 when only the parquet step was deferred | lock around the container parquet step (wait 600 s) |
| `vps-image-gc` | unchanged (own image lock) | not wrapped (docker metadata only) |

`krx-l1-reencode` rewrites L1 objects whose footer marker (`krx_l1_encoding`, a fingerprint of the
writer profile in `src/storage/parquet_options.py`) differs from the current profile. Its weekly timer was
retired after the v2 migration; deploy disables and removes any leftover `krx-l1-reencode.timer`.
Manual run on a non-business day: judge first with
`docker exec krx-collector /app/.venv/bin/python -m src.cli.main l1-reencode --scan-only`
(logs `pending` and `pending_bytes`; exit 10 = rewrite pending), then
`systemctl --user start krx-l1-reencode.service` (90-minute budget, resumable via the done-ledger).
