#!/usr/bin/env bash
# Krx window probe (EOD). Read-only; prints verdict lines only. Run from $HOME/krx-alpha.
# The container parquet step holds the shared heavy-I/O lock (contract C2, docs/vps-host-contracts.md).
HEAVY_IO="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../deploy/host/vps-heavy-io.sh"
export TZ=Asia/Seoul LC_ALL=C
cd "$HOME/krx-alpha/data" || { echo "CTX UNKNOWN reason=no_data_root"; exit 1; }
D=${D:-$(date +%F)}; L0C=${L0C:-1}; PQRUN=${PQRUN:-1}; export D L0C
PY=$(cat <<'EOF'
import collections, datetime as dt, functools, glob, json, os, re, statistics, subprocess, sys
K = dt.timezone(dt.timedelta(hours=9)); now = dt.datetime.now(K); D = os.environ["D"]; Dd = dt.date.fromisoformat(D)
R = os.path.expanduser("~/.local/bin/rclone"); RR = "gdrive:quant-lake/live/krx-alpha/data"
cal = sorted(f[-15:-5] for f in glob.glob("calendar/dt=*.json")); biz = D in cal
N = min([d for d in cal if d > D], default="?"); P = max([d for d in cal if d < D], default="?")
L = sys.stdin.read().splitlines()
f = lambda l, k: (re.search(rf"\b{k}=(\S+)", l) or [None, "-"])[1]
def ts(l):
    try: return dt.datetime.fromisoformat(l[:29])
    except ValueError: return None
def jl(p):
    try: return json.load(open(p))
    except (OSError, ValueError): return None
# LS-only open lag is vendor-side (12-07 probe: KIS/DB lag <=1.6 s while LS lagged 47 s); KIS gaps near the event mean a shared fault.
PEER_WINDOW_S = 60.0
VENDOR_GAP_MAX_S = 300.0  # a longer LS-only gap is an outage to drill, not open lag
# clock_offset_ns is an SNTP median against a public pool; 7-9 ms is pool/path distance while chrony holds the
# host within 0.1 ms, so only offsets that would distort second-level gap and latency metrics fail.
CLOCK_WARN_MS = 20.0
CLOCK_FAIL_MS = 50.0
def overlaps_peer(start, end, peer):
    return peer is None or any(p0 - PEER_WINDOW_S < end and start < p1 + PEER_WINDOW_S for p0, p1 in peer)
def kis_regular_gaps(day):
    ms = [m for p in sorted(glob.glob(f"manifest/regular_kis/{day}.krx.shard-*.json")) if (m := jl(p))]
    return [(g["gap_start_ns"] / 1e9, g["gap_end_ns"] / 1e9) for m in ms for g in m["gaps"]] if ms else None
def stalled_inside(start, end, stall_times):
    return any(start - PEER_WINDOW_S <= t <= end + PEER_WINDOW_S for t in stall_times)
def own_stalls(day):
    out = {}
    try: fh = open("logs/events-cli-collect-stream.jsonl", errors="replace")
    except OSError: return out
    with fh:
        for l in fh:
            try: r = json.loads(l)
            except ValueError: continue
            fl = r.get("fields") or {}
            if not str(r.get("ts", "")).startswith(day) or fl.get("stage") != "ws_lease" or fl.get("action") != "EXPIRE" or fl.get("role") != "primary": continue
            m = re.fullmatch(r"ls-shard-(\d+)-(\d+)", fl.get("owner", ""))
            if not m or m.group(2) == str(r.get("pid")): continue
            try: t = dt.datetime.fromisoformat(r["ts"]).timestamp()
            except (KeyError, ValueError): continue
            out.setdefault(int(m.group(1)), []).append(t)
    return out
peer = kis_regular_gaps(D)
stalls = own_stalls(D)
cover = any(l[:10] == D for l in L)
print(f"CTX now={now:%F %T %a} logs_cover_D={cover} D={D} kind={'BUSINESS' if biz else ('WEEKEND' if Dd.weekday() >= 5 else 'HOLIDAY')} P={P} N={N}")
if Dd.weekday() >= 5: print("R4 SKIP(weekend_no_eod)"); sys.exit(0)
# R4 EOD done + duration vs trailing median of the previous 5 EOD finish times
ev = []
for l in open("logs/events-daemon.jsonl", errors="replace"):
    try: r = json.loads(l)
    except ValueError: continue
    if r["fields"].get("stage") == "eod_maintenance" and "deleted_partitions" in r["fields"]: ev.append(r)
mins = lambda t: int(t[11:13]) * 60 + int(t[14:16])
fin = {r["ts"][:10]: r for r in ev}; cur = fin.get(D); prev = [mins(fin[d]["ts"]) for d in sorted(fin) if d < D][-5:]
med = statistics.median(prev) if prev else 21 * 60
if cur is None:
    v = "FAIL" if now.strftime("%H%M") >= "2150" else "UNKNOWN"; print(f"R4 {v} eod=not_logged median_finish={med // 60:02.0f}:{med % 60:02.0f}")
else:
    m = mins(cur["ts"]); st = cur["fields"].get("status")
    v = "FAIL" if st not in ("OK", "HOLIDAY", "DEGRADED") or m > med + 30 or m >= 21 * 60 + 45 else ("WARN" if st == "DEGRADED" or m > med + 15 else "PASS")
    dg = {}
    try: dg = dict(x.split("=", 1) for x in open(f"logs/eod_digests/{D}.txt").read().split("\n")[2:] if "=" in x)
    except OSError: pass
    print(f"R4 {v} status={st} finish={cur['ts'][11:16]} median5={med // 60:02.0f}:{med % 60:02.0f} deleted={cur['fields'].get('deleted_partitions')} uploaded={cur['fields'].get('uploaded')} purged={cur['fields'].get('purged')} degraded={dg.get('degraded_reasons', '-')} reconciled={dg.get('reconciled', '-')} loss={dg.get('regular_trade_loss', '-')} open_lat_s={dg.get('open_max_latency_s', '-')}")
    sent = any("stage=digest status=SENT" in l for l in L)
    print(f"A3 {'PASS' if os.path.exists(f'logs/eod_digests/{D}.txt') and (st != 'DEGRADED' or sent) else ('SKIP(holiday)' if st == 'HOLIDAY' else 'WARN')} digest_file={os.path.exists(f'logs/eod_digests/{D}.txt')} mailed={sent}")
eodt = dt.datetime.fromisoformat(cur["ts"]) if cur else now
crit = [l for l in L if "level=CRITICAL" in l and (t := ts(l)) and t.date() == Dd]
vlag = [l for l in crit if "comp=cli-collect-stream " in l and "stage=ingest_lag" in l and not overlaps_peer(ts(l).timestamp(), ts(l).timestamp(), peer)]
own = [l for l in crit if l not in vlag]
keys = collections.Counter(f"{f(l, 'stage')}:{f(l, 'status')}:{f(l, 'reason')}" for l in own)
print(f"A2 {'PASS' if not own else 'WARN'} critical_today={len(own)} vendor_ls_lag={len(vlag)} keys={dict(keys.most_common(8))}")
# R6 repair gate, R7 program sync, R8 next premarket pool
exp = [l for l in crit if "stage=repair_hold status=EXPIRED" in l]; ovd = [f(l, "days") for l in crit if "stage=repair_overdue" in l]
print(f"R6 {'FAIL' if exp else ('WARN' if ovd else 'PASS')} hold_expired={[f(l, 'day') for l in exp]} overdue={ovd or '-'}")
ps = [l for l in L if "stage=program_trades_sync" in l and (t := ts(l)) and t.date() == Dd]
pr = ps[-1] if ps else ""
v = "SKIP(holiday)" if not biz else "UNKNOWN" if not cover else ("PASS" if "status=OK exit_code=0" in pr else ("WARN" if "STARTED" in pr else "FAIL"))
print(f"R7 {v} last={f(pr, 'status')} gaps={sum('program_trades_gap status=GAPS' in l for l in L)} stale={sum('program_trades_sync status=STALE' in l for l in L)}")
u = jl(f"universe/premarket/{N}.json") if biz else None
def nxt_pre_scheduled(day: str) -> bool | None:
    c = jl(f"calendar/dt={day}.json")
    if c is None: return None
    if "nxt_premarket" in c: return c["nxt_premarket"] is not None
    return c.get("regular_open", "09:00:00") == "09:00:00"
def legacy_shifted(day: str) -> bool:
    c = jl(f"calendar/dt={day}.json")
    return c is not None and "nxt_premarket" not in c and c.get("regular_open", "09:00:00") != "09:00:00"
def skip_reason(g: str) -> str | None:
    if g == "kis/nxt/nxt_pre" and nxt_pre_scheduled(D) is False: return "no_premarket"
    if g == "kis/nxt/regular" and legacy_shifted(D): return "shifted_legacy"
    return None
print("R8 " + ("SKIP(holiday)" if not biz else f"SKIP(no_premarket_next_day) pool={N}" if nxt_pre_scheduled(N) is False and not u else (f"{'PASS' if u and len(u['candidates']) == u['selected_count'] == min(u['capacity'], u['eligible_count']) else 'FAIL'} pool={N} n={len(u['candidates']) if u else 'MISSING'} generated={u['generated_at'][:16] if u else '-'}")))
# retired writer: its leftover directory is ignored, not counted or reported missing
RETIRED_KINDS = {"stock_minute_bar"}
# C3 manifests and C4 universe consistency
def acked(m): return {(a["symbol"], a["tr_id"]) for a in m["subscription_acks"] if a.get("accepted")}
cand = jl("candidates.json") or {"candidates": [], "rev": None}; cs = {c["symbol"] for c in cand["candidates"]}
@functools.lru_cache(maxsize=None)
def manifests_by_group(day: str) -> dict[str, list[str]]:
    return {"ls/krx/regular": [f"manifest/{day}.json"] + sorted(glob.glob(f"manifest/ls/{day}.krx.shard-*.json")), "kis/krx/regular": sorted(glob.glob(f"manifest/regular_kis/{day}.krx.shard-*.json")),
            "kis/krx/krx_after": sorted(glob.glob(f"manifest/aftermarket/{day}.krx.shard-*.json")), "kis/nxt/nxt_after": sorted(glob.glob(f"manifest/aftermarket/{day}.nxt.shard-*.json")),
            "kis/nxt/nxt_pre": [f"manifest/premarket/{day}.nxt.shard-00.json"], "kis/nxt/regular": sorted(glob.glob(f"manifest/regular_kis/{day}.nxt.shard-*.json"))}
groups = manifests_by_group(D)
@functools.lru_cache(maxsize=None)
def db_planned_trs(day: str) -> frozenset[str]:
    # Hot DB children carry no planned_pairs; accepted subscription acks are the authoritative stream set.
    ms = [jl(p) or {} for p in glob.glob(f"manifest/{day}.db*.json")]
    return frozenset(x["tr_id"] for m in ms for x in (m.get("planned_pairs") or []) + [a for a in m.get("subscription_acks") or [] if a.get("accepted")])
def planned(g: str, day: str, tr: str | None = None) -> bool:
    if g == "db/krx/regular" and tr is not None: return tr in db_planned_trs(day)
    ms = manifests_by_group(day)
    return g not in ms or any(os.path.exists(p) for p in ms[g])
if not biz:
    for sid in ("C3", "C3B", "C4", "C2", "C5"): print(f"{sid} SKIP(holiday)")
else:
    syms = {}
    for g, fs in groups.items():
        ms = [(p, jl(p)) for p in fs]; ms = [(p, m) for p, m in ms if m]
        if not ms and (r := skip_reason(g)): print(f"C3 SKIP({r}) group={g}"); syms[g] = set(); continue
        if not ms: print(f"C3 FAIL group={g} manifest=MISSING"); syms[g] = set(); continue
        bad = []; un = 0; gapmax = 0.0; vgap = 0.0; off = 0.0; boots = 0; late = 0.0; own = 0
        for p, m in ms:
            shard_no = int(m_.group(1)) if (m_ := re.search(r"shard-(\d+)\.json$", p)) else 0
            a = acked(m); pl = {(x["symbol"], x["tr_id"]) for x in m.get("planned_pairs") or []}
            un += len(pl - a); boots = max(boots, len(m["boots"])); off = max(off, abs(m["clock_offset_ns"]) / 1e6)
            for x in m["gaps"]:
                s0, s1 = x["gap_start_ns"] / 1e9, x["gap_end_ns"] / 1e9
                if g == "ls/krx/regular" and not overlaps_peer(s0, s1, peer):
                    if stalled_inside(s0, s1, stalls.get(shard_no, [])): own += 1; gapmax = max(gapmax, s1 - s0)
                    else: vgap = max(vgap, s1 - s0)
                else: gapmax = max(gapmax, s1 - s0)
            if m.get("degraded_reason"): bad.append(f"{os.path.basename(p)}:degraded={m['degraded_reason']}")
            if m.get("expected_close_ns") and m.get("writer_closed_at_ns"): late = max(late, (m["writer_closed_at_ns"] - m["expected_close_ns"]) / 1e9)
            elif g != "ls/krx/regular" and not m.get("writer_closed_at_ns"): bad.append(f"{os.path.basename(p)}:not_closed")
        syms[g] = {s for _, m in ms for s, _ in acked(m)}
        if g == "ls/krx/regular" and ms[0][1].get("candidates_rev") == cand.get("rev") and syms[g] != cs: bad.append(f"acked_syms!=candidates({len(syms[g])}/{len(cs)})")
        v = "FAIL" if bad or un or off >= CLOCK_FAIL_MS else ("WARN" if off >= CLOCK_WARN_MS or boots > 1 or gapmax > 30 or vgap > VENDOR_GAP_MAX_S or late > (130 if g in ("kis/krx/regular", "kis/nxt/regular") else 10) else "PASS")
        print(f"C3 {v} group={g} files={len(ms)} acked_syms={len(syms[g])} unacked={un} boots={boots} max_gap_s={gapmax:.1f} vendor_gap_s={vgap:.1f} own_stall_gaps={own} clock_ms={off:.3f} close_late_s={late:.1f} issues={bad or '-'}")
    try: bc = dict(x.split("=", 1) for x in open(f"logs/eod_digests/{D}.txt").read().split("\n") if "=" in x)
    except OSError: bc = {}
    bu, br = bc.get("book_uncovered_symbol_s", "na"), bc.get("book_uncovered_ratio", "na")
    if bu == "na" or br == "na": bv = "UNKNOWN"
    elif float(bu) == 0: bv = "PASS"
    else: bv = "FAIL" if float(br) > 0.0001 else "WARN"
    print(f"C3B {bv} book_uncovered_symbol_s={bu} book_uncovered_ratio={br}")
    for venue, suf in (("krx", ""), ("nxt", ".nxt")):
        u = jl(f"universe/aftermarket/{D}{suf}.json"); g = f"kis/{venue}/{'krx_after' if venue == 'krx' else 'nxt_after'}"
        if not u: print(f"C4 FAIL universe=aftermarket{suf or '.krx'} MISSING"); continue
        s = [c["symbol"] for c in u["candidates"]]; plan = {x["symbol"] for p in groups[g] for x in (jl(p) or {}).get("planned_pairs", [])}
        ok = len(s) == len(set(s)) == u["selected_count"] == min(u["capacity"], u["eligible_count"]) and plan == set(s) and syms.get(g) == plan
        print(f"C4 {'PASS' if ok else 'FAIL'} universe=aftermarket{suf or '.krx'} n={len(s)} want={min(u['capacity'], u['eligible_count'])} planned_eq={plan == set(s)} acked_eq={syms.get(g) == plan} generated={u['generated_at'][11:16]}")
    pm = jl(f"universe/premarket/{D}.json")
    print("C4 SKIP(no_premarket) universe=premarket" if nxt_pre_scheduled(D) is False and not pm else f"C4 {'PASS' if pm and {c['symbol'] for c in pm['candidates']} == syms['kis/nxt/nxt_pre'] else 'FAIL'} universe=premarket n={len(pm['candidates']) if pm else 'MISSING'} acked={len(syms['kis/nxt/nxt_pre'])}")
    # C2 L0 hour coverage and size vs trailing local days (per acked symbol)
    H = {"ls/krx/regular": range(9, 20), "kis/krx/regular": range(9, 16), "kis/krx/krx_after": range(16, 20), "kis/nxt/nxt_after": range(16, 20), "kis/nxt/nxt_pre": [8], "kis/nxt/regular": range(9, 15)}
    def nsym(g, d):
        fs = [x.replace(D, d) for x in groups[g]] if g in ("ls/krx/regular", "kis/nxt/nxt_pre") else glob.glob(groups[g][0].rsplit(".shard", 1)[0].replace(D, d) + ".shard-*.json") if groups.get(g) else []
        return len({s for p in fs if (m := jl(p)) for s, _ in acked(m)}) or None
    for sdir in sorted(glob.glob("l0/*/*/*/*")):
        g = "/".join(sdir.split("/")[1:4]); fs = glob.glob(f"{sdir}/dt={D}/*.zst")
        hrs = {int(os.path.basename(x)[:2]) for x in fs}; miss = sorted(set(H.get(g, [])) - hrs); zero = sum(os.path.getsize(x) == 0 for x in fs)
        mb = sum(map(os.path.getsize, fs)) / 1e6
        sk = skip_reason(g)
        tr = sdir.rsplit("/", 1)[1]
        v = "SKIP(not_planned)" if g == "db/krx/regular" and tr not in db_planned_trs(D) else f"SKIP({sk})" if not fs and sk else "FAIL" if not fs or miss or zero else "PASS"
        print(f"C2 {v} stream={sdir[3:]} files={len(fs)} missing_hours={miss or '-'} zero={zero} mb={mb:.1f} acked={nsym(g, D) or 0}")
    # C5 snapshot presence + run summary (row thresholds in Q container part)
    kinds = sorted(k for k in (os.path.basename(p) for p in glob.glob("l1/snapshot/*")) if k not in RETIRED_KINDS)
    def _snap_present(k): return os.path.exists(f"l1/snapshot/{k}/dt={D}.parquet") or (k == "investor_estimate" and os.path.exists(f"l1/snapshot/investor_estimate_market/dt={D}.parquet"))
    miss = [k for k in kinds if not _snap_present(k)]
    sm = [l for l in L if "stage=snapshot_summary" in l and (t := ts(l)) and t.date() == Dd]; ex = [l for l in L if "stage=snapshot_expired" in l and (t := ts(l)) and t.date() == Dd]
    late_exp = [l for l in ex if ts(l).strftime("%H%M") > "0830"]; s = sm[-1] if sm else ""
    v = "UNKNOWN" if not cover else "FAIL" if miss or not sm or f(s, "failed_jobs") != "0" or late_exp or f(s, "missed") not in ("-", "0") else ("WARN" if int(f(s, "expired") if f(s, "expired") != "-" else 0) > 45 else "PASS")
    print(f"C5 {v} kinds={len(kinds) - len(miss)}/{len(kinds)} missing={miss or '-'} executed={f(s, 'executed')} expired={f(s, 'expired')} missed={f(s, 'missed')} failed_jobs={f(s, 'failed_jobs')} expired_after_0830={len(late_exp)} no_success={sum('status=NO_SUCCESS' in l for l in L)} store_fail={sum('STORE_FAIL' in l for l in L)} dq_fail={sum('snapshot_dq' in l and 'status=FAIL' in l for l in L)}")
    mj = [m[1] for l in L if "stage=snapshot_missed" in l and (t := ts(l)) and t.date() == Dd and (m := re.search(r"job=(\S+)", l))]
    if mj: print(f"C5S INFO missed_jobs={','.join(mj[:8])}")
# B6 retention + Q2 L1 lag rule
_l0d = sorted({x.split("dt=")[1] for x in glob.glob("l0/*/*/*/*/dt=*") if x.split("dt=")[1] < D}, reverse=True)
cut = _l0d[2] if len(_l0d) >= 3 else (Dd - dt.timedelta(days=3)).isoformat(); dg = {}
try: dg = dict(x.split("=", 1) for x in open(f"logs/eod_digests/{D}.txt").read().split("\n")[2:] if "=" in x)
except OSError: pass
held = {x.split(":")[0] for x in dg.get("repair_days", "none").split(",") if ":" in x}
bad = []; ret = {}
for sdir in sorted(glob.glob("l0/*/*/*/*")):
    ds = sorted(x.split("dt=")[1] for x in glob.glob(f"{sdir}/dt=*")); old = [d for d in ds if d < cut]
    ok_hold = sdir.endswith("/krx/regular/H0STCNT0") and sdir.split("/")[1] in ("ls", "kis")
    for d in old:
        if not (ok_hold and d in held and d >= (Dd - dt.timedelta(days=10)).isoformat()): bad.append(f"{sdir[3:]}@{d}")
    ret[sdir[3:]] = len([d for d in ds if cut <= d <= D])
q = len([x for x in glob.glob("quarantine/**", recursive=True) if os.path.isfile(x)])
l1old = [x for x in glob.glob("l1/**/*.parquet", recursive=True) if not x.startswith("l1/history/") and (m := re.search(r"dt=(\d{4}-\d\d-\d\d)", x)) and m.group(1) < (Dd - dt.timedelta(days=30)).isoformat()]
v = "FAIL" if bad or q else ("WARN" if max(ret.values(), default=0) > 4 or l1old else "PASS")
print(f"B6 {v} l0_dates_ge_cutoff_max={max(ret.values(), default=0)} cutoff={cut} unexpected_old_l0={bad[:4] or '-'} held_days={sorted(held) or '-'} quarantine_files={q} l1_older_30d={len(l1old)}")
miss = []
for l1dir in sorted(glob.glob("l1/*/*/*/H0*")):
    sec = [f"l1_local/{l1dir[3:]}", f"l1/derived/secondary_patch/{l1dir[3:]}"]  # secondary feeds after 82a004f: full L1 in l1_local, patch in derived
    have = sorted({x[-18:-8] for x in glob.glob(f"{l1dir}/dt=*.parquet")} | {x[-18:-8] for z in sec for x in glob.glob(f"{z}/dt=*.parquet")})
    if not have: continue
    l0dir = "l0/" + l1dir[3:]; g = "/".join(l1dir.split("/")[1:4])
    tr = l1dir.rsplit("/", 1)[1]
    exp = [d for d in cal if have[0] <= d < cut and d < D and planned(g, d, tr)]
    miss += [f"{l1dir[3:]}@{d}" for d in exp if d not in have and not os.path.isdir(f"{l0dir}/dt={d}")]
print(f"Q2 {'PASS' if not miss else 'FAIL'} rule=L1_exists_for_every_planned_day_lt_cut missing={miss[:6] or '-'} (held L0 days are exempt until merged)")
# C16 selection backlog: the newest L1 day normalized before last night's 23:30 KST must have a built selection (rows > 0)
c16_cut = dt.datetime.combine(Dd - dt.timedelta(days=1), dt.time(23, 30), tzinfo=K).timestamp()
c16_days = {x[-18:-8]: os.path.getmtime(x) for x in glob.glob("l1/ls/krx/regular/H0STASP0/dt=*.parquet")}
c16_ready = [d for d, mt in c16_days.items() if mt <= c16_cut]
if not biz: print("C16 SKIP(holiday)")
elif not c16_ready: print("C16 SKIP(no_l1)")
else:
    c16_day = max(c16_ready)
    c16_sel = jl(f"manifest/feed_quality/{c16_day}.selection.json")
    c16_rows = c16_sel.get("rows") if isinstance(c16_sel, dict) else None
    c16_ok = isinstance(c16_rows, int) and c16_rows > 0
    print(f"C16 {'PASS' if c16_ok else 'FAIL'} newest_l1_day={c16_day} selection_status={c16_sel.get('status', '-') if isinstance(c16_sel, dict) else 'MISSING'} selection_rows={c16_rows if c16_rows is not None else 'MISSING'}")
# B4 offload parity of l1/ and manifest/ trees; B5 remote L0 vs local L0/L1
def stale_before_eod(src, names):
    out = []
    for n in names:
        if n.endswith(".tmp"): continue
        try:
            if os.path.getmtime(f"{src}/{n}") < eodt.timestamp(): out.append(n)
        except FileNotFoundError: continue
    return out
def check(src, dst, extra=()):
    p = subprocess.run(["nice", "-n", "19", R, "check", src, dst, "--one-way", "--size-only", "--combined", "-", *extra], capture_output=True, text=True)
    c = collections.Counter(l[:1] for l in p.stdout.splitlines()); st = stale_before_eod(src, [l[2:] for l in p.stdout.splitlines() if l[:1] in "+*"])
    return c, st, p.returncode
for src, dst, ex in (("l1", f"{RR}/l1", ("--exclude", "/history/minute/kis/**")), ("manifest", f"{RR}/manifests", ("--include", "*.json", "--include", "*.jsonl"))):
    c, st, rc = check(src, dst, ex)
    v = "UNKNOWN" if c["!"] or rc not in (0, 1) else ("FAIL" if st else "PASS")
    print(f"B4 {v} tree={src} match={c['=']} local_only={c['+']} size_diff={c['*']} err={c['!']} stale_before_eod={st[:4] or '-'}")
rl0 = subprocess.run([R, "lsf", "-R", "--dirs-only", "--max-depth", "5", f"{RR}/l0"], stdout=subprocess.PIPE, text=True, check=True).stdout.split()
rl1 = set(subprocess.run([R, "lsf", "-R", "--files-only", f"{RR}/l1"], stdout=subprocess.PIPE, text=True, check=True).stdout.split())
loss = []; pend = []; seck = []
for x in rl0:
    if "/dt=" not in x: continue
    part = x.rstrip("/"); s, d = part.rsplit("/dt=", 1); l1 = f"{s}/dt={d}.parquet"
    if os.path.isdir(f"l0/{part}") or os.path.isdir(f"quarantine/{part}"): continue
    sp = f"derived/secondary_patch/{l1}"
    if l1 not in rl1 and (sp in rl1 or os.path.exists(f"l1_local/{l1}")): seck.append(part); continue  # secondary feed (82a004f): full L1 never uploaded, so remote L0 is not purged
    (pend if (l1 in rl1 or os.path.exists(f"l1/{l1}")) else loss).append(part)
print(f"B5 {'FAIL' if loss else ('WARN' if pend else 'PASS')} remote_l0_without_local_l0_and_any_l1={loss[:4] or '-'} purge_pending={pend[:4] or '-'} secondary_remote_l0_kept={len(seck)} remote_l0_dirs={sum('/dt=' in x for x in rl0)}")
# Q1 + C6 live in the container part: the L1 build stores the L0 counters in each partition's footer.
EOF
)
PQ=$(cat <<'EOF'
import datetime as dt, glob, json, os, statistics, time
import polars as pl, pyarrow.parquet as pq
D = os.environ["D"]; t0 = time.time() - 26 * 3600; c = pl.col
def status_excluded(df, plan, sources):
    """Status rows outside the plan that carry an exclusion flag: the nightly universe build looked them up, then dropped them (12-08: 056360, 115440)."""
    cols = [k for k in sources.values() if k in df.columns]
    if not cols: return set()
    hit = df.filter(pl.any_horizontal([pl.col(k).cast(pl.Boolean, strict=False).fill_null(False) for k in cols]))
    return set(hit["symbol"].to_list()) - plan
def footer(f):
    md = pq.read_metadata(f); return md.num_rows, json.loads((md.metadata or {}).get(b"krx_alpha.dq", b"{}"))
# Q3 conservation: L1 regular H0STCNT0 rows == session-audit trades_received (independent L0 pass at the session's EOD)
for f in sorted(glob.glob("/app/data/l1/*/krx/regular/H0STCNT0/dt=*.parquet")):
    if os.path.getmtime(f) < t0: continue
    v, d = f.split("/l1/")[1].split("/")[0], f[-18:-8]; n, _ = footer(f)
    try: rec = json.load(open(f"/app/data/manifest/audit/{d}.{v}.regular.audit.json"))["totals"]["trades_received"]
    except (OSError, KeyError, ValueError): rec = None
    print(f"Q3 {'UNKNOWN' if rec is None else ('PASS' if n == rec else 'FAIL')} part={v}/{d} l1_rows={n} audit_trades_received={rec}")
# Q4 DQ footer + Q1/C6 L0 counters, each partition judged once: at its first build. L0 of day X is normalized at
# the first EOD whose retention cutoff (3rd newest L0 session before D, as B6) passes X, so this EOD first-built the
# newest calendar day below the cutoff (F). Older partitions rewritten in the window were judged at their own first
# build; only their row counts and status are re-checked here (12-07/12-08 re-reported dt=2026-12-01 daily).
_l0d = sorted({x.split("dt=")[1] for x in glob.glob("/app/data/l0/*/*/*/*/dt=*") if x.split("dt=")[1] < D}, reverse=True)
# Same cutoff as B6 `cut` in the host part.
l1_cut = _l0d[2] if len(_l0d) >= 3 else (dt.date.fromisoformat(D) - dt.timedelta(days=3)).isoformat()
F = max((x[-15:-5] for x in glob.glob("/app/data/calendar/dt=*.json") if x[-15:-5] < l1_cut), default=None)
eod_day = dt.date.fromisoformat(D).weekday() < 5
session_day: bool = os.path.exists(f"/app/data/calendar/dt={D}.json")
def _dq_items(v):
    return ",".join(v) if v else "-"
def _dq_map(m, keys):
    return ",".join(f"{k}:{m.get(k, 0)}" for k in keys)
dq_report = None
if eod_day and F:
    try: dq_report = json.load(open(f"/app/data/manifest/dq/{F}.json")).get("partitions", [])
    except (OSError, ValueError): dq_report = None
first_built = 0
rewritten_older = rows_mismatch = rewritten_non_pass = 0
for f in sorted(glob.glob("/app/data/l1/*/*/*/H0*/dt=*.parquet")):
    if os.path.getmtime(f) < t0: continue
    n, dq = footer(f); t = dq.get("tick") or dq.get("quote") or {}
    if not (eod_day and F and f.endswith(f"dt={F}.parquet")):
        rewritten_older += 1; rows_mismatch += int(t.get("rows") != n); rewritten_non_pass += int(dq.get("status", "PASS") != "PASS")
        continue
    first_built += 1
    rel = f.split('/l1/')[1]
    e = next((p for p in dq_report if p["root"] == "l1" and p["part"] == rel), None) if dq_report is not None else None
    if e is None:
        print(f"Q4 {dq.get('status', 'NONE') if dq.get('status') in ('PASS', 'WARN', 'FAIL') else 'UNKNOWN'} part={rel} rows={n} footer_rows={t.get('rows')} nonzero={ {k: x for k, x in t.items() if x and k != 'rows'} } reasons={dq.get('reasons') or '-'} report=missing")
        continue
    print(f"Q4 {e['grade']} part={rel} rows={n} footer_rows={t.get('rows')} loss={_dq_map(e['loss'], ('cross_conn', 'source', 'ours', 'unattributed'))} regression={_dq_map(e['regression'], ('reorder', 'other'))} info={_dq_items(e['info'])} warn={_dq_items(e['warn'])}")
for p in dq_report or []:
    if p["root"] == "l1_local":
        print(f"Q4 {p['grade']} part=l1_local/{p['part']} loss={_dq_map(p['loss'], ('cross_conn', 'source', 'ours', 'unattributed'))} regression={_dq_map(p['regression'], ('reorder', 'other'))} warn={_dq_items(p['warn'])}")
if eod_day and F and dq_report is None and first_built:
    print(f"Q4 WARN dq_report_missing day={F}")
print(f"Q4 {'WARN' if rows_mismatch else 'INFO'} first_build_day={(F or '-') if eod_day else '-'} rewritten_older={rewritten_older} rows_mismatch={rows_mismatch} rewritten_non_pass={rewritten_non_pass}")
def acked_syms(day, g, stream):
    fs = {"ls/krx/regular": [f"/app/data/manifest/{day}.json", *glob.glob(f"/app/data/manifest/ls/{day}.krx.shard-*.json")], "kis/krx/regular": glob.glob(f"/app/data/manifest/regular_kis/{day}.krx.shard-*.json"),
          "kis/krx/krx_after": glob.glob(f"/app/data/manifest/aftermarket/{day}.krx.shard-*.json"), "kis/nxt/nxt_after": glob.glob(f"/app/data/manifest/aftermarket/{day}.nxt.shard-*.json"),
          "kis/nxt/nxt_pre": [f"/app/data/manifest/premarket/{day}.nxt.shard-00.json"], "kis/nxt/regular": glob.glob(f"/app/data/manifest/regular_kis/{day}.nxt.shard-*.json")}.get(g, [])
    out = set()
    for p in fs:
        try: out |= {a["symbol"] for a in json.load(open(p))["subscription_acks"] if a.get("accepted") and a["tr_id"] == stream}  # book-only KIS shards never plan trades
        except (OSError, KeyError, ValueError): pass
    return out
if os.environ.get("L0C", "1") != "1": print("Q1 SKIP(L0C=0)")
elif not eod_day: print("Q1 SKIP(weekend_no_eod)")
elif F is None: print("Q1 UNKNOWN reason=no_first_build_day")
else:
    judged = 0
    for part in sorted(glob.glob(f"/app/data/l1/*/*/*/H0*/dt={F}.parquet") + glob.glob(f"/app/data/l1_local/*/*/*/H0*/dt={F}.parquet")):
        if os.path.getmtime(part) < t0: continue
        judged += 1
        vendor, venue, session, stream = part.split("/l1", 1)[1].split("/")[1:5]; label = f"{vendor}/{venue}/{session}/{stream}"
        raw = (pq.read_metadata(part).metadata or {}).get(b"krx_alpha.l0_counters")
        lc = json.loads(raw) if raw else {}
        if vendor == "db" or lc.get("skipped"): print(f"Q1 SKIP(db_format) stream={label} dt={F}"); continue
        if not lc or "error" in lc: print(f"Q1 UNKNOWN stream={label} dt={F} reason={'counters_error:' + str(lc['error']) if lc else 'no_counters'}"); continue
        n = lc["records"]; bad, dup, reg, hmis, emp, ow, px0, cr, inv = (lc[k] or 0 for k in ("parse_fail", "dup_seq", "seq_regress", "hour_mismatch", "evt_empty", "out_win", "px_le0", "crossed", "invalid_seq_key"))
        v = "FAIL" if dup or reg or inv else ("WARN" if bad or hmis or ow or px0 or cr or (emp and not (vendor == "ls" and stream.endswith("ASP0") and emp <= n * 1e-4)) else "PASS")
        print(f"Q1 {v} stream={label} dt={F} rec={n} B_per_rec={lc['l0_bytes'] // max(n, 1)} parse_fail={bad} dup_seq={dup} seq_regress={reg} invalid_seq_key={inv} hour_mismatch={hmis} evt_empty={emp} blank={lc['blank']} out_win={lc['out_win']} px_le0={px0} crossed={cr}")
        sym = lc["symbols"]; pln = acked_syms(F, f"{vendor}/{venue}/{session}", stream)
        print(f"C6 INFO stream={label} dt={F} syms={len(sym)} planned={len(pln)} no_data={len(pln - set(sym))} unplanned={len(set(sym) - pln)} thin_lt100={sum(1 for x in pln if 0 < sym.get(x, 0) < 100)}")
    if not judged: print(f"Q1 UNKNOWN dt={F} reason=no_first_build_partition")
# C5 snapshot rows vs expectation for D
from src.core.config import SnapshotSettings
_snap = SnapshotSettings()  # the image's own pass count, so a schedule change cannot desync the probe
PER = {"security_status": (1, 1.0), "auction_book": (len(_snap.auction_open_times) + len(_snap.auction_close_times), 1.0), "program_trade": (14, 0.99), "investor_estimate": (20, 0.95)}
FIX = {"index_minute_bar": (1173, 1.0), "index_snapshot": (234, 0.99), "ranking": (23400, 0.96)}
plan = set()
for mf in [f"/app/data/manifest/{D}.json", *sorted(glob.glob(f"/app/data/manifest/ls/{D}.krx.shard-*.json"))]:
    try: plan |= {a["symbol"] for a in json.load(open(mf))["subscription_acks"] if a.get("accepted")}
    except OSError: pass
# retired writer: its leftover directory is ignored, not counted or reported missing
RETIRED_KINDS = {"stock_minute_bar"}
if not session_day: print("C5 SKIP(holiday)")
for k in (sorted(glob.glob("/app/data/l1/snapshot/*")) if session_day else []):
    kind = os.path.basename(k); f = f"{k}/dt={D}.parquet"
    if kind in RETIRED_KINDS: continue
    if not os.path.exists(f):
        if kind == "investor_estimate" and os.path.exists(f"/app/data/l1/snapshot/investor_estimate_market/dt={D}.parquet"): continue  # c080e73: per-symbol file retired, market sweep owns it
        print(f"C5 FAIL kind={kind} MISSING"); continue
    cols = ("symbol", "session_date", "observed_at_ns") + (("bar_time",) if kind == "index_minute_bar" else ())
    df = pl.read_parquet(f, columns=[x for x in cols if x in pq.read_schema(f).names])
    if "bar_time" in df.columns:  # vendor bars outside the day's session are not counted; hours shift on some days (CSAT, first session of the year)
        cal_day = json.load(open(f"/app/data/calendar/dt={D}.json"))
        lo_t, hi_t = (cal_day.get(k, d).replace(":", "") for k, d in (("regular_open", "09:00:00"), ("regular_close", "15:30:00")))
        df = df.filter(pl.col("bar_time").is_between(pl.lit(lo_t), pl.lit(hi_t)))
    n = df.height
    # foreign-incorporated issuers (code prefix 9) never return program-trade rows (0 of 19 symbol-days 11-07..12-07)
    if kind in PER: exp, lo = PER[kind][0] * sum(1 for s in plan if not (kind == "program_trade" and s.startswith("9"))), PER[kind][1]
    elif kind in FIX: exp, lo = FIX[kind]
    else:
        prev = sorted(x for x in glob.glob(f"{k}/dt=*.parquet") if x < f)[-5:]; exp = statistics.median([pq.read_metadata(x).num_rows for x in prev]) if prev else n; lo = 0.90
    extra = set()
    if kind == "security_status":
        from src.universe.status_policy import EXCLUSION_FLAG_SOURCES
        extra = status_excluded(pl.read_parquet(f, columns=[x for x in ("symbol", *EXCLUSION_FLAG_SOURCES.values()) if x in pq.read_schema(f).names]), plan, EXCLUSION_FLAG_SOURCES); exp += len(extra)
    if kind == "investor_estimate" and "observed_at_ns" in df.columns:  # rows are cumulative per poll (5 buckets x symbols at the last poll); total rows depend on the poll schedule, so judge the last poll only
        last = int(df["observed_at_ns"].max()); n = int((df["observed_at_ns"] >= last - 600 * 10**9).sum()); exp, lo = 5 * len(plan), 0.95
    if kind == "ranking" and "observed_at_ns" in df.columns:  # a gainers list on a broad down day returns < 30 names per poll (11-23: 21-29 rows, min change 0.0%); judge polls (2 lists x 390), not rows
        n = int(df["observed_at_ns"].n_unique()); exp, lo = FIX[kind][0] / 30, 0.96
    sd = int((df["session_date"].cast(pl.String) != D).sum()) if "session_date" in df.columns else 0
    nul = sum(int(df[x].null_count()) for x in df.columns); symd = len((set(df["symbol"].unique().to_list()) ^ plan) - extra) if kind in PER and PER[kind][1] == 1.0 else 0
    r = n / exp if exp else 0; ok = lo <= r <= (1.0 + 1e-9 if kind in FIX and FIX[kind][1] == 1.0 else 10) and not sd and not nul and not symd
    if kind == "news_title": ok = n > 0 and not sd and not nul  # article volume is set by the outside world; collection failures show up as failed/no_success jobs
    print(f"C5 {'PASS' if ok else 'FAIL'} kind={kind} rows={n} expected={exp:.0f} ratio={r:.3f} bad_date={sd} nulls={nul} symdiff={symd}" + (f" status_excluded={len(extra)}" if kind == "security_status" else ""))
# C5 ranking due coverage: recomputed from the job plan, independent of the runner's own accounting
rd_path = f"/app/data/l1/snapshot/ranking/dt={D}.parquet"
try:
    import pathlib
    from zoneinfo import ZoneInfo
    from src.core.config import SnapshotSettings
    from src.core.paths import DataPaths
    from src.core.session_anchors import resolve_session_anchors
    from src.marketdata.snapshot_plan import SnapshotJobKind, build_session_jobs, shift_snapshot_settings, uncovered_jobs
except ImportError:
    if session_day: print("C5 UNKNOWN kind=ranking_due reason=image_lacks_uncovered_jobs")
else:
    if session_day and os.path.exists(rd_path):  # a missing partition is already a FAIL in the loop above
        rd_day = dt.date.fromisoformat(D); kst = ZoneInfo("Asia/Seoul")
        rd_settings = shift_snapshot_settings(SnapshotSettings(), resolve_session_anchors(DataPaths(pathlib.Path("/app/data")).session_calendar_dir, rd_day))
        rd_jobs = [j for j in build_session_jobs(rd_settings, rd_day) if j.kind is SnapshotJobKind.RANKING]
        rd_ns = pl.read_parquet(rd_path, columns=["observed_at_ns"])["observed_at_ns"].unique().to_list()
        rd_obs = [(dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc) + dt.timedelta(microseconds=x // 1000)).astimezone(kst) for x in rd_ns]
        rd_miss = uncovered_jobs(rd_jobs, rd_obs)
        print(f"C5 {'FAIL' if rd_miss else 'PASS'} kind=ranking_due jobs={len(rd_jobs)} missing={len(rd_miss)} sample={','.join(j.due_at.strftime('%H:%M:%S') for j in rd_miss[:8]) or '-'}")
# Q5 snapshot content invariants (newest partitions)
def last(kind): return sorted(glob.glob(f"/app/data/l1/snapshot/{kind}/dt=*.parquet"))[-1]
def cnt(df, e): return int(df.select(e.sum()).item())
d = pl.read_parquet(last("news_title"), columns=["news_id", "title"]); d2 = d.height - d["news_id"].n_unique(); n2 = int(d["title"].null_count())
d = pl.read_parquet(last("program_trade"), columns=["net_qty", "buy_qty", "sell_qty"]); m3 = cnt(d, (c("net_qty") - (c("buy_qty") - c("sell_qty"))).abs() > 0)
print(f"Q5 {'PASS' if not (d2 or n2 or m3) else 'FAIL'} news_dup_id={d2} news_null_title={n2} program_net_mismatch={m3}")
# C7 daily bars and program-trade stores
# Only the two newest monthly files: they hold the last 6 dates and every row EOD can have rewritten (full-history scan peaked ~800 MB > 384m, OOM 2026-11-02).
bf = sorted(glob.glob("/app/data/bars/daily/*.parquet"))[-2:]; bd = pl.scan_parquet(bf).select("date", "symbol", "high", "low", "close")
b = bd.group_by("date").agg(pl.len().alias("n"), (c("high") < c("low")).sum().alias("hl"), (c("close") <= 0).sum().alias("c0")).sort("date").tail(6).collect()
p = pl.scan_parquet(sorted(glob.glob("/app/data/bars/program_trades/*.parquet"))[-2:]).group_by("date").len().sort("date").tail(6).collect()
nb = b["n"].to_list(); med = statistics.median(nb[:-1]); dup = bd.group_by(["date", "symbol"]).len().filter(c("len") > 1).select(pl.len()).collect().item()
print(f"C7 {'PASS' if abs(nb[-1] / med - 1) <= 0.005 and not b['hl'].sum() and not b['c0'].sum() and not dup else 'FAIL'} bars_latest={b['date'][-1]} n={nb[-1]} median={med} dup={dup} program_latest={p['date'][-1]} program_n={p['len'][-1]}")
EOF
)
nice -n 19 docker logs --since 16h krx-collector 2>&1 | grep -E 'level=CRITICAL|stage=(digest|program_trades_sync|program_trades_gap|snapshot_summary|snapshot_expired|snapshot_missed|snapshot_dq|snapshot_job)' | python3 -u -c "$PY"
statuses=("${PIPESTATUS[@]}")
result=0
if [ "${statuses[0]}" -ne 0 ]; then result="${statuses[0]}"
elif [ "${statuses[1]}" -gt 1 ]; then result="${statuses[1]}"
elif [ "${statuses[2]}" -ne 0 ]; then result="${statuses[2]}"
fi
echo "A4 INFO $(docker exec krx-collector cat /app/data/work/alert_ledger.json 2>/dev/null | python3 -c 'import json,sys; d=json.load(sys.stdin); print("ledger_day=%s sent_today=%s keys=%d cap_reached=%s" % (d["day"], d["sent_today"], len(d["keys"]), d["sent_today"] >= 20))' 2>/dev/null || echo ledger_unreadable)"
if [ "${PQRUN:-1}" = 1 ]; then
  pq_cmd=(nice -n 19 docker run --rm -i -m 384m --memory-swap 384m --network none -e D -e L0C -e POLARS_MAX_THREADS=2 -v "$HOME/krx-alpha/data:/app/data:ro" --entrypoint /app/.venv/bin/python ghcr.io/kthyeong/krx-collector:latest -u -c "$PQ")
  if [ -f "$HEAVY_IO" ]; then
    VPS_HEAVY_IO_WAIT_S="${VPS_HEAVY_IO_WAIT_S:-600}" bash "$HEAVY_IO" eod_probe_pq "${pq_cmd[@]}" 2>&1
  else
    "${pq_cmd[@]}" 2>&1
  fi
  rc=$?
  # C1: 75 = parquet step deferred (heavy-I/O lock busy); host rows above stand.
  [ "$rc" -eq 75 ] && echo "PQ SKIP(heavy_io_busy)"
  [ "$result" -eq 0 ] && result="$rc"
fi
exit "$result"
