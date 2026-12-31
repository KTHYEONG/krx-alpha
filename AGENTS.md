# Operating Manual: KRX-Alpha

> **Domain Identity:** KRX high-frequency tick (execution & 10-level order book) lossless ingestion pipeline & real-account shadow OMS engine.

## Goal
Priority when goals conflict: (1) no lost L0 ticks (2) no unintended live orders (3) causally valid research.

## Domain Boundaries
- **Lossless Ingestion & Append-Only:** Zero tick loss. Raw L0 market data must be written to append-only zstd journals before parsing.
- **Deploy Windows (KST, business days):** approve deploys 10:15~15:00 (default) or 15:50~18:10 (kca trading path); never 07:45~10:05, 15:10~15:45, or 18:20~21:50; late-open days not before 10:45. `krx-collector` is recreated by the 22:00 deferred timer, or at once by a deploy approved outside weekdays 08:10~22:00 (`src/orchestration/deploy_gate.py`; nightly jobs relaunch after a recreate, so avoid 05:00~05:30); project deploy gates must pass. Heavy maintenance stays outside 08:10~22:00 KST.
- **Clock Drift & Fail-Closed:** NTP clock drift must stay $\le 2.0s$. On drift violation, abort safely (Fail-Closed, `ClockUnsyncedError`). Paper mode sockets must never reach real broker gateways.
- **Production Containers:** Never run analysis via `docker exec` in live VPS containers (OOM sets `OOMKilled`); use a throwaway memory-limited `docker run` (`docs/vps-agent.md` §8).
- **Core Quant Invariants (details: `.agents/rules/domain.md`):** Point-in-time data only, no lookahead; historical universe including delisted names; results net of friction with capacity limits; no magic numbers (typed `Spec`/`Config`); ledgers conserve exactly (integer KRW/`Decimal`); on anomalies fail closed to `NO_TRADE`.

## Project Tools
- Before touching broker API code (TR ids, paths, fields, limits): query the official spec with `uv run --project ~/quant-ops api-manager-spec lookup <ls|kiwoom|kis|dbsec> <TR or path>`; narrative docs live in `~/quant-ops/docs/brokers/`; never copy broker docs into this repo
- Instruction budget: `uv run python tools/instruction_budget.py`; commit guard (once per clone): `git config core.hooksPath .githooks`

<!-- common:begin (source: ~/.agents/skills/templates/agents/common.md — edit there, then run sync.py --sync) -->
## Working Agreement
- **Goal first:** work from the goal and its done criteria and choose the method yourself. Follow an exact procedure only where this file, a rule, or a skill states one (irreversible or order-sensitive work).
- **Act on diagnostics:** run read-only queries and experiments under `scratch/` without asking. An open-ended bug or anomaly question never changes production code or commits.
- **Skills:** `probe`, `spec`, `implement`, `check`, `refactor`, `commit`, `land` live in `~/.agents/skills`. A slash invocation runs that skill only and halts for review; `/land` is the autonomy opt-in.
- **Done:** the Workflow Profile `verify` passes and the changed behavior was observed (test, run, or probe). State failures and skipped steps plainly.
- **Commits:** only through the `commit` skill.

## Common Safety
- Externalize settings and validate them at application boundaries; never hardcode or log secrets.
- Temporary files stay under `scratch/`; never commit them or raw caches.
- Preview exact targets before any `rm`.

## Rules & Language
- Each `.agents/rules/*.md` declares its scope in `paths:` frontmatter: read every matching rule before editing a file. Read `config-flags.md` before adding or changing any on/off switch.
- Converse and report in Korean (card keys stay English); write instructions, specs, code, and docstrings in English.
<!-- common:end -->

## Workflow Profile
- verify: `uv run python tools/verify.py`
- test_scoped: `uv run pytest {files}`
- spec_dir: `docs/specs` (untracked; archive finished specs to `docs/specs/_done/`)
- scratch_dir: `scratch/` (never commit)
- high_risk_paths: `src/data/**`, ingestion/journal writers, OMS and broker gateway code, clock/NTP guards, ledger/accounting code
- hard_stops: breaking the deploy-window, `krx-collector` recreate, or heavy-maintenance limits above; any order TR on live keys (`KIS_APP_KEY`); changes to append-only journal semantics; weakening `ClockUnsyncedError` fail-closed or paper/real socket separation
- commit_style: Korean `<type>: <summary <=50 chars>` + `- **Why:** <rationale>`; types feat/fix/refactor/chore/docs; no AI or co-author trailers; every commit via `/commit`
- report_language: Korean (card keys stay English)
- rules: `.agents/rules/*.md`
