---
paths:
  - "src/**"
---
# Logging & Diagnostics

> **Logs are concise and machine-parsable; never truncate precision, suppress tracebacks, log secrets, or delete evidence unilaterally.**

- **Strict Credential Redaction:** never log API keys, secret keys, tokens, certificates, webhook secrets, or account identifiers.
- **Category tag**, exactly one per operational event, as `logger.info("[<CATEGORY>] <event>")`; legacy untagged lines change only when touched:
  `[SYS]` infra/config/connections · `[DATA]` ingestion/validation · `[ALGO]` signals/features/scoring · `[PORTFOLIO]` allocation/NAV · `[RISK]` exposure/limits/kill-switches · `[EXEC]` broker calls/orders/fills
- **Precision:** keep full precision for fees, funding rates, tolerances, and weights; keep full tracebacks and error payloads at `ERROR`/`CRITICAL`.
- **Correlation:** include session, order, symbol, or stage IDs where concurrency makes attribution ambiguous.
- **Volume:** log summaries (count, shape, nulls, head/tail), never whole frames or depth; high-frequency streams go to dedicated diagnostic sinks. `INFO` is about one line per phase.
- Never delete logs or evidence needed for an open investigation.
