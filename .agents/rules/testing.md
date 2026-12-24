---
paths:
  - "tests/**"
  - "tools/**"
---
# Testing Directives

> **Verify observable contracts and invariants, not internals; keep tests fast, deterministic, and hermetic.**

- **Observable Behavior:** assert returns, state changes, errors, and conservation laws, not private helpers or mock call counts. Never mock internal domain calculations; mock only external boundaries.
- **Causal Invariance:** prove calculations never touch future or unreleased data.
- **Hermetic Environment Invariant:** no live shell credentials, ambient tokens, or production env vars; declare isolated fixtures.
- **Process-Isolated Temp Workspaces:** never wipe shared temp directories; each runner gets its own workspace.
- **Small & Fast:** minimal synthetic inputs; heavy end-to-end or multi-year runs are tagged and excluded from the default run.
- **Diff-Coverage:** cover new production logic and critical boundaries; prune dead defensive branches instead of writing vacuous tests.
- **Test Integrity:** never weaken assertions, delete valid tests, or skip failing checks to pass; fix the root cause.
- If tests pass alone but fail under coverage, suspect tracer overhead, timeouts, or fork interference first.
