---
paths:
  - "src/**"
  - "tests/**"
  - "docs/**"
---
# Comments & Documentation

> **Comment only the non-obvious "why" behind a contract or constraint; names and types carry the "what".**

- No paraphrase, procedural steps, spec text, or session/task metadata in comments or docstrings.
- Docstrings are 1-2 line caller contracts (inputs, returns, raised errors). Omit them on private helpers unless the algorithm is non-trivial.
- **Suppressions** (`noqa`, `type: ignore`, `pragma: no cover`): add one only for a code the gate actually reported, after trying to fix the code. No `type: ignore` in tests (the type gate ignores them). Put the reason on the same line, a few words.
- `docs/architecture/**` covers stable boundaries, data flows, and invariants; update in place. A code-vs-doc discrepancy is an issue to resolve; assume neither side is right.
