---
paths:
  - "src/research/**"
  - "private/**"
  - "sealed/**"
  - "tools/sealed.py"
---
# Strategy Confidentiality

> **This repository is public and its history is permanent: a strategy that is pushed once in plaintext is lost.**

- **Private (`private/`, git-ignored):** every new idea from its first line, signal definitions and combinations, chosen parameters, trained models, tests and notes that reveal them, and results of accepted strategies.
- **Public (`src/`, `tests/`, `README.md`):** data handling, backtest mechanics, cost and fill models, validation gates, textbook baselines, and ideas the owner has decided to reject and publish.
- Moving anything from `private/` to a tracked path is the owner's decision; never do it on your own.
- Public code reaches a strategy only through `load_strategy` in `src/research/strategy.py`. Never name a private signal, parameter, or result in tracked code, config, commit messages, logs, PR text, or CI output.
- After changing `private/`, run `python3 -I tools/sealed.py seal` and commit `sealed/research.age`. Never print, copy, or commit the key.
- The Docker image is public too: it must never contain `private/`. A server that runs a strategy mounts the opened directory read-only.
