---
name: feedback-no-keyword-if-else
description: Owner dislikes keyword-form if/else spread over lines in Elixir; write block if/do/else/end
metadata:
  type: feedback
---

Do not write any Elixir keyword form (`do:` / `else:`) that wraps onto a second line — function heads (`def f(x),\n    do: ...`), `if`, `unless`, etc. Use the block form instead. A keyword form that fits on ONE line is fine.

**Why:** owner, reviewing PR 633 on 2026-11-23: "Nie cierpię takiego kodu." Answer to the scope question: one-line keyword forms are fine; any keyword form wrapped to a second line is rewritten as a block.
**How to apply:** in any new or edited Elixir code in kafka_ex; formatter does not enforce it, so check by eye.
