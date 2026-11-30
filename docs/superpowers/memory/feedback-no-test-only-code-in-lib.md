---
name: feedback-no-test-only-code-in-lib
description: Owner 2026-11-24 — NEVER write code in lib that exists only for tests (options, hooks, @doc false public fns, injected params, validation of test knobs)
metadata:
  type: feedback
---

Owner, hard rule: "NIGDY nie piszemy kodu TYLKO dla testów w lib, rozumiesz? NIGDY." Said when I proposed keeping undocumented `:connection`/`:store` client options as test hooks.

**Why:** test-only code in lib is maintenance cost and API surface nobody uses; it was a recurring source of bloat in v1.3.0 (test-only `@doc false` publics like `MetadataStore.prune/2`, `ReconnectBackoff.delay/1`, `Retry.backoff_delay_jittered/4` with injected draw, `seed`/`gate_limit` knobs).

**How to apply:** lib contains only what production uses. If tests need a different value, make it an application setting: default in config.exs, other value in config/test.exs (owner's explicit pattern). Tests adapt to lib (test through the public interface, use real timing or test support modules in `test/support`), never the reverse. Put this in every agent brief; reject any review fix that adds a lib hook for a test. Related: [[lessons-v1.3.0-summary]], [[feedback-simplicity-over-layers]].
