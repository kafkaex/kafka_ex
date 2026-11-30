---
name: feedback-simplicity-over-layers
description: Owner 2026-11-24 — my rc1 strategy grew code without need (front re-implemented waiting already done by Connection/Store); simplest design first, reuse what exists
metadata:
  type: feedback
---

Owner verdict on the v1.3.0 front work: "Twoja strategia rozrosła kod bez większej potrzeby, dodała masę linii i utrudniła maintenance." The single-process event-driven front (RFC D11) re-implemented the waiting/waking that ConnectionStateMachine.await and MetadataStore.refresh already do, adding phase/seq/token/epoch guards and ~1000 lines of test model.

**Why:** owner pays for maintenance; lines and protocols are cost, not progress. Also: I inflated an edge case (remote-node callers) into a design topic — owner: "po co komplikujesz".

**How to apply:** before adding a module/process/protocol, ask whether an existing blocking call or process already does it; prefer sequential code in an existing process over a new state machine; give edge cases a one-line answer, not a design. Pair with [[feedback-size-budget-for-agents]].
