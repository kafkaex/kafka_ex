---
name: reviews-via-fable
description: "Owner 2026-11-20 \"Pamiętaj, żeby pytać Fable\" — every review and every hard design consultation in the v1.3.0 stack runs on the Fable model"
metadata:
  node_type: memory
  type: feedback
  originSessionId: 13404ca7-5d74-4cc9-96f9-bceeb26df1c4
  modified: 2026-11-20T17:17:59.594Z
---

All code reviews (task, re-review, whole-branch) and consultations on hard design doubts go to a subagent with `model: "fable"`, not opus or sonnet. Implementers and mechanical work (rebases, Docker runs, description drafts) keep the cheaper tiers.

**Why:** on 2026-11-20 the owner said "Pamiętaj, żeby pytać Fable" after seeing that reviews had run on opus/sonnet. The process in [[rc-phase-supervisor-rules]] says "tdd → Fable review".

**How to apply:** every review dispatch sets `model: "fable"`. Before a ruling that changes semantics (for example D11 contracts or declared changes), ask a Fable agent for a second opinion first.
