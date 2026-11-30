---
name: review-round-limit
description: "Cap review loops — max 2 Fable rounds per phase (review + one re-review); task reviews max 5 rounds; leftovers are ruled, not looped"
metadata:
  node_type: memory
  type: feedback
  originSessionId: 13404ca7-5d74-4cc9-96f9-bceeb26df1c4
  modified: 2026-11-16T19:10:54.330Z
---

Owner (2026-11-16, during the v1.3.0 benchmark harness, task 1484): "pamiętaj o limicie rund review".

**Why:** review → fix → re-review loops kept growing the work past the time estimate (harness went from 5–8 h to ~11 h); the owner wants loops bounded.

**How to apply:**
- Fable phase review: at most 2 rounds per phase (full review + one scoped re-review). No third round. (The number 2 is MY interpretation — the owner only said "remember the limit"; not yet confirmed.)
- After round 2: minor findings go to the SDD ledger / final review; important ones I rule on myself and list for the owner as open items.
- Per-task reviews: SDD fix-loop cap of 5 rounds still applies.
- State the current round count when reporting review results.

Related: [[START-HERE-v1.3.0-resume]], [[role-senior-kafka-engineer-v1.3.0]].
