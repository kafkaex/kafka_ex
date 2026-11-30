---
name: rc-phase-supervisor-rules
description: 2026-11-17 owner rules for the rest of the v1.3.0 rc phase — I only supervise; every PR max 10 commits; loop tdd → Fable review → receiving → code-simplification; max 3 review runs; prepare all phase PRs (stacked)
metadata:
  node_type: memory
  type: feedback
  originSessionId: 13404ca7-5d74-4cc9-96f9-bceeb26df1c4
  modified: 2026-11-17T19:09:43.220Z
---

Owner, 2026-11-17 (after PR 1a was ready): "Tak, kontynuuj pracę aż będzie miał gotowe PR dla całej fazy dla rc. Pamiętaj, ty tylko nadzorujesz pracę i piszesz reguły zgodne z /v130. /superpowers-writing-plans; dla każdego implementera dajesz reguły z /v130; każdy PR to max 10 commitów; implementacja idzie w pętli /tdd → /superpowers-requesting-code-review & /superpowers-receiving-code-review → /code-simplification; max 3 runy review."

**Why:** the owner wants the whole rc phase prepared as reviewable PRs without waiting on merges in between, with bounded review loops and small PRs.

**How to apply:**
- I am the supervisor: I write plans (/superpowers-writing-plans) and per-implementer rules; subagents implement. I do not write production code myself.
- Every implementer brief carries the /v130 role rules (role-senior-kafka-engineer-v1.3.0): /tdd red→green→refactor, no behaviour change unless the task says so, minimal comments, no merge/push, Polish to owner, never commit docs/ or .superpowers/.
- Every PR: at most 10 commits (rewrite history into reviewable commits before push if needed; each commit compiles and passes its tests).
- Per PR loop: /tdd implementation → Fable review via /superpowers-requesting-code-review → /superpowers-receiving-code-review → /code-simplification. At most 3 review runs per PR (overrides the earlier 2-rounds-per-phase reading in [[review-round-limit]] for this phase).
- Overrides "one task per merge" ([[rfc0001-one-task-per-merge]]) for this phase: next PR is prepared on a branch stacked on the previous PR's branch, without waiting for merge. Still never merge; push/PR creation still needs the owner's OK per global rule (confirm at push time unless the owner says the blanket covers it).
- Global >1h rule still applies: present the phase estimate and options before diving in.

Related: [[START-HERE-v1.3.0-resume]], [[role-senior-kafka-engineer-v1.3.0]].

Owner, 2026-11-17 evening: "W PR 1a padły testy. Popraw kiedy skończysz wszystko, i będą wystawione PR'y. Jutro rano chcę je przejrzeć, zmergować i przejść dalej. Mamy deadline na rc do końca tygodnia."
- Read as: the owner expects the block's PRs to be opened (pushed + PR created, stacked) by the morning of 2026-11-18 — that is the push/PR authorization for this block; still never merge.
- PR 622 CI: red was a known flake + a consumer_group job timeout caused by a cold dependency cache; re-run requested; re-check and fix at the end if still red.
- Deadline: rc by end of week (2026-11-22).
