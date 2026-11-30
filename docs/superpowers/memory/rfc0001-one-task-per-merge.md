---
name: rfc0001-one-task-per-merge
description: "RFC 0001 initiative execution rule — one task at a time; next task only after the user merges, then refresh master"
metadata:
  node_type: memory
  type: feedback
  originSessionId: 1636688c-6306-4182-a532-a92e331a1103
  modified: 2026-11-15T23:14:08.567Z
---

For the RFC 0001 / v1.3.0 initiative, work strictly one tracker task at a time. After finishing a task
(PR opened only with explicit OK), STOP and wait. Only when the user says they merged it: `git fetch`,
refresh `master`, branch the next task from fresh `origin/master`, and take exactly the next task.

**Why:** the refactor is large; the user wants to understand and control each step (stated 2026-11-15:
"masz prawo iść tylko zadanie po zadaniu. Dopiero kiedy dam merge, ty robisz refresh maina, i bierzesz
kolejne zadanie").

Tasks with no PR (analysis report, branch push, RFC edit on its own branch, owner releases): the gate
is the user's acceptance of the task report in the tracker (decided 2026-11-16).

**How to apply:** never start two tasks in parallel, never start the next before the user's merge
message (or tracker acceptance for no-PR tasks), never merge yourself ([[no-pr-without-explicit-ok]]). Plan lives in the tracker project
`kafkaex-non-blocking-client-rfc-0001-v1-3-0`; see [[kafka-ex-rfc0001-v1-3-0-initiative-plan]].

**Status 2026-11-25:** the PR 3→7 stack was abandoned; rc.1 = master + ONE rewrite PR (owner, tracker note 4668). See [[START-HERE-v1.3.0-resume]].
