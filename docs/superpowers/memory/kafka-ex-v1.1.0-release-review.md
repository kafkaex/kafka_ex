---
name: kafka-ex-v1-1-0-release-review
description: v1.1.0 final release review (holistic + per-file agents) outcome — 7 fix PRs
metadata: 
  node_type: memory
  type: project
  originSessionId: 0bd190d6-0f68-4826-adad-4c39e2f7d150
---

Final code+docs review of the KafkaEx v1.1.0 delta (`v1.0.1`=1bb04ae .. `origin/master`)
run 2026-07-14 via a Workflow: 1 holistic Opus agent + 38 per-file Sonnet agents + synthesis.
Verdict was "4 blockers" — I verified each before acting.

**Verified + fixed (7 fix PRs, each off master, all green locally 3086/0):**
- #578 `list_groups` — `GenServer.call` had no timeout (5s default vs ~45s client work) → crash on slow broker; added `generic_call_budget/0` + normalize node error. (was blocker)
- #579 retry whitelist — `consumer_group_recoverable?` omitted `:request_timed_out`/`:parse_error` (transient elsewhere) → member terminated instead of rejoin; delegate to `transient_error?/1`.
- #580 scope send-once — the client transport-timeout send-once fired for EVERY request incl. Fetch (was retried ×3), killing consumers on one blip; gated on `coordinator_request?/1` so data-plane retries again, produce stays non-retryable.
- #581 GenConsumer `owns_client` — `terminate/2` stopped a caller-supplied shared `:client`, breaking sibling partition consumers; track ownership.
- #582 docs — README `group_instance_id: node()` fallback (fences on unclustered BEAM), config/request_context/UPGRADING accuracy (jitter attribution, heartbeat `×3+5s`).
- #583 minor correctness — reject whitespace-padded `group_instance_id`; validate `crash_rejoin_max_restarts` at init; unwrap heartbeat exit wrapper regardless of inner shape.
- #584 docs — flag `Assignment.assignable_partitions` `:timer.sleep` as a Manager-blocking hazard.

**Release finalization:** all fix PRs #578–#587 MERGED (incl. #586 stream fix, #585/#587 comment
cleanups). Bump **#576** rebased onto master + CHANGELOG finalized (`## 1.1.0 (2026-07-16)`,
ListGroups entry added, heartbeat bullet fixed) + `@version "1.1.0"`; force-pushed, awaiting merge =
the v1.1.0 cut. Last review green (compile/format/test.unit 3090/0). Tag `v1.1.0` + `mix hex.publish`
are the maintainer's steps. **Obsidian consolidated:** all shipped work is now in the single
`Release v1.1.0` node (former Improvement 20 + the stream Issue note folded in and deleted, refs
relinked, zero orphans); v1.2.0 backlog stays in `Release v1.2.0` (Improvement 22/05/21).

**Deferred (by user decision):**
- ~~**#1 stream auto-commit offset loss**~~ — user pulled it INTO v1.1.0. Fixed in **PR #586**
  (`fix/stream-offset-commit`) via full research→spec→/grill-me→plan cycle. Design:
  deferred-by-one-batch commit (thread `{fetch_offset, pending_commit}`; commit a batch only once
  proven fully delivered; truncated `Enum.take` re-delivers last batch = at-least-once). Merges
  BEFORE #576.
- **Improvement-22-class majors** (Manager shutdown budget, `@manager_query_timeout`, assignment sleep) → mitigated with docs; full non-blocking-Manager refactor is v1.2.0.
- Marginal nits (O(n²) in assignment, typespecs, `Keyword.pop`/precedence dedup, re-query-only-missing, dead `need_commit?` clause) — optional cleanup PR.

Also see [[kafka-ex-consumer-group-resilience]] and [[kafka-ex-architecture-backlog]].
