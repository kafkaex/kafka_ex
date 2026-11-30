---
name: kafka-ex-kip848-stack-review
description: "Review of bjhaid's stacked KIP-848 PRs (610→611→612) and how they fit RFC 0001; findings delivered one by one"
metadata:
  node_type: memory
  type: project
  originSessionId: 1636688c-6306-4182-a532-a92e331a1103
  modified: 2026-11-07T16:01:00.306Z
---

2026-11-07: user asked for a full review (chose the 4–6 h option) of Àbéjídé Àyodélé's (bjhaid) three
stacked drafts: 610 per-partition GenConsumer control, 611 ConsumerProtocolManager (KIP-848 member
state machine), 612 `group_protocol` option + SyncGroup null user_data shim. User wants to start
RFC 0001 implementation this week.

Verdict: no correctness bug found that can be shown with a concrete scenario. Locally on the top of
the stack: unit 3589/0 failures, kafka4 (4.4.0) 32/0, KIP-848 chaos 3/0. CI ran only on 610
(611 and 612 target branches, not master).

Main RFC-fit points:
- **R1:** the stack adds `RequestContext.send_once?` and `rediscover_coordinator?` in
  `handle_request_with_retry`. This conflicts with RFC D15, where `:not_connected` parks in
  `:awaiting_connection`; for a coordinator request, forgetting the coordinator and re-discovering it
  is better. It also collides with RFC PR 2 in `client.ex`.
- **R4:** the PR's known limitation (consumer starts serialize because each consumer starts its own
  client) is not fixed by the RFC. The RFC does make a shared client for the group safe, which is the
  real fix.
- **Kafka 4.4 detail:** OffsetCommit accepts an older epoch per partition (KIP-1251), so a lagging
  `update_membership` push does not break commits on 4.4.

Full notes: scratchpad `kip848-review-findings.md` (session 1636688c). They cover
[[kafka-ex-1-2-0-tracker-epic0]] and RFC D8/D15.

**2026-11-08 — the user has consent from the author to push fixes to the PRs.** The workflow is: go
through one PR at a time, collect the fixes the user accepts into a group, implement them, then push
after an explicit OK. PR 610 is done:
- **Pushed** `27de482..dd9a799` to `feat/kip848-partition-supervision`:
  - `0364695` moves the partition index from the supervisor's process dictionary to a protected ETS
    table;
  - `dd9a799` adds `%State{} =` in `update_membership`, which fixes an Elixir 1.19
    `--warnings-as-errors` type warning (CI only runs up to 1.18).
- **Skipped by the user:** a warning when a skipped `:sync_commit` fails with `:stale_member_epoch`,
  and the doc sentence about `stop_partitions` with a shared `:client`.
- **Still to do:** rebase 611 and 612 onto the new 610 (force-push needs an OK), then review PRs 611
  and 612. RFC point R1 is still open.
- Worktree: `scratchpad/kip848-610`, branch `review/kip848-partition-supervision`.
- 2026-11-08: the author squash-merged 610 to master as `a53428e`. Its tree is identical to our
  `dd9a799`, so both of our fixes went in. 611 was retargeted to master.
- 611 rebased onto master with `--onto origin/master 27de482`, a clean rebase of 12 commits. The
  result was force-pushed with a lease to `feat/kip848-consumer-protocol-manager`:
  `d3b544b...f6c60c9`.
- Tests on the rebased 611: unit 3541/0 failures, kafka4 27/0, chaos 3/0.
- Open discussion point: the 611 manager has about 12 Elixir 1.19 type warnings, which fail
  `--warnings-as-errors` on 1.19.
- 612 still sits on the old 611 and will need a rebase.
- Worktree for 611: `scratchpad/kip848-611`.
- 2026-11-08: two fixes pushed to 611 (fast-forward `f6c60c9..04e78c6`):
  - `ec522df` adds `%State{}` matches in the manager for Elixir 1.19;
  - `04e78c6` is option B, chosen by the user: a consumer that exits with `:normal` or
    `{:shutdown, _}` now logs an error and emits `[:kafka_ex, :consumer, :partition_stopped]`.
    Exactly `:shutdown` (a group stop) only logs at info.
- Unit tests: 3544, 0 failures.
- Still to do: discuss how 611 fits the RFC (R1 coordinator re-discovery vs D15, R2 ordering, R4
  shared client), then rebase 612 onto the new 611 and review it.
- Reply to the user in Polish. They complained when I slipped into English.
- 2026-11-08: CI on 611 (`04e78c6`) is fully green. The 2 earlier failures were an HTTP 504 while
  the `lz4b` build downloaded the LZ4 source; reran with `gh run rerun --failed`.
- 612 rebased with `--onto origin/feat/kip848-consumer-protocol-manager d3b544b`, a clean rebase of
  7 commits, then force-pushed with a lease: `3287c07...059d5f7`.
- Tests on the rebased 612: 1.19 strict compile clean, unit 3592/0, kafka4 32/0, chaos 3/0.
- Next: discuss 612's own points:
  - SyncGroup shim: upstream it to Kayrock, and add a guard test that the shim covers
    `max_supported_version(:sync_group)`;
  - `check_broker_support` probes a random broker.
  Then the RFC-fit points (R1, R2, R4).
- Worktree for 612: `scratchpad/kip848-612`.
- 2026-11-08 11:49 UTC: the author squash-merged 611 as `b81d30d`. Its tree is identical to our
  `04e78c6`. The 611 branch was deleted, so GitHub retargeted 612 to master.
- 612 re-rebased with `--onto origin/master 04e78c6` and force-pushed with a lease:
  `059d5f7...337d7d6`. The tree is identical to the tested `059d5f7`.
- PR 612 now has 7 commits, base master, still a draft. Its CI runs now because the base is master.
- 2026-11-08: pushed the 612 guard test (`337d7d6..69c18ef`). It checks that every SyncGroup
  version up to `max_supported_version(:sync_group)` routes to the null-safe deserializer. Skipped
  by the user: probing the coordinator instead of a random broker in `check_broker_support`.
- Remaining work: the RFC-fit discussion (R1 coordinator re-discovery vs D15, R2 ordering, R4
  shared client) and possibly upstreaming the `user_data` fix to Kayrock.
- 2026-11-08: R1 applied to RFC locally (uncommitted): per-request send-once set incl. :parse_error; rediscover_coordinator? flag -> store forgets coordinator, :not_connected parks in :awaiting_coordinator; PR-plan row 2 lists maybe_drop_coordinator/3. Next: R4, then R2.
- 2026-11-08: R4 applied to RFC D2 Risk (serial start time; shared :client = follow-up after D1, task not yet created). Next: R2.
- 2026-11-09: R2 applied to RFC Declared change 1 (shutdown relies on D8 + coordinator conn FIFO; front checks caller alive before dispatching a woken parked entry; cutover PR rewrites 2 manager comments). Next: minor notes 1-4, then R3/R5.
- 2026-11-09: master now has v1.2.0 released (tag v1.2.0, #613 merged by Argonus) incl. 610-612. KIP-1251 first in Kafka 4.3.0. Opened PR 614 (branch ci/kafka4-pre-kip1251-broker, commit b287fe3): kafka4 job matrix 4.4.0 + 4.2.2 (local 32/0 on 4.2.2, but 0 STALE_MEMBER_EPOCH -> stale-commit path still untested; follow-up test 1-2h). Scratchpad (findings file + worktrees) was wiped by /tmp cleanup. Still open: Kayrock upstream of nullable user_data (drop shim), follow-up tasks (shared :client for group consumers; stale-epoch test), RFC edits R1/R2/R4 uncommitted on feat/release-1-2-0.
- 2026-11-10: Kayrock PR 66 (kafkaex/kayrock, branch fix/member-assignment-null-user-data, commit db5c3f4): MemberAssignment user_data via :nullable_bytes, nil -> "", + 3 tests, version bump 1.1.1 + CHANGELOG. Local clone ~/Desktop/Projects/kayrock. After Kayrock 1.1.1 ships: KafkaEx PR bumping ~> 1.1.1 must drop the SyncGroup shim (6 tests assert Kayrock raises and will fail).
