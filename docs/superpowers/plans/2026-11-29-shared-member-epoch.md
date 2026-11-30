# Shared Member Epoch Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A KIP-848 member's consumers read the member epoch from one shared `:atomics` the `ConsumerProtocolManager` writes, instead of the manager pushing it to each consumer with `GenConsumer.update_membership/3`.

**Architecture:** The manager creates one `:atomics` per member and writes it wherever it adopts an epoch. It passes the ref to each consumer as `:member_epoch_ref` alongside the integer `:member_epoch`. `GenConsumer` keeps `state.member_epoch` as "the epoch the last request was built with" and refreshes it from the ref at the two request build points (OffsetCommit, OffsetFetch). A `:stale_member_epoch` wait (startup OffsetFetch backoff, commit backoff) ends as soon as the shared epoch differs from the rejected one. The push (`start_push`, `push_done`, `abort_push`, per-entry `epoch`/`push_after`) goes away.

**Tech Stack:** Elixir, GenServer, `:atomics`, Mimic/MockClient.

**Spec:** architecture report candidate 11, option B (owner decision 2026-11-29); option C (commits in the manager) is recorded in `docs/superpowers/rc3-improvements.md` item 4. Lens: franz-go `groupMemberGen` (`atomic.Value`, read at commit build), Java `CommitRequestManager`, librdkafka `rkcg_generation_id`.

## Global Constraints

- One commit on `fix/pre-rc1`; plain push of verified work without asking (owner rule 2026-11-29).
- Standalone `GenConsumer` contract unchanged: `gen_consumer_membership_test.exs` and `gen_consumer_max_records_test.exs` pass unmodified (only additions).
- `:membership_update_timeout_ms` stays accepted by `ConsumerGroup` (deprecated, no effect); its option test untouched; CHANGELOG "Deprecated" + UPGRADING line.
- New public surface: `GenConsumer` option `:member_epoch_ref` (separate key; `:member_epoch` type and validation unchanged).
- Minimal comments; no multi-line `do:`; no test-only code in lib; no new modules.
- Verify: `mix test.unit --warnings-as-errors`, `bash scripts/check_teardown.sh`, `mix dialyzer`, `mix format --check-formatted`, and `mix test.kafka4` locally before the push.

---

### Task 1: GenConsumer reads the shared epoch

**Files:** `lib/kafka_ex/consumer/gen_consumer.ex`; test `test/kafka_ex/consumer/gen_consumer_membership_test.exs` (new describe block only).

- [ ] Failing tests (describe "a shared member epoch (`:member_epoch_ref`)"):
  1. every commit after the shared epoch moves carries the new epoch, without a call to the consumer;
  2. a startup OffsetFetch rejected with `:stale_member_epoch` is retried as soon as the shared epoch moves (with `:load_offsets_retry_backoff_ms` 10_000);
  3. a commit wait after `:stale_member_epoch` ends as soon as the shared epoch moves (with `commit_interval` 60_000).
- [ ] Implement: state field `member_epoch_ref`; init takes it from opts; `current_epoch/1` refreshes `member_epoch` at `commit_membership_opts` / `fetch_membership_opts` build points (thread the refreshed state); `epoch_moved?/1`; the startup wait re-arms at most every 100 ms while a ref is set and retries when the epoch moved; `handle_commit/2` backoff ends when the epoch moved.
- [ ] Run the membership and max_records tests: all pass.

### Task 2: The manager writes the shared epoch and stops pushing

**Files:** `lib/kafka_ex/consumer/consumer_group/consumer_protocol_manager.ex`; test `test/kafka_ex/consumer/consumer_group/consumer_protocol_manager_test.exs`.

- [ ] Failing test: an epoch bump without an assignment change moves the shared epoch every running consumer reads, and no consumer is called (replaces "an epoch bump without an assignment change only pushes the epoch"); "kept partitions keep running and get the new epoch" asserts the shared epoch instead of a membership call.
- [ ] Implement: `epoch_ref` in state (created in `init`), one private setter used at the four epoch assignments (init, `heartbeat_ok`, `rejoin`, `inflight_reply`); `start_membership/1` adds `member_epoch_ref`; delete `:push`, `start_push`, `push_done`, `pushed`, `abort_push` and its call sites, the `:push` arm of the `:DOWN` guard and `async_finished/3`, `assign_or_push` push clause and `stale_epoch_keys` (reconciliation completes once revoke and assign are done), entry `epoch`/`push_after`, `op.epoch`, `start.epoch`, the epoch argument of `apply_start`/`running_entry`, `readopt` fallback, `membership_update_timeout_ms` default (option still accepted).
- [ ] Delete push-only tests ("an epoch push stuck behind a long fetch…" ×2, "a failed epoch push is retried only after…") and the fake consumer's `update_membership` handlers.
- [ ] Find or add the test that a revoked partition's consumer is stopped and a re-assigned one starts fresh with OffsetFetch (franz-go rewind case, KIP-1251).

### Task 3: Docs

- [ ] `GenConsumer` moduledoc (KIP-848 membership, commit failure handling, `update_membership/3` as the standalone path), `ConsumerProtocolManager` moduledoc, `ConsumerGroup` option doc (`:membership_update_timeout_ms` deprecated, no effect), CHANGELOG (Changed + Deprecated), UPGRADING.
- [ ] Full verification, commit `refactor(consumer): a KIP-848 member's consumers read one shared member epoch`, Fable review, simplification, `mix test.kafka4`, push.

## Review Focus

- Revocation: consumers of partitions being revoked read the newest epoch at once (before: kept the old one). Safe only if the broker bumps the epoch after the member released those partitions.
- Fencing/rejoin: the shared epoch is 0 between fence and rejoin; a consumer still stopping commits with it.
- Startup wait wake-up without a message.
