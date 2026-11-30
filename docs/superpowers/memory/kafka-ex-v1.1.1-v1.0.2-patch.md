---
name: kafka-ex-v1-1-1-v1-0-2-patch
description: "v1.1.1/v1.0.2 patch cycle — metadata storm+liveness fix, CI green, OOM-2 stall fix, full regression audit"
metadata: 
  node_type: memory
  type: project
  originSessionId: 02e10233-acf5-4f8e-96b9-c999db2e0e4b
  modified: 2026-07-27T09:18:21.782Z
---

Patch release cycle for the **pay-runs metadata storm** incident (deleted topic
`production.legal-entities.commands`, 2026-07-23). Two release lines, both cut clean:
`release/v1.1.1` (from master==v1.1.0) and `release/v1.0.2` (from tag v1.0.1).

**Branch state (as of 2026-07-27):**
- `release/v1.1.1` — pushed through `253b731` (narrowing test hermetic fix). Then **committed locally but NOT pushed**: `b06c579` (OOM-2 stall fix) + `14ab264` (CHANGELOG). PR **#588** (release/v1.1.1 → master) CI is **fully green** on `253b731` (0 failures; the pushed OOM-2 commits will need a re-check once pushed).
- `release/v1.0.2` — **all local, never pushed**: `c965ee0` (align tests to port-threading), `11238f1` (OOM-2 fix), `17513c6` (CHANGELOG). Byte-identical to v1.1.1 modulo `sync_timeout`↔`request_timeout` naming.
- Maintainer (Àbéjídé) landed the missing-test CI fix himself as **#589** (`1653caf`, port-threading style — cleaner than my original process-dictionary approach; I matched his style everywhere after).

**CI fix that was the storm-fix's own bug:** the two Mimic metadata unit tests hand-built a V0 metadata response hard-coding broker port `9092`; `merge_brokers/2` needs host+port match to keep the stubbed socket, so a mismatch made the client dial a real `localhost:9092` → `:econnrefused` on cluster-less CI. Fixed by advertising the setup socket's own ephemeral port. Passes locally on Elixir 1.19 but CI runs 1.14/1.16/1.18. **credo crashes on Elixir 1.19 locally** (Protocol.UndefinedError in DuplicatedCode) — environmental, CI runs it on 1.18.

**OOM-2 fix (shipped in this patch):** a deleted-but-tracked topic re-ran the full
`retrieve_metadata` retry ladder (3× `:timer.sleep(300)` ≈600ms) inside the client
GenServer every ~30s refresh — HOL-blocking that client. Fix in `parse_metadata_response`:
`newly_missing = Enum.reject(missing, &MapSet.member?(state.metadata_missing, &1))`; only
sleep-retry when `newly_missing != []`. Test counts `send_sync_request` invocations (3 on
first miss, 1 when known-missing) — deterministic, no timing.

**Full v1.0.0→v1.1.1 regression audit (2026-07-27)** — 3 parallel opus agents (OOM / event-loss /
race), all claims hand-verified. Findings + fix-mapping live in Obsidian `[[Release v1.2.0]]`
Observations. Headline residuals deferred to 1.2.0: **OOM-1** (`tracked_topics` MapSet never
pruned — leaks only under topic-name churn; `State.remove_topics/2` has zero callers), **RC-1/3**
(shared-Client HOL blocking couples brokers → group-wide rebalance; the [[kafka-ex-nonblocking-manager-followup]] target), **RC-2** (stale `:rejoin_required` at mailbox head, cheap one-line guard). Event-loss axis: no silent loss; `auto_offset_reset` `:none`→`:latest` is documented/intentional.

**Pending:** push OOM-2 commits (needs explicit user OK per [[no-pr-without-explicit-ok]]); publish
flow = GitHub UI tag+release then `mix hex.publish` from tag (1.1.1 first, then 1.0.2); propagate
release/v1.1.1 → master → feat/release-1-2-0.

See [[kafka-ex-v1.1.0-release-review]], [[kafka-ex-architecture-backlog]], [[kafka-ex-nonblocking-manager-followup]].
