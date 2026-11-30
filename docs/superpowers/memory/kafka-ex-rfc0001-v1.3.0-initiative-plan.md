---
name: kafka-ex-rfc0001-v1-3-0-initiative-plan
description: "RFC 0001 accepted; v1.3.0 initiative planned and written to the tracker (project kafkaex-non-blocking-client-rfc-0001-v1-3-0, tasks 1483–1502)"
metadata:
  node_type: memory
  type: project
  originSessionId: 1636688c-6306-4182-a532-a92e331a1103
  modified: 2026-11-15T20:45:55.608Z
---

**State on 2026-11-15:** RFC 0001 is accepted (the user said so), but the repo does not show it yet.
- PR 592 is still a draft, and the RFC header still says "Draft / v1.2.0".
- Local commit `1f96be0` is not pushed.
- Target release is **v1.3.0** (1.2.0 has shipped).

**Tracker project:** `kafkaex-non-blocking-client-rfc-0001-v1-3-0` (draft, id 77).
- **Epic A** `epic-a-new-process-topology-without-behaviour-change` (367), tasks 1483–1496 + 1503 (issue 445 tests, split from 1486 analysis) + 1504 (1.2.0 baseline, needs app name):
  - 1483 RFC update — captured; needs the owner to say who accepted the RFC and when
  - 1484 bench
  - 1485 CI annotations
  - 1486 issue 445
  - 1487 behaviour pins
  - 1488 PR 1
  - 1489 PR 2
  - 1490 test migration
  - 1491 PR 3
  - 1492 PR 4
  - 1493 PR 5
  - 1494 D11 transition fn
  - 1495 OTP 25
  - 1496 v1.2.x branch
- **Epic B** `epic-b-cutover-release-candidate-and-v1-3-0` (368), tasks 1497–1502:
  - 1497 PR 6 cutover
  - 1498 PR 7
  - 1499 release docs
  - 1500 rc.1 (owner)
  - 1501 observe rc.1 — captured; application and metric source still unknown
  - 1502 v1.3.0 (owner)
- Dependencies are set. Everything else is marked ready. No milestone is activated or authorized; that is the owner's job.

**Old project `kafkaex-release-1-2-0`:** I added a note saying it is superseded. My attempt to cancel tasks 487/488 was denied by the auto-mode classifier, so the owner cancels and closes it in the UI.

**Key decisions (one at a time with the user):**
- Tracker only; the initiative covers RFC 0001 only; two epics.
- `benchee` + `stream_data` approved.
- Test migration is its own PR and includes every stub site (PR 1 leaves tests untouched).
- CI retries are annotated, not disabled.
- D11 lands before the cutover.
- OTP floor 25.
- PR 3 stays one PR.
- **One rc only: `1.3.0-rc.1` after PR 7.** Diagnose any rc regression with `:serial`.
- 1.2.x fixes go out from a `v1.2.x` maintenance branch.

**Execution rule:** see [[rfc0001-one-task-per-merge]].

**Reviews done:** advisor task-by-task (A1–A9), plus three independent reviews (RFC, brod, librdkafka). Their findings are folded into the task specs. Scratchpad files (session-local): `rfc0001-tasks-draft.md` v3, `review-findings-*.md`.

See also [[kafka-ex-1-2-0-tracker-epic0]].

**2026-11-16 final advisor pass applied:**
- Review findings persisted as tracker knowledge pages 40 (RFC), 41 (brod), 42 (librdkafka).
- Added a close-initiator error rule: a client-initiated close gives `:timeout` to written siblings; a peer-initiated close keeps today's atom.
- PR 4 rate bounds are now measured at store level; caller-level bounds moved to PR 6.
- Epic A has a serial order.

**Open owner questions, one at a time:**
- (a) DECIDED 2026-11-16: no-PR tasks gate on owner acceptance of the tracker report;
- (b) DECIDED 2026-11-16: RFC stays on feat/release-1-2-0 (not master); implementation-driven RFC fixes go there as separate docs commits (push on OK);
- (c) DECIDED 2026-11-16: `v1.2.x` from 097e7d0 (master before initiative code); afterwards only bug fixes cherry-picked; features wait for 1.3.0. Epic A AUTHORIZED by owner 2026-11-16; first task = OTP 25 floor (1495).

- 2026-11-16: PR 564 (KIP-392 follower fetching, `:client_rack`) MERGED to master as `7409395` (merged by Argonus). RFC 0001 does not yet cover follower fetching — open owner question (preferred-replica routing in per-partition fetch connections, MetadataStore write from fetch response, hint lifetime vs `ClusterMetadata.merge_brokers`, leader fallback across two connections; pinning tests in task 1487). Next RFC task: 1486 (issue 445 analysis).
- 2026-11-16 owner decision (KIP-392 in RFC): hint lifetime stays as today (cleared by every metadata refresh); Java-style 5-min lease REJECTED. Research: scratchpad kip392-research.md (Java 4.4.0, librdkafka v2.16.0, brod 4.7.0 = no support). Tracker has no task for KIP-392 yet (1487 pins and 1491 routing miss it). Next owner question: fallback on a retryable replica error.
- 2026-11-16 owner decision (KIP-392 in RFC): replica transport error / :not_connected -> clear hint, go to leader within same budget (no attempt for :not_connected); improvement over today (tracker note 4458-ish).
- 2026-11-16: task 1505 (KIP-392 as RFC D27) DONE: commit 3b9320d pushed to feat/release-1-2-0 (also carried 1f96be0); tracker report 255 in review, awaits owner acceptance. Follow-up still open: update tasks 1487 (pins) and 1491 (PR 3 routing) for follower fetching. Next: explain issue 445 to owner, then task 1486.

**Current state and next step live only in [[START-HERE-v1.3.0-resume]]; the dated lines above are history.**
