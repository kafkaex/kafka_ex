---
name: kafka-ex-nonblocking-manager-followup
description: Follow-up — make ConsumerGroup.Manager non-blocking (join/sync off-callback); surfaced by the OTP review of the v1.1.0 timeout fix
metadata: 
  node_type: memory
  type: project
  originSessionId: 0bd190d6-0f68-4826-adad-4c39e2f7d150
---

Follow-up from the 3-round code review of the KafkaEx v1.1.0 consumer-group
timeout fix (branch `fix/consumer-group-join-timeout-p0`). The OTP-lens review
flagged (I1) that `ConsumerGroup.Manager` performs JoinGroup/SyncGroup
**synchronously inside its callback**, so with the new, correct broker-held
deadlines it can be unresponsive for up to ~`rebalance_timeout + 5s` (~95s at
defaults) during a real rebalance. Consequences: introspection calls
(`ConsumerGroup.generation_id/1` etc.) and graceful shutdown/`LeaveGroup` are
affected.

**Decided (2026-07-11):** ship v1.1.0 with **minimal hardening only** — bump the
introspection-call default timeout to 30s and the Manager child `shutdown:` to
25s, and document the caveat in UPGRADING. The proper fix — run join/sync in a
**monitored Task** so the Manager stays responsive (handles EXIT/shutdown, cancels
in-flight join) — is deferred to its own PR. It relates to the backlog items
[[kafka-ex-architecture-backlog]] "Improvement 05 (Consumer Group Membership FSM)"
and "Improvement 02 (Data-Driven Client Dispatch)".

**Mirrored to Obsidian (2026-07-11):** created `Improvement 22 - Non-blocking Manager
(join-sync off-callback)` (🟣 research) and indexed it under the new
`Release v1.2.0` note (retargeted from v1.1.0 — this is deferred to the v1.2.0 cut).
Both link `Improvement 20` (the timeout fix) and `Improvement 05` (membership FSM),
which it pairs with. Also see [[kafka-ex-consumer-group-resilience]].
