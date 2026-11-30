---
name: kafka-ex-acks-review-1-2-0-backlog
description: Two 1.2.0 items deferred from the PR 590/591 (acks + consumer-resilience) review
metadata: 
  node_type: memory
  type: project
  originSessionId: 2c3d98a0-f7ea-46f3-a7f7-7f1bad5590ef
  modified: 2026-09-07T09:49:32.969Z
---

From the review of the acks-propagation / consumer-resilience PRs (590 → 1.1.2, 591 → 1.0.3),
two findings were explicitly deferred to 1.2.0 (user decision, 2026-09-07):

1. **Fetch double retry budget / head-of-line blocking on the shared client.** A leaderless or
   genuinely-dead partition now yields `:leader_not_available`, which `data_plane_retryable?`
   accepts, so `KafkaExAPI.fetch` burns up to `@retry_count` (3) synchronous metadata refreshes
   inside the shared `KafkaEx.Client` GenServer *before* the consumer's own fetch backoff even
   starts. With multiple consumers on one client, each doomed fetch monopolizes the client for its
   full inner retry ladder (`~3 × request_timeout`), blocking healthy partitions head-of-line.
   Fix direction: let the fetch path see `:leader_not_available` fast — skip the client's inner
   retry for this class on fetch — so the consumer pays one backoff budget, not two. Ties into the
   client-process-split RFC [[kafka-ex-1.2.0-rfc-decisions]].

2. **No idempotent producer.** KafkaEx has no producer id / sequence numbers, so `produce_retryable?`
   deliberately does NOT retry timeouts (a resend could duplicate). That is the only safe choice
   without idempotence, but it means KafkaEx cannot offer the exactly-once retry Java gives with
   `enable.idempotence` (default on since 3.0). Adding an idempotent producer would let timeout
   retries become safe.

Everything else from the review was actioned in-branch on 590 (uncommitted at time of writing):
`:all`/`:any` acks accepted as -1, `describe_selector` catch-all, fetch backoff base 500→250ms,
async-send failure emits `:send_error` close event, legacy `Topic.from_topic_metadata` /
`PartitionInfo.from_partition_metadata` no longer crash on leaderless partitions, and a dedicated
CHANGELOG "Changed (Breaking)" section. See [[kafka-ex-leaderless-partition-fix]].
