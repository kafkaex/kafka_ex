---
name: kafka-ex-leaderless-partition-fix
description: "Leaderless-partition defect inventory (10 items), what shipped in 1.1.2/1.0.3 vs what is deferred to 1.2.0, and the reference-client evidence behind the design choices"
metadata: 
  node_type: memory
  type: project
  originSessionId: 77f8a206-de71-4475-a199-67bd5fd76f32
  modified: 2026-09-04T09:20:21.087Z
---

Reported 2026-08-24: with replication-factor 1 (AutoMQ), restarting the broker leading a partition
killed the whole consumer group. Chain: `parse_partitions/1` filtered the leaderless partition out
of metadata → `select_node` → `:no_broker` → `GenConsumer` `{:stop, :no_broker}` → `ConsumerGroup`
supervises at `max_restarts: 0` → group dies.

**Shipped 2026-08-25.** master → PR 590 (`feat/fix-acks-propagation`, 1.1.2), commits `499149a`
`55c0226` `03a8248` `249101e`. 1.0.x → PR 591 (`fix/acks-propagation-v1.0.3`), commits `4eb0dc7`
`5c3a0ef` `f7b1159` — consumer + logging only, no metadata change.

**Review round 2, 2026-09-03/04.** A `/code-review` + adversarial subagents on PR 590/591 caught a
real hole that reopened the whole bug on TLS: a non-atom transport reason (SSL `{:tls_alert, _}`)
was normalised to `:unknown` in `Client.build_transport_error/1`, which the fetch loop treats as
fatal → group down. Fixed by mapping to a retryable `:transport_error` (added to
`Retry.transient_error?/1`). Same round: unbounded retry KEPT (verified from brod/Java-`FetchCollector`/
librdkafka source — none caps `unknown_topic_or_partition` by count), but on user's call added a
librdkafka-style time window — after `:fetch_unavailable_warn_ms` (default 30_000) of continuous
failure, emit `[:kafka_ex, :consumer, :partition_unavailable]` + `Logger.error` **once** (state flag
`fetch_unavailable_reported`), consumer keeps retrying. Also: `acks:0` send-failure no longer
double-emits connection-close telemetry (network layer stopped emitting; active-mode `{:tcp_error}`
handler is sole owner); `:no_broker` lookup log → debug. master commit `1b55c01`, 1.0.x `651a6b0`.
Deliberately NOT done: jitter point-mass fix (judged non-issue), `describe_selector/1` fallback
(Dialyzer proves it unreachable — `pattern_match_cov`), and on 1.0.x did not backport 1.1.x-only
`member_terminated`/`heartbeat_crash` events or `:econnreset`/`:not_connected` transient atoms (only
`:transport_error`). 1.0.x CHANGELOG marks the `acks:0` durability change BREAKING. Both dates → 09-03.

**Deferred to 1.2.0, deliberately.** Returning the concrete error instead of `:no_broker` (needs an
`UPGRADING.md` entry, so not patch material); making `MetadataLog.missing_topics/2` count partitions
rather than topic keys; retaining topics flagged at topic level (**coupled** — retaining them without
the `missing_topics` change silently disables the 300 ms wait-for-topic retry ladder that lets
auto-created topics elect leaders; a reviewer caught this and it was reverted); `leader_epoch`
staleness checking à la librdkafka; `:kafka_storage_error` missing from `fetch_retryable?/1` where
Java retries it; `PartitionInfo.from_partition_metadata/1` + `Topic.from_topic_metadata/1` are dead
code still filtering errored partitions, with a test pinning the `FunctionClauseError`.

**Design choices worth not re-deriving.** Unbounded retry is correct — brod (`err_op/1` →
`reset_connection`, 1 s forever), KafkaJS (`onCrash` restarts on `retriable`), librdkafka (NULL broker
delegation + fast leader query) and the Java consumer (`requestMetadataUpdate`, logged at *debug*)
all refuse to fail a consumer over a leaderless partition. Cap is 5 s, between librdkafka's 1 s and
KafkaJS's 30 s. Backoff is held as a **deadline in state**, not a bare GenServer timeout: every
callback in `gen_consumer.ex` returns timeout `0`, so any inbound message would otherwise cut the
wait short. `Retry.backoff_delay/3` used `:math.pow` and overflowed to `ArithmeticError` past attempt
1023 — only safe before because every caller was bounded at 3–5 attempts.

See [[kafka-ex-v1.1.1-v1.0.2-patch.md]] and [[kafka-ex-local-dialyzer-mapset-gotcha]].
