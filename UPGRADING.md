# Upgrading to KafkaEx 1.3.0

## Elixir 1.17 or newer is required

KafkaEx 1.3.0 requires Elixir 1.17 or newer; Elixir 1.14, 1.15 and 1.16 are
no longer supported or tested. Upgrade Elixir before upgrading KafkaEx. The
OTP minimum is unchanged at 25. Tested combinations: Elixir 1.17 / OTP 25,
1.18 / OTP 27, 1.19 / OTP 28 and 1.20 / OTP 29.

## Requests keep their order only within one caller

Requests now run in the calling process, so requests from different processes
can reach the broker in any order. If you relied on one global order, start the
client with `request_concurrency: :serial`: it runs one request at a time,
first come first served. In `:serial`, a request whose caller timed out may
still be in flight at the broker when the next one is sent.

## A request that runs out of time answers `{:error, :timeout}`

It no longer exits the caller, so a `catch :exit` kept only for timeouts can
go; match `{:error, :timeout}` instead. A dead client, or a client on a node
that cannot be reached, still exits the caller. A last attempt that started
just before the deadline may answer up to 0.5 s after it.

## Direct calls to the client process are not supported

A `GenServer.call(client, {op, …})` or `GenServer.call(client, :update_metadata)`
is answered with `{:error, :unsupported_call}` and a logged warning. Use
`KafkaEx.API`, or `KafkaEx.Client.request/3` for a raw client message. In place
of `:update_metadata`, call `KafkaEx.API.metadata/3` with the topics you use.

## Retries wait between attempts

After a retryable error the client waits a growing, jittered delay (about
100 ms, then 200 ms, never past the deadline) instead of retrying at once. The
number of attempts is unchanged, so a call that fails every attempt takes a
little longer to return.

## Every fetched partition has its own connection

A consumer opens one fetch connection per partition instead of one per broker,
so it uses more sockets and runs more TLS/SASL handshakes. For consumers of
many partitions, check the brokers' `max.connections.per.ip` and the client
host's file descriptor limit.

## `metadata/2,3` and `api_versions/2` try every broker; `:not_controller` is retried

Each call walks the known brokers in random order until one answers, and
repeats the walk up to three times. When no broker answers, the result is
`:broker_failed` instead of the last broker's error. `create_topics/4` and
`delete_topics/4` answered `:not_controller` for every topic now refresh
metadata and retry against the new controller.

## Request logs carry the caller's pid

Log lines about a request are written by the calling process, so their `pid`
metadata is the caller's, not the client's. Update log filters or alerts that
keyed on the client's pid.

## `create_topics/4` and `delete_topics/4` can answer `{:error, :not_controller}`

If every attempt gets `:not_controller` for every topic, the call answers
`{:error, :not_controller}` instead of `{:ok, result}` with `:not_controller`
on each topic. Match the error instead of the per-topic code. A
`:not_controller` on only some topics still comes back in `{:ok, result}`.

## A preferred read replica's error falls back to the leader in the same call

After any error from a preferred read replica (KIP-392), the fetch asks the
leader within the same call instead of returning the replica's error. A retry
you added around such errors is no longer needed.

## `cluster_metadata/1` waits for a metadata table

While the client has no metadata table (its metadata store restarting or still
loading), `KafkaEx.API.cluster_metadata/1` waits up to its budget and then
answers `{:error, :timeout}` instead of `{:ok, metadata}` with the last
metadata it saw. Handle the error where you matched only `{:ok, _}`;
`KafkaEx.API.list_groups/2` passes it on.

## Broker walks wait for a broker that is still connecting

`find_coordinator/3`, `metadata/2,3`, `api_versions/2` and `send_request/4`
with `:first_available` wait for each broker's connection, up to
`:connect_timeout` (default 10 s) and never past the deadline, instead of
skipping a broker that is not connected yet. A broker that cannot be reached
can cost up to `:connect_timeout` before the next one is tried.

## `produce` with `partition: nil` sees new partitions after the periodic refresh

`produce/5` and `produce_one/5` with `partition: nil` take the partition count
from the client's metadata and ask the broker only for a topic the client has no
metadata for. Partitions added to a topic are used after the next periodic
refresh (`:metadata_update_interval`, default 30 s), not on the next call. A topic
deleted since the last refresh gives `{:error, :no_broker}` on the first call, as
with an explicit partition, and `{:error, :topic_not_found}` on the next one.

A client that only produces and has no `:initial_topics` loads and refreshes the
metadata of every topic in the cluster, because a produce does not add its topic
to the refreshed set. Pass `initial_topics: [...]` at startup to refresh only
those topics.

## Clients on other nodes

`KafkaEx.API` called with a client on another node runs the request on that
node with one `:erpc` call to `KafkaEx.Client.request/3`. During a node-by-node
upgrade, a node still on an older KafkaEx has no `KafkaEx.Client.request/3`, so
calls from an upgraded node to a client there raise `{:exception, :undef, _}`.
An older node calling a client on an upgraded node gets
`{:error, :unsupported_call}`. Both last until every node that calls another
node's client is upgraded.

## `:membership_update_timeout_ms` has no effect

The consumers of a consumer-protocol (KIP-848) group read the member epoch at
every commit instead of being sent it, so the `ConsumerGroup` option
`:membership_update_timeout_ms` no longer does anything. It is still accepted;
remove it from your configuration at your convenience.

## A broker that refuses SASL authentication answers with the SASL error

A request sent to one broker whose SASL authentication fails now ends with the
broker's verdict, for example `{:error, :sasl_authentication_failed}`, or one of
the client's SASL configuration errors `:plain_requires_tls`,
`:missing_token_provider` and `:invalid_token`, instead of `{:error, :no_broker}`.
Other client-side SASL failures still give `:no_broker`. Retries are unchanged,
and consumers and consumer groups ride it out as before. Code that matched `:no_broker` to detect wrong
credentials should match the SASL error instead.

## `describe_group/3`, `metadata/2,3` and `list_groups/2` return a bare error atom

Every `KafkaEx.API` function now returns `{:error, atom}`. Update code that
matched the old shapes:

```elixir
# describe_group/3
{:error, {_group_id, reason}}                    # before
{:error, %KafkaEx.Client.Error{error: reason}}   # before
{:error, reason}                                  # now

# metadata/2,3
{:error, %KafkaEx.Client.Error{error: :unknown_topic_or_partition, metadata: %{topics: unknown}}}  # before
{:error, :unknown_topic_or_partition}                                                             # now
{:error, %KafkaEx.Client.Error{error: :unknown_topic_id, metadata: %{topic_ids: ids}}}            # before
{:error, :unknown_topic_id}                                                                       # now

# list_groups/2
{:error, {:node_error, node_id, reason}}         # before
{:error, reason}                                  # now
```

The unknown topics or topic ids (`metadata`) and the failing broker
(`list_groups`) are no longer returned.

# Upgrading to KafkaEx 1.2.0

This section covers changes since the 1.1 release. The 1.0 → 1.1 changes are
documented in **Upgrading to KafkaEx 1.1.0** further below.

## Migrating a consumer group to the KIP-848 consumer protocol

`KafkaEx.Consumer.ConsumerGroup.start_link/4` takes a new option,
`group_protocol: :classic | :consumer`. **The default is `:classic` and
nothing changes for groups that do not set it.** `:consumer` selects the
KIP-848 consumer group protocol (Kafka 4.0+): broker-side assignment and
incremental rebalances without a stop-the-world pause. See the README
section "Next-generation consumer groups (KIP-848)".

### Prerequisites

- Every broker runs **Kafka 4.0 or later**, with `consumer` in
  `group.coordinator.rebalance.protocols` (the 4.x default is
  `classic,consumer`).
- The `group.version` feature is finalized at **1 or higher**. A cluster
  created on 4.x has it; one upgraded in place from 3.x keeps level 0 until
  it is finalized, and the broker then refuses the protocol. Check with
  `kafka-features.sh --bootstrap-server ... describe` and finalize with
  `kafka-features.sh --bootstrap-server ... upgrade --feature group.version=1`
  (or `upgrade --release-version 4.x`).
- `group.consumer.migration.policy` allows the upgrade: `bidirectional`
  (the 4.x default) or `upgrade`. With `disabled` (or `downgrade`) a
  `:consumer` member cannot join a group that still has classic members.
- The classic members use the built-in assignment (no
  `:partition_assignment_callback` that relies on assignment `user_data`).
  The broker refuses to convert a group whose classic assignor uses
  `user_data`, since it would be lost. KafkaEx's default round-robin
  assignor sends none.

A `:consumer` group against a cluster that does not offer the protocol
fails fast, never silently using `:classic`. If the broker does not
advertise ConsumerGroupHeartbeat v1+ (Kafka < 4.0: 3.6 and older lack the
API, 3.7-3.9 advertise only the early-access v0), the group does not start
(`:consumer_group_protocol_not_supported`). If a 4.x broker has the
protocol disabled (`consumer` missing from
`group.coordinator.rebalance.protocols`, or `group.version` at 0), it still
advertises the API: the group starts and stops at its first heartbeat with a
terminal `:unsupported_version`. Both log a message that says to use
`group_protocol: :classic` until the cluster is upgraded.
The start-up check asks any one broker, so finish a rolling broker
upgrade to 4.x before starting `:consumer` groups: a check that reaches a
broker still on 3.x refuses to start the group.

### In-place rolling migration

No new group id and no offset reset are needed: the committed offsets
belong to the group id and are used by the new members as they are.

1. Change the consumer group's options to `group_protocol: :consumer` (add
   `server_assignor:` if you want a specific assignor). Drop the
   classic-only options (`:heartbeat_interval`, `:session_timeout`,
   `:session_timeout_padding`, `:rebalance_timeout`,
   `:partition_assignment_callback`, ...); if you leave them they are only
   ignored, with one warning per start. The heartbeat interval and session
   timeout now come from the broker (`group.consumer.heartbeat.interval.ms`,
   default 5 s; `group.consumer.session.timeout.ms`, default 45 s).
2. Roll the deployment **one instance at a time**. When the first
   `:consumer` member joins, the coordinator converts the classic group into
   a consumer group. The classic members that are still running stay in it:
   classic and consumer members coexist in the same group during the roll,
   and the coordinator keeps assigning partitions to both
   (`KafkaEx.API.describe_consumer_group/2` lists them with
   `member_type: :classic` / `:consumer`).
3. When the last classic member has left, the group is a plain consumer
   group.

Rolling back works the same way in reverse with the `bidirectional`
policy: classic members can join while `:consumer` members are still in the
group (the two coexist again), and the group converts back to a classic
group when the last `:consumer` member leaves. No stop-the-world restart is
needed. (Rollback is not covered by an integration test.)

Before this release a KafkaEx classic member of a migrating group failed
its SyncGroup with `:parse_error` (Kafka 4.x sends the member's assignment
with a null `user_data`, which the protocol decoder did not accept) and
stopped after its retries. That is fixed, so the classic members of a
KafkaEx deployment can take part in the roll.

### Graceful shutdown matters

A member that stops without leaving the group keeps its partitions until
the coordinator notices it is gone, a full **session timeout** later
(45 s by default for `:consumer`, your `:session_timeout` for
`:classic`). During that time nobody consumes those partitions. On a
graceful stop a KafkaEx member stops its consumers (each commits its
offsets) and then leaves the group (a LeaveGroup for `:classic`, a
heartbeat with member epoch `-1` for `:consumer`), so its partitions move
at once.

A **static member** (`:group_instance_id` set, per group or in application
config) is the exception: on purpose it does not give its partitions up.
A classic static member sends no LeaveGroup and a `:consumer` static member
leaves with member epoch `-2`, so the broker keeps its assignment until
its session timeout, waiting for the same instance id to come back. In a
rolling migration, start the replacement member with the **same**
`:group_instance_id`: the broker then hands the old member's partitions
straight to it (a `:consumer` member presenting the instance id of a
classic static member replaces it). A replacement with a different (or
no) instance id waits out the old member's session timeout instead.

A graceful stop is a supervisor shutdown: `Application.stop/1`,
`System.stop/0`, or `:init.stop/0`. On SIGTERM the BEAM (OTP 20+) runs
`:init.stop/0`, which shuts the application supervision trees down in
order, so a KafkaEx consumer group under your application's supervisor
leaves the group on SIGTERM as long as the shutdown has time to finish:

- A `:consumer` group takes up to about two consumer `:shutdown`s (by
  default the fetch `:max_wait_time` + 10 s, so 20 s), plus
  `:leave_timeout_ms` (5 s), plus margins: about 60 s with the defaults
  (`ConsumerProtocolManager.shutdown_budget/1`). Lower `:max_wait_time` in
  `:fetch_options` to shorten it.
- A classic group allows 25 s for the Manager's LeaveGroup.
- On **Kubernetes**, set `terminationGracePeriodSeconds` above that (the
  default 30 s is not enough for a `:consumer` group with the default fetch
  wait). Otherwise the pod is SIGKILLed mid-shutdown, no leave is sent and
  the partitions stay unconsumed for a session timeout. Do not exec the BEAM
  through a shell that swallows SIGTERM (use `exec` in the entrypoint, or a
  release's own start script).
- In your own supervisor, start the consumer group as a supervisor child.
  A map child spec (`%{id: ..., start: {KafkaEx.Consumer.ConsumerGroup,
  :start_link, [...]}}`, as in the README) without `type:` / `shutdown:` is
  a *worker* with a 5 s shutdown, so the group is killed before it can
  leave. Add `type: :supervisor, shutdown: :infinity` to it.

`kill -9`, an OOM kill or a node crash cannot be graceful: expect a
session timeout of unconsumed partitions after one.
## Kayrock 1.1.0 and newer protocol versions

KafkaEx 1.2.0 requires `{:kayrock, "~> 1.1"}`. Kayrock 1.1.0 reports the Kafka
4.4.0 maximum versions from `KafkaSchemaMetadata.version_range/1`. KafkaEx caps
negotiation at the versions it implements
(`KafkaEx.Protocol.KayrockProtocol.max_supported_version/1`), so it never selects
a version it cannot build. **That cap exists since KafkaEx 1.1.3** — do not
upgrade Kayrock to 1.1.0 while still on KafkaEx <= 1.1.2, because those releases
would negotiate versions they do not implement.

On a broker that advertises them, the newer versions are now used automatically:
Metadata v10-v13, OffsetCommit v9-v10, OffsetFetch v7-v10 and FindCoordinator
v4-v6. From Kafka 2.5 onward at least one of these moves up (Kafka 3.0 →
Metadata v11, OffsetFetch v8, FindCoordinator v4; Kafka 3.7 → Metadata v12,
OffsetCommit v9, OffsetFetch v9). Kafka 2.4 and older are unaffected. Results
are still the same `KafkaEx.Messages.*` / `KafkaEx.Cluster.*` structs. To keep an
API on its previous version, pin it:

```elixir
config :kafka_ex,
  api_versions: %{metadata: 9, offset_fetch: 6, find_coordinator: 3}
```

## `acks` / `required_acks` is honoured again (since 1.1.2)

KafkaEx 1.0-1.1.1 always produced with `acks: -1` regardless of the option.
Since 1.1.2 the value reaches the broker: `required_acks: 1` means leader-only
and `required_acks: 0` is fire-and-forget (records can be lost,
`base_offset: nil`). Pass `acks: -1` to keep the old behaviour. `:acks` is the
canonical option; `:required_acks` is a deprecated alias removed in 2.0.

## OffsetCommit v9+ reports `:group_id_not_found`

A commit with a generation for a group the coordinator does not know now returns
`{:error, :group_id_not_found}` on OffsetCommit v9+ (v0-v8 returned
`:illegal_generation`). A stale generation in a live classic group still returns
`:illegal_generation`, and a simple commit (generation `-1`) is unaffected. If
you match on `:illegal_generation` to detect a lost membership, match
`:group_id_not_found` too. `GenConsumer` already treats `:group_id_not_found`,
`:stale_member_epoch` and `:fenced_member_epoch` as rejoin-required.

## `metadata/2` with `topic_ids:`

A by-id lookup now returns an error when any id cannot be returned instead of
`{:ok, ...}` without those topics: `{:error, :unknown_topic_id}` for an id the
broker does not know and `{:error, :topic_authorization_failed}` for one the
caller may not describe. The error metadata carries `topic_ids` and per-id
`topic_errors`. Malformed ids return `{:error, :invalid_topic_ids}`, and mixing
`topics` with `topic_ids` returns `{:error, :mixed_topic_names_and_ids}`.

## KIP-848 consumer group APIs are additive

`KafkaEx.API.consumer_group_heartbeat/3` and
`KafkaEx.API.describe_consumer_group/3` add the KIP-848 protocol, and
`ConsumerGroup` can opt into it with `group_protocol: :consumer` (Kafka 4.0+).
The default remains `:classic`, so existing consumers need no changes; see the
migration guide above.

# Upgrading to KafkaEx 1.1.0

This section covers changes since the 1.0 release. For the 0.x → 1.0 migration,
see **Upgrading to KafkaEx 1.0** further below.

## Consumer-group heartbeat crash-loop is now bounded

A consumer-group member whose heartbeat process keeps dying abnormally (an
uncatchable `:kill`, OOM, or unstructured crash) used to rejoin **forever** —
silent, consuming nothing, never alerting. It is now bounded: more than
`crash_rejoin_max_restarts` such crashes within `crash_rejoin_window_ms`
(defaults `10` / `60_000` ms) stops the member terminally and emits
`[:kafka_ex, :consumer, :member_terminated]` with `{:crash_loop, _}`.

**What you must check:**

- **If you start `ConsumerGroup` under your own supervisor** (the common case,
  and what the docs recommend), there is nothing to do — on a crash-loop trip the
  member stops and your supervisor restarts the whole `ConsumerGroup` fresh under
  your restart strategy. Size your supervisor's `max_restarts`/`max_seconds` to
  absorb a correlated kill wave (e.g. a fleet-wide OOM/deploy) where many members
  can trip at nearly the same time.

- **If you start `ConsumerGroup` standalone** (not under a supervisor), a
  crash-loop trip now **permanently stops consumption** instead of looping. Wrap
  it in a supervisor, or set `crash_rejoin_max_restarts: :infinity` to keep the
  unbounded rejoin (no terminal give-up):

  ```elixir
  # loop forever on abnormal heartbeat crashes (unbounded rejoin, no give-up)
  config :kafka_ex, crash_rejoin_max_restarts: :infinity

  # or per consumer group
  KafkaEx.Consumer.ConsumerGroup.start_link(
    MyConsumer, "my-group", ["topic"],
    crash_rejoin_max_restarts: :infinity
  )
  ```

To tune rather than disable, raise the restart **count** rather than widening the
window (a wider window accumulates more crashes and trips more eagerly).

## Static consumer-group membership (KIP-345)

`KafkaEx.Consumer.ConsumerGroup` now supports KIP-345 static membership via a
new `:group_instance_id` option. **This feature is entirely opt-in — default
behavior is unchanged.**

When `:group_instance_id` is set, the member presents a stable instance id on
JoinGroup/SyncGroup/Heartbeat. The broker retains its partition assignment
across a restart (until `session.timeout.ms`) instead of triggering a rebalance.
In addition, **LeaveGroup is suppressed on shutdown** — this is a behavior
change that applies **only when `:group_instance_id` is set**; dynamic members
(the default) continue to send LeaveGroup as before.

**Uniqueness is mandatory.** Each member in the group must have a distinct
`:group_instance_id`. If two members share an id, the broker fences the later
arrival (`:fenced_instance_id` → terminal stop, `member_terminated` telemetry
with `terminal_class: :fenced`). Common footgun: setting a bare string in
`config.exs` — every replica shares the same value, and all but one get fenced.
Derive the id per node instead:

```elixir
# Good: resolved at runtime, unique per pod/node
group_instance_id: System.get_env("POD_NAME") || (node() |> to_string())

# Or via an MFA tuple (resolved lazily by ConsumerGroup):
group_instance_id: {MyApp.Kafka, :instance_id, []}

# Bad: every replica shares this string → all but one FENCED
group_instance_id: "my-consumer"
```

**Raise `session_timeout` to cover your restart/deploy window.** While the
assignment is held for `session.timeout.ms` after the last heartbeat, a restart
that takes longer than this window will cause the broker to expire the session
and rebalance anyway. The broker default is typically 45 s; set it higher if
your deployment can take longer:

```elixir
# Per consumer group (preferred)
KafkaEx.Consumer.ConsumerGroup.start_link(
  MyConsumer, "my-group", ["topic"],
  group_instance_id: System.get_env("POD_NAME"),
  session_timeout: 120_000   # 2 minutes — cover your deploy window
)
```

Requires Kafka >= 2.3. A too-old broker logs a warning and the consumer runs
with dynamic membership (no error, no crash).

## Consumer-group JoinGroup/SyncGroup timeouts and the new `:request_timeout`

**What changed.** JoinGroup and SyncGroup used to fall back to the generic
socket-recv timeout — effectively `1000` ms for apps that did not set
`:sync_timeout`. Because the broker legitimately holds a JoinGroup response for
up to `group.initial.rebalance.delay.ms` (default 3 s) on a cold/empty group,
the first consumer to join reliably timed out and never joined. These requests
now derive their own, longer per-attempt deadlines (JoinGroup =
`rebalance_timeout + 5000`; SyncGroup from the session window) and are sent
send-once, with the consumer-group manager owning rejoin.

**`:sync_timeout` → `:request_timeout`.** The generic per-attempt request timeout
is now configured with `:request_timeout` (default `15_000` ms). `:sync_timeout`
is deprecated but still honored as an alias; it will be removed in 2.0. Setting
`:sync_timeout` without `:request_timeout` logs a one-time warning at client boot.

```elixir
# Before
config :kafka_ex, sync_timeout: 3_000

# After
config :kafka_ex, request_timeout: 15_000
```

**If you raised `:sync_timeout` as a workaround for consumer-group join
timeouts** (e.g. `60_000`), you can remove it — JoinGroup/SyncGroup no longer
use it. A large `:request_timeout` now only widens the window before a
silently-unresponsive broker is detected on other requests.

**Behavior note.** A socket recv-timeout on a *coordinator* request
(JoinGroup/SyncGroup/Heartbeat/commit) is no longer retried inside the
(synchronous) client `GenServer`; it is surfaced to the owning higher-level loop.
The consumer-group manager rejoins using its own exponential backoff (not
jittered); `GenConsumer` commit and the stream re-issue with ±20% jittered
backoff (KIP-580). Data-plane requests (fetch, metadata) keep their in-client
retry, as do protocol errors (e.g. `not_leader_for_partition`, `not_coordinator`)
with metadata/coordinator refresh.

**Data-plane failure latency.** Because the generic per-attempt timeout default
rose (effectively ~1 s → `:request_timeout` = 15 s) and a socket timeout is now
send-once, a request to a **silently unresponsive** broker (accepted TCP, no
reply) now returns `{:error, :timeout}` after ~15 s instead of ~1–3 s. A healthy
broker is unaffected (it replies in ms). Latency-sensitive callers (e.g. a
produce on a request path) that relied on the old fast-fail should set a lower
`:request_timeout`, or pass an explicit `:timeout`/`:max_wait_time` per call.

**Heartbeat.** A consumer-group heartbeat now uses a short per-attempt deadline
(the configured `heartbeat_interval`), not the generic `:request_timeout`, so a
stalled heartbeat is detected well inside `session_timeout`. A single heartbeat
whose recv times out is **not** retried in-client (previously up to 3×); it
escalates to a rejoin, which under a persistent coordinator stall means a
rebalance — matching the Java/librdkafka "mark coordinator dead, rejoin" model.
Keep `heartbeat_interval` well below `session_timeout / 3`: the outer heartbeat
budget is `heartbeat_interval × 3 + 5s`, so an over-large interval could let a
retrying heartbeat span the whole session.

**Consumer-group manager responsiveness during a rebalance.** JoinGroup/SyncGroup
now wait for the broker for as long as it legitimately holds the response (up to
`rebalance_timeout + 5s` for join). The `ConsumerGroup.Manager` performs the join
synchronously, so while a *rebalance* is in progress it is busy for that window
(a cold-start join on an empty group still returns in ~`group.initial.rebalance.delay.ms`,
default 3s). Two consequences for that window:

  * The `KafkaEx.Consumer.ConsumerGroup` introspection calls
    (`generation_id/1`, `member_id/1`, `assignments/1`, `active?/1`, …) default
    to a 30s `GenServer.call`; a rebalance longer than that can still exit them
    with a call timeout. Pass a longer timeout if you poll them during rebalances.
  * If your supervisor stops the group mid-rebalance, the 25s child shutdown may
    cut off `terminate/2` before it sends `LeaveGroup`; a dynamic
    member's partitions then wait `session_timeout` to redistribute (static
    members, KIP-345, intentionally skip LeaveGroup anyway). Raise the group's
    child `shutdown:` if graceful mid-rebalance leave matters for your deploys.

Since 1.3.0 the manager runs JoinGroup and SyncGroup in a linked helper process, so it answers these
calls during a rebalance and a stop during a rebalance no longer waits for the join.

## Consumer-group defaults aligned with Kafka 3.0

Two consumer-group defaults now match the Apache Kafka 3.0+ consumer:

| Option | Old default | New default | Why |
|---|---|---|---|
| `session_timeout` | `30_000` | `45_000` | KIP-735 — fewer spurious rebalances |
| `heartbeat_interval` | `5_000` | `3_000` | Kafka's canonical pairing (≈ session / 15) |

The derived `rebalance_timeout` default (`session_timeout × 3`) is therefore
`135_000` ms.

**Behavior change.** A dead/partitioned member is now declared dead after ~45 s
of missed heartbeats instead of ~30 s — a transient hiccup is less likely to
trigger a rebalance, at the cost of slightly slower detection of a genuinely
gone member. Heartbeats are also sent more often (every 3 s). To keep the old
behavior, set them explicitly:

```elixir
KafkaEx.Consumer.ConsumerGroup.start_link(
  MyConsumer, "my-group", ["topic"],
  session_timeout: 30_000,
  heartbeat_interval: 5_000
)
```

---

# Upgrading to KafkaEx 1.0

## Overview

KafkaEx 1.0 brings a cleaner API, removes legacy code, and uses Kayrock as the sole protocol implementation. 
This guide helps you migrate from KafkaEx 0.x.

## Breaking Changes

### Removed Legacy Servers

The following server implementations have been removed:

- `KafkaEx.Server0P8P0`
- `KafkaEx.Server0P8P2`
- `KafkaEx.Server0P9P0`
- `KafkaEx.Server0P10AndLater`

Kayrock is now the only implementation, providing automatic API version negotiation.

### Configuration Changes

**Removed options:**
- `kafka_version` - No longer needed; the client automatically negotiates versions

**Update your config:**
```elixir
# Before (0.x)
config :kafka_ex,
  kafka_version: "kayrock",
  brokers: [{"localhost", 9092}]

# After (1.0)
config :kafka_ex,
  brokers: [{"localhost", 9092}]
```

### Consumer `auto_offset_reset` default

The default `auto_offset_reset` is now `:latest` (matching the Kafka/Java client
default), changed from `:none`. This only affects a consumer that has **no valid
committed offset** and does **not** set `auto_offset_reset` explicitly. The old
default behaved differently in the two cases that trigger a reset:

- **New consumer group (no committed offset):** previously started silently from
  the **earliest** offset, replaying the whole topic. Now starts from the
  **latest** offset, consuming only messages produced after it joins.
- **Committed offset out of range:** previously **raised**. Now resets to the
  **latest** offset.

`:none` is still available and is now consistent across both cases — it
**raises** instead of guessing, so a missing or out-of-range offset surfaces
loudly rather than silently replaying or skipping data. To replay from the
beginning (the old new-group behavior), set `:earliest` explicitly; to keep the
old strict raise-on-bad-offset behavior, set `:none`:

```elixir
config :kafka_ex, auto_offset_reset: :earliest
```

### Module Reorganization

Modules have been reorganized by domain:

| Old Module               | New Module                       |
|--------------------------|----------------------------------|
| `KafkaEx.GenConsumer`    | `KafkaEx.Consumer.GenConsumer`   |
| `KafkaEx.ConsumerGroup`  | `KafkaEx.Consumer.ConsumerGroup` |
| `KafkaEx.New.Client`     | `KafkaEx.Client`                 |
| `KafkaEx.New.KafkaExAPI` | `KafkaEx.API`                    |
| `KafkaEx.New.Kafka.*`    | `KafkaEx.Messages.*`             |

### API Changes

**New explicit client API:**
```elixir
# Before (0.x) - implicit worker
KafkaEx.produce("topic", 0, "message")
KafkaEx.fetch("topic", 0, 0)  # offset is positional

# After (1.0) - explicit client
{:ok, client} = KafkaEx.API.start_client(brokers: [{"localhost", 9092}])
{:ok, _} = KafkaEx.API.produce(client, "topic", 0, [%{value: "message"}])
{:ok, result} = KafkaEx.API.fetch(client, "topic", 0, 0)
```

> **Option key:** the broker list option is `:brokers` (matching the
> `config :kafka_ex, brokers:` key). The pre-1.0 `:uris` option is still
> accepted as a deprecated alias. `start_client/1` now merges `config.exs`
> defaults automatically, so you no longer need `KafkaEx.build_worker_options/1`
> just to inherit your configured brokers and consumer group.

### Headers API — `[%Header{}]` instead of `[{key, value}]`

The `headers:` option on every produce function now takes a list of
`%KafkaEx.Messages.Header{}` structs instead of `{key, value}` tuples.
This is a **runtime breaking change** — your code will compile and
only fail with `FunctionClauseError` on the first produce. Migrate
before upgrading in production.

```elixir
# Before (0.x / rc.2)
KafkaEx.API.produce(client, "t", 0, [
  %{value: "v", headers: [{"trace-id", "abc"}, {"tenant", "prod"}]}
])

# After (1.0)
alias KafkaEx.Messages.Header
KafkaEx.API.produce(client, "t", 0, [
  %{value: "v", headers: [
    Header.new("trace-id", "abc"),
    Header.new("tenant", "prod")
  ]}
])
```

Why: the fetch path was already returning `%Header{}` structs. The
produce side was the asymmetric outlier; a single consistent shape
across produce and fetch makes round-trip code cleaner.

### Broker version requirements

- **Minimum: Kafka 0.11.0+** — required for RecordBatch format,
  headers, and timestamps. Earlier brokers will fail at produce.
- **Tested: Kafka 2.1.0 through 3.8.x.**
- **Kafka 2.3+ recommended** — needed for KIP-394 two-step
  JoinGroup semantics with `group.initial.rebalance.delay.ms`.
  kafka_ex auto-handles the two-step dance, but broker support is
  required.
- **Kafka 4.0+** — partial compatibility; tracked in
  [#497](https://github.com/kafkaex/kafka_ex/issues/497). Consumer
  groups may hit protocol changes.

### Optional dependency matrix

Some features require additional deps in your app's `mix.exs`. If
you configure a feature without the backing dep, you'll get an
`UndefinedFunctionError` at runtime (not at startup).

| Feature | Required dep |
|---|---|
| Snappy compression | `{:snappyer, "~> 1.2"}` |
| Zstd compression | `{:ezstd, "~> 1.0"}` (OTP < 28 only) |
| LZ4 compression | `{:lz4b, "~> 0.0.13"}` |
| MSK-IAM SASL | `{:jason, "~> 1.0"}`, `{:aws_signature, "~> 0.4"}`, `{:aws_credentials, "~> 1.0"}` |
| OAuth JWT parsing | user's choice (e.g., `{:joken, "~> 2.6"}` — only if your token_provider needs to parse JWTs) |

### 0.x → 1.0 API cheat-sheet

| 0.x | 1.0 |
|---|---|
| `KafkaEx.produce("t", 0, "m")` | `KafkaEx.API.produce_one(client, "t", 0, "m")` |
| `KafkaEx.fetch("t", 0, offset: 0)` | `KafkaEx.API.fetch(client, "t", 0, 0)` |
| `KafkaEx.GenConsumer` | `KafkaEx.Consumer.GenConsumer` |
| `KafkaEx.ConsumerGroup` | `KafkaEx.Consumer.ConsumerGroup` |
| `config :kafka_ex, kafka_version: "kayrock"` | (remove — no longer needed) |
| `headers: [{"k", "v"}]` on produce | `headers: [Header.new("k", "v")]` |

### OffsetCommit error handling (new in 1.0)

In earlier kafka_ex, `:illegal_generation` and related errors were
logged and swallowed — the consumer kept running on a stale
generation until the next heartbeat happened to also fail.

v1.0 classifies OffsetCommit errors across three paths, matching
the reference Kafka clients (Java, librdkafka, brod, kafka-python):

- **Terminal** (`:fenced_instance_id`, `:group_authorization_failed`,
  `:topic_authorization_failed`, `:offset_metadata_too_large`,
  `:invalid_commit_offset_size`) — consumer stops without rejoining.
  Under `restart: :transient` the supervisor does not respawn.
- **Fatal** (`:illegal_generation`, `:unknown_member_id`) — GenConsumer
  casts `{:rejoin_required, reason, stale_gen}` to the group manager
  and self-stops. The manager resets member_id/generation_id and
  runs a rebalance. Duplicate casts from sibling partitions coalesce
  in the manager's mailbox.
- **Retryable** (`:rebalance_in_progress`, `:unstable_offset_commit`,
  `:timeout`, `:coordinator_not_available`, …) — commit is retried
  with exponential backoff.

No user callback is invoked — kafka_ex v1 does not have a synchronous
`handle_commit_failure/3` behaviour (deferred post-1.0). Subscribe
to the new telemetry event to observe failures:

```elixir
:telemetry.attach(
  "my-commit-failure-observer",
  [:kafka_ex, :consumer, :commit_failed],
  fn _event, %{count: 1}, metadata, _ ->
    # metadata: %{group_id, topic, partition, offset, kind, error}
    Logger.warning("Commit failed: #{inspect(metadata)}")
  end,
  nil
)
```

At-least-once semantics are preserved: any uncommitted messages
since the last successful commit will be redelivered after the
rejoin, so your `handle_message_set/2` must be idempotent (or
tolerate duplicates).

### GenConsumer Changes

```elixir
# Before (0.x)
defmodule MyConsumer do
  use KafkaEx.GenConsumer
  # ...
end

# After (1.0)
defmodule MyConsumer do
  use KafkaEx.Consumer.GenConsumer
  # ...
end
```

### ConsumerGroup Changes

```elixir
# Before (0.x)
KafkaEx.ConsumerGroup.start_link(
MyConsumer, "my-group", ["topic"],
  # ...
)

# After (1.0)
KafkaEx.Consumer.ConsumerGroup.start_link(
  MyConsumer, "my-group", ["topic"],
  # ...
)
```

### `KafkaEx.API.start_client()` is now unnamed by default

Pre-v1.0 patch — and the v1.0 release prior to this fix — `start_client()`
with no `:name` registered the resulting GenServer as `KafkaEx.Client`.
The `:name` option was documented but silently ignored.

After this change, `start_client()` (no `:name`) returns `{:ok, pid}` and
does NOT register globally. To get the old behavior, pass `:name` explicitly:

```elixir
# Old implicit behavior:
{:ok, _} = KafkaEx.API.start_client()
KafkaEx.API.metadata(KafkaEx.Client)  # used to work, no longer registered

# New explicit behavior:
{:ok, _} = KafkaEx.API.start_client(name: KafkaEx.Client)
KafkaEx.API.metadata(KafkaEx.Client)  # works
```

The `:name` option now also accepts `{:global, term}` and `{:via, mod, term}`
shapes for distributed / registry-based registration.

Note: most users bind the returned pid (`{:ok, client} = start_client(...)`)
and pass it to subsequent API calls. Those callers are unaffected.

### Fetch timeouts now derive from `:max_wait_time`

Previously `KafkaEx.API.fetch/5`'s GenServer.call timeout (5s default)
and the per-broker Socket.recv timeout (1-3s from `sync_timeout` app
config) were not aligned with the `:max_wait_time` option (default
10s). At logend the broker would hold the long-poll for `max_wait_time`
ms; both upper timeouts fired first, causing socket close + retry
loops until the request was abandoned. Symptom: streams built on
`KafkaEx.Consumer.Stream` or direct `KafkaEx.API.fetch/5` calls
hanging or returning unexpected errors when the consumer caught up
to logend.

`KafkaEx.API.fetch/5` now derives both timeouts automatically:

- `network_timeout = max_wait_time + 5_000` (passed via opts to the
  Client GenServer, used as the Socket.recv timeout).
- `call_timeout = network_timeout × 3 + 5_000` (used as the
  GenServer.call timeout). The `× 3` multiplier covers the Client's
  retry budget (`@retry_count = 3`) so the call does not exit while
  retries are still in flight, which would leak a dead-mailbox reply.

With the defaults this is `max_wait_time = 10s`, `network_timeout =
15s`, `call_timeout = 50s`. The high call_timeout is a worst-case
ceiling, not a typical wait — a healthy fetch returns in `network_timeout`
or less; only the retry path approaches `call_timeout`. If you need
a tighter ceiling, pass a smaller `:max_wait_time` (or pass an
explicit `:network_timeout` opt).

If you bumped `:kafka_ex, :sync_timeout` upward as a workaround, you
can revert to the default. The `sync_timeout` config still governs
non-fetch requests (metadata, find_coordinator, etc.) where it works
correctly.

If you want fast logend halt (e.g. for short-lived streams), pass
`max_wait_time: 1_000` (or less) explicitly. The derived timeouts
will follow.

### `KafkaEx.Consumer.Stream` halts on fetch errors

Paired with the timeout fix: when a fetch underlying a stream returns
`{:error, _}`, `KafkaEx.Consumer.Stream` now terminates cleanly via
`{:halt, offset}` and emits a `Logger.warning`:

```
Stream halting after fetch error on <topic>/<partition> at offset <offset>: <error_code>
```

Previously, with `no_wait_at_logend: false` (default) the stream
silently looped on a wildcard fallback in `stream_control/3`, never
yielding events and never surfacing the error. With `no_wait_at_logend:
true` the stream halted via the same wildcard but emitted no log.

Operators can grep `"Stream halting after fetch error"` to detect
halts, or attach to `[:kafka_ex, :fetch, :stop]` telemetry with
`metadata.result == :error` to alert on the underlying fetch failure
(which fires regardless of stream consumption).

A related crash class is also fixed: `auto_commit: true` plus a fetch
error response previously raised `KeyError` on `fetch_response.message_set`.
`need_commit?/2` now returns false for any error response, so no
commit is attempted and the stream halts cleanly.

This halt applies to **transient** errors too — fetch timeouts,
connection drops, and leader changes reach the stream only after the
client's internal retries (3 attempts, with a metadata refresh on
leadership errors) are exhausted. The stream itself does not retry; it
halts and leaves recovery to you. (Reference clients such as the Java
consumer, librdkafka, and brod retry transient errors inside the
consumer loop; KafkaEx's lazy `Stream` delegates that to a supervisor
instead. Richer in-stream recovery is tracked for a future release.)

Migration: if your application relied on the silent-spin behavior to
"wait through" transient errors, wrap your stream construction in a
supervisor or `Task` restart loop that re-enters the stream after the
warning fires. Track the offset of the last message you successfully
process and re-enter from the next one:

```elixir
%KafkaEx.Consumer.Stream{client: client, topic: topic, partition: p,
  offset: last_processed_offset + 1, ...}
```

Re-entering from the *original* stream struct restarts from its initial
`:offset` and reprocesses everything consumed so far (safe under
at-least-once if your handler is idempotent, but usually not what you
want).

## Deprecations

The following functions and modules are deprecated in v1.0 and scheduled for
removal in v2.0. They continue to work in the entire 1.x series — plan migration
at your convenience.

| Deprecated                                         | Replacement                                        | Notes                                       |
|----------------------------------------------------|----------------------------------------------------|---------------------------------------------|
| `KafkaEx.Config.consumer_group/0`                  | `KafkaEx.Config.default_consumer_group/0`          | Function-for-function swap.                 |
| `KafkaEx.Client.State.max_supported_api_version/3` | `KafkaEx.Client.State.max_supported_api_version/2` | Drop the default arg and match on `{:ok, vsn}` / `{:error, :api_not_supported_by_broker}`. |
| `KafkaEx.Producer.Partitioner.Legacy`              | `KafkaEx.Producer.Partitioner.Default`             | See `KafkaEx.Producer.Partitioner` moduledoc. |

Each of these emits an Elixir compile-time `@deprecated` warning — `mix compile --warnings-as-errors` will flag the first call site.

## Migration Checklist

- [ ] Remove `kafka_version` from config
- [ ] Update `KafkaEx.GenConsumer` to `KafkaEx.Consumer.GenConsumer` (required - code will not compile)
- [ ] Update `KafkaEx.ConsumerGroup` to `KafkaEx.Consumer.ConsumerGroup` (required - code will not compile)
- [ ] Update code to use `KafkaEx.API` functions (optional but recommended)
- [ ] Update any references to `KafkaEx.New.*` modules
- [ ] If you depend on specific protocol versions, add `api_versions` to config (see API Version Resolution below)
- [ ] Run tests and fix deprecation warnings
- [ ] Verify with your Kafka cluster

**Important:** Old module names (`KafkaEx.GenConsumer`, `KafkaEx.ConsumerGroup`, etc.) are **not aliased**. Code using old module names will fail to compile immediately. All references must be updated.

## New Features in 1.0

### Explicit Client API

The new `KafkaEx.API` module provides explicit, client-based functions:

```elixir
{:ok, client} = KafkaEx.API.start_client(brokers: [{"localhost", 9092}])

# Produce
{:ok, metadata} = KafkaEx.API.produce_one(client, "topic", 0, "value")

# Fetch
{:ok, result} = KafkaEx.API.fetch(client, "topic", 0, 0)

# Offsets
{:ok, offset} = KafkaEx.API.latest_offset(client, "topic", 0)
{:ok, _} = KafkaEx.API.commit_offset(client, "group", "topic", [%{partition_num: 0, offset: offset}])

# Topic management
{:ok, _} = KafkaEx.API.create_topic(client, "new-topic", num_partitions: 3)
```

### API Version Resolution

The client now uses the highest protocol version supported by both the broker and the protocol library by default. Previous versions used conservative hardcoded defaults (e.g., fetch v3, produce v3) even when the broker supported higher versions.

If you need to pin specific API versions — for example, to match previous behavior or work around broker-specific issues — use the new `api_versions` application config:

```elixir
config :kafka_ex,
  api_versions: %{
    fetch: 3,
    produce: 3,
    metadata: 1
  }
```

Version selection follows this priority order:

1. Per-request `:api_version` option (highest priority)
2. Application config `api_versions` map
3. Broker-negotiated max (default)

The `GenConsumer` / `ConsumerGroup` `:api_versions` supervisor option continues to work for per-consumer-group overrides. Application config is no longer read by `GenConsumer` directly — it is handled centrally by the client's request builder.

`latest_offset/4` and `earliest_offset/4` no longer force list_offsets v1. They use the standard version resolution like all other API calls.

### Telemetry & Observability

Built-in telemetry support for monitoring connections, requests, and consumer operations:

```elixir
:telemetry.attach(
  "kafka-handler",
  [:kafka_ex, :request, :stop],
  &MyApp.handle_event/4,
  nil
)
```

See [README.md](./README.md#telemetry--observability) for complete event reference and setup examples.

### Compression Support

Support for multiple compression formats on a per-request basis:

```elixir
# Gzip compression (built-in)
{:ok, _} = KafkaEx.API.produce(client, "topic", 0, messages, compression: :gzip)

# Supported: :gzip, :snappy, :lz4, :zstd
```

See [README.md](./README.md#compression) for details on all compression formats.

### SASL Authentication

Full SASL support including PLAIN, SCRAM-SHA-256/512, OAUTHBEARER, and AWS MSK IAM:

```elixir
# SCRAM example
config :kafka_ex,
  brokers: [{"localhost", 9292}],
  use_ssl: true,
  sasl: %{
    mechanism: :scram,
    username: "user",
    password: "pass",
    mechanism_opts: %{algo: :sha256}
  }
```

See [AUTH.md](./AUTH.md) for complete configuration examples for all authentication mechanisms.

## Getting Help

- GitHub Issues: https://github.com/kafkaex/kafka_ex/issues
- Slack: #kafkaex on elixir-lang.slack.com
