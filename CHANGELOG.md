# KafkaEx Changelog

## Unreleased

### Added

* **`KafkaEx.Client.request(client, message, timeout)`** is the single entry point to the client:
  `KafkaEx.API` and `KafkaEx.Client.send_request/4` both go through it. It runs the request in the
  calling process and answers within `timeout` ms (a last attempt may overrun it, see below). A
  client on another node runs the request there, through one `:erpc` call; see UPGRADING for
  node-by-node upgrades.

* **`request_concurrency: :serial | :multiplexed`** client start option, default `:multiplexed`.
  A `:serial` client runs one request at a time, first come first served: each caller waits for
  the one before it to finish, and a caller that dies hands its turn to the next. The wait counts
  against the call's timeout. It guarantees only one request at a time; it does not change how
  requests are retried. A request whose caller timed out may still be in flight at the broker when
  the next one is sent.

* **`:connection` and `:metadata_store` application settings** are now documented. They
  control connection liveness, idle and reconnect timing and the pacing of metadata-store refreshes.
  Defaults are unchanged. See `KafkaEx.Config.connection/0` and `KafkaEx.Config.metadata_store/0`.

* **`:max_records` for `GenConsumer`** (Java's `max.poll.records`). With `max_records: n`, each
  `handle_message_set/2` call receives at most `n` records. The rest of a larger fetch is buffered
  in the consumer and handed out in later calls before the next fetch. Each call's
  `:sync_commit` / `:async_commit` covers only its own chunk, so a crash or redeploy in the middle
  of a large fetch replays at most the uncommitted chunks, not the whole fetch. No commit, the one
  on shutdown included, ever covers a buffered record that has not been processed. Buffered
  records are dropped on stop (they were never committed). Each chunk is its own pass of the
  consumer loop, so `call/3`, `update_membership/3` (KIP-848 epoch changes) and stops/revocations
  are handled between chunks. Accepted by `GenConsumer.start_link/5`,
  `GenConsumer.Supervisor` and `ConsumerGroup.start_link/4` (both group protocols). The default
  `nil` keeps today's behaviour (the whole fetch in one call). An invalid value makes
  `GenConsumer.start_link/5` return `{:error, :invalid_max_records}` and
  `ConsumerGroup.start_link/4` return `{:error, {:invalid_option, :invalid_max_records}}`. The
  `[:kafka_ex, :consumer, :process]` span's `message_count` is the chunk size.
* `GenConsumer` option `:member_epoch_ref`: an `:atomics` holding the member's current epoch, read at
  every OffsetCommit and OffsetFetch (requires `:member_epoch` and `:member_id`). `ConsumerGroup` passes
  it to the consumers of a consumer-protocol (KIP-848) member.

### Changed

* **Kayrock 1.1.1 is the minimum version** (`{:kayrock, "~> 1.1 and >= 1.1.1"}`). It brings these
  fixes to KafkaEx:
  * Compressed messages in the old v1 format get the right offsets. They were too high for a set of
    two or more messages not starting at offset 0, so a consumer could skip records. This affects
    Fetch v2-v3 and data still stored in the v1 format.
  * Records from topics with `message.timestamp.type=LogAppendTime` carry the broker's append time;
    `timestamp` held the producer's time although `timestamp_type` was `:log_append_time`.
  * A Fetch v0-v11 response with null records (Kafka 3.0-3.9, unknown or unauthorized partition) no
    longer raises while decoding.
  * Zstandard works on OTP 28+ without `ezstd` under `mix` and `iex -S mix`.
  * The `:forgotten_topics_data` fetch option takes partition ids
    (`%{topic: "t", partitions: [0, 1]}`); partition maps raise `Kayrock.InvalidRequestError`.
* **Elixir 1.17 is the minimum supported version** (`elixir: "~> 1.17"` in `mix.exs`).
  Elixir 1.14, 1.15 and 1.16 are no longer supported or tested. Unit tests run on Elixir 1.17 /
  OTP 25, 1.18 / OTP 27, 1.19 / OTP 28 and 1.20 / OTP 29. The OTP minimum stays at 25.
* **Three client messages change shape:**
  `{:topic_metadata, topics, opts}` (with `allow_topic_creation:` in `opts`), sent by
  `KafkaEx.API.topics_metadata/3`; `{:network_request, request, node_selector, opts}`, which
  `KafkaEx.Client.send_request/4` now sends; and `{:cluster_metadata, opts}`, sent by
  `KafkaEx.API.cluster_metadata/1`. The old shapes `{:topic_metadata, topics, allow_topic_creation}`
  and `{:network_request, request, node_selector}` are no longer accepted. These messages go to
  `KafkaEx.Client.request/3`, not to the client process, so a mock client process no longer
  receives them; stub `KafkaEx.Client.request/3` instead.
* **Requests run in the calling process, not in the client process.** A slow or silent broker no
  longer holds up requests to other brokers or other partitions. Requests keep their order only
  within one caller; for one global order start the client with `request_concurrency: :serial`.
  Request logs are written by the caller, so their `pid` metadata is the caller's, not the client's.
* **A request that runs out of time answers `{:error, :timeout}` instead of exiting the caller.**
  Operations answer `{:error, %KafkaEx.Client.Error{error: :timeout}}` where they answered an
  `%Error{}` before, and `KafkaEx.API` turns it into `{:error, :timeout}` as for other errors. A last
  attempt that started just before the deadline may answer up to 0.5 s after it. A call to a client
  on a node that cannot be reached still exits, as before.
* **Calling the client with `GenServer.call(client, {op, …})` or `GenServer.call(client, :update_metadata)`
  is not supported**: the client logs a warning and answers `{:error, :unsupported_call}`. Use
  `KafkaEx.API`, or `KafkaEx.Client.request/3` for a raw client message. In place of `:update_metadata`,
  call `KafkaEx.API.metadata/3` with the topics you use.
* **`KafkaEx.API.cluster_metadata/1` waits for a metadata table.** While the client has none (its
  metadata store restarting or still loading), it waits up to its budget and then answers
  `{:error, :timeout}` instead of the last metadata it saw. `KafkaEx.API.list_groups/2` passes that
  error on. Every other request waits for the table the same way.
* **`KafkaEx.Client.send_request/4` with `:first_available` tries the next broker after a `:parse_error`.**
  When a broker answered unparsably and no later broker answers correctly, the result is
  `{:error, :broker_failed}` instead of `{:error, :parse_error}`. A raw `send_request/4` makes one walk;
  `KafkaEx.API.find_coordinator/3` repeats the walk, up to three attempts with the usual delays between
  them, so a single-broker cluster still gets three tries. Consumer-group coordinator discovery (through
  the metadata store) is unaffected.
* **Retried requests wait between attempts.** After a retryable error the client waits a growing,
  jittered delay before the next attempt: about 100 ms after the first, about 200 ms after the
  second, never more than 1 s and never past the request's deadline. The number of attempts is
  unchanged (3), and the last error is still returned when they run out.
* **A fetch from a preferred read replica (KIP-392) falls back to the leader within the same call.**
  After any error from the replica, the client forgets the replica and asks the leader at once,
  without a delay and without using up an attempt. A retryable replica error such as `:closed` used
  to be returned to the caller, with the leader asked only on the next fetch.
* **Every fetched partition has its own connection to its broker.** A long-poll on one partition no
  longer holds up a fetch of another partition on the same broker. A consumer of many partitions
  opens more sockets and runs more handshakes (one per partition, not one per broker); a fetch
  connection that sits idle is closed, as before.
* **`KafkaEx.API.metadata/2,3` and `KafkaEx.API.api_versions/2` try the next broker.** Each call walks
  the known brokers in random order until one answers, instead of asking one random broker. A walk in which
  no broker answers is repeated, up to three attempts with the usual delays between them. When every
  attempt fails after a broker was sent the request, the result is `{:error, :broker_failed}` instead of
  the last broker's error.
  A walk in which no broker was sent the request ends on `:no_broker`, and one in which every broker that
  was sent the request timed out ends on `:timeout`, as does one the deadline cuts short.
* **`KafkaEx.API.create_topics/4` and `KafkaEx.API.delete_topics/4` follow a controller move.** When the
  broker answers `:not_controller` for every topic, the client refreshes metadata and sends the request
  to the new controller, with the same attempts and delays as other retries. When every attempt gets
  `:not_controller`, the result is `{:error, :not_controller}` instead of `{:ok, result}` with
  `:not_controller` on each topic. A `:not_controller` on only some topics is returned as before.
* **Broker walks wait for a broker that is still connecting.** `KafkaEx.API.find_coordinator/3`,
  `KafkaEx.API.metadata/2,3`, `KafkaEx.API.api_versions/2` and `KafkaEx.Client.send_request/4` with
  `:first_available` wait for each broker's connection, up to `connect_timeout` and never past the
  request's deadline, instead of skipping a broker that is not connected yet. A broker that cannot be
  reached can therefore cost up to `connect_timeout` before the next one is tried. The client and the
  metadata store now walk the brokers with the same code. The client takes a connection to every
  candidate broker before the walk, so `send_request/4` with `:first_available` for a request outside
  the metadata role starts a connection process for each broker (sockets open only when a broker is
  tried). A broker's unparsable answer no longer logs a warning; the walk still moves on to the next
  broker and the result is unchanged.
* **`KafkaEx.API.produce/5` and `produce_one/5` with `partition: nil` take the partition count from
  the client's metadata.** They ask the broker only for a topic the client has no metadata for, instead
  of on every call. Partitions added to a topic are seen after the next periodic refresh
  (`metadata_update_interval`), as in the Java producer. `KafkaEx.API.topics_metadata/2,3` still asks
  the broker on every call. A topic deleted since the last refresh gives `{:error, :no_broker}` on
  the first call, as with an explicit partition, and `{:error, :topic_not_found}` on the next one.
* **Turning a decoded fetch response into `Fetch` / `Record` structs costs about a quarter of the CPU it did.**
  Records are built as structs directly instead of through `Record.build/1`, and `Fetch.filter_from_offset/2`
  filters and finds the last offset in one pass: for a 500-record response this step went from about 38,800 to
  10,700 reductions (121 to 37 µs) in a local measurement. Kayrock's wire decoding is not affected. The results
  are unchanged.

* **`KafkaEx.API.describe_group/3`, `metadata/2,3` and `list_groups/2` return errors as a bare atom**, like every
  other `KafkaEx.API` function: `{:error, :coordinator_not_available}`. Before, `describe_group/3` could return
  `{:error, {group_id, atom}}` or `{:error, %KafkaEx.Client.Error{}}`, `metadata/2,3` returned
  `{:error, %KafkaEx.Client.Error{}}` for broker and transport errors (with the unknown topics or topic ids in its
  `metadata`), and `list_groups/2` returned `{:error, {:node_error, node_id, reason}}`. The unknown topics and the
  failing broker are no longer part of the error.

### Removed

* `KafkaEx.Protocol.Kayrock.SyncGroup.ResponseDeserializer`, added in 1.2.0 to accept a null
  SyncGroup `user_data`, was removed; Kayrock 1.1.1 decodes it.
* `KafkaEx.Network.Behaviour`, the internal `KafkaEx.Network.Transport` behaviour and the unused
  `KafkaEx.Network.NetworkClient` functions (`create_socket/2,3,4,5`, `close_socket/1,3`,
  `send_sync_request/3`, `send_async_request/2`, `format_host/1`) were removed; connections call
  `NetworkClient.connect/4`, `write/2`, `read/2`, `activate/1` and `close/1`.
* Functions of the internal client modules were removed: the `KafkaEx.Client.RequestBuilder.*_request/2`
  builders (now one `RequestBuilder.build/3`), the `KafkaEx.Client.ResponseParser.*_response` functions that
  only called the protocol's `parse_response` (use `KafkaEx.Protocol.KayrockProtocol.parse_response/2,3`),
  and `KafkaEx.Client.RequestContext`.
* `KafkaEx.Protocol.Kayrock.Metadata.ResponseHelpers.check_for_errors/1`, which nothing called, was removed.
* The undocumented compile-time setting `config :kafka_ex, :protocol` was removed; the client always calls
  `KafkaEx.Protocol.KayrockProtocol`.

### Deprecated

* The `ConsumerGroup` option `:membership_update_timeout_ms` (consumer protocol) has no effect. It is still
  accepted and validated. The consumers of a KIP-848 member now read the member epoch from one shared value
  at every OffsetCommit and OffsetFetch, so the group manager no longer sends it to each consumer with
  `GenConsumer.update_membership/3`. A commit after an epoch bump carries the new epoch at once instead of
  waiting behind the consumer's fetch long-poll. `update_membership/3` is unchanged for consumers started
  without `:member_epoch_ref`.

### Fixed

* **A broker that refuses SASL authentication answers with the SASL error, not `:no_broker`.** A request sent
  to one broker whose SASL authentication failed (wrong or revoked password, rejected token) ended with
  `{:error, :no_broker}`. It now ends with the broker's verdict, such as `{:error, :sasl_authentication_failed}`,
  or one of the client's SASL configuration errors `:plain_requires_tls`, `:missing_token_provider` and
  `:invalid_token`, as `usage-rules.md` documents. Retries are unchanged: the SASL errors are retried wherever
  `:no_broker` was, so consumers and consumer groups still ride out a refusal (for example during a credential
  rotation). A broker that cannot be reached and other client-side failures, for example a network failure
  during SASL, an unreachable token provider or MSK IAM without AWS credentials, still give `:no_broker`, and
  requests that try several brokers (metadata, ApiVersions, coordinator lookup) still give
  `:no_broker` when every broker fails.
* **`KafkaEx.API.metadata/2,3` no longer crashes its caller when a Metadata reply fails to convert.**
  The reply parser rescued the failure into a shape the client did not handle, so the caller's
  process crashed with `CaseClauseError`. That failure is now returned as `{:error, :parse_error}`.
* **A classic consumer group member that stops on its own commits before it leaves the group.**
  When the member stopped after an error, it sent LeaveGroup first and its consumers made their
  final commits afterwards, which the broker rejected, so the partitions' next owner processed
  those messages again. The member now stops its consumers first, then leaves the group.
* **A classic consumer group stopped during a rebalance stops in time and leaves the group.** The
  member ran JoinGroup and SyncGroup inside its own process and started and stopped its consumers
  through the group's supervisor, so a stop that came during a rebalance waited the whole 25 s
  shutdown and was killed before LeaveGroup; the partitions then waited `session_timeout` to move.
  Join and sync now run in a linked helper process and the member owns its consumer supervisor.
  A stop during a join waits for it (at most 15 s, as the join holds the coordinator connection)
  and leaves with the member id the join returned, so a member stopped on its first join leaves
  the group too. The member answers
  `ConsumerGroup.generation_id/1` and the other queries during a rebalance, with the values of the
  generation it is leaving, and the join-retry and SyncGroup-retry backoffs no longer block it. The
  classic group's supervisor no longer has a `:consumer` child; a consumer supervisor that gives
  up stops the member with `{:shutdown, {:consumer_supervisor_down, reason}}`, reported by
  `member_terminated` as `{:consumer_supervisor_down, reason}`.
  LeaveGroup is best effort: the member waits at most 5 s for its reply (it waited up to the
  request budget), and its child `shutdown:` is its consumers' `:shutdown` plus those 5 s and a
  5 s margin, never under the old 25 s, so a long consumer drain is not cut off.
* **A KIP-848 member that stops during an assignment commits with its newest epoch.** An epoch the
  broker sent while consumers were still starting reached the consumers only once the assignment
  finished, so a stop in that window made the final commits with the previous epoch, which a
  broker without KIP-1251 rejects. The member now hands the newest epoch to its consumers before
  it stops them, unless one of them owns a partition the broker already took away.
* **A KIP-848 group member killed while it shuts down no longer leaves its shutdown heartbeat
  running.** The process that keeps the member in the group while its consumers stop was not
  linked to the member, so a member killed in that window (e.g. after its shutdown timeout) left it
  retrying heartbeats forever; with a client the member does not own, it kept a member the broker
  saw as alive, holding partitions nobody consumed. It now dies with the member.
* **`required_compression: [:zstd]` no longer requires `ezstd` on OTP 28+.** The boot check
  accepted only `ezstd`, so a client on OTP 28+ without it failed to start, although Kayrock
  uses the stdlib `:zstd` module there. The check now passes when `:zstd` or `:ezstd` loads.
* **`KafkaEx.stop_worker/1` accepts a worker name, as documented.** Passing a registered name
  raised `FunctionClauseError`; it now stops the worker. An unknown name returns
  `{:error, :not_found}`. The impossible `{:error, :simple_one_for_one}` is gone from the spec.

* **`metadata/2` with a list of topic names now fetches those topics instead of silently fetching all.**
  `KafkaEx.API.metadata(client, ["orders"])` read the list as options and requested every topic.
  It now behaves like `metadata(client, ["orders"], [])`. Modules that `use KafkaEx.API` get the
  same fix in `metadata/1`, plus a new `metadata/2` mirroring `metadata/3`.
* **A classic consumer group leader assigns every member's topics, each only to the members that
  subscribe to it (#616).** The leader assigned the partitions of its own topics to all members and
  ignored the topics the other members subscribe to. In a group whose members subscribe to different
  topics, such as during a rolling deploy that adds or removes a topic, a topic only the other members
  subscribe to went unconsumed, and members were given topics they do not subscribe to. The leader now
  reads each member's topics from JoinGroup (new `KafkaEx.Messages.JoinGroup.Member.subscribed_topic_names`).
  The default round robin skips members not subscribed to a partition's topic; a custom
  `:partition_assignment_callback` is called once per set of members subscribing to the same topics.
  Groups whose members all subscribe to the same topics are assigned as before.

## 1.2.0 (2026-11-07)

> Requires Kayrock 1.1.0 (`{:kayrock, "~> 1.1"}`). Upgrade KafkaEx in the same
> step as Kayrock: 1.1.3 already caps negotiation at the versions it implements,
> and this release adds the implementations for the newer versions. See
> `UPGRADING.md`.

### Added

* **KIP-848-era versions of existing APIs.** Metadata v10-v13, OffsetCommit v9-v10, OffsetFetch
  v7-v10 and FindCoordinator v4-v6 now have explicit implementations, and the negotiation cap is
  raised to match. Results are the same `KafkaEx.Messages.*` / `KafkaEx.Cluster.*` structs as
  before. The negotiated version is `min(broker max, cap)`, so **any broker that advertises the
  newer versions now uses them**, not only Kafka 4.x: from Kafka 2.5 onward at least one of these
  APIs moves up (e.g. Kafka 3.0 → Metadata v11, OffsetFetch v8, FindCoordinator v4; Kafka 3.7 →
  Metadata v12, OffsetCommit v9, OffsetFetch v9). Kafka 2.4 and older are unaffected. To keep an
  API on its previous version, pin it via `config :kafka_ex, :api_versions` (e.g.
  `%{metadata: 9, offset_fetch: 6, find_coordinator: 3}`).
* **Topic ids.** `KafkaEx.Cluster.Topic` has a new `topic_id` field (16-byte binary, `nil` when
  unknown). `ClusterMetadata.topic_name_by_id/2` and `topic_ids_by_name/2` look ids up, and
  `KafkaEx.API.metadata(client, nil, topic_ids: [id])` fetches metadata by id (Metadata v12+).
* **`:member_epoch` option** for `commit_offset` (OffsetCommit v9+) and `fetch_committed_offset`
  (OffsetFetch v9+, with `:member_id`), for groups using the consumer protocol. `:require_stable`
  is accepted for OffsetFetch v7+.
* **KIP-848 consumer group protocol APIs** (protocol + client only; `ConsumerGroup`/`GenConsumer`
  still use the classic protocol). `KafkaEx.API.consumer_group_heartbeat/3` sends
  ConsumerGroupHeartbeat v0-v1 (join with `member_epoch: 0`, heartbeat, leave with `-1`/`-2`;
  omitted fields are sent as "unchanged"; on v1 a member id is generated on join when none is
  given, per KIP-1082 - pass one from `KafkaEx.API.generate_member_id/0` instead, so a retried
  join reuses it rather than registering a second member; the `:stop` telemetry event reports the
  id that was sent, also on failure) and returns `KafkaEx.Messages.ConsumerGroupHeartbeat`, whose assignment is a
  list of `KafkaEx.Messages.TopicPartitions` (topic id, name resolved from cluster metadata when
  known) or `nil` when unchanged. `KafkaEx.API.describe_consumer_group/3` sends
  ConsumerGroupDescribe v0-v1 and returns a `ConsumerGroupDescription`. Both are routed to the
  group coordinator and re-discover it on `:not_coordinator` / `:coordinator_not_available`.
  Telemetry: `[:kafka_ex, :consumer, :consumer_group_heartbeat, :start | :stop | :exception]`.
  `KafkaEx.Support.Retry` gains `consumer_group_heartbeat_retryable?/1`,
  `consumer_group_heartbeat_rejoin_error?/1` and `consumer_group_heartbeat_terminal_error?/1`.
  Malformed `:topic_partitions` / `:member_epoch` return `{:error, :invalid_topic_partitions}` /
  `{:error, :invalid_member_epoch}` instead of raising inside the shared client process.
* **New optional fields** (`nil` for DescribeGroups results): `ConsumerGroupDescription` `type`,
  `group_epoch`, `assignment_epoch`; `ConsumerGroupDescription.Member` `member_epoch`, `rack_id`,
  `subscribed_topic_names`, `subscribed_topic_regex`, `target_assignment`, `member_type`;
  `PartitionAssignment.topic_id`.
* **`mix test.kafka4`**: integration tests against an `apache/kafka:4.4.0` KRaft broker started
  with Testcontainers (Docker required; tag `:kafka4`, excluded by default).
* **Per-partition consumer control** (groundwork for the KIP-848 consumer group runtime; the
  classic `ConsumerGroup` path is unchanged). `KafkaEx.Consumer.GenConsumer.Supervisor` gains
  `start_partition/3`, `stop_partition/2`, `stop_partitions/2`, `lookup_partition/2` and
  `partition_pids/1`. Consumers started with `start_partition/3` are `restart: :temporary`: the
  supervisor never restarts them, so the caller (the group manager) is their single owner. It
  passes the current membership on start, monitors the pid and decides what an exit means.
  `start_partition/3` returns `{:error, {:already_started, pid}}` for a running partition and
  `{:error, :static_partition}` for one given to `start_link/1`, and starts a custom
  `gen_consumer_module` with exactly the merged options (`which_children/1` reports that module).
  Children inherit the supervisor's `:shutdown`; without one they get `:max_wait_time` + 10 s, so a
  consumer stopped mid fetch long-poll still commits in `terminate/2`. `stop_partition/2` stops a
  consumer through `terminate/2` (which commits), kills it if it is still running after its
  `:shutdown` (no restart), and returns `{:error, :not_found}` for an unknown partition.
  `stop_partitions/2` stops several concurrently, so revoking N idle partitions takes about one
  long-poll, not N; its stop processes are monitored, not linked, so a caller that traps exits gets
  no `:EXIT` messages. A stop returns only once the consumer is dead. A malformed partition is
  `{:error, :invalid_topic_partition}`, not an exception; `start_partition/3` opts that are not a keyword list (or a non-keyword merged `:fetch_options`) return `{:error, :invalid_options}`. The lookups never block on the supervisor. Classic `start_link/1` children
  keep `restart: :transient`, but are now keyed by `{topic, partition}` instead of all sharing
  one id.
* **`GenConsumer` `:member_epoch` option and `update_membership/3`.** With a member epoch (KIP-848)
  the consumer loads offsets with OffsetFetch v9+ `member_id`/`member_epoch` and commits with
  OffsetCommit v9+ `generation_id_or_member_epoch`; without one, requests are exactly as before.
  `update_membership/3` (`:member_id`, `:member_epoch`) is a call that returns `:ok` once the
  update is applied, or `{:error, :invalid_membership | :noproc | :timeout}`, and never exits the
  caller. A consumer started without `:member_epoch` (classic) refuses it with
  `{:error, :invalid_membership}`, so it can never be moved onto the KIP-848 path. It queues behind an in-flight fetch long-poll; the default timeout is 60 s. A commit
  already in flight keeps the epoch it was built with. A `:stale_member_epoch` commit error is
  non-fatal when an epoch is set (offsets stay acked, the next commit uses the current epoch) and
  stays fatal for classic groups; after one, no commit is sent for a `:commit_interval` unless
  `update_membership/3` arrives first, instead of resending with the same epoch every fetch. A
  `:stale_member_epoch` on the startup OffsetFetch makes the consumer wait, with backoff (at least
  100 ms, even with `load_offsets_retry_backoff_ms: 0`), for `update_membership/3`. `:unknown_member_id` /
  `:fenced_member_epoch` there no longer raise: the consumer casts
  `{:rejoin_required, reason, member_epoch}` to `:group_manager_pid` and exits with
  `{:shutdown, {:rejoin_required, reason}}`. An invalid `:member_epoch` (or one without
  `:member_id`) makes `start_link/5` return `{:error, :invalid_membership}`.
  `commit_offset` with `:member_epoch` on OffsetCommit below v9 (e.g. an `:api_versions` pin)
  returns `{:error, :invalid_api_version}` instead of silently dropping the epoch; a GenConsumer
  treats that as a terminal commit error.
* **`group_protocol: :classic | :consumer` option for `KafkaEx.Consumer.ConsumerGroup.start_link/4`.**
  `:classic` is the default and unchanged; `:consumer` runs the group on the KIP-848 consumer group
  protocol (Kafka 4.0+) with `ConsumerProtocolManager` (below). Any other value returns
  `{:error, {:invalid_option, :invalid_group_protocol}}` before anything starts. Options the
  selected protocol does not use (`:heartbeat_interval`, `:session_timeout`,
  `:session_timeout_padding`, `:rebalance_timeout`, `:partition_assignment_callback`, ... under
  `:consumer`; `:server_assignor`, `:rack_id`, `:subscribed_topic_regex`, ... under `:classic`)
  are listed in a single warning at start and ignored; the classic-only ones are not passed on to
  a `:consumer` group's consumers. `:rack_id` is optional (default `nil`, no rack id sent). A
  `:consumer` group fails fast, never falling back to `:classic`, on a cluster without the
  protocol: it does not start (`:consumer_group_protocol_not_supported`) when the broker does not
  advertise ConsumerGroupHeartbeat v1+ (Kafka < 4.0, including the 3.7-3.9 early access, which
  advertises only v0), and stops at its first heartbeat with a terminal `:unsupported_version`
  when a 4.x broker has the protocol disabled (`consumer` missing from
  `group.coordinator.rebalance.protocols`, or the `group.version` feature not finalized at 1+, as
  after an in-place upgrade from 3.x). Both log that `group_protocol: :classic` should be used
  until the cluster is upgraded (Java's `CONSUMER_PROTOCOL_NOT_SUPPORTED_MSG`) and name the
  broker-side prerequisites, `group.version` included. `t:ConsumerGroup.option/0` types every
  documented `start_link/4` option. New `ConsumerGroup.group_protocol/1`. README section
  "Next-generation consumer groups (KIP-848)" and an UPGRADING guide to the in-place rolling
  migration from `:classic`. `mix test.kafka4` covers a classic and a `:consumer` member sharing
  a group on Kafka 4.4.0, then the classic one leaving, without lost records; the `:consumer`
  member runs with `auto_offset_reset: :latest` and must resume on every partition from the
  classic member's committed offsets, and its own commits must reach the end offsets.
* **`KafkaEx.Consumer.ConsumerGroup.ConsumerProtocolManager`**: the KIP-848 ("consumer" group
  protocol, Kafka 4.0+) member state machine, modelled on the Java 4.4
  `ConsumerMembershipManager`. Selected with `group_protocol: :consumer` (above); the classic
  `Manager` path is unchanged. It generates the member id
  once (KIP-1082) and keeps it across join retries and rejoins; heartbeats on the broker's
  `heartbeat_interval_ms`, one in flight, sending only changed fields (full request after the
  join and after errors); reconciles a new target incrementally (revoke and report first, then
  assign, then move kept partitions to the new epoch with `update_membership/3`, then
  acknowledge), resolving topic ids by Metadata in the background (a slow lookup never blocks
  heartbeats; ids a lookup fails for, whatever the error, are skipped and the others looked up
  again) and never assigning a topic whose name is unknown; on `:fenced_member_epoch` /
  `:unknown_member_id` releases its partitions without committing and rejoins with epoch 0;
  retries `:topic_authorization_failed` without leaving the group (as Java does); stops on
  terminal errors; leaves with epoch `-1` (`-2`
  for a static member) after stopping its consumers, heartbeating while they stop so a slow
  shutdown does not outlast the session timeout (as Java does), also when stopped while still joining or
  rejoining (the broker may already have registered the member: as in Java, only a fenced or
  failed member skips the leave). Consumer starts, restarts included, run off the manager's
  process, so a slow start (the consumer's own client connecting) never delays heartbeats, and
  each consumer is monitored as soon as it starts, so an early exit keeps its reason. A crashed
  consumer is restarted with a backoff that doubles across crashes, including starts that fail
  (reset after a minute of uptime), and also when its partition briefly leaves the target and
  comes back while a revoke runs. Options: `:server_assignor`,
  `:rebalance_timeout_ms`, `:subscribed_topic_regex`, `:group_instance_id` (falling back to the
  `:group_instance_id` application config, as the classic `Manager` does, so switching
  `group_protocol` keeps a static member static), and an optional
  `:rack_id` (rack awareness is off by default: with `nil` no rack id is sent).
* **Telemetry**: `[:kafka_ex, :consumer, :member_joined]`, `[:kafka_ex, :consumer, :reconcile]`
  (revoked/assigned counts), `[:kafka_ex, :consumer, :member_fenced]`,
  `[:kafka_ex, :consumer, :member_left]` and `[:kafka_ex, :consumer, :partition_stopped]` (a
  consumer stopped on its own and its partition is not consumed until reassigned) for KIP-848
  members.
* **`GenConsumer.Supervisor.stop_partition/3` and `stop_partitions/3`** take `lost: true`: the
  consumer is stopped with `{:shutdown, :partition_lost}` and a `GenConsumer` skips its final
  commit (a fenced member's epoch is no longer valid).
* **KIP-848 coordinator re-discovery after a connection failure.** A ConsumerGroupHeartbeat
  that fails at the connection (`:timeout`, `:closed`, `:no_broker`, ...) now drops the cached
  group coordinator, so the next attempt runs FindCoordinator instead of retrying a dead broker
  until the periodic metadata refresh (Java marks the coordinator unknown on a disconnect the
  same way). New `KafkaEx.Support.Retry.coordinator_connection_error?/1`. A member heartbeat
  (epoch > 0) whose reply is lost (`:timeout`, `:closed`, `:econnreset`, `:transport_error`,
  `:parse_error`) is not resent by the client: the broker may already have bumped the epoch, and
  the incremental request resent unchanged would be fenced. The manager resends it in full, with
  the owned partitions, as Java does (`Retry.consumer_group_heartbeat_send_once?/1`). Joins and
  leaves are still retried by the client. Classic group requests are unchanged.
* **KIP-848 `GenConsumer`s commit an `auto_offset_reset` position.** A consumer with a
  `:member_epoch` that starts from `auto_offset_reset` (no committed offset) commits that
  position with its next commit, `terminate/2`'s included, even if no record was processed.
  Before, a partition moved to another member before its first record (common with incremental
  KIP-848 reassignment) was reset again by the new owner, and with `:latest` (the default) the
  records written in between were never consumed. Classic consumers are unchanged.
* **`KafkaEx.ChaosTestHelpers.start_kafka4_infrastructure/1`**: an `apache/kafka:4.4.0` broker
  behind Toxiproxy, for chaos tests of the KIP-848 protocol.

### Changed

* OffsetCommit/OffsetFetch v10 name topics by id. When the topic's id is not in the client's
  metadata, KafkaEx sends v9 (by name) instead, however v10 was chosen (negotiated, app config,
  a GenConsumer `:api_versions` pin or a per-call `:api_version`).
* **Direct `KafkaEx.API.commit_offset/5` callers: a commit with a generation for a group the
  coordinator does not know now returns `{:error, :group_id_not_found}` on OffsetCommit v9+,
  where v0-v8 returned `{:error, :illegal_generation}`.** A stale generation in a live classic
  group still returns `:illegal_generation`, and a simple commit (generation `-1`) is unaffected.
  If you match on `:illegal_generation` to detect a lost membership, match `:group_id_not_found`
  too. GenConsumer already does: it treats `:group_id_not_found`, `:stale_member_epoch` and
  `:fenced_member_epoch` as rejoin-required commit errors.
* `:unknown_topic_id` (a stale topic id, e.g. after a topic was recreated) refreshes metadata
  and is returned rather than resent with the same id; GenConsumer's commit retry then rebuilds
  the request with the fresh id.
* `KafkaEx.API.metadata/2` with `topic_ids:` returns an error when any id can't be returned,
  instead of `{:ok, ...}` without those topics: `:unknown_topic_id` for an id the broker doesn't
  know, `:topic_authorization_failed` for one the caller may not describe. The error metadata
  carries `topic_ids` and per-id `topic_errors`. Malformed ids return `{:error, :invalid_topic_ids}`,
  and combining `topics` and `topic_ids` in one call returns `{:error, :mixed_topic_names_and_ids}`
  (Kafka ignores the names when any id is set).
* `KafkaEx.API.metadata/2,3` specs now include the `%KafkaEx.Client.Error{}` that broker and
  network errors have always been returned as (only invalid options are bare atoms).
* `KayrockProtocol.parse_response(:offset_commit | :offset_fetch, v10_response)` without a
  `:topic_name_resolver` returns `{:error, :topic_name_resolver_required}` instead of an
  `:unknown_topic_id` indistinguishable from a broker miss. `KafkaEx.Client` always passes one.
* `metadata/2,3` no longer wipes the client's cached metadata. A targeted lookup returns only the
  requested topics as before, but now merges them into the cache instead of replacing it, so
  other known topics, the cached group coordinators and open broker connections are kept.
* `commit_offset/5` and `fetch_committed_offset/5` return `{:error, :invalid_member_epoch}` /
  `{:error, :invalid_generation_id}` / `{:error, :invalid_member_id}` for a non-integer (or
  out-of-int32) `:member_epoch` / `:generation_id` or a non-binary `:member_id`, instead of
  raising inside the client process.
* ConsumerGroup resets its member id (as well as its generation) when a commit returns
  `:group_id_not_found`, saving a JoinGroup round trip: the group, and the id with it, is gone.

### Fixed

* **Classic members of a group migrating to the KIP-848 protocol no longer fail SyncGroup.** On
  Kafka 4.x, once a consumer-protocol member has joined a classic group, the coordinator sends
  the classic members' assignment with a null `user_data` (nullable in Kafka's schema). Kayrock
  decoded it as non-nullable bytes and raised, the client returned `:parse_error`, and the classic
  member stopped after its SyncGroup retries. SyncGroup v0-v4 responses are now decoded by
  `KafkaEx.Protocol.Kayrock.SyncGroup.ResponseDeserializer`, which accepts a null `user_data`
  and otherwise returns exactly what Kayrock did.
* **A dropped broker connection no longer stops a consumer group.** When a broker closed an
  idle connection, the next request on that socket failed with `:einval` instead of `:closed`.
  `:einval` is not treated as transient, so a Heartbeat or JoinGroup took it as fatal and the
  consumer group (supervised with `max_restarts: 0`) shut down instead of reconnecting. A
  peer-closed socket is now reported as `:closed`, so the existing retry and rejoin logic applies.
* `commit_offset/5` with `member_id: nil` or `generation_id: nil` (OffsetCommit v1+) no longer
  crashes the shared client process: `nil` is sent as "not given" (`""` / `-1`). A GenConsumer
  started on its own (`GenConsumer.start_link(Mod, group, topic, partition)`, no consumer group)
  commits exactly that, so its first commit took the client down.

## 1.1.3 (2026-10-30)

Upgrade KafkaEx to this release before upgrading Kayrock to 1.1.0. The Kayrock
dependency requirement remains `~> 1.0`; this release keeps using the protocol
versions KafkaEx already implements.

### Fixed

* **Never automatically negotiate an API version KafkaEx doesn't implement.** Version
  negotiation now uses `min(broker max, Kayrock max, KafkaEx implemented max)`. Upgrading
  Kayrock can no longer select newer protocol versions with renamed fields or topic IDs
  that KafkaEx's request builders and response parsers do not support (#602).
* **Refresh stale coordinators on per-group DescribeGroups errors.** Errors returned as
  `{group_id, error_atom}` now preserve the Kafka error instead of becoming `:unknown`,
  allowing the client to refresh the coordinator and retry when appropriate (#599).
* **Consumer groups survive longer recoverable JoinGroup failures.** Recoverable join
  errors no longer stop the group after six attempts (about 25 seconds of backoff).
  Retries use exponential backoff, starting at 1 second and capped at 10 seconds by
  default. The per-group `:join_retry_base_delay_ms` and `:join_retry_max_delay_ms`
  options configure these delays (#601). The backoff calculation also remains safe
  after more than 1024 failed attempts, avoiding an `ArithmeticError` during a long
  outage.

## 1.1.2 (2026-09-09)

### Changed (Breaking)

* **`acks` / `required_acks` now reaches the broker.** Since 1.0 every produce ran at `acks: -1`
  regardless of the option. `required_acks: 1` now means leader-only and `required_acks: 0` means
  fire-and-forget (records can be lost, `base_offset: nil`). Pass `acks: -1` to keep the old
  behaviour. `:acks` is canonical; `:required_acks` is a deprecated alias (removed in 2.0).

### Fixed

* **The `acks` option is honoured again (regression since 1.0).** Resolved once to the wire;
  invalid values are rejected with `{:error, :invalid_acks}` instead of crashing Kayrock's int16
  encoder; `:all` / `:any` map to `-1`.
* **`acks: 0` fire-and-forget works.** Sent asynchronously, never retried, returns
  `base_offset: nil`. A failed async send closes the socket, and the client now handles
  `{:tcp_error}` / `{:ssl_error}` plus a catch-all `handle_info/2` instead of crashing on an
  unmatched message.
* **A key could silently change partition during a leader move.** Metadata parsing dropped every
  partition the broker reported with an error, shrinking the count the default partitioner keys
  off — so the same key could land on a different partition. Partitions carrying a leader-move
  error are now retained with the reported leader (`-1` = leader unknown),
  `ClusterMetadata.select_node/2` answers `{:error, :leader_not_available}` for them, and
  `PartitionInfo` carries the broker's `error_code`.
* **`:no_broker` says why in the log.** Unknown topic vs. leaderless partition vs. unknown node are
  now distinguished (logged at debug); the returned error is unchanged.
* **A moving partition leader no longer takes down the whole consumer group.** `GenConsumer` used to
  stop on any fetch error but `:offset_out_of_range`, and because `ConsumerGroup` supervises with
  `max_restarts: 0`, one partition losing its leader killed the whole group. The fetch loop now
  retries transient errors — leader moves, `:no_broker`, timeouts, and non-atom SSL reasons (mapped
  to a retryable `:transport_error`) — with jittered backoff (`:fetch_retry_base_delay_ms` to
  `:fetch_retry_max_delay_ms`) instead of stopping, matching brod, KafkaJS and librdkafka. A
  partition stuck past `:fetch_unavailable_warn_ms` (default 30s) is surfaced once via a
  `Logger.error` and a `[:kafka_ex, :consumer, :partition_unavailable]` telemetry event. A failed
  `:offset_out_of_range` reset backs off instead of raising a `MatchError`.

## 1.1.1 (2026-07-24)

### Fixed

* **Client tracks metadata only for topics it actually uses.** Previously the periodic refresh
  folded every topic ever seen into one request and health-gated the whole set, absorbing the entire
  cluster catalog and never pruning it — so one deleted topic stormed `:error` logs every cycle *and*
  discarded the whole refresh, including fresh leader data for in-use topics (a liveness bug). The
  client now refreshes only used topics, merges whatever it gets, and logs unavailable used topics
  edge-triggered (`:warning`/`:info`) instead of `:error` every cycle. **Behavior change:** the
  catalog is no longer kept warm; first use of a new topic costs one metadata fetch.

* **Metadata refresh no longer stalls the client on a deleted-but-tracked topic.** A permanently
  missing tracked topic re-ran the full retry ladder (~600ms of sleeps) inside the client on every
  refresh; the retry-sleep now runs only the first time a topic goes missing. **Known limitation:**
  the tracked-topic set is not yet pruned, so an ever-growing set of distinct topic names accumulates
  for the client's lifetime; pruning is planned.

* **A consumer that starts its own client scopes it to its own topic.** A `GenConsumer` with no
  shared `:client` now seeds the client it starts with `initial_topics: [topic]`, so its first
  metadata refresh covers just that topic instead of the whole cluster catalog — avoiding N
  simultaneous whole-catalog fetches at group startup.

## 1.1.0 (2026-07-21)

### Added

* **Rack-aware fetching (KIP-392).** Consumers can now route fetches to the
  closest in-rack replica, eliminating cross-AZ traffic on multi-AZ Kafka
  deployments (most notably AWS MSK, where cross-AZ data transfer is billed).

  New `:client_rack` option on `KafkaEx.Consumer.GenConsumer.start_link/5`
  (also accepted by `KafkaEx.Consumer.ConsumerGroup.start_link/4`):

  ```elixir
  KafkaEx.Consumer.ConsumerGroup.start_link(MyConsumer, "my-group", ["my-topic"],
    client_rack: System.get_env("AZ_ID")  # e.g. "use1-az2"
  )
  ```

  Under the hood, each Fetch v11+ request includes the consumer's rack id;
  the broker's `RackAwareReplicaSelector` responds with `preferred_read_replica`
  pointing at a same-rack replica; the client caches that hint per
  topic-partition in `KafkaEx.Cluster.ClusterMetadata` and routes
  subsequent fetches to the preferred broker. Requires Kafka 2.4+ brokers
  with `replica.selector.class=org.apache.kafka.common.replica.RackAwareReplicaSelector`
  configured.
* **Static consumer-group membership (KIP-345).** New `:group_instance_id` option on
  `KafkaEx.Consumer.ConsumerGroup` (resolved `opts > app-env > nil`, default off). When set, the
  member presents a stable instance id on JoinGroup/SyncGroup/Heartbeat and **does not send
  LeaveGroup on shutdown**, so the broker retains its partition assignment across a restart
  (until `session.timeout.ms`) instead of rebalancing. Requires Kafka >= 2.3; a too-old broker
  logs a warning and the consumer runs dynamically. A duplicate id is fenced
  (`:fenced_instance_id` → terminal stop, `member_terminated{terminal_class: :fenced}`).

* **Per-attempt request timeout is now configurable via `:request_timeout`** (default
  `15_000` ms) — the `Socket.recv` deadline for a single synchronous broker request attempt
  (metadata, offset commit/fetch, produce ack, …). Consumer-group JoinGroup/SyncGroup/Heartbeat
  derive their own, longer per-attempt deadlines (rebalance/session window; heartbeat_interval).

* **Retry backoff now applies ±20% jitter (KIP-580)** in `KafkaEx.Support.Retry.with_retry/2`,
  decorrelating retries across many consumer-group members after a shared coordinator/broker blip.

* **Cluster-wide `list_groups/2` admin API (#565).** `KafkaEx.API.list_groups/1,2` fans a
  ListGroups request out across all brokers and returns `KafkaEx.Messages.ConsumerGroupListing`
  structs; all-or-nothing (`{:error, {:node_error, node_id, reason}}` if any broker fails). Adds
  the ListGroups protocol op (v0–v3).

### Fixed

* **`KafkaEx.Consumer.Stream` auto-commit no longer commits past the last delivered offset.**
  A stream consumed with `Enum.take/2` spanning more than one fetch batch could commit an offset
  beyond the last record the caller actually received (the reduce accumulator was captured once and
  read stale on every batch), so a restart resumed past the gap — silent data loss. The stream now
  commits a batch's offset only once it is proven fully delivered (deferred by one poll); a
  truncated `Enum.take` leaves the last partial batch uncommitted, re-delivered on restart
  (at-least-once). Pre-existing since the v1.0 Kayrock release.

* **Consumer-group cold start no longer times out (JoinGroup/SyncGroup socket timeouts).**
  JoinGroup/SyncGroup previously fell back to the `1000` ms generic socket-recv timeout, while the
  broker legitimately holds a JoinGroup response for up to `group.initial.rebalance.delay.ms`
  (default 3 s) on a cold/empty group — so the first member reliably timed out and never joined.
  (The library's own `config.exs` value never propagated to consumers, so the effective default
  was the `1000` ms code fallback.) JoinGroup's per-attempt deadline is now `rebalance_timeout +
  5000` and SyncGroup's is derived from the session window; both are sent **send-once** at the
  client, with `ConsumerGroup.Manager` owning rejoin — matching the Java/kafka-python/librdkafka
  model. The outer `GenServer.call` budget is derived from the per-attempt deadline so the two can
  no longer mismatch (the #357 class of bug). A socket recv-timeout is no longer retried inside the
  synchronous client loop; protocol errors keep their retry + metadata/coordinator refresh.

* **The abnormal heartbeat-crash rejoin loop is now bounded (#560).** When a
  consumer-group member's heartbeat process dies abnormally — an uncatchable
  `:kill`, OOM, or unstructured crash — the manager rejoins in place, but if it
  keeps dying more than `crash_rejoin_max_restarts` times within
  `crash_rejoin_window_ms` (defaults `10` / `60_000` ms; OTP
  `max_restarts`/`max_seconds` semantics) the member now stops terminally
  instead of looping forever. **Behavior change:** such a member previously
  looped indefinitely (silent, consuming nothing); it now stops, emits
  `[:kafka_ex, :consumer, :member_terminated]` with reason `{:crash_loop, _}`,
  and is torn down by its supervisor — delegating recovery to *your* supervisor.
  Set `crash_rejoin_max_restarts: :infinity` to restore the old unbounded
  behavior. A `ConsumerGroup` started **without** a supervising parent now stops
  on a crash-loop instead of looping — see UPGRADING.md. New observability: a
  `[:kafka_ex, :consumer, :heartbeat_crash]` event fires on each abnormal-crash
  rejoin (with `crashes_in_window`) for pre-terminal alerting, and
  `member_terminated` metadata gains a low-cardinality `terminal_class` atom
  (`:fenced | :auth | :crash_loop | :crashed | :error | :client_died | :other`)
  for alert routing.

### Deprecated

* **`:sync_timeout` is deprecated in favour of `:request_timeout`** and will be removed in
  KafkaEx 2.0. It remains honored as an alias; setting it without `:request_timeout` logs a
  one-time deprecation warning at client boot. See UPGRADING.md.

### Changed

* **Consumer-group defaults aligned with the Apache Kafka 3.0+ consumer.**
  `session_timeout` default is now `45_000` ms (was `30_000`; matches KIP-735, which raised
  `session.timeout.ms` to cut spurious rebalances) and `heartbeat_interval` is now `3_000` ms
  (was `5_000`; the canonical Kafka pairing, ≈ 1/15 of the session). The derived
  `rebalance_timeout` default (`session_timeout × 3`) is therefore `135_000` ms. **Behavior
  change:** a dead member is now detected after ~45 s of missed heartbeats instead of ~30 s
  (fewer spurious rebalances on transient hiccups), and heartbeats are sent more frequently.
  Override `:session_timeout` / `:heartbeat_interval` to restore the old values. See UPGRADING.md.

* **Data-plane requests fail fast on fatal broker errors.** Metadata / offset / find_coordinator /
  admin requests previously retried *any* error inside the client's synchronous loop; they now
  retry only transient/leadership errors — including transient connection drops (`:closed` /
  `:econnreset` / `:not_connected` / `:timeout`) and leadership/coordinator errors (with
  metadata/coordinator refresh) — and return fatal codes (`:topic_authorization_failed`,
  `:unsupported_version`, `:invalid_request`, …) immediately instead of burning the retry budget.
  Mirrors Java's `RetriableException` vs fatal `KafkaException`.

## 1.0.1 (2026-06-26)

### Breaking Changes

* **`KafkaEx.API.start_client/1` no longer registers globally by default.**
  Previously `start_client()` (no `:name` argument) silently registered
  the GenServer as `KafkaEx.Client`, while the documented `:name` option
  was ignored. Two callers collided with `:already_started`.

  Now `start_client()` returns `{:ok, pid}` unnamed. To preserve the old
  behavior explicitly:

  ```elixir
  KafkaEx.API.start_client(name: KafkaEx.Client)
  ```

  `:name` accepts any `GenServer.name()` shape: an atom,
  `{:global, term}`, or `{:via, Module, term}`. See UPGRADING.md for the
  full migration. Most callers bind the returned pid
  (`{:ok, client} = start_client(...)`) and are unaffected.

* **Consumer `auto_offset_reset` now defaults to `:latest`** (was `:none`),
  matching the Kafka/Java client default, and `:none` now *raises* instead of
  silently starting a fresh consumer group from the earliest offset. This only
  affects a consumer with no valid committed offset that does not set
  `auto_offset_reset` explicitly: a new consumer group now consumes only new
  messages (previously it silently replayed the whole topic), and an
  out-of-range offset now resets to latest (previously it raised). Set
  `auto_offset_reset: :earliest` to keep replaying from the beginning, or
  `:none` for the strict raise-on-bad-offset behavior. An invalid value now
  fails fast at consumer start. See UPGRADING.md.

### Fixed

* **`KafkaEx.API.start_client/1` and `child_spec/1` now merge `config.exs`
  defaults and accept the documented `:brokers` option (#538).** Previously
  `start_client(brokers: [...])` crashed with `InvalidConsumerGroupError: nil`
  because config defaults were never merged and the `:brokers` key was ignored
  (the client read `:uris`). `:brokers` is now the canonical key; `:uris` is a
  deprecated-but-working alias. `start_client/1` returns
  `{:error, :invalid_consumer_group}` on a bad group; `child_spec/1` raises
  `KafkaEx.InvalidConsumerGroupError` at spec-build time.

* **`KafkaEx.API.fetch/5` (and `KafkaEx.Consumer.Stream`) hang at logend.**
  Previously the GenServer.call default timeout (5s) and the per-broker
  `Socket.recv` timeout (1-3s from `sync_timeout` config) were not
  aligned with the user-supplied `:max_wait_time` (default 10s). The
  broker held the long-poll for up to 10s; both upper timeouts fired
  first, causing `socket close → reconnect → retry` 3 times, every
  retry hitting the same mismatch.

  Now `KafkaEx.API.fetch/5` derives both timeouts from `:max_wait_time`
  automatically (network_timeout = `max_wait_time + 5_000`,
  call_timeout = `network_timeout × 3 + 5_000`). The `× 3` multiplier
  covers the Client's retry budget so the GenServer.call does not exit
  while retries are still in flight. Users who bumped `sync_timeout` as
  a workaround can revert.

  Two related stream bugs also fixed:
  - `KafkaEx.Consumer.Stream` no longer silently spins when a fetch
    returns an error and `no_wait_at_logend: false`. The stream
    halts and emits a `Logger.warning` with the error code.
  - `auto_commit: true` + error response no longer raises `KeyError`
    on `fetch_response.message_set`. `need_commit?/2` returns false
    for error responses, so no commit is attempted.

* **KIP-394 two-step `JoinGroup` no longer retries on `:member_id_required`
  (#541).** The generic retry loop treated `:member_id_required` as a
  transient error and blindly re-sent the identical request, which the
  broker rejected again. `JoinGroup` now uses a dedicated
  `KafkaEx.Support.Retry.join_group_retryable?/1` classifier that returns
  `false` for `:member_id_required`, so the two-step path swaps in the
  broker-assigned `member_id` and rejoins as KIP-394 intends. Required for
  correct interop with Kafka 2.3+ under
  `group.initial.rebalance.delay.ms`.

* **Consumer-group heartbeat and SyncGroup errors now rejoin or stop
  cleanly instead of crashing the group (#554, #555).** Previously
  `:illegal_generation` / `:unknown_member_id` / `:fenced_instance_id`
  reached the manager as a generic error and crashed it under the
  `one_for_all` / `max_restarts: 0` consumer-group supervisor, escalating
  one member's stale generation into a group-wide rebalance. Now, matching
  brod's identity handling (terminal codes follow the Java client):

  - `:illegal_generation` → rejoin keeping `member_id` (only the
    generation is stale).
  - `:unknown_member_id` → rejoin after clearing `member_id` (the
    coordinator forgot the member; the broker assigns a fresh one).
  - `:fenced_instance_id` (KIP-345) and `:group_authorization_failed` →
    clean terminal stop without rejoining (rejoining would split-brain
    the static slot or fail authorization again).

  Stale heartbeat-timer EXITs (from a timer already replaced during a
  rebalance) are dropped instead of acted on. A `{:heartbeat_rejoin,
  reason}` reason is emitted on the `[:kafka_ex, :consumer, :rebalance]`
  telemetry event.

* **Client retry loop preserves the real transport error atom (#544).**
  A `recv` timeout to a broker was mapped to `:unknown`, which crashed the
  consumer-group manager via `SyncGroupError` (the rebalance-storm root
  cause). The actual transport atom (`:timeout`, `:closed`, …) is now kept
  so it is classified and recovered correctly.

* **Consumer-group sync recovery is bounded, not crash-on-error (#546).**
  Recoverable `SyncGroup` errors now rejoin with a bounded retry budget and
  generation reset between attempts instead of raising and tearing down the
  group supervisor.

* **The group coordinator is re-discovered on `:not_coordinator` /
  `:coordinator_not_available` (#547).** Previously a stale cached
  coordinator was reused after the coordinator moved (rolling restart),
  so every subsequent request failed. The cached coordinator is now
  invalidated and rediscovered.

* **OffsetCommit / OffsetFetch correctness — no silent loss or duplicate
  processing (#548).** The stream halts on a fatal commit error instead of
  looping and reprocessing; `load_offsets` retries retryable errors
  (including `:unstable_offset_commit`, KIP-447) and raises on
  fatal/exhaustion instead of silently resetting to the earliest offset.

* **Broker connect is bounded by a timeout instead of blocking
  indefinitely (#556).** Connecting to an unreachable broker no longer
  hangs the client; the connect is bounded by `:connect_timeout`
  (default 10s).

* **Transaction control batches are dropped from fetch results, and the
  fetch offset advances past them (#557).** Control batches (transaction
  commit/abort markers) were surfaced to consumers as records; they are now
  filtered out. A fetch that contains only control batches still advances
  the consumer/stream offset past them (via the batch metadata) instead of
  re-fetching the same offset forever.

### Internal

* Consumer-group / config test stabilization: eliminated the `on_exit`
  teardown `:noproc` race class via `KafkaEx.TestSupport.ProcessHelpers`
  and stabilized three flaky consumer-group / config tests (#549, #553).
* `load_offsets` startup retry now rides the unified
  `KafkaEx.Support.Retry.with_retry/2` with exponential backoff (#551).
* Renamed the `KafkaEx.Support.Retry` option `:max_retries` to
  `:max_attempts` for consistency with the retry-count semantics (#552).
* Migrated the test suite's mocking from Hammox to Mimic (`mimic ~> 1.7`),
  dropping the unused `KafkaEx.NetworkClientMock`. No runtime/production
  changes. (#534)
* Added regression test coverage pinning previously-untested behavior:
  remote-close (`:tcp_closed`/`:ssl_closed`) handling and its telemetry in
  `KafkaEx.Client` (#449), init fail-fast when all brokers are unreachable
  (#298), and cross-topic response identity on a single client (#445). (#535)

## 1.0.0

Single release entry accumulates all post-rc.2 work. RC tags along the
way (rc.3, rc.4, …) share this entry — individual rc entries are not
maintained.

### Breaking Changes

* **Produce headers API** — the `headers:` option on
  `KafkaEx.API.produce/4,5`, `produce_one/4,5`, and `produce_sync/4,5`
  now requires `[%KafkaEx.Messages.Header{}]` structs instead of
  `[{binary, binary}]` tuples. Brings the produce path in line with
  the fetch path, which already returned `%Header{}` structs.

  Before:
  ```elixir
  KafkaEx.API.produce(client, "t", 0, [
    %{value: "v", headers: [{"key", "val"}]}
  ])
  ```

  After:
  ```elixir
  alias KafkaEx.Messages.Header
  KafkaEx.API.produce(client, "t", 0, [
    %{value: "v", headers: [Header.new("key", "val")]}
  ])
  ```

  Silent-at-compile, fails-at-runtime with `FunctionClauseError` —
  see UPGRADING.md for the migration pattern.

### Fixed

* **Consumer group no longer silently consumes on stale generation**
  after a non-retryable `OffsetCommit` error. Previously
  `:illegal_generation` (and siblings) were logged and swallowed;
  the consumer kept running on a stale generation until the next
  heartbeat happened to also fail, potentially many seconds of
  zombie operation. Now classified across three paths matching
  Java `ConsumerCoordinator`, librdkafka `rdkafka_cgrp`, brod
  `brod_group_coordinator`, and kafka-python:

  - **Terminal** — `:fenced_instance_id` (KIP-345),
    `:group_authorization_failed`, `:topic_authorization_failed`,
    `:offset_metadata_too_large`, `:invalid_commit_offset_size`.
    Consumer stops without rejoining.
  - **Fatal** — `:illegal_generation`, `:unknown_member_id`.
    GenConsumer casts `{:rejoin_required, reason, stale_gen}` to
    the group manager (with mailbox coalescing for multi-partition
    storms), self-stops with `{:shutdown, {:rejoin_required, _}}`.
    Manager resets member_id / generation_id and rebalances. Under
    `restart: :transient` the supervisor does not respawn the
    stopped worker; the rebalance spawns a fresh one.
  - **Retryable** — `:rebalance_in_progress` (flag-and-wait;
    heartbeat path drives the eventual rebalance, matching Java),
    `:unstable_offset_commit` (KIP-447), and standard transient
    errors.

  At-least-once semantics preserved. See
  [UPGRADING.md](./UPGRADING.md) for details.

* **Bootstrap crash** when `api_version` was set explicitly and the
  broker map was empty — the client now honors the explicit
  override instead of returning `:api_not_supported_by_broker`.

* **Record-header encoding** in V3+ record batches (per-record
  headers were previously dropped).

* **Version-0 falsy bug** in `get_api_version` — V0 was treated as
  "unset" and fell through to the hardcoded default.

### Added

* **KIP-394 two-step JoinGroup.** Client auto-retries `JoinGroup`
  with the broker-assigned `member_id` on `:member_id_required`.
  Required for interop with Kafka 2.3+ under
  `group.initial.rebalance.delay.ms`.

* **KIP-345 batch LeaveGroup V3+.** `LeaveGroup` sends the `members`
  array for V3+ brokers.

* **3-tier API version resolution.**
  1. Per-request `:api_version` option
  2. Application config `api_versions: %{...}` map
  3. Broker-negotiated max (`min(broker_max, kayrock_max)`)

  Replaces hardcoded defaults that ignored broker capability.
  Previously produce/fetch used v3 regardless of what the broker
  supported; now a Kafka 3.x broker will get the full API surface.

* **`KafkaEx.Support.VersionHelper.maybe_put_api_version/3`** —
  internal helper for consumer/stream callers. Thin wrapper over
  the 3-tier resolution.

* **`[:kafka_ex, :consumer, :commit_failed]` telemetry event.**
  Emitted on every commit-error branch (terminal / fatal /
  transient) with metadata
  `%{group_id, topic, partition, offset, kind, error}`. Parity
  stand-in for Java's `CommitFailedException` — subscribe to the
  event to observe commit failures.

* **Retry classifiers.**
  `KafkaEx.Support.Retry.commit_fatal_error?/1` and
  `commit_terminal_error?/1` — mirrors the reference-client error
  taxonomy.

### Changed

* **Test infrastructure.** `Process.sleep(50)` replaced with
  `MockClient.wait_for_calls/3` polling helper for deterministic
  unit tests. Adds lifecycle integration tests for the 3-tier
  version resolution and the `:illegal_generation` rejoin loop.

* **Integration + chaos coverage for Phase B.** Live-broker
  integration tests for rejoin_required cast handling, plus a
  Testcontainers-isolated chaos test that fires a 30-second storm
  of fatal casts and asserts the mailbox-drain coalescing ratio.

### Removed

* **`:consumer_group_update_interval` config option** (and
  corresponding `Client.State` field). The value was silent-ignored
  long before 1.0; removed to clean up the config surface. No runtime
  impact — consumer-group polling cadence is driven by
  heartbeat/session-timeout, which remain configurable.

### Migration

See [UPGRADING.md](./UPGRADING.md).

## 1.0.0-rc.2 - 2026-03-15

### Fixed

* `ConsumerGroupDescription.Member.member_assignment` now returns an empty `%MemberAssignment{version: 0, user_data: <<>>, partition_assignments: []}` struct instead of `nil` when Kafka returns a null or empty member assignment (e.g., during rebalancing). This prevents `KeyError` crashes when accessing `.partition_assignments` on the result. **Breaking:** code that pattern-matches on `member_assignment: nil` or checks `== nil` must be updated to check for an empty `partition_assignments` list instead.

### Changed

* `MemberAssignment` defstruct now has explicit defaults (`version: 0`, `partition_assignments: []`, `user_data: <<>>`) matching its typespec.
* Type specs for `Member.t()` and `Member.assignment/1` no longer include `| nil` for the `member_assignment` field.

## 1.0.0-rc.1 - 2026-02-15

### Breaking Changes

* Removed legacy server implementations (Server0P8P0, Server0P8P2, Server0P9P0, Server0P10AndLater)
* Removed `kafka_version` configuration option - Kayrock is now the only implementation
* Kayrock is now the default and only client implementation
* Module reorganization:
  * `KafkaEx.GenConsumer` → `KafkaEx.Consumer.GenConsumer`
  * `KafkaEx.ConsumerGroup` → `KafkaEx.Consumer.ConsumerGroup`
  * `KafkaEx.New.Kafka.*` → `KafkaEx.Messages.*`
  * `KafkaEx.New.Client` → `KafkaEx.Client`
  * `KafkaEx.New.KafkaExAPI` → `KafkaEx.API`

### Added

* `KafkaEx.API` module as primary API with explicit client-based functions
* Automatic API version negotiation with Kafka brokers
* Full message headers support
* SASL authentication support (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, OAUTHBEARER, MSK_IAM)
* Telemetry support for request lifecycle monitoring and observability
* Heartbeat API (v0-v4) with full version support
* LeaveGroup API (v0-v4) with full version support
* SyncGroup API (v0-v4) with full version support
* Graceful shutdown for GenConsumer
* Compression support (gzip, snappy, lz4, zstd)

### Changed

* All functions now use Kayrock for protocol handling
* Improved error handling with structured errors (`KafkaEx.Client.Error`)
* Codebase reorganized by domain (cluster, client, consumer, producer, messages)
* Test structure reorganized to match new module organization

### Removed

* Legacy `KafkaEx.produce/4` and `KafkaEx.fetch/3` - use `KafkaEx.API` functions
* `KafkaEx.Server0P8P0`, `KafkaEx.Server0P8P2`, `KafkaEx.Server0P9P0`, `KafkaEx.Server0P10AndLater`
* `kafka_version` configuration option
* Legacy snappy-erlang-nif dependency (snappyer is now the default)

### Migration

See UPGRADING.md for detailed migration instructions.

---

## 0.14

### Fixes

* Multiple Github Action Fixes
* Fix deprecation warnings with Bitwise usage
* Fix deprecation warnings with Config
* Fix deprecation warnings with Stacktrace

### Features

* Added `describe_groups` API

### Breaking Changes

* Set minimal version of elixir to 1.8

## 0.13

*   Support Snappyer 2
*   Continuous integration: replace CircleCI
*   Using the Kayrock client: take into account the `api_version` when retrieving offsets to fetch messages.
*   Update metadata before topic creation to make sure it connects to a  controller broker.
*   Support record headers.

## 0.12.1

Increases the version of ex_doc to allow publishing

Includes all the 0.12.0 changes.

## 0.12.0

NOTE: not released due to issues with ex_doc.

### Breaking Changes

*   Drop support for Elixir 1.5

### Features

*   Allow passthrough of ssl_options when starting a consumer or consumer group (#413)
*   Allow GenConsumer callbacks to return `:stop` - allows graceful shutdown of consumers (#424)

### Bugfixes

### Misc

*   Use Dynamic Supervisor rather than simple_one_for_one - fixes warnings on newer elixir versions (#418)
*   Update to Kayrock 0.1.12 - fix compile warnings (#419)
*   Tests pass the first time more often now (#420)
*   Fix deprecation warning about `Supervisor.terminate_child` (#430)
*   Remove Coveralls - was not being used, caused test failures (#423)

### PRs Included

*   #413
*   #418
*   #419
*   #420
*   #430
*   #423
*   #424

## 0.11.0

KafkaEx 0.11.0 is a large improvement to KafkaEx that sees the introduction of the Kayrock client, numerous stability fixes, and a critical fix that eliminates double-consuming messages when experiencing network failures under load.

### Breaking changes

*   Drop support for Elixir < 1.5
*   Partitioner has been fixed to match the behavior of the Java client. This will cause key assignment to differ. To keep the old behavior, use the KafkaEx.LegacyPartitioner module. (#399)

### Fixes

*   Numerous fixes to error handling especially for networking connections (#347, #351 )
*   Metadata is refreshed after topic create/delete(#349)
*   Compression actually works for producing now 😬  (#362)
*   Don't crash when throttled by quotas (#402)
*   Default partitioner works the same way as the Java client now (#399)
*   When fetching metadata for a subset of topics, don't remove the metadata for the unfetched topics. (#409)

### Improvements

*   Any GenServer can be used as a KafkaEx.GenConsumer (#339)
*   Can specify wait time before attempting reconnect (#347)
*   KafkaEx.stream/3 now uses the KafkaEx.Server interface, which inherits the sync_timeout setting. This avoids timeouts when sync_timeout needs to be greater than default. (#354)
*   KafkaEx can now use [Kayrock](https://github.com/dantswain/kayrock) as the client implementation. This is a large change, and is pushing toward the improvements we want in 1.0 to allow the library to easily support new versions of the Kafka protocol. (#356, #359, #364, #366, #367, #369, #370, #374, #375, #377, #379, #387,  #406, #408) 
*   `KafkaEx.Protocol.Fetch.Message` includes the topic and partition, allowing consumers to know which topic and partition they consumed from.
*   Add `KafkaEx.start_link_worker/1-2` to start a working and link it to the current process.
*   Allow setting the client_id for the application - supports better monitoring, debugging, and quotas. (#388)
*   Send metadata requests to a random broker rather than the same one each time (#395)
*   Retry joining a consumer group 6 times rather than failing (#375, #403)

#### Kayrock client

See [Kayrock and the Future of KafkaEx](https://github.com/kafkaex/kafka_ex#important---kayrock-and-the-future-of-kafkaex)

Note that the Kayrock implementation doesn't support Kafka < 0.11

Improvements over default client:
*   Can specify message API versions for the `KafkaEx.stream/3` API
*   Can specify message API versions for the consumer group API - NOTE that if you specify OffsetCommit API version >= 2, it will attempt to store the offsets in kafka, which will have no data about the topic unless you migrate the data. This could result in losing or reprocessing data. Migration can be done out of band, or can be done via the appropriate API calls within KafkaEx.
*   Allow specifying OffsetCommit API version in KafkaEx.fetch

### Misc

*   Test suite uses KafkaEx 0.11 now in preparation for fully supporting Kafka API versions.
*   KafkaEx.Protocol.Produce cleaned up (#380) 
*   Documentation improvements (#383, #384)
*   Test against Elixir 1.9 (#394)
*   Use OTP 22.3.3+ for OTP 22.2 testing to avoid SSL bug. (#405)

## 0.10.0

### Features
*   Allow passing in state to a `KafkaEx.GenConsumer` by defining a `KafkaEx.GenConsumer.init/3` callback. Adds a default implementation of `init/3` to ensure backward compatibility. -- @mtrudel 
*   Support DeleteTopics API for Kafka 0.10+ -- @jbruggem 
*   Add a default partitioner using murmur2 hashing when key is provided, or random partitioning otherwise. Use the `KafkaEx.Partitioner` behaviour to define a different partitioner, and enable it by adding it to the `partitioner` configuration setting.

### Misc
*   Lots of documentation fixes
*   Fixing elixir 1.8 compile warnings

### PRs Included:

*   #343
*   #338
*   #337
*   #335
*   #329
*   #333
*   #331

## Previous Versions

See the releases for change notes.
