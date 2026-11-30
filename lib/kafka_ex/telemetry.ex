defmodule KafkaEx.Telemetry do
  @moduledoc """
  Telemetry events emitted by KafkaEx.

  KafkaEx uses the `:telemetry` library to emit events that can be used
  for observability. This module documents all events and provides
  helper functions.

  ## Attaching Handlers

  To receive telemetry events, attach a handler:

      :telemetry.attach("my-handler", [:kafka_ex, :request, :stop], &MyModule.handle_event/4, nil)

  Or attach to multiple events:

    :telemetry.attach_many("my-handler", KafkaEx.Telemetry.events(), &MyModule.handle_event/4, nil)

  ## Events

  ### Request Events

  Low-level Kafka protocol request/response events.

  * `[:kafka_ex, :request, :start]` - Emitted when a Kafka protocol request begins
    * Measurements: `%{system_time: integer()}`
    * Metadata: `%{operation: atom(), api_version: integer(), correlation_id: integer(), client_id: binary(), broker: map()}`
    * Note: `broker` is empty `%{}` at start (actual broker determined after send)

  * `[:kafka_ex, :request, :stop]` - Emitted when a Kafka protocol request completes
    * Measurements: `%{duration: integer()}`
    * Metadata: Same as start event plus `%{bytes_sent: integer(), bytes_received: integer(), broker: map()}`
      * `bytes_sent` - Number of bytes sent in the request
      * `bytes_received` - Number of bytes received in the response (0 on error)
      * `broker` - Map with `node_id`, `host`, `port` of the broker that handled the request

  * `[:kafka_ex, :request, :exception]` - Emitted when a Kafka protocol request fails
    * Measurements: `%{duration: integer()}`
    * Metadata: Start metadata plus `%{kind: atom(), reason: term(), stacktrace: list()}`

  ### Connection Events

  A client's connection events are emitted by its connection processes, not by the client process.

  * `[:kafka_ex, :connection, :start]` - Emitted when connecting to a broker
    * Measurements: `%{system_time: integer()}`
    * Metadata: `%{host: binary(), port: integer(), ssl: boolean()}`

  * `[:kafka_ex, :connection, :stop]` - Emitted when connection is established
    * Measurements: `%{duration: integer()}`
    * Metadata: Same as start event plus `%{success: boolean()}`

  * `[:kafka_ex, :connection, :exception]` - Emitted when connection fails with exception
    * Measurements: `%{duration: integer()}`
    * Metadata: Start metadata plus `%{kind: atom(), reason: term(), stacktrace: list()}`

  * `[:kafka_ex, :connection, :close]` - Emitted when a connection is closed
    * Measurements: `%{count: 1}`
    * Metadata: `%{host: binary(), port: integer(), reason: atom()}`
      * `reason` - Why the connection closed:
        * `:remote_closed` - Remote broker closed the connection
        * `:send_error` - Error sending data
        * `:recv_error` - Error receiving data
        * `:liveness` - A request outlived its liveness bound
        * `:setup_timeout` - The connection handshake missed its deadline
        * `:correlation_mismatch` - A reply carried an unknown or duplicate correlation id
        * `:idle` - An idle fetch connection was closed
        * `:auth_error` - SASL authentication failed
        * `:shutdown` - Client shutdown
        * `:init_error` - Error during client initialization
        * `:metadata_update` - Broker removed due to cluster topology change
        * `:timeout` - A request sent directly through `KafkaEx.Network.NetworkClient` timed out; a client's
          connections stay open when a request times out

  ### Authentication Events

  * `[:kafka_ex, :auth, :start]` - Emitted when SASL authentication begins
    * Measurements: `%{system_time: integer()}`
    * Metadata: `%{host: binary(), port: integer(), mechanism: binary()}`
      * `mechanism` - The SASL mechanism name ("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512", "OAUTHBEARER")

  * `[:kafka_ex, :auth, :stop]` - Emitted when SASL authentication completes
    * Measurements: `%{duration: integer()}`
    * Metadata: Same as start event plus `%{result: :ok | :error, error: term()}`
      * `result` - `:ok` on success, `:error` on failure
      * `error` - Error reason (only on failure)

  * `[:kafka_ex, :auth, :exception]` - Emitted when SASL authentication fails with exception
    * Measurements: `%{duration: integer()}`
    * Metadata: Start metadata plus `%{kind: atom(), reason: term(), stacktrace: list()}`

  ### Produce Events

  * `[:kafka_ex, :produce, :start]` - Emitted when a produce operation begins
    * Measurements: `%{system_time: integer(), message_count: integer()}`
    * Metadata: `%{topic: binary(), partition: integer(), client_id: binary(), required_acks: integer()}`

  * `[:kafka_ex, :produce, :stop]` - Emitted when a produce operation completes
    * Measurements: `%{duration: integer()}`
    * Metadata: Same as start event plus `%{result: :ok | :error, offset: integer(), error: term()}`
      * `result` - `:ok` on success, `:error` on failure
      * `offset` - Base offset (only on success when acks > 0)
      * `error` - Error reason (only on failure)

  * `[:kafka_ex, :produce, :exception]` - Emitted when a produce operation fails
    * Measurements: `%{duration: integer()}`
    * Metadata: Start metadata plus `%{kind: atom(), reason: term(), stacktrace: list()}`

  ### Fetch Events

  * `[:kafka_ex, :fetch, :start]` - Emitted when a fetch operation begins
    * Measurements: `%{system_time: integer()}`
    * Metadata: `%{topic: binary(), partition: integer(), offset: integer(), client_id: binary()}`

  * `[:kafka_ex, :fetch, :stop]` - Emitted when a fetch operation completes
    * Measurements: `%{duration: integer()}`
    * Metadata: Same as start event plus `%{result: :ok | :error, message_count: integer(), error: term()}`
      * `result` - `:ok` on success, `:error` on failure
      * `message_count` - Number of messages fetched (only on success)
      * `error` - Error reason (only on failure)

  * `[:kafka_ex, :fetch, :exception]` - Emitted when a fetch operation fails
    * Measurements: `%{duration: integer()}`
    * Metadata: Start metadata plus `%{kind: atom(), reason: term(), stacktrace: list()}`

  ### Consumer Events

  * `[:kafka_ex, :consumer, :commit, :start]` - Emitted when an offset commit begins
    * Measurements: `%{system_time: integer()}`
    * Metadata: `%{group_id: binary(), client_id: binary(), topic: binary(), partition_count: integer()}`

  * `[:kafka_ex, :consumer, :commit, :stop]` - Emitted when an offset commit completes
    * Measurements: `%{duration: integer()}`
    * Metadata: Same as start event plus `%{result: :ok | :error, error: term()}`
      * `result` - `:ok` on success, `:error` on failure
      * `error` - Error reason (only on failure)

  * `[:kafka_ex, :consumer, :commit, :exception]` - Emitted when an offset commit fails
    * Measurements: `%{duration: integer()}`
    * Metadata: Start metadata plus `%{kind: atom(), reason: term(), stacktrace: list()}`

  ### Consumer Group Events

  * `[:kafka_ex, :consumer, :join, :start]` - Emitted when joining a consumer group
    * Measurements: `%{system_time: integer()}`
    * Metadata: `%{group_id: binary(), member_id: binary(), topics: [binary()]}`

  * `[:kafka_ex, :consumer, :join, :stop]` - Emitted when join group completes
    * Measurements: `%{duration: integer()}`
    * Metadata: Same as start event plus `%{result: :ok | :error, generation_id: integer(), is_leader: boolean(), error: term()}`

  * `[:kafka_ex, :consumer, :join, :exception]` - Emitted when join group fails with exception
    * Measurements: `%{duration: integer()}`
    * Metadata: Start metadata plus `%{kind: atom(), reason: term(), stacktrace: list()}`

  * `[:kafka_ex, :consumer, :sync, :start]` - Emitted when syncing consumer group state
    * Measurements: `%{system_time: integer()}`
    * Metadata: `%{group_id: binary(), member_id: binary(), generation_id: integer(), is_leader: boolean()}`

  * `[:kafka_ex, :consumer, :sync, :stop]` - Emitted when sync group completes
    * Measurements: `%{duration: integer()}`
    * Metadata: Same as start event plus `%{result: :ok | :error, assigned_partitions: integer(), error: term()}`

  * `[:kafka_ex, :consumer, :sync, :exception]` - Emitted when sync group fails with exception
    * Measurements: `%{duration: integer()}`
    * Metadata: Start metadata plus `%{kind: atom(), reason: term(), stacktrace: list()}`

  * `[:kafka_ex, :consumer, :heartbeat, :start]` - Emitted when sending a heartbeat
    * Measurements: `%{system_time: integer()}`
    * Metadata: `%{group_id: binary(), member_id: binary(), generation_id: integer()}`

  * `[:kafka_ex, :consumer, :heartbeat, :stop]` - Emitted when heartbeat completes
    * Measurements: `%{duration: integer()}`
    * Metadata: Same as start event plus `%{result: :ok | :error, error: term()}`

  * `[:kafka_ex, :consumer, :heartbeat, :exception]` - Emitted when heartbeat fails with exception
    * Measurements: `%{duration: integer()}`
    * Metadata: Start metadata plus `%{kind: atom(), reason: term(), stacktrace: list()}`

  * `[:kafka_ex, :consumer, :consumer_group_heartbeat, :start]` - Emitted when sending a
    ConsumerGroupHeartbeat (KIP-848 consumer group protocol; join, heartbeat and leave)
    * Measurements: `%{system_time: integer()}`
    * Metadata: `%{group_id: binary(), member_id: binary(), member_epoch: integer()}` (the epoch sent;
      `0` joins, `-1`/`-2` leaves)

  * `[:kafka_ex, :consumer, :consumer_group_heartbeat, :stop]` - Emitted when the ConsumerGroupHeartbeat completes
    * Measurements: `%{duration: integer()}`
    * Metadata: Same as start event plus `%{result: :ok | :error, error: term()}`, except that
      `member_id` is the id actually sent: on a v1+ join without `:member_id` it is the one KafkaEx
      generated (also when the call failed, so the join can be retried with the same id). On success
      also `%{member_id: binary(), new_member_epoch: integer(), assigned_partitions: non_neg_integer() | nil}`
      (`nil` when the assignment did not change)

  * `[:kafka_ex, :consumer, :consumer_group_heartbeat, :exception]` - Emitted when the
    ConsumerGroupHeartbeat fails with exception
    * Measurements: `%{duration: integer()}`
    * Metadata: Start metadata plus `%{kind: atom(), reason: term(), stacktrace: list()}`

  * `[:kafka_ex, :consumer, :leave, :start]` - Emitted when leaving a consumer group
    * Measurements: `%{system_time: integer()}`
    * Metadata: `%{group_id: binary(), member_id: binary()}`

  * `[:kafka_ex, :consumer, :leave, :stop]` - Emitted when leave group completes
    * Measurements: `%{duration: integer()}`
    * Metadata: Same as start event plus `%{result: :ok | :error, error: term()}`

  * `[:kafka_ex, :consumer, :leave, :exception]` - Emitted when leave group fails with exception
    * Measurements: `%{duration: integer()}`
    * Metadata: Start metadata plus `%{kind: atom(), reason: term(), stacktrace: list()}`

  * `[:kafka_ex, :consumer, :rebalance]` - Emitted when a consumer group rebalance is triggered
    * Measurements: `%{count: 1}`
    * Metadata: `%{group_id: binary(), member_id: binary(), generation_id: integer(), reason: atom()}`

  * `[:kafka_ex, :consumer, :offset_reset]` - Emitted when a consumer resets to a
    start offset because it has no valid committed offset — a new consumer group
    (`:no_committed_offset`) or an out-of-range committed offset
    (`:offset_out_of_range`). A reset to `:latest` skips backlog and a reset to
    `:earliest` replays it, so attach to this event to alert on unexpected resets.
    * Measurements: `%{offset: integer()}`
    * Metadata: `%{group_id: binary(), topic: binary(), partition: integer(), reset: :earliest | :latest, reason: :no_committed_offset | :offset_out_of_range}`

  * `[:kafka_ex, :consumer, :member_terminated]` - Emitted when a consumer-group
    member dies permanently — it stops (or crashes) and is NOT restarted (under
    the `one_for_all`/`max_restarts: 0` supervisor). Distinct from a graceful
    `[:kafka_ex, :consumer, :leave, :stop]`; attach to alert on members that
    won't come back. `reason` distinguishes the cause: `:fenced_instance_id` /
    `:group_authorization_failed` (terminal), `{:crashed, module}` (an uncaught
    exception or give-up raise), `{:error, atom}` (an unrecoverable heartbeat
    error), `{:client_died, term}`, `{:consumer_supervisor_down, term}` (a classic
    member's consumer supervisor died), or `{:crash_loop, term}` (the heartbeat
    crashed repeatedly within the configured window and the member gave up — see
    `crash_rejoin_max_restarts` / `crash_rejoin_window_ms`). `terminal_class` is a
    flat, low-cardinality atom (`:fenced | :auth | :crash_loop | :crashed |
    :error | :client_died | :other`) derived from `reason` — tag alerts on it
    rather than on `reason`, whose tuple shape carries an unbounded inner term.
    * Measurements: `%{count: 1}`
    * Metadata: `%{group_id: binary(), member_id: binary(), reason: atom() | {:crashed, module()} | {:error, atom()} | {:client_died, term()} | {:consumer_supervisor_down, term()} | {:crash_loop, term()}, terminal_class: atom()}`

  * `[:kafka_ex, :consumer, :heartbeat_crash]` - Emitted each time a member's
    heartbeat process dies abnormally and the member rejoins in place. NOT
    emitted on the crash that exceeds the budget — that one trips a terminal stop
    and surfaces as `member_terminated` with `{:crash_loop, _}` instead. Attach to
    a rate metric (on `count`) to spot a flapping-but-recovering member before it
    trips. Do not tag by `reason` — it carries an unbounded EXIT term; use it for
    logs/debugging. `crashes_in_window` is the current sliding-window count
    (decays as old crashes age out of the window; drops to zero only when the
    member restarts fresh), not a monotonic gauge.
    * Measurements: `%{count: 1, crashes_in_window: non_neg_integer()}`
    * Metadata: `%{group_id: binary(), member_id: binary(), reason: term()}`

  * `[:kafka_ex, :consumer, :member_joined]` - Emitted when a KIP-848 (consumer protocol)
    member's join heartbeat (`member_epoch: 0`) is accepted, on the first join and on every
    rejoin after fencing (see `KafkaEx.Consumer.ConsumerGroup.ConsumerProtocolManager`)
    * Measurements: `%{count: 1}`
    * Metadata: `%{group_id: binary(), member_id: binary(), member_epoch: integer()}`

  * `[:kafka_ex, :consumer, :reconcile]` - Emitted when a KIP-848 member has reconciled a new
    target assignment: the consumers of revoked partitions are stopped (they commit), those of
    added partitions are started, and the new owned set is about to be reported. Partitions it
    kept are not counted (they keep running).
    * Measurements: `%{revoked: non_neg_integer(), assigned: non_neg_integer(), duration: integer()}`
      (`duration` in native time units, from the first revoke/assign of this reconciliation)
    * Metadata: `%{group_id: binary(), member_id: binary(), member_epoch: integer()}`

  * `[:kafka_ex, :consumer, :member_fenced]` - Emitted when a KIP-848 member is fenced
    (`:fenced_member_epoch` / `:unknown_member_id` on a heartbeat). Its partitions are lost:
    their consumers are stopped without committing, then it rejoins with the same member id.
    * Measurements: `%{count: 1, lost: non_neg_integer()}`
    * Metadata: `%{group_id: binary(), member_id: binary(), member_epoch: integer(), reason: atom()}`

  * `[:kafka_ex, :consumer, :member_left]` - Emitted when a KIP-848 member sends its leave
    heartbeat on shutdown (`member_epoch` `-1`, or `-2` for a static member)
    * Measurements: `%{count: 1}`
    * Metadata: `%{group_id: binary(), member_id: binary(), member_epoch: -1 | -2, result: :ok | {:error, term()}}`

  * `[:kafka_ex, :consumer, :partition_stopped]` - Emitted when a KIP-848 member's consumer stops on
    its own (`:normal` or `{:shutdown, _}`) and is not restarted. The partition stays owned and is not
    consumed until the broker assigns it elsewhere. Not emitted for a consumer supervisor shutdown.
    * Measurements: `%{count: 1}`
    * Metadata: `%{group_id: binary(), member_id: binary(), member_epoch: integer(), topic: binary(),
      partition: non_neg_integer(), reason: term()}`

  * `[:kafka_ex, :consumer, :partition_unavailable]` - Emitted once when a partition has been
    continuously unavailable to a consumer for longer than `:fetch_unavailable_warn_ms` (default
    30s). The consumer keeps retrying regardless; this only flags a partition that is not
    recovering (a persistently missing topic, a leader that never returns). Attach to alert on a
    stuck partition without waiting for a human to read the logs.
    * Measurements: `%{unavailable_ms: non_neg_integer()}`
    * Metadata: `%{group_id: binary(), topic: binary(), partition: non_neg_integer(), reason: atom()}`

  ### Metadata Events

  * `[:kafka_ex, :metadata, :update, :start]` - Emitted when a metadata request begins
    * Measurements: `%{system_time: integer()}`
    * Metadata: `%{client_id: binary(), topics: [binary()]}`

  * `[:kafka_ex, :metadata, :update, :stop]` - Emitted when a metadata request completes
    * Measurements: `%{duration: integer()}`
    * Metadata: Same as start event plus `%{result: :ok | :error, broker_count: integer(), topic_count: integer(), error: term()}`
      * `result` - `:ok` on success, `:error` on failure
      * `broker_count` - Number of brokers in the cluster (only on success)
      * `topic_count` - Number of topics in the response (only on success)
      * `error` - Error reason (only on failure)

  * `[:kafka_ex, :metadata, :update, :exception]` - Emitted when a metadata request fails with exception
    * Measurements: `%{duration: integer()}`
    * Metadata: Start metadata plus `%{kind: atom(), reason: term(), stacktrace: list()}`

  ### Metadata Store Events

  Each client keeps its metadata in a metadata store. When a refresh gets no usable answer from
  any broker, or raises, the store keeps serving its last snapshot and retries with backoff.

  * `[:kafka_ex, :metadata_store, :degraded]` - Emitted once when the store's refreshes start failing
    * Measurements: `%{system_time: integer()}`
    * Metadata: `%{reason: term()}` - the failure, e.g. `:broker_failed`, `:no_broker` or
      `{:raised, module()}` for a refresh that raised

  * `[:kafka_ex, :metadata_store, :recovered]` - Emitted once when a metadata refresh succeeds again
    * Measurements: `%{duration: integer()}` - native time units spent degraded
    * Metadata: `%{}`

  ### Consumer Processing Events

  * `[:kafka_ex, :consumer, :process, :start]` - Emitted when GenConsumer begins processing a message batch
    * Measurements: `%{system_time: integer(), message_count: integer()}`
    * Metadata: `%{group_id: binary(), topic: binary(), partition: integer(), consumer_module: binary()}`

  * `[:kafka_ex, :consumer, :process, :stop]` - Emitted when GenConsumer finishes processing a message batch
    * Measurements: `%{duration: integer()}`
    * Metadata: Same as start event plus `%{commit_mode: :async_commit | :sync_commit}`
      * `commit_mode` - The commit mode returned by the consumer callback

  * `[:kafka_ex, :consumer, :process, :exception]` - Emitted when GenConsumer message processing fails
    * Measurements: `%{duration: integer()}`
    * Metadata: Start metadata plus `%{kind: atom(), reason: term(), stacktrace: list()}`
  """

  alias KafkaEx.Protocol.KayrockProtocol

  @request_start [:kafka_ex, :request, :start]
  @request_stop [:kafka_ex, :request, :stop]
  @request_exception [:kafka_ex, :request, :exception]

  @connection_start [:kafka_ex, :connection, :start]
  @connection_stop [:kafka_ex, :connection, :stop]
  @connection_exception [:kafka_ex, :connection, :exception]
  @connection_close [:kafka_ex, :connection, :close]

  @auth_start [:kafka_ex, :auth, :start]
  @auth_stop [:kafka_ex, :auth, :stop]
  @auth_exception [:kafka_ex, :auth, :exception]

  @produce_start [:kafka_ex, :produce, :start]
  @produce_stop [:kafka_ex, :produce, :stop]
  @produce_exception [:kafka_ex, :produce, :exception]

  @fetch_start [:kafka_ex, :fetch, :start]
  @fetch_stop [:kafka_ex, :fetch, :stop]
  @fetch_exception [:kafka_ex, :fetch, :exception]

  @consumer_commit_start [:kafka_ex, :consumer, :commit, :start]
  @consumer_commit_stop [:kafka_ex, :consumer, :commit, :stop]
  @consumer_commit_exception [:kafka_ex, :consumer, :commit, :exception]

  @consumer_join_start [:kafka_ex, :consumer, :join, :start]
  @consumer_join_stop [:kafka_ex, :consumer, :join, :stop]
  @consumer_join_exception [:kafka_ex, :consumer, :join, :exception]

  @consumer_sync_start [:kafka_ex, :consumer, :sync, :start]
  @consumer_sync_stop [:kafka_ex, :consumer, :sync, :stop]
  @consumer_sync_exception [:kafka_ex, :consumer, :sync, :exception]

  @consumer_heartbeat_start [:kafka_ex, :consumer, :heartbeat, :start]
  @consumer_heartbeat_stop [:kafka_ex, :consumer, :heartbeat, :stop]
  @consumer_heartbeat_exception [:kafka_ex, :consumer, :heartbeat, :exception]

  @consumer_group_heartbeat_start [:kafka_ex, :consumer, :consumer_group_heartbeat, :start]
  @consumer_group_heartbeat_stop [:kafka_ex, :consumer, :consumer_group_heartbeat, :stop]
  @consumer_group_heartbeat_exception [:kafka_ex, :consumer, :consumer_group_heartbeat, :exception]

  @consumer_leave_start [:kafka_ex, :consumer, :leave, :start]
  @consumer_leave_stop [:kafka_ex, :consumer, :leave, :stop]
  @consumer_leave_exception [:kafka_ex, :consumer, :leave, :exception]

  @consumer_rebalance [:kafka_ex, :consumer, :rebalance]
  @consumer_commit_failed [:kafka_ex, :consumer, :commit_failed]
  @consumer_offset_reset [:kafka_ex, :consumer, :offset_reset]
  @consumer_member_terminated [:kafka_ex, :consumer, :member_terminated]
  @consumer_heartbeat_crash [:kafka_ex, :consumer, :heartbeat_crash]
  @consumer_partition_unavailable [:kafka_ex, :consumer, :partition_unavailable]
  @consumer_member_joined [:kafka_ex, :consumer, :member_joined]
  @consumer_reconcile [:kafka_ex, :consumer, :reconcile]
  @consumer_member_fenced [:kafka_ex, :consumer, :member_fenced]
  @consumer_member_left [:kafka_ex, :consumer, :member_left]
  @consumer_partition_stopped [:kafka_ex, :consumer, :partition_stopped]

  @metadata_update_start [:kafka_ex, :metadata, :update, :start]
  @metadata_update_stop [:kafka_ex, :metadata, :update, :stop]
  @metadata_update_exception [:kafka_ex, :metadata, :update, :exception]

  @metadata_store_degraded [:kafka_ex, :metadata_store, :degraded]
  @metadata_store_recovered [:kafka_ex, :metadata_store, :recovered]

  @consumer_process_start [:kafka_ex, :consumer, :process, :start]
  @consumer_process_stop [:kafka_ex, :consumer, :process, :stop]
  @consumer_process_exception [:kafka_ex, :consumer, :process, :exception]

  @request_events [@request_start, @request_stop, @request_exception]
  @connection_events [@connection_start, @connection_stop, @connection_exception, @connection_close]
  @auth_events [@auth_start, @auth_stop, @auth_exception]
  @produce_events [@produce_start, @produce_stop, @produce_exception]
  @fetch_events [@fetch_start, @fetch_stop, @fetch_exception]
  @consumer_commit_events [@consumer_commit_start, @consumer_commit_stop, @consumer_commit_exception]
  @consumer_join_events [@consumer_join_start, @consumer_join_stop, @consumer_join_exception]
  @consumer_sync_events [@consumer_sync_start, @consumer_sync_stop, @consumer_sync_exception]
  @consumer_heartbeat_events [@consumer_heartbeat_start, @consumer_heartbeat_stop, @consumer_heartbeat_exception]
  @consumer_leave_events [@consumer_leave_start, @consumer_leave_stop, @consumer_leave_exception]
  @consumer_group_heartbeat_events [
    @consumer_group_heartbeat_start,
    @consumer_group_heartbeat_stop,
    @consumer_group_heartbeat_exception
  ]
  @consumer_group_events @consumer_join_events ++
                           @consumer_sync_events ++
                           @consumer_heartbeat_events ++
                           @consumer_leave_events ++
                           @consumer_group_heartbeat_events ++
                           [
                             @consumer_rebalance,
                             @consumer_commit_failed,
                             @consumer_offset_reset,
                             @consumer_member_terminated,
                             @consumer_heartbeat_crash,
                             @consumer_partition_unavailable,
                             @consumer_member_joined,
                             @consumer_reconcile,
                             @consumer_member_fenced,
                             @consumer_member_left,
                             @consumer_partition_stopped
                           ]
  @consumer_process_events [@consumer_process_start, @consumer_process_stop, @consumer_process_exception]
  @consumer_events @consumer_commit_events ++ @consumer_group_events ++ @consumer_process_events
  @metadata_events [@metadata_update_start, @metadata_update_stop, @metadata_update_exception]
  @metadata_store_events [@metadata_store_degraded, @metadata_store_recovered]

  @doc """
  Returns the list of all telemetry events emitted by KafkaEx.
  """
  @spec events() :: [list(atom())]
  def events do
    @request_events ++
      @connection_events ++
      @auth_events ++
      @produce_events ++ @fetch_events ++ @consumer_events ++ @metadata_events ++ @metadata_store_events
  end

  @doc "Returns request-related telemetry events."
  @spec request_events() :: [list(atom())]
  def request_events, do: @request_events

  @doc "Returns connection-related telemetry events."
  @spec connection_events() :: [list(atom())]
  def connection_events, do: @connection_events

  @doc "Returns authentication-related telemetry events."
  @spec auth_events() :: [list(atom())]
  def auth_events, do: @auth_events

  @doc "Returns produce-related telemetry events."
  @spec produce_events() :: [list(atom())]
  def produce_events, do: @produce_events

  @doc "Returns fetch-related telemetry events."
  @spec fetch_events() :: [list(atom())]
  def fetch_events, do: @fetch_events

  @doc "Returns consumer-related telemetry events (includes commit and group events)."
  @spec consumer_events() :: [list(atom())]
  def consumer_events, do: @consumer_events

  @doc "Returns consumer group lifecycle events (join, sync, heartbeat, leave, consumer_group_heartbeat, rebalance)."
  @spec consumer_group_events() :: [list(atom())]
  def consumer_group_events, do: @consumer_group_events

  @doc "Returns metadata update-related telemetry events."
  @spec metadata_events() :: [list(atom())]
  def metadata_events, do: @metadata_events

  @doc "Returns metadata store lifecycle telemetry events (degraded, recovered)."
  @spec metadata_store_events() :: [list(atom())]
  def metadata_store_events, do: @metadata_store_events

  @doc "Returns consumer message processing telemetry events."
  @spec consumer_process_events() :: [list(atom())]
  def consumer_process_events, do: @consumer_process_events

  # ---------------------------------------------------------------------------
  # Helper functions for emitting events
  # ---------------------------------------------------------------------------

  @doc false
  @spec span(list(atom()), map(), (-> {result, map()})) :: result when result: any()
  def span(event_prefix, metadata, fun) do
    :telemetry.span(event_prefix, metadata, fn ->
      {result, stop_metadata} = fun.()
      stop_metadata_with_result = add_result_to_metadata(result, stop_metadata)
      {result, stop_metadata_with_result}
    end)
  end

  # :telemetry.span/3 split in two, for a span that opens partway through the caller's work.
  @doc false
  @spec start_span(list(atom()), map()) :: {list(atom()), reference(), integer()}
  def start_span(event_prefix, start_metadata) do
    context = make_ref()
    start_time = System.monotonic_time()

    :telemetry.execute(
      event_prefix ++ [:start],
      %{monotonic_time: start_time, system_time: System.system_time()},
      Map.put_new(start_metadata, :telemetry_span_context, context)
    )

    {event_prefix, context, start_time}
  end

  @doc false
  @spec stop_span({list(atom()), reference(), integer()}, {result, map()}) :: result when result: any()
  def stop_span({event_prefix, context, start_time}, {result, stop_metadata}) do
    stop_time = System.monotonic_time()

    :telemetry.execute(
      event_prefix ++ [:stop],
      %{duration: stop_time - start_time, monotonic_time: stop_time},
      Map.put_new(add_result_to_metadata(result, stop_metadata), :telemetry_span_context, context)
    )

    result
  end

  @doc false
  @spec exception_span({list(atom()), reference(), integer()}, map(), :error | :exit | :throw, term(), list()) :: :ok
  def exception_span({event_prefix, context, start_time}, start_metadata, kind, reason, stacktrace) do
    stop_time = System.monotonic_time()
    failure = %{kind: kind, reason: reason, stacktrace: stacktrace}

    :telemetry.execute(
      event_prefix ++ [:exception],
      %{duration: stop_time - start_time, monotonic_time: stop_time},
      Map.put_new(Map.merge(start_metadata, failure), :telemetry_span_context, context)
    )
  end

  defp add_result_to_metadata({{:ok, _}, _state}, metadata), do: Map.put(metadata, :result, :ok)
  defp add_result_to_metadata({:ok, _}, metadata), do: Map.put(metadata, :result, :ok)

  defp add_result_to_metadata({{:error, error}, _state}, metadata),
    do: Map.merge(metadata, %{result: :error, error: error})

  defp add_result_to_metadata({:error, error}, metadata), do: Map.merge(metadata, %{result: :error, error: error})
  defp add_result_to_metadata(_other, metadata), do: metadata

  @doc false
  @spec request_metadata(struct(), map()) :: map()
  def request_metadata(request, broker_info) do
    {operation, api_version} = KayrockProtocol.request_info(request)

    %{
      operation: operation,
      api_version: api_version,
      correlation_id: Map.get(request, :correlation_id),
      client_id: Map.get(request, :client_id),
      broker: broker_info
    }
  end

  @doc false
  @spec connection_metadata(binary() | charlist(), integer(), boolean()) :: map()
  def connection_metadata(host, port, ssl) do
    %{host: to_string(host), port: port, ssl: ssl}
  end

  @doc false
  @spec auth_metadata(binary() | charlist(), integer(), binary()) :: map()
  def auth_metadata(host, port, mechanism) do
    %{host: to_string(host), port: port, mechanism: mechanism}
  end

  @doc false
  @spec produce_metadata(binary(), integer(), binary(), integer()) :: map()
  def produce_metadata(topic, partition, client_id, required_acks) do
    %{
      topic: topic,
      partition: partition,
      client_id: client_id,
      required_acks: required_acks
    }
  end

  @doc false
  @spec fetch_metadata(binary(), integer(), integer(), binary()) :: map()
  def fetch_metadata(topic, partition, offset, client_id) do
    %{
      topic: topic,
      partition: partition,
      offset: offset,
      client_id: client_id
    }
  end

  @doc false
  @spec commit_metadata(binary(), binary(), binary(), integer()) :: map()
  def commit_metadata(group_id, client_id, topic, partition_count) do
    %{
      group_id: group_id,
      client_id: client_id,
      topic: topic,
      partition_count: partition_count
    }
  end

  @doc false
  @spec join_group_metadata(binary(), binary(), [binary()]) :: map()
  def join_group_metadata(group_id, member_id, topics) do
    %{
      group_id: group_id,
      member_id: member_id,
      topics: topics
    }
  end

  @doc false
  @spec sync_group_metadata(binary(), binary(), integer(), boolean()) :: map()
  def sync_group_metadata(group_id, member_id, generation_id, is_leader) do
    %{
      group_id: group_id,
      member_id: member_id,
      generation_id: generation_id,
      is_leader: is_leader
    }
  end

  @doc false
  @spec heartbeat_metadata(binary(), binary(), integer()) :: map()
  def heartbeat_metadata(group_id, member_id, generation_id) do
    %{
      group_id: group_id,
      member_id: member_id,
      generation_id: generation_id
    }
  end

  @doc false
  @spec consumer_group_heartbeat_metadata(binary(), binary(), integer()) :: map()
  def consumer_group_heartbeat_metadata(group_id, member_id, member_epoch) do
    %{
      group_id: group_id,
      member_id: member_id,
      member_epoch: member_epoch
    }
  end

  @doc false
  @spec leave_group_metadata(binary(), binary()) :: map()
  def leave_group_metadata(group_id, member_id) do
    %{
      group_id: group_id,
      member_id: member_id
    }
  end

  @doc false
  @spec metadata_update_metadata(binary(), [binary()]) :: map()
  def metadata_update_metadata(client_id, topics) do
    %{
      client_id: client_id,
      topics: topics
    }
  end

  @doc false
  @spec consumer_process_metadata(binary(), binary(), non_neg_integer(), binary()) :: map()
  def consumer_process_metadata(group_id, topic, partition, consumer_module) do
    %{
      group_id: group_id,
      topic: topic,
      partition: partition,
      consumer_module: consumer_module
    }
  end

  @doc false
  @spec emit_rebalance(
          binary(),
          binary(),
          integer() | nil,
          atom()
          | {:heartbeat_error, atom()}
          | {:heartbeat_rejoin, atom()}
          | {:heartbeat_crash, term()}
          | {:commit_fatal, atom()}
          | {:sync_error, atom()}
        ) :: :ok
  def emit_rebalance(group_id, member_id, generation_id, reason) do
    :telemetry.execute(
      @consumer_rebalance,
      %{count: 1},
      %{
        group_id: group_id,
        member_id: member_id,
        generation_id: generation_id,
        reason: reason
      }
    )
  end

  @doc """
  Emitted when a consumer-group member stops terminally — it leaves the group
  and is NOT restarted (under the `one_for_all`/`max_restarts: 0` supervisor).
  Unlike a graceful `[:kafka_ex, :consumer, :leave, :stop]`, this signals an
  abnormal, operator-actionable death. `reason` is the terminal cause:
  `:fenced_instance_id`, `:group_authorization_failed`, `{:crashed, module}` (the
  exception module that crashed the heartbeat), `{:error, atom}` (an unrecoverable
  heartbeat error), `{:client_died, term}`, `{:consumer_supervisor_down, term}`, or
  `{:crash_loop, term}` (the heartbeat crashed repeatedly within the window and
  the member gave up — see `crash_rejoin_max_restarts`). The emitted metadata also carries a flat,
  low-cardinality `terminal_class` atom derived from `reason` — tag alerts on it;
  see the `[:kafka_ex, :consumer, :member_terminated]` module-doc entry for the
  full mapping.
  """
  @spec emit_member_terminated(
          binary(),
          binary(),
          atom()
          | {:crashed, module()}
          | {:error, atom()}
          | {:client_died, term()}
          | {:consumer_supervisor_down, term()}
          | {:crash_loop, term()}
        ) :: :ok
  def emit_member_terminated(group_id, member_id, reason) do
    :telemetry.execute(
      @consumer_member_terminated,
      %{count: 1},
      %{
        group_id: group_id,
        member_id: member_id,
        reason: reason,
        terminal_class: terminal_class(reason)
      }
    )
  end

  defp terminal_class(:fenced_instance_id), do: :fenced
  defp terminal_class(:group_authorization_failed), do: :auth
  defp terminal_class({:crash_loop, _}), do: :crash_loop
  defp terminal_class({:crashed, _}), do: :crashed
  defp terminal_class({:error, _}), do: :error
  defp terminal_class({:client_died, _}), do: :client_died
  defp terminal_class(_), do: :other

  @doc """
  Emits `[:kafka_ex, :consumer, :heartbeat_crash]` on an abnormal heartbeat-crash
  rejoin. NOT emitted on the crash that trips the budget — that surfaces as
  `member_terminated` with `{:crash_loop, _}`. `crashes_in_window` is the count of
  recent crashes within the bound's window, including this one — attach a rate
  metric to spot a flapping-but-recovering member before it trips into
  `member_terminated`.
  """
  @spec emit_heartbeat_crash(binary(), binary(), term(), non_neg_integer()) :: :ok
  def emit_heartbeat_crash(group_id, member_id, reason, crashes_in_window) do
    :telemetry.execute(
      @consumer_heartbeat_crash,
      %{count: 1, crashes_in_window: crashes_in_window},
      %{group_id: group_id, member_id: member_id, reason: reason}
    )
  end

  @doc """
  Emitted when a consumer resets to a start offset for lack of a valid committed
  offset. `reason` is `:no_committed_offset` (new consumer group) or
  `:offset_out_of_range` (the committed offset aged out). A `:latest` reset skips
  backlog; an `:earliest` reset replays it.
  """
  @spec emit_offset_reset(
          group_id :: binary(),
          topic :: binary(),
          partition :: non_neg_integer(),
          offset :: integer(),
          reset :: :earliest | :latest,
          reason :: :no_committed_offset | :offset_out_of_range
        ) :: :ok
  def emit_offset_reset(group_id, topic, partition, offset, reset, reason) do
    :telemetry.execute(
      @consumer_offset_reset,
      %{offset: offset},
      %{
        group_id: group_id,
        topic: topic,
        partition: partition,
        reset: reset,
        reason: reason
      }
    )
  end

  @doc """
  Emits `[:kafka_ex, :consumer, :member_joined]`: a KIP-848 member's join was accepted.
  """
  @spec emit_member_joined(binary(), binary(), integer()) :: :ok
  def emit_member_joined(group_id, member_id, member_epoch) do
    :telemetry.execute(@consumer_member_joined, %{count: 1}, %{
      group_id: group_id,
      member_id: member_id,
      member_epoch: member_epoch
    })
  end

  @doc """
  Emits `[:kafka_ex, :consumer, :reconcile]`: a KIP-848 member reconciled an assignment.
  """
  @spec emit_reconcile(binary(), binary(), integer(), %{
          revoked: non_neg_integer(),
          assigned: non_neg_integer(),
          duration: integer()
        }) :: :ok
  def emit_reconcile(group_id, member_id, member_epoch, measurements) do
    :telemetry.execute(@consumer_reconcile, measurements, %{
      group_id: group_id,
      member_id: member_id,
      member_epoch: member_epoch
    })
  end

  @doc """
  Emits `[:kafka_ex, :consumer, :member_fenced]`: a KIP-848 member was fenced and lost
  `lost` partitions.
  """
  @spec emit_member_fenced(binary(), binary(), integer(), atom(), non_neg_integer()) :: :ok
  def emit_member_fenced(group_id, member_id, member_epoch, reason, lost) do
    :telemetry.execute(@consumer_member_fenced, %{count: 1, lost: lost}, %{
      group_id: group_id,
      member_id: member_id,
      member_epoch: member_epoch,
      reason: reason
    })
  end

  @doc """
  Emits `[:kafka_ex, :consumer, :member_left]`: a KIP-848 member sent its leave heartbeat.
  """
  @spec emit_member_left(binary(), binary(), integer(), :ok | {:error, term()}) :: :ok
  def emit_member_left(group_id, member_id, member_epoch, result) do
    :telemetry.execute(@consumer_member_left, %{count: 1}, %{
      group_id: group_id,
      member_id: member_id,
      member_epoch: member_epoch,
      result: result
    })
  end

  @doc """
  Emits `[:kafka_ex, :consumer, :partition_stopped]`: a KIP-848 member's consumer stopped on its
  own and the partition is not consumed until it is reassigned.
  """
  @spec emit_partition_stopped(binary(), binary(), integer(), binary(), non_neg_integer(), term()) :: :ok
  def emit_partition_stopped(group_id, member_id, member_epoch, topic, partition, reason) do
    :telemetry.execute(@consumer_partition_stopped, %{count: 1}, %{
      group_id: group_id,
      member_id: member_id,
      member_epoch: member_epoch,
      topic: topic,
      partition: partition,
      reason: reason
    })
  end

  @doc """
  Emitted once when a partition has been continuously unavailable to a consumer for longer than
  `:fetch_unavailable_warn_ms` (default 30s). The consumer keeps retrying — this only surfaces a
  partition that is not recovering (a persistently missing topic, a leader that never returns).
  `unavailable_ms` is how long the failure streak had lasted; `reason` is the last fetch error.
  """
  @spec emit_partition_unavailable(
          group_id :: binary(),
          topic :: binary(),
          partition :: non_neg_integer(),
          unavailable_ms :: non_neg_integer(),
          reason :: atom()
        ) :: :ok
  def emit_partition_unavailable(group_id, topic, partition, unavailable_ms, reason) do
    :telemetry.execute(
      @consumer_partition_unavailable,
      %{unavailable_ms: unavailable_ms},
      %{group_id: group_id, topic: topic, partition: partition, reason: reason}
    )
  end

  @doc """
  Emitted when an offset commit fails with a fatal or terminal protocol error.

  Fatal errors (`:illegal_generation`, `:unknown_member_id`) trigger an
  immediate rejoin — the consumer will reprocess messages since the last
  successful commit (at-least-once semantics). Terminal errors
  (`:fenced_instance_id`, KIP-345) stop the consumer without rejoining.
  `:rebalance_in_progress` is classified as retryable (see
  `KafkaEx.Support.Retry.commit_retryable?/1`) — the heartbeat path drives
  the eventual rebalance.

  Parity gap vs. Java's `CommitFailedException` / brod's `handle_commit_failure`
  callback — attach to this event to observe and react to commit failures.
  """
  @spec emit_commit_failed(
          group_id :: binary(),
          topic :: binary(),
          partition :: non_neg_integer(),
          offset :: integer() | nil,
          kind :: :fatal | :terminal | :transient,
          error :: atom()
        ) :: :ok
  def emit_commit_failed(group_id, topic, partition, offset, kind, error) do
    :telemetry.execute(
      @consumer_commit_failed,
      %{count: 1},
      %{
        group_id: group_id,
        topic: topic,
        partition: partition,
        offset: offset,
        kind: kind,
        error: error
      }
    )
  end

  @doc false
  @spec emit_metadata_store_degraded(term()) :: :ok
  def emit_metadata_store_degraded(reason) do
    :telemetry.execute(@metadata_store_degraded, %{system_time: System.system_time()}, %{reason: reason})
  end

  @doc false
  @spec emit_metadata_store_recovered(integer()) :: :ok
  def emit_metadata_store_recovered(duration) do
    :telemetry.execute(@metadata_store_recovered, %{duration: duration}, %{})
  end

  @doc false
  @spec emit_connection_close(binary(), integer(), atom()) :: :ok
  def emit_connection_close(host, port, reason) do
    :telemetry.execute(
      @connection_close,
      %{count: 1},
      %{
        host: to_string(host),
        port: port,
        reason: reason
      }
    )
  end
end
