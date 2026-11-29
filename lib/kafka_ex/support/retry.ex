defmodule KafkaEx.Support.Retry do
  @moduledoc """
  Unified retry logic with exponential backoff for KafkaEx operations.

  This module provides:
  - Exponential backoff calculation with optional cap
  - Generic retry wrapper function
  - **The single home for Kafka error classification** — both retry loops (the
    synchronous `KafkaEx.Client` loop and `with_retry/2`) read their retriability,
    transport, and refresh-need decisions from the classifiers below.

  ## Usage

      # Simple retry with defaults (3 attempts, 100ms base delay)
      Retry.with_retry(fn -> some_operation() end)

      # Custom retry configuration
      Retry.with_retry(
        fn -> some_operation() end,
        max_attempts: 5,
        base_delay_ms: 200,
        max_delay_ms: 5000,
        retryable?: &Retry.transient_error?/1
      )

      # Just calculate backoff delay
      delay = Retry.backoff_delay(attempt, 100, 5000)
  """

  @type error :: atom() | term()
  @type retry_result :: {:ok, term()} | {:error, error()}

  @type retry_opts :: [
          max_attempts: non_neg_integer(),
          base_delay_ms: non_neg_integer(),
          max_delay_ms: non_neg_integer() | :infinity,
          retryable?: (error() -> boolean()),
          on_retry: (error(), non_neg_integer(), non_neg_integer() -> :ok) | nil
        ]

  # Default retry settings
  @default_max_attempts 3
  @default_base_delay_ms 100
  @default_max_delay_ms :infinity
  # ±20% jitter (KIP-580) decorrelates retries so members don't thundering-herd after a shared failure.
  @jitter_fraction 0.2
  # Past this the delay dwarfs any sane cap; clamping keeps the shift cheap.
  @max_backoff_exponent 32

  @doc """
  Calculate exponential backoff delay.

  ## Parameters
    - `attempt` - Zero-based attempt number (0 = first retry)
    - `base_ms` - Base delay in milliseconds
    - `max_ms` - Maximum delay cap (default: `:infinity`)

  ## Examples

      iex> Retry.backoff_delay(0, 100)
      100

      iex> Retry.backoff_delay(1, 100)
      200

      iex> Retry.backoff_delay(2, 100)
      400

      iex> Retry.backoff_delay(10, 100, 5000)
      5000
  """
  @spec backoff_delay(non_neg_integer(), non_neg_integer(), non_neg_integer() | :infinity) ::
          non_neg_integer()
  def backoff_delay(attempt, base_ms, max_ms \\ @default_max_delay_ms) do
    # Integer shift, not :math.pow, which overflows to ArithmeticError past attempt 1023.
    delay = base_ms * Bitwise.bsl(1, min(attempt, @max_backoff_exponent))

    case max_ms do
      :infinity -> delay
      cap when is_integer(cap) -> min(delay, cap)
    end
  end

  @doc """
  Exponential backoff (`backoff_delay/3`) with ±20% uniform jitter (KIP-580).

  Returns a delay drawn uniformly from `[0.8 × base, 1.2 × base]`, where `base`
  is the capped exponential value. Used by `with_retry/2` so concurrent retriers
  (e.g. all members of a consumer group after a coordinator blip) spread their
  re-attempts instead of retrying in lockstep. A zero base stays zero.
  """
  @spec backoff_delay_jittered(non_neg_integer(), non_neg_integer(), non_neg_integer() | :infinity) ::
          non_neg_integer()
  def backoff_delay_jittered(attempt, base_ms, max_ms \\ @default_max_delay_ms) do
    jittered =
      attempt
      |> backoff_delay(base_ms, max_ms)
      |> apply_jitter()

    # Jitter is applied after the cap, so clamp to keep the delay within max_ms.
    case max_ms do
      :infinity -> jittered
      cap when is_integer(cap) -> min(jittered, cap)
    end
  end

  defp apply_jitter(0), do: 0

  defp apply_jitter(delay) do
    spread = trunc(delay * @jitter_fraction)

    if spread <= 0 do
      delay
    else
      delay - spread + (:rand.uniform(2 * spread + 1) - 1)
    end
  end

  @doc """
  Execute a function with retry and exponential backoff.

  ## Options
    - `:max_attempts` - Maximum number of attempts, including the first (default: 3)
    - `:base_delay_ms` - Base delay for exponential backoff (default: 100)
    - `:max_delay_ms` - Maximum delay cap (default: `:infinity`)
    - `:retryable?` - Function to determine if error is retryable (default: always true)
    - `:on_retry` - Optional callback `(error, attempt, delay) -> :ok` for logging

  ## Returns
    - `{:ok, result}` on success
    - `{:error, last_error}` after all retries exhausted or non-retryable error

  ## Examples

      # Retry any error up to 3 times
      Retry.with_retry(fn -> fetch_data() end)

      # Only retry specific errors
      Retry.with_retry(
        fn -> commit_offset() end,
        retryable?: &Retry.coordinator_error?/1
      )
  """
  @spec with_retry((-> retry_result()), retry_opts()) :: retry_result()
  def with_retry(fun, opts \\ []) do
    max_attempts = Keyword.get(opts, :max_attempts, @default_max_attempts)
    base_delay = Keyword.get(opts, :base_delay_ms, @default_base_delay_ms)
    max_delay = Keyword.get(opts, :max_delay_ms, @default_max_delay_ms)
    retryable? = Keyword.get(opts, :retryable?, fn _ -> true end)
    on_retry = Keyword.get(opts, :on_retry)

    do_retry(fun, 0, max_attempts, base_delay, max_delay, retryable?, on_retry, nil)
  end

  defp do_retry(_fun, attempt, max, _base, _max_delay, _retryable?, _on_retry, last_error)
       when attempt >= max do
    {:error, last_error}
  end

  defp do_retry(fun, attempt, max, base, max_delay, retryable?, on_retry, _last_error) do
    case fun.() do
      {:ok, result} ->
        {:ok, result}

      {:error, error} ->
        maybe_retry(fun, attempt, max, base, max_delay, retryable?, on_retry, error)
    end
  end

  defp maybe_retry(fun, attempt, max, base, max_delay, retryable?, on_retry, error) do
    if attempt < max - 1 and retryable?.(error) do
      delay = backoff_delay_jittered(attempt, base, max_delay)
      invoke_on_retry(on_retry, error, attempt + 1, delay)
      Process.sleep(delay)
      do_retry(fun, attempt + 1, max, base, max_delay, retryable?, on_retry, error)
    else
      {:error, error}
    end
  end

  defp invoke_on_retry(nil, _error, _attempt, _delay), do: :ok
  defp invoke_on_retry(on_retry, error, attempt, delay), do: on_retry.(error, attempt, delay)

  # ---------------------------------------------------------------------------
  # Error Classifiers
  # ---------------------------------------------------------------------------

  @doc """
  Check if error is a coordinator-related error that may resolve with retry.

  These errors typically occur during consumer group operations when the
  coordinator is unavailable or changing.
  """
  @spec coordinator_error?(error()) :: boolean()
  def coordinator_error?(:coordinator_not_available), do: true
  def coordinator_error?(:not_coordinator), do: true
  def coordinator_error?(:coordinator_load_in_progress), do: true
  def coordinator_error?(_), do: false

  @sasl_errors [
    :sasl_authentication_failed,
    :unsupported_sasl_mechanism,
    :illegal_sasl_state,
    :plain_requires_tls,
    :missing_token_provider,
    :invalid_token
  ]

  @doc """
  Check if error is a SASL refusal: the broker's verdict or a client SASL config error.
  """
  @spec sasl_error?(term()) :: boolean()
  def sasl_error?(error), do: error in @sasl_errors

  @doc """
  Check if error is a transient error that may resolve with retry.

  Includes timeouts, parse errors, connection issues, SASL refusals (`sasl_error?/1`) and
  coordinator errors.
  """
  @spec transient_error?(error()) :: boolean()
  def transient_error?(:timeout), do: true
  def transient_error?(:request_timed_out), do: true
  def transient_error?(:parse_error), do: true
  def transient_error?(:closed), do: true
  def transient_error?(:no_broker), do: true
  def transient_error?(:econnreset), do: true
  def transient_error?(:not_connected), do: true
  # Normalised non-atom socket reason (e.g. SSL {:tls_alert, _}); a broken connection is transient.
  def transient_error?(:transport_error), do: true
  # A SASL refusal reached callers as :no_broker before 1.3.0; every loop still rides it out.
  def transient_error?(error) when error in @sasl_errors, do: true
  def transient_error?(error), do: coordinator_error?(error)

  @doc """
  Check if an error is a socket `Socket.recv` deadline expiry (`:timeout`).

  Distinct from the broker error code `:request_timed_out` (Kafka error 7), which
  comes back fast. A recv-timeout is the one error that costs a full per-attempt
  `network_timeout`, so `KafkaEx.Client` sends it **once** rather than retrying it
  inside its synchronous request loop; higher-level loops re-issue with backoff.
  """
  @spec transport_timeout?(error()) :: boolean()
  def transport_timeout?(:timeout), do: true
  def transport_timeout?(_), do: false

  @doc """
  Check if an error means the connection to the broker failed (as opposed to
  an error the broker answered with): a recv deadline expiry, a closed or
  reset socket, no reachable broker. On a coordinator request the
  coordinator may be gone, so it is worth re-discovering (Java
  `CoordinatorRequestManager.handleCoordinatorDisconnect`).
  """
  @spec coordinator_connection_error?(error()) :: boolean()
  def coordinator_connection_error?(error)
      when error in [:timeout, :closed, :no_broker, :not_connected, :econnreset, :transport_error],
      do: true

  # A coordinator that refuses SASL was :no_broker before 1.3.0, so it is still re-discovered.
  def coordinator_connection_error?(error) when error in @sasl_errors, do: true
  def coordinator_connection_error?(_), do: false

  @doc """
  Retriability default for data-plane requests (metadata, offset, find_coordinator,
  admin). Retries only transient/leadership errors — fatal broker codes
  (`:topic_authorization_failed`, `:unsupported_version`, `:invalid_request`, …)
  fail fast instead of burning the client's synchronous retry loop. Mirrors Java's
  `RetriableException` vs fatal `KafkaException` split.
  """
  @spec data_plane_retryable?(error()) :: boolean()
  def data_plane_retryable?(error), do: transient_error?(error) or leadership_error?(error)

  @doc """
  Coordinator errors that warrant re-discovering the coordinator before retrying.
  Subset of `coordinator_error?/1` — excludes transient `:coordinator_load_in_progress`
  (re-discovery would just find the same loading coordinator).
  """
  @spec coordinator_refresh_error?(error()) :: boolean()
  def coordinator_refresh_error?(:not_coordinator), do: true
  def coordinator_refresh_error?(:coordinator_not_available), do: true
  def coordinator_refresh_error?(_), do: false

  @doc """
  Check if error is a leadership-related error requiring metadata refresh.

  These errors indicate the client has stale partition leadership information.
  Safe to retry for ALL request types including produce.
  """
  @spec leadership_error?(error()) :: boolean()
  def leadership_error?(:not_leader_for_partition), do: true
  def leadership_error?(:leader_not_available), do: true
  def leadership_error?(:not_leader_or_follower), do: true
  def leadership_error?(:fenced_leader_epoch), do: true
  def leadership_error?(:unknown_topic_or_partition), do: true
  # Topic-id requests (OffsetCommit/OffsetFetch v10+, Metadata v12+): the id we
  # sent is not known to the broker, e.g. the topic was recreated. Same remedy
  # as :unknown_topic_or_partition — refresh metadata.
  def leadership_error?(:unknown_topic_id), do: true
  def leadership_error?(_), do: false

  @doc """
  Retriability for the consumer's fetch loop.

  A leader move leaves the partition unreachable for as long as the new leader
  takes to open it, so stopping the consumer would take the whole group down with
  it. brod (`err_op/1` → `reset_connection`), KafkaJS (`retriable` errors restart
  the consumer) and librdkafka (fast leader query) all back off and retry instead.
  """
  @spec fetch_retryable?(error()) :: boolean()
  def fetch_retryable?(error), do: transient_error?(error) or leadership_error?(error)

  @doc """
  Check if error is safe to retry for produce operations.

  Produce retries are only safe for leadership errors where we know the
  message wasn't written. Timeout errors are NOT safe because the message
  may have been written but the response lost.

  Note: For truly idempotent produces, enable `enable.idempotence=true`
  on the Kafka producer (requires Kafka 0.11+).
  """
  @spec produce_retryable?(error()) :: boolean()
  def produce_retryable?(error), do: leadership_error?(error)

  @doc """
  Check if error is safe to retry for consumer group operations.

  Following Java client pattern (KAFKA-6829): includes coordinator errors,
  transient errors, and UNKNOWN_TOPIC_OR_PARTITION.
  """
  @spec consumer_group_retryable?(error()) :: boolean()
  def consumer_group_retryable?(:unknown_topic_or_partition), do: true
  def consumer_group_retryable?(error), do: transient_error?(error)

  @doc """
  Check if the error is safe to retry for join group operations.

  KIP-394: JoinGroup V4+ requires two-step join.
  First attempt with empty member_id returns :member_id_required
  with an assigned member_id. Then another request needs to be
  performed with that member_id.

  We do not want to retry the same request if the error is
  `:member_id_required`, but rather swap in the assigned member_id.
  """
  @spec join_group_retryable?(error()) :: boolean()
  def join_group_retryable?(:member_id_required), do: false
  def join_group_retryable?(_), do: true

  @doc """
  Check if error is safe to retry for commit operations.

  Commits are idempotent so we can safely retry on transient errors.

  `:rebalance_in_progress` is also retryable: per Java
  `ConsumerCoordinator.OffsetCommitResponseHandler`, the broker signals that
  a rebalance is in flight — we let the heartbeat path drive the eventual
  rebalance and simply let the commit retry succeed once the rebalance
  completes. Eager rejoin on this code wastes a round trip and can double-
  rebalance.

  `:unstable_offset_commit` (KIP-447) — the broker is waiting on an
  in-progress transaction; retry is the correct handling.

  `:unknown_topic_id` (OffsetCommit/OffsetFetch v10+) — the topic id came from
  stale metadata (e.g. the topic was recreated). The client does not resend
  the request (the stale id is part of it): it refreshes metadata
  (`leadership_error?/1`) and returns the error. Retrying it here is correct
  because each attempt calls `KafkaEx.API.commit_offset/5` again, which builds
  a new request from the refreshed ids.
  """
  @spec commit_retryable?(error()) :: boolean()
  def commit_retryable?(:rebalance_in_progress), do: true
  def commit_retryable?(:unknown_topic_id), do: true
  def commit_retryable?(:unstable_offset_commit), do: true
  def commit_retryable?(error), do: transient_error?(error)

  @doc """
  Check if a SyncGroup error is safe to retry at the client layer.

  `:rebalance_in_progress` must not be retried at the client layer. A SyncGroup
  during a rebalance can only succeed after rejoining (the generation is
  changing), so the error must bubble to the consumer-group manager, whose
  `sync/2` rejoins on it. Blindly re-sending the same SyncGroup wastes round
  trips and is the window in which a recv-timeout gets mapped to `:unknown`
  (which would otherwise crash the manager). Other errors keep the default
  retry behavior.

  Contrast `commit_retryable?/1`, where retrying `:rebalance_in_progress` is
  correct — commits are idempotent and need no rejoin.

  `:illegal_generation` / `:unknown_member_id` / `:fenced_instance_id` /
  `:group_authorization_failed` are also not retryable: the same SyncGroup can
  only fail the same way. They must bubble so the consumer-group manager rejoins
  (resetting identity per the reason) or, for the terminal codes
  (`:fenced_instance_id`, `:group_authorization_failed`), stops.
  """
  @spec sync_group_retryable?(error()) :: boolean()
  def sync_group_retryable?(:rebalance_in_progress), do: false
  def sync_group_retryable?(:illegal_generation), do: false
  def sync_group_retryable?(:unknown_member_id), do: false
  def sync_group_retryable?(:fenced_instance_id), do: false
  def sync_group_retryable?(:group_authorization_failed), do: false
  def sync_group_retryable?(_), do: true

  @doc """
  Manager-layer: errors on which `ConsumerGroup.Manager` retries a join / rejoins the
  group rather than escalating. Every `transient_error?/1` error (incl.
  `:request_timed_out` / `:parse_error`) is recoverable — delegating keeps the two
  in lockstep — plus the bare transport/metadata states the client layer doesn't
  surface (`:not_connected`, `:unknown`, `:unknown_topic_or_partition`).
  """
  @spec consumer_group_recoverable?(error()) :: boolean()
  def consumer_group_recoverable?(error) do
    transient_error?(error) or error in [:not_connected, :unknown, :unknown_topic_or_partition]
  end

  @doc """
  Manager-layer: SyncGroup errors that warrant a Manager rejoin — `:illegal_generation`
  and `:unknown_member_id` (re-identify + rejoin), else `consumer_group_recoverable?/1`.
  The inverse view of the client-layer `sync_group_retryable?/1`, which returns false
  for these so they bubble up to the Manager.
  """
  @spec sync_rejoinable?(error()) :: boolean()
  def sync_rejoinable?(:illegal_generation), do: true
  def sync_rejoinable?(:unknown_member_id), do: true
  def sync_rejoinable?(reason), do: consumer_group_recoverable?(reason)

  @doc """
  Check if a Heartbeat error is safe to retry at the client layer.

  The heartbeat process stops on any error and lets the manager react
  (`Heartbeat.handle_info/2`), so the only retry is here at the client. Its
  value is absorbing a transient *coordinator hiccup* so a single failed
  heartbeat does not escalate into a full rejoin + group-wide rebalance — hence
  default-retry for unclassified errors.

  Note: a socket recv-**timeout** is NOT absorbed here. `KafkaEx.Client` treats a
  transport `:timeout` as send-once (it would otherwise block the synchronous
  client for another full `:request_timeout`), so a heartbeat whose recv times
  out escalates to a rejoin rather than being retried by this classifier. This
  matches the reference clients, and by then the coordinator is unresponsive for
  a large fraction of the session window anyway.

  The broker's "rejoin now" / identity signals — `:rebalance_in_progress`,
  `:unknown_member_id` and `:illegal_generation` — are mapped by the heartbeat
  process to a shutdown the manager turns into a rejoin; retrying them at the
  client only delays the inevitable rejoin, so they are not retryable. The
  terminal codes `:fenced_instance_id` (another member holds this
  `group.instance.id`) and `:group_authorization_failed` (no access to the
  group) cannot be helped by retry either, so they are not retryable.
  """
  @spec heartbeat_retryable?(error()) :: boolean()
  def heartbeat_retryable?(:rebalance_in_progress), do: false
  def heartbeat_retryable?(:unknown_member_id), do: false
  def heartbeat_retryable?(:illegal_generation), do: false
  def heartbeat_retryable?(:fenced_instance_id), do: false
  def heartbeat_retryable?(:group_authorization_failed), do: false
  def heartbeat_retryable?(_), do: true

  @doc """
  Check if a ConsumerGroupHeartbeat (KIP-848) error is safe to retry at the
  client layer.

  Only transient errors are retried (`transient_error?/1`): connection
  problems and the coordinator errors. `:not_coordinator` /
  `:coordinator_not_available` re-discover the coordinator before the retry,
  exactly as for classic group requests. Re-sending the same heartbeat is safe:
  the broker answers a repeated epoch with the same state, and from v1 the
  member id is fixed by the client, so a repeated join reuses it.

  Everything else is returned to the caller, which must act on it; see
  `consumer_group_heartbeat_rejoin_error?/1` and
  `consumer_group_heartbeat_terminal_error?/1`. As for classic heartbeats, a
  socket recv-timeout is sent once, not retried (see `heartbeat_retryable?/1`).
  """
  @spec consumer_group_heartbeat_retryable?(error()) :: boolean()
  def consumer_group_heartbeat_retryable?(error), do: transient_error?(error)

  @doc """
  ConsumerGroupHeartbeat (KIP-848) errors after which the client must not
  resend a member heartbeat (epoch > 0), because the broker may already have
  processed it: the recv deadline (`:timeout`), a connection closed or reset,
  and a reply that could not be parsed (`:parse_error`: the broker answered).

  A steady-state heartbeat is incremental (owned partitions left out). If the
  lost reply moved the member to a new epoch, resending it unchanged sends
  the old epoch without the owned partitions, which the broker fences
  (`GroupMetadataManager.throwIfConsumerGroupMemberEpochIsInvalid` accepts a
  previous epoch only with owned partitions that are a subset of the
  assignment). The error goes back to the manager, which resends a full
  heartbeat, as Java does (`AbstractHeartbeatRequestManager.onFailure` resets
  the heartbeat state). A `:closed` can also mean nothing was sent (a stale
  socket); the manager's full resend then costs one backoff. `:no_broker`
  and `:not_connected` mean nothing was sent, so the client still retries
  them. Joins and leaves are not incremental and keep the client retry.
  """
  @spec consumer_group_heartbeat_send_once?(error()) :: boolean()
  def consumer_group_heartbeat_send_once?(error)
      when error in [:timeout, :closed, :econnreset, :transport_error, :parse_error],
      do: true

  def consumer_group_heartbeat_send_once?(_), do: false

  @doc """
  ConsumerGroupHeartbeat (KIP-848) errors after which the member must rejoin:
  send a heartbeat with `member_epoch: 0` (and its existing member id), after
  releasing its partitions.

    * `:fenced_member_epoch` - the epoch the member sent is not its current
      epoch (it missed an update or was fenced by the coordinator)
    * `:unknown_member_id` - the coordinator no longer knows the member, e.g.
      it was removed after its session expired

  Follows the Java client's `ConsumerMembershipManager.transitionToFenced`.
  """
  @spec consumer_group_heartbeat_rejoin_error?(error()) :: boolean()
  def consumer_group_heartbeat_rejoin_error?(:fenced_member_epoch), do: true
  def consumer_group_heartbeat_rejoin_error?(:unknown_member_id), do: true
  def consumer_group_heartbeat_rejoin_error?(_), do: false

  @doc """
  ConsumerGroupHeartbeat (KIP-848) errors that neither a retry nor a rejoin
  can fix; the member must stop. Mirrors the errors the Java client's
  `ConsumerHeartbeatRequestManager` treats as fatal:

    * `:group_authorization_failed` - no access to the group
    * `:fenced_instance_id` / `:unreleased_instance_id` - another member holds
      this static `instance_id`, or the previous holder has not left yet
    * `:unsupported_assignor` - the broker has no such `server_assignor`
    * `:group_max_size_reached` - the group is full
    * `:invalid_regular_expression` - `subscribed_topic_regex` does not parse
    * `:invalid_request` / `:unsupported_version` - malformed request, or the
      group protocol is disabled on the broker
  """
  @spec consumer_group_heartbeat_terminal_error?(error()) :: boolean()
  def consumer_group_heartbeat_terminal_error?(:group_authorization_failed), do: true
  def consumer_group_heartbeat_terminal_error?(:fenced_instance_id), do: true
  def consumer_group_heartbeat_terminal_error?(:unreleased_instance_id), do: true
  def consumer_group_heartbeat_terminal_error?(:unsupported_assignor), do: true
  def consumer_group_heartbeat_terminal_error?(:group_max_size_reached), do: true
  def consumer_group_heartbeat_terminal_error?(:invalid_regular_expression), do: true
  def consumer_group_heartbeat_terminal_error?(:invalid_request), do: true
  def consumer_group_heartbeat_terminal_error?(:unsupported_version), do: true
  def consumer_group_heartbeat_terminal_error?(_), do: false

  @doc """
  Check if a commit error is fatal and requires rejoining the consumer group.

  These errors cannot be fixed by retry — the consumer's generation or member_id
  is no longer valid. Callers must propagate these to the group manager to
  trigger a rebalance.

  Follows Java ConsumerCoordinator.OffsetCommitResponseHandler,
  brod stabilize/3, kafka-python _handle_offset_commit_response patterns.

  OffsetCommit v9+ (KIP-848) adds codes with the same meaning, so they are
  handled the same way:

    * `:group_id_not_found` — a v9+ commit with a generation for a group the
      coordinator no longer knows. v0-v8 brokers return `:illegal_generation`
      for the same condition, so it must keep triggering a rejoin.
    * `:stale_member_epoch` — the consumer-protocol analogue of
      `:illegal_generation` (the epoch the commit carried is outdated).
    * `:fenced_member_epoch` — the consumer-protocol member was fenced and
      must rejoin with a fresh epoch.

  Note: `:rebalance_in_progress` is intentionally NOT in this set — it is
  retryable; see `commit_retryable?/1`. `:fenced_instance_id` and several
  authorization/size errors are classified as `commit_terminal_error?/1`.
  """
  @spec commit_fatal_error?(error()) :: boolean()
  def commit_fatal_error?(:illegal_generation), do: true
  def commit_fatal_error?(:unknown_member_id), do: true
  def commit_fatal_error?(:group_id_not_found), do: true
  def commit_fatal_error?(:stale_member_epoch), do: true
  def commit_fatal_error?(:fenced_member_epoch), do: true
  def commit_fatal_error?(_), do: false

  @doc """
  Check if a commit error is terminal: the consumer must stop, NOT rejoin, NOT retry.

    * `:fenced_instance_id` (KIP-345) — another member has taken this
      `group.instance.id`. Rejoining would either split-brain (two consumers
      claim the same static slot) or be fenced again. Java raises
      `FencedInstanceIdException`; librdkafka and brod also treat as
      non-recoverable.

    * `:group_authorization_failed` / `:topic_authorization_failed` — the
      credentials don't grant access to the group or topic. Java raises
      `GroupAuthorizationException` / `TopicAuthorizationException` out of
      `poll()`. Retrying or rejoining will not help.

    * `:offset_metadata_too_large` / `:invalid_commit_offset_size` — malformed
      commit payload. Java treats both as non-retriable `KafkaException`.
      Retrying would hot-loop on a caller bug.
  """
  @spec commit_terminal_error?(error()) :: boolean()
  def commit_terminal_error?(:fenced_instance_id), do: true
  def commit_terminal_error?(:group_authorization_failed), do: true
  def commit_terminal_error?(:topic_authorization_failed), do: true
  def commit_terminal_error?(:offset_metadata_too_large), do: true
  def commit_terminal_error?(:invalid_commit_offset_size), do: true
  def commit_terminal_error?(_), do: false
end
