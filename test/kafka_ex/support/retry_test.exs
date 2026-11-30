defmodule KafkaEx.Support.RetryTest do
  @moduledoc """
  Tests for KafkaEx.Support.Retry module.

  Validates exponential backoff calculation, error classification,
  and retry behavior.
  """
  use ExUnit.Case, async: true

  alias KafkaEx.Support.Retry

  describe "backoff_delay/3" do
    test "first attempt (0) returns base delay" do
      assert Retry.backoff_delay(0, 100) == 100
    end

    test "second attempt (1) doubles the delay" do
      assert Retry.backoff_delay(1, 100) == 200
    end

    test "third attempt (2) quadruples the delay" do
      assert Retry.backoff_delay(2, 100) == 400
    end

    test "follows 2^n pattern" do
      delays = Enum.map(0..4, &Retry.backoff_delay(&1, 100))
      assert delays == [100, 200, 400, 800, 1600]
    end

    test "respects max_ms cap" do
      assert Retry.backoff_delay(10, 100, 5000) == 5000
    end

    test "no cap with :infinity" do
      assert Retry.backoff_delay(10, 100, :infinity) == 102_400
    end

    test "works with different base delays" do
      assert Retry.backoff_delay(0, 50) == 50
      assert Retry.backoff_delay(1, 50) == 100
      assert Retry.backoff_delay(2, 50) == 200
    end
  end

  describe "backoff_delay_jittered/3" do
    test "stays within ±20% of the exponential base for every attempt" do
      for attempt <- 0..5 do
        base = Retry.backoff_delay(attempt, 100)
        lower = trunc(base * 0.8)
        upper = base + trunc(base * 0.2)

        for _ <- 1..200 do
          delay = Retry.backoff_delay_jittered(attempt, 100)
          assert delay >= lower and delay <= upper
        end
      end
    end

    test "jitters around the max_ms cap, not the uncapped value" do
      base = 5000
      lower = trunc(base * 0.8)
      upper = base + trunc(base * 0.2)

      for _ <- 1..200 do
        delay = Retry.backoff_delay_jittered(10, 100, 5000)
        assert delay >= lower and delay <= upper
      end
    end

    test "a zero base yields zero" do
      assert Retry.backoff_delay_jittered(0, 0) == 0
    end
  end

  describe "with_retry/2" do
    test "returns success immediately on first try" do
      result = Retry.with_retry(fn -> {:ok, :success} end)
      assert result == {:ok, :success}
    end

    test "returns error when all retries exhausted" do
      counter = :counters.new(1, [])

      result =
        Retry.with_retry(
          fn ->
            :counters.add(counter, 1, 1)
            {:error, :always_fails}
          end,
          max_attempts: 3,
          base_delay_ms: 1
        )

      assert result == {:error, :always_fails}
      assert :counters.get(counter, 1) == 3
    end

    test "retries on retryable error and succeeds" do
      counter = :counters.new(1, [])

      result =
        Retry.with_retry(
          fn ->
            :counters.add(counter, 1, 1)

            if :counters.get(counter, 1) < 3 do
              {:error, :transient}
            else
              {:ok, :success}
            end
          end,
          max_attempts: 5,
          base_delay_ms: 1
        )

      assert result == {:ok, :success}
      assert :counters.get(counter, 1) == 3
    end

    test "does not retry non-retryable errors" do
      counter = :counters.new(1, [])

      result =
        Retry.with_retry(
          fn ->
            :counters.add(counter, 1, 1)
            {:error, :not_retryable}
          end,
          max_attempts: 5,
          base_delay_ms: 1,
          retryable?: fn error -> error == :retryable end
        )

      assert result == {:error, :not_retryable}
      assert :counters.get(counter, 1) == 1
    end

    test "calls on_retry callback" do
      errors = :ets.new(:errors, [:set, :public])
      :ets.insert(errors, {:attempts, []})

      Retry.with_retry(
        fn -> {:error, :test_error} end,
        max_attempts: 3,
        base_delay_ms: 1,
        on_retry: fn error, attempt, delay ->
          [{:attempts, attempts}] = :ets.lookup(errors, :attempts)
          :ets.insert(errors, {:attempts, [{error, attempt, delay} | attempts]})
        end
      )

      [{:attempts, attempts}] = :ets.lookup(errors, :attempts)
      :ets.delete(errors)

      # Should have 2 retries (first attempt doesn't trigger on_retry)
      assert length(attempts) == 2
      assert Enum.all?(attempts, fn {error, _attempt, _delay} -> error == :test_error end)
    end

    test "uses default options when not specified" do
      # Default: max_attempts: 3, base_delay_ms: 100, retryable?: fn _ -> true end
      counter = :counters.new(1, [])

      # This would be slow with default 100ms delay, so we override base_delay_ms
      Retry.with_retry(
        fn ->
          :counters.add(counter, 1, 1)
          {:error, :fail}
        end,
        base_delay_ms: 1
      )

      # Default max_attempts is 3
      assert :counters.get(counter, 1) == 3
    end
  end

  describe "coordinator_error?/1" do
    test "coordinator_not_available is coordinator error" do
      assert Retry.coordinator_error?(:coordinator_not_available)
    end

    test "not_coordinator is coordinator error" do
      assert Retry.coordinator_error?(:not_coordinator)
    end

    test "coordinator_load_in_progress is coordinator error" do
      assert Retry.coordinator_error?(:coordinator_load_in_progress)
    end

    test "timeout is NOT coordinator error" do
      refute Retry.coordinator_error?(:timeout)
    end

    test "not_leader_for_partition is NOT coordinator error" do
      refute Retry.coordinator_error?(:not_leader_for_partition)
    end
  end

  describe "transient_error?/1" do
    test "timeout is transient" do
      assert Retry.transient_error?(:timeout)
    end

    test "request_timed_out is transient" do
      assert Retry.transient_error?(:request_timed_out)
    end

    test "parse_error is transient" do
      assert Retry.transient_error?(:parse_error)
    end

    test "closed is transient" do
      assert Retry.transient_error?(:closed)
    end

    test "no_broker is transient" do
      assert Retry.transient_error?(:no_broker)
    end

    test "a SASL refusal is transient and ridden out wherever :no_broker was" do
      for error <- [
            :sasl_authentication_failed,
            :unsupported_sasl_mechanism,
            :illegal_sasl_state,
            :plain_requires_tls,
            :missing_token_provider,
            :invalid_token
          ] do
        assert Retry.transient_error?(error), inspect(error)
        assert Retry.fetch_retryable?(error), inspect(error)
        assert Retry.consumer_group_recoverable?(error), inspect(error)
        assert Retry.consumer_group_heartbeat_retryable?(error), inspect(error)
        assert Retry.data_plane_retryable?(error), inspect(error)
        assert Retry.commit_retryable?(error), inspect(error)
        assert Retry.consumer_group_retryable?(error), inspect(error)
        assert Retry.coordinator_connection_error?(error), inspect(error)
      end
    end

    test "econnreset is transient" do
      assert Retry.transient_error?(:econnreset)
    end

    test "not_connected is transient" do
      assert Retry.transient_error?(:not_connected)
    end

    test "transport_error (normalised non-atom socket reason) is transient" do
      assert Retry.transient_error?(:transport_error)
      assert Retry.fetch_retryable?(:transport_error)
    end

    test "coordinator errors are transient" do
      assert Retry.transient_error?(:coordinator_not_available)
      assert Retry.transient_error?(:not_coordinator)
    end

    test "not_leader_for_partition is NOT transient" do
      refute Retry.transient_error?(:not_leader_for_partition)
    end

    test "authorization errors are NOT transient" do
      refute Retry.transient_error?(:group_authorization_failed)
    end
  end

  describe "leadership_error?/1" do
    test "not_leader_for_partition is leadership error" do
      assert Retry.leadership_error?(:not_leader_for_partition)
    end

    test "leader_not_available is leadership error" do
      assert Retry.leadership_error?(:leader_not_available)
    end

    test "not_leader_or_follower is leadership error" do
      assert Retry.leadership_error?(:not_leader_or_follower)
    end

    test "fenced_leader_epoch is leadership error" do
      assert Retry.leadership_error?(:fenced_leader_epoch)
    end

    test "unknown_topic_or_partition is leadership error" do
      assert Retry.leadership_error?(:unknown_topic_or_partition)
    end

    test "timeout is NOT leadership error" do
      refute Retry.leadership_error?(:timeout)
    end

    test "coordinator errors are NOT leadership errors" do
      refute Retry.leadership_error?(:coordinator_not_available)
    end
  end

  describe "produce_retryable?/1" do
    test "leadership errors are produce-retryable" do
      assert Retry.produce_retryable?(:not_leader_for_partition)
      assert Retry.produce_retryable?(:leader_not_available)
      assert Retry.produce_retryable?(:not_leader_or_follower)
    end

    test "timeout is NOT produce-retryable (unsafe)" do
      refute Retry.produce_retryable?(:timeout)
    end

    test "request_timed_out is NOT produce-retryable (unsafe)" do
      refute Retry.produce_retryable?(:request_timed_out)
    end

    test "coordinator errors are NOT produce-retryable" do
      refute Retry.produce_retryable?(:coordinator_not_available)
    end
  end

  describe "consumer_group_retryable?/1" do
    test "unknown_topic_or_partition is consumer group retryable" do
      assert Retry.consumer_group_retryable?(:unknown_topic_or_partition)
    end

    test "coordinator errors are consumer group retryable" do
      assert Retry.consumer_group_retryable?(:coordinator_not_available)
      assert Retry.consumer_group_retryable?(:not_coordinator)
    end

    test "transient errors are consumer group retryable" do
      assert Retry.consumer_group_retryable?(:timeout)
      assert Retry.consumer_group_retryable?(:request_timed_out)
    end

    test "authorization errors are NOT consumer group retryable" do
      refute Retry.consumer_group_retryable?(:group_authorization_failed)
    end
  end

  describe "commit_retryable?/1" do
    test ":unknown_topic_id (stale topic id, v10+) is retryable and refreshes metadata" do
      assert Retry.commit_retryable?(:unknown_topic_id)
      assert Retry.leadership_error?(:unknown_topic_id)
    end

    test "transient errors are commit retryable" do
      assert Retry.commit_retryable?(:timeout)
      assert Retry.commit_retryable?(:request_timed_out)
      assert Retry.commit_retryable?(:coordinator_not_available)
      assert Retry.commit_retryable?(:not_coordinator)
    end

    test "authorization errors are NOT commit retryable" do
      refute Retry.commit_retryable?(:group_authorization_failed)
    end
  end

  describe "commit_fatal_error?/1" do
    test "returns true for :illegal_generation" do
      assert Retry.commit_fatal_error?(:illegal_generation)
    end

    test "returns true for :unknown_member_id" do
      assert Retry.commit_fatal_error?(:unknown_member_id)
    end

    test "returns false for :rebalance_in_progress (retryable, flag-and-wait)" do
      refute Retry.commit_fatal_error?(:rebalance_in_progress)
    end

    test "returns true for the OffsetCommit v9+ (KIP-848) stale-membership codes" do
      assert Retry.commit_fatal_error?(:group_id_not_found)
      assert Retry.commit_fatal_error?(:stale_member_epoch)
      assert Retry.commit_fatal_error?(:fenced_member_epoch)
      refute Retry.commit_terminal_error?(:stale_member_epoch)
      refute Retry.commit_retryable?(:stale_member_epoch)
      refute Retry.commit_retryable?(:fenced_member_epoch)
    end

    test "returns false for :fenced_instance_id (terminal)" do
      refute Retry.commit_fatal_error?(:fenced_instance_id)
    end

    test "returns false for transient errors" do
      refute Retry.commit_fatal_error?(:timeout)
      refute Retry.commit_fatal_error?(:coordinator_not_available)
      refute Retry.commit_fatal_error?(:request_timed_out)
    end

    test "returns false for unknown errors" do
      refute Retry.commit_fatal_error?(:some_weird_error)
    end
  end

  describe "commit_terminal_error?/1" do
    test "returns true for :fenced_instance_id (KIP-345)" do
      assert Retry.commit_terminal_error?(:fenced_instance_id)
    end

    test "returns true for :group_authorization_failed (non-retriable)" do
      assert Retry.commit_terminal_error?(:group_authorization_failed)
    end

    test "returns true for :topic_authorization_failed (non-retriable)" do
      assert Retry.commit_terminal_error?(:topic_authorization_failed)
    end

    test "returns true for :offset_metadata_too_large (malformed payload)" do
      assert Retry.commit_terminal_error?(:offset_metadata_too_large)
    end

    test "returns true for :invalid_commit_offset_size (malformed payload)" do
      assert Retry.commit_terminal_error?(:invalid_commit_offset_size)
    end

    test "returns false for fatal (rejoinable) errors" do
      refute Retry.commit_terminal_error?(:illegal_generation)
      refute Retry.commit_terminal_error?(:unknown_member_id)
    end

    test "returns false for retryable errors" do
      refute Retry.commit_terminal_error?(:rebalance_in_progress)
      refute Retry.commit_terminal_error?(:unstable_offset_commit)
    end

    test "returns false for transient errors" do
      refute Retry.commit_terminal_error?(:timeout)
      refute Retry.commit_terminal_error?(:coordinator_not_available)
    end
  end

  describe "commit_retryable?/1 includes retryable errors, excludes fatal and terminal" do
    test ":rebalance_in_progress is retryable (not fatal)" do
      assert Retry.commit_retryable?(:rebalance_in_progress)
    end

    test ":unstable_offset_commit is retryable (KIP-447)" do
      assert Retry.commit_retryable?(:unstable_offset_commit)
    end

    test "fatal errors are not retryable commits" do
      refute Retry.commit_retryable?(:illegal_generation)
      refute Retry.commit_retryable?(:unknown_member_id)
    end

    test "terminal errors are not retryable commits" do
      refute Retry.commit_retryable?(:fenced_instance_id)
      refute Retry.commit_retryable?(:group_authorization_failed)
      refute Retry.commit_retryable?(:topic_authorization_failed)
      refute Retry.commit_retryable?(:offset_metadata_too_large)
      refute Retry.commit_retryable?(:invalid_commit_offset_size)
    end
  end

  describe "join_group_retryable?/1" do
    test "member_id_required is NOT retryable (KIP-394: retry with the assigned id, not the same request)" do
      refute Retry.join_group_retryable?(:member_id_required)
    end

    test "other join errors remain retryable" do
      assert Retry.join_group_retryable?(:coordinator_load_in_progress)
      assert Retry.join_group_retryable?(:not_coordinator)
      assert Retry.join_group_retryable?(:request_timed_out)
      assert Retry.join_group_retryable?(:unknown)
    end
  end

  describe "sync_group_retryable?/1" do
    test "rebalance_in_progress is NOT retryable (must bubble so the manager rejoins)" do
      refute Retry.sync_group_retryable?(:rebalance_in_progress)
    end

    test "identity/generation/terminal errors are NOT retryable (same SyncGroup can only fail the same way)" do
      refute Retry.sync_group_retryable?(:illegal_generation)
      refute Retry.sync_group_retryable?(:unknown_member_id)
      refute Retry.sync_group_retryable?(:fenced_instance_id)
      refute Retry.sync_group_retryable?(:group_authorization_failed)
    end

    test "other sync errors remain retryable (manager's sync recovery handles them)" do
      assert Retry.sync_group_retryable?(:request_timed_out)
      assert Retry.sync_group_retryable?(:unknown)
      assert Retry.sync_group_retryable?(:coordinator_not_available)
    end
  end

  describe "heartbeat_retryable?/1" do
    test "rejoin signals are NOT retryable (heartbeat shuts down so the manager rejoins)" do
      refute Retry.heartbeat_retryable?(:rebalance_in_progress)
      refute Retry.heartbeat_retryable?(:unknown_member_id)
      refute Retry.heartbeat_retryable?(:illegal_generation)
    end

    test "terminal errors are NOT retryable (fenced static id / no group access)" do
      refute Retry.heartbeat_retryable?(:fenced_instance_id)
      refute Retry.heartbeat_retryable?(:group_authorization_failed)
    end

    test "transient errors remain retryable (absorb a blip, avoid a spurious rejoin)" do
      assert Retry.heartbeat_retryable?(:request_timed_out)
      assert Retry.heartbeat_retryable?(:unknown)
      assert Retry.heartbeat_retryable?(:coordinator_not_available)
    end
  end

  describe "data_plane_retryable?/1" do
    test "retries transient and leadership errors" do
      assert Retry.data_plane_retryable?(:not_leader_for_partition)
      assert Retry.data_plane_retryable?(:request_timed_out)
      assert Retry.data_plane_retryable?(:timeout)
      assert Retry.data_plane_retryable?(:coordinator_not_available)
      assert Retry.data_plane_retryable?(:unknown_topic_or_partition)
    end

    test "fails fast on fatal broker codes" do
      refute Retry.data_plane_retryable?(:topic_authorization_failed)
      refute Retry.data_plane_retryable?(:unsupported_version)
      refute Retry.data_plane_retryable?(:invalid_request)
    end
  end

  describe "coordinator_connection_error?/1" do
    test "true for connection-class failures" do
      for e <- [:timeout, :closed, :no_broker, :not_connected, :econnreset, :transport_error],
          do: assert(Retry.coordinator_connection_error?(e), inspect(e))
    end

    test "false for errors the broker answered with" do
      for e <- [:request_timed_out, :not_coordinator, :coordinator_load_in_progress, :fenced_member_epoch, :unknown],
          do: refute(Retry.coordinator_connection_error?(e), inspect(e))
    end
  end

  describe "coordinator_refresh_error?/1" do
    test "true only for the coordinator-moved errors" do
      assert Retry.coordinator_refresh_error?(:not_coordinator)
      assert Retry.coordinator_refresh_error?(:coordinator_not_available)
    end

    test "false for the transient loading state (re-discovery would find the same coordinator)" do
      refute Retry.coordinator_refresh_error?(:coordinator_load_in_progress)
    end

    test "false for unrelated errors" do
      refute Retry.coordinator_refresh_error?(:not_leader_for_partition)
      refute Retry.coordinator_refresh_error?(:timeout)
    end
  end

  describe "consumer_group_recoverable?/1 (Manager-layer)" do
    test "recovers coordinator, transport and unknown-topic errors" do
      for e <- [
            :coordinator_not_available,
            :not_coordinator,
            :coordinator_load_in_progress,
            :unknown_topic_or_partition,
            :no_broker,
            :timeout,
            :request_timed_out,
            :parse_error,
            :closed,
            :not_connected,
            :unknown
          ] do
        assert Retry.consumer_group_recoverable?(e)
      end
    end

    test "stays in lockstep with transient_error?/1" do
      for e <- [:request_timed_out, :parse_error, :timeout, :closed, :no_broker, :coordinator_load_in_progress] do
        assert Retry.transient_error?(e) and Retry.consumer_group_recoverable?(e)
      end
    end

    test "does not recover terminal/identity errors" do
      refute Retry.consumer_group_recoverable?(:fenced_instance_id)
      refute Retry.consumer_group_recoverable?(:group_authorization_failed)
      refute Retry.consumer_group_recoverable?(:illegal_generation)
    end
  end

  describe "sync_rejoinable?/1 (Manager-layer)" do
    test "rejoins on identity errors and recoverable errors" do
      assert Retry.sync_rejoinable?(:illegal_generation)
      assert Retry.sync_rejoinable?(:unknown_member_id)
      assert Retry.sync_rejoinable?(:coordinator_not_available)
    end

    test "does not rejoin on terminal errors" do
      refute Retry.sync_rejoinable?(:fenced_instance_id)
      refute Retry.sync_rejoinable?(:group_authorization_failed)
    end
  end

  describe "backoff_delay/3 with an unbounded retry loop" do
    test "stays at the cap instead of overflowing the exponent" do
      assert Retry.backoff_delay(2000, 500, 5000) == 5000
      assert Retry.backoff_delay_jittered(2000, 500, 5000) <= 5000
    end
  end

  describe "consumer_group_heartbeat_retryable?/1" do
    test "retries transient and coordinator errors" do
      for error <- [:not_coordinator, :coordinator_not_available, :coordinator_load_in_progress, :closed, :no_broker] do
        assert Retry.consumer_group_heartbeat_retryable?(error), inspect(error)
      end
    end

    test "returns membership and fatal errors to the caller" do
      for error <- [
            :fenced_member_epoch,
            :stale_member_epoch,
            :unknown_member_id,
            :unreleased_instance_id,
            :fenced_instance_id,
            :unsupported_assignor,
            :group_authorization_failed,
            :group_max_size_reached,
            :invalid_request,
            :group_id_not_found
          ] do
        refute Retry.consumer_group_heartbeat_retryable?(error), inspect(error)
      end
    end

    test "the coordinator refresh path covers the codes that need re-discovery" do
      assert Retry.coordinator_refresh_error?(:not_coordinator)
      assert Retry.coordinator_refresh_error?(:coordinator_not_available)
      refute Retry.coordinator_refresh_error?(:coordinator_load_in_progress)
    end
  end

  describe "consumer_group_heartbeat_rejoin_error?/1" do
    test "fenced epoch and unknown member mean rejoin" do
      assert Retry.consumer_group_heartbeat_rejoin_error?(:fenced_member_epoch)
      assert Retry.consumer_group_heartbeat_rejoin_error?(:unknown_member_id)
      refute Retry.consumer_group_heartbeat_rejoin_error?(:unsupported_assignor)
      refute Retry.consumer_group_heartbeat_rejoin_error?(:not_coordinator)
    end
  end

  describe "consumer_group_heartbeat_terminal_error?/1" do
    test "classifies the fatal codes" do
      for error <- [
            :group_authorization_failed,
            :fenced_instance_id,
            :unreleased_instance_id,
            :unsupported_assignor,
            :group_max_size_reached,
            :invalid_regular_expression,
            :invalid_request,
            :unsupported_version
          ] do
        assert Retry.consumer_group_heartbeat_terminal_error?(error), inspect(error)
      end

      refute Retry.consumer_group_heartbeat_terminal_error?(:fenced_member_epoch)
      refute Retry.consumer_group_heartbeat_terminal_error?(:not_coordinator)
    end
  end
end
