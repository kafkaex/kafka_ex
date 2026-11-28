defmodule KafkaEx.Consumer.ConsumerGroup.ManagerRejoinTest do
  use ExUnit.Case, async: false

  setup {KafkaEx.Test.MockClient, :stub_request_globally}

  import ExUnit.CaptureLog
  import KafkaEx.TestSupport.ProcessHelpers

  alias KafkaEx.Consumer.ConsumerGroup.Manager
  alias KafkaEx.Consumer.GenConsumer
  alias KafkaEx.Messages.JoinGroup
  alias KafkaEx.Messages.LeaveGroup
  alias KafkaEx.Messages.SyncGroup
  alias KafkaEx.Test.MockClient
  alias KafkaEx.TestSupport.TestGenConsumer

  @group "rejoin-group"

  setup do
    test_pid = self()
    handler_id = {__MODULE__, make_ref()}

    :telemetry.attach(
      handler_id,
      [:kafka_ex, :consumer, :rebalance],
      fn _event, _measurements, %{group_id: @group, reason: reason}, _ -> send(test_pid, {:rebalance, reason}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    {:ok, mock} =
      MockClient.start_link(%{
        join_group: {:ok, %JoinGroup{member_id: "m1", leader_id: "m2", generation_id: 1, members: []}},
        sync_group: {:ok, %SyncGroup{partition_assignments: []}},
        leave_group: {:ok, %LeaveGroup{}}
      })

    {:ok, sup} = Supervisor.start_link([], strategy: :one_for_one)
    opts = [supervisor_pid: sup, client: mock, heartbeat_interval: 60_000, session_timeout: 10_000]
    {:ok, manager} = Manager.start_link({{GenConsumer, TestGenConsumer}, @group, ["t"], opts})
    Enum.each([mock, sup, manager], &Process.unlink/1)

    on_exit(fn ->
      stop_safely(manager)
      stop_safely(sup)
      stop_safely(mock)
    end)

    await_generation(manager, 1)
    %{manager: manager}
  end

  defp await_generation(manager, generation) do
    if :sys.get_state(manager).generation_id == generation do
      :ok
    else
      Process.sleep(5)
      await_generation(manager, generation)
    end
  end

  # The casts reach the manager together, as from sibling consumers that failed at once.
  defp cast_all(manager, casts) do
    :sys.suspend(manager)
    Enum.each(casts, &GenServer.cast(manager, &1))
    :sys.resume(manager)
  end

  # :sys.get_state/1 returns once the manager has handled every cast queued before it.
  defp settled_rebalances(manager) do
    :sys.get_state(manager)
    count_rebalances()
  end

  defp count_rebalances do
    receive do
      {:rebalance, {:commit_fatal, _}} -> 1 + count_rebalances()
    after
      0 -> 0
    end
  end

  test "casts from the pre-rebalance generation queued behind the first one trigger no further rebalance",
       %{manager: manager} do
    capture_log(fn ->
      cast_all(manager, [
        {:rejoin_required, :illegal_generation, 1},
        {:rejoin_required, :illegal_generation, 1},
        {:rejoin_required, :unknown_member_id, 0},
        {:rejoin_required, :illegal_generation, nil},
        {:rejoin_required, :illegal_generation}
      ])

      assert settled_rebalances(manager) == 1
      stop_safely(manager)
    end)
  end

  test "a cast from the consumers of the new generation triggers another rebalance", %{manager: manager} do
    capture_log(fn ->
      cast_all(manager, [{:rejoin_required, :illegal_generation, 1}, {:rejoin_required, :illegal_generation, 1}])
      assert settled_rebalances(manager) == 1
      await_generation(manager, 1)

      GenServer.cast(manager, {:rejoin_required, :unknown_member_id, 1})

      assert settled_rebalances(manager) == 1
      stop_safely(manager)
    end)
  end

  test "a manager without a generation drops every queued cast", %{manager: manager} do
    capture_log(fn ->
      :sys.suspend(manager)
      :sys.replace_state(manager, &%{&1 | generation_id: nil})

      Enum.each(
        [{:rejoin_required, :illegal_generation, 1}, {:rejoin_required, :unknown_member_id, 5}],
        &GenServer.cast(manager, &1)
      )

      :sys.resume(manager)

      assert settled_rebalances(manager) == 1
      stop_safely(manager)
    end)
  end
end
