defmodule KafkaEx.Consumer.ConsumerGroup.ManagerShutdownOrderTest do
  use ExUnit.Case, async: false

  setup {KafkaEx.Test.MockClient, :stub_request_globally}

  import KafkaEx.TestSupport.ProcessHelpers

  alias KafkaEx.Consumer.ConsumerGroup
  alias KafkaEx.Messages.ConsumerGroupDescription.Member.MemberAssignment.PartitionAssignment
  alias KafkaEx.Messages.JoinGroup
  alias KafkaEx.Messages.LeaveGroup
  alias KafkaEx.Messages.SyncGroup
  alias KafkaEx.Test.MockClient

  defmodule ProbeConsumer do
    @moduledoc false
    use GenServer

    def start_link(_consumer_module, _group, topic, partition, opts) do
      GenServer.start_link(__MODULE__, {topic, partition, opts})
    end

    @impl true
    def init({topic, partition, opts}) do
      Process.flag(:trap_exit, true)
      send(opts[:test_pid], {:started, {topic, partition}})
      {:ok, opts}
    end

    @impl true
    def terminate(_reason, opts), do: send(opts[:test_pid], {:terminated, left_group?(opts[:probe_client])})

    # A stopped client means the manager has already left.
    defp left_group?(client) do
      Enum.any?(MockClient.get_calls(client), &match?({:leave_group, _, _}, &1))
    catch
      :exit, _ -> true
    end
  end

  defmodule NoopConsumer do
    @moduledoc false
  end

  defp start_group do
    {:ok, client} =
      MockClient.start_link(%{
        join_group: {:ok, %JoinGroup{member_id: "m1", leader_id: "m2", generation_id: 1, members: []}},
        sync_group: {:ok, %SyncGroup{partition_assignments: [%PartitionAssignment{topic: "t", partitions: [0]}]}},
        leave_group: {:ok, %LeaveGroup{}}
      })

    opts = [
      client: client,
      probe_client: client,
      test_pid: self(),
      group_protocol: :classic,
      heartbeat_interval: 60_000
    ]

    {:ok, sup} = ConsumerGroup.start_link({ProbeConsumer, NoopConsumer}, "shutdown-order-group", ["t"], opts)
    Process.unlink(sup)
    on_exit(fn -> stop_safely(sup) end)
    assert_receive {:started, {"t", 0}}, 5_000
    sup
  end

  test "a manager that stops on its own stops its consumers before it leaves the group" do
    sup = start_group()

    manager = ConsumerGroup.get_manager_pid(sup)
    ref = Process.monitor(manager)
    send(manager, {:EXIT, :sys.get_state(manager).heartbeat_timer, {:shutdown, {:terminal, :test}}})

    assert_receive {:terminated, false}, 5_000
    assert_receive {:DOWN, ^ref, :process, ^manager, {:shutdown, {:terminal, :test}}}, 5_000
  end

  test "a consumer group shutdown does not wait for the manager's shutdown timeout" do
    sup = start_group()

    {micros, :ok} = :timer.tc(fn -> Supervisor.stop(sup) end)

    assert_receive {:terminated, false}, 1_000
    assert micros < 5_000_000
  end
end
