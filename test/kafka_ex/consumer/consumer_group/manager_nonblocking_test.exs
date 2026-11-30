defmodule KafkaEx.Consumer.ConsumerGroup.ManagerNonblockingTest do
  use ExUnit.Case, async: false

  setup {KafkaEx.Test.MockClient, :stub_request_globally}

  import KafkaEx.TestSupport.ProcessHelpers

  alias KafkaEx.Consumer.ConsumerGroup
  alias KafkaEx.Consumer.ConsumerGroup.Manager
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
      send(opts[:test_pid], {:started, {topic, partition}})
      {:ok, opts}
    end
  end

  defmodule NoopConsumer do
    @moduledoc false
  end

  defp mock_client do
    {:ok, mock} =
      MockClient.start_link(%{
        join_group: {:ok, %JoinGroup{member_id: "m1", leader_id: "m2", generation_id: 1, members: []}},
        sync_group: {:ok, %SyncGroup{partition_assignments: [%PartitionAssignment{topic: "t", partitions: [0]}]}},
        leave_group: {:ok, %LeaveGroup{}}
      })

    Process.unlink(mock)
    on_exit(fn -> stop_safely(mock) end)
    mock
  end

  # Holds the n-th JoinGroup reply (or, with :leave, every LeaveGroup reply); every other call goes to the mock.
  defmodule HoldingClient do
    @moduledoc false
    use GenServer

    def start_link(mock, test_pid, hold_join), do: GenServer.start_link(__MODULE__, {mock, test_pid, hold_join})

    @impl true
    def init({mock, test_pid, hold_join}), do: {:ok, %{mock: mock, test: test_pid, joins: 0, hold: hold_join}}

    @impl true
    def handle_call({:join_group, _, _, _} = msg, from, s) do
      s = %{s | joins: s.joins + 1}

      if s.joins == s.hold do
        send(s.test, {:join_held, from})
        {:noreply, s}
      else
        {:reply, GenServer.call(s.mock, msg), s}
      end
    end

    def handle_call({:leave_group, _, member_id, _}, _from, %{hold: :leave} = s) do
      send(s.test, {:leave_held, member_id})
      {:noreply, s}
    end

    def handle_call({:leave_group, _, member_id, _} = msg, _from, s) do
      send(s.test, {:left, member_id})
      {:reply, GenServer.call(s.mock, msg), s}
    end

    def handle_call(msg, _from, s), do: {:reply, GenServer.call(s.mock, msg), s}
  end

  defp start_group(hold_join) do
    {:ok, client} = HoldingClient.start_link(mock_client(), self(), hold_join)
    Process.unlink(client)
    opts = [client: client, test_pid: self(), group_protocol: :classic, heartbeat_interval: 60_000]
    {:ok, sup} = ConsumerGroup.start_link({ProbeConsumer, NoopConsumer}, "nonblocking-group", ["t"], opts)
    Process.unlink(sup)
    on_exit(fn -> stop_safely(sup) end)
    sup
  end

  test "answers queries while a JoinGroup is held" do
    sup = start_group(1)
    assert_receive {:join_held, from}, 2_000

    assert ConsumerGroup.generation_id(sup, 1_000) == nil

    GenServer.reply(from, {:ok, %JoinGroup{member_id: "m1", leader_id: "m2", generation_id: 1, members: []}})
    Supervisor.stop(sup)
  end

  test "assignments asked for before the first sync are an empty list" do
    sup = start_group(1)
    assert_receive {:join_held, from}, 2_000

    assert ConsumerGroup.assignments(sup, 1_000) == []

    GenServer.reply(from, {:ok, %JoinGroup{member_id: "m1", leader_id: "m2", generation_id: 1, members: []}})
    Supervisor.stop(sup)
  end

  test "a group stopped during a rejoin waits for the join and then leaves the group" do
    sup = start_group(2)
    assert_receive {:started, {"t", 0}}, 2_000
    GenServer.cast(ConsumerGroup.get_manager_pid(sup), {:rejoin_required, :illegal_generation, 1})
    assert_receive {:join_held, from}, 2_000

    stop = Task.async(fn -> :timer.tc(fn -> Supervisor.stop(sup) end) end)
    Process.sleep(100)
    GenServer.reply(from, {:ok, %JoinGroup{member_id: "m1", leader_id: "m2", generation_id: 2, members: []}})

    assert {micros, :ok} = Task.await(stop)
    assert_received {:left, "m1"}
    assert micros < 5_000_000
  end

  defp start_manager(hold_join) do
    {:ok, client} = HoldingClient.start_link(mock_client(), self(), hold_join)
    Process.unlink(client)
    on_exit(fn -> stop_safely(client) end)
    opts = [client: client, test_pid: self(), heartbeat_interval: 60_000]
    {:ok, manager} = Manager.start_link({{ProbeConsumer, NoopConsumer}, "nonblocking-group", ["t"], opts})
    Process.unlink(manager)
    {manager, Process.monitor(manager)}
  end

  test "a member stopped during its first join leaves with the member id the join returns" do
    {manager, ref} = start_manager(1)
    assert_receive {:join_held, from}, 2_000

    Process.exit(manager, :shutdown)
    GenServer.reply(from, {:ok, %JoinGroup{member_id: "m1", leader_id: "m2", generation_id: 1, members: []}})

    assert_receive {:left, "m1"}, 2_000
    assert_receive {:DOWN, ^ref, :process, ^manager, :shutdown}, 2_000
  end

  test "a joiner that exits instead of reporting stops the manager with its reason" do
    {manager, ref} = start_manager(1)
    assert_receive {:join_held, _from}, 2_000

    Process.exit(:sys.get_state(manager).joiner, :boom)

    assert_receive {:DOWN, ^ref, :process, ^manager, :boom}, 2_000
  end

  test "a consumer supervisor that dies stops the member, which leaves the group" do
    {manager, ref} = start_manager(0)
    assert_receive {:started, {"t", 0}}, 2_000

    Process.exit(:sys.get_state(manager).consumer_supervisor_pid, :kill)

    assert_receive {:DOWN, ^ref, :process, ^manager, {:shutdown, {:consumer_supervisor_down, :killed}}}, 2_000
    assert_received {:left, "m1"}
  end

  test "a LeaveGroup the coordinator does not answer holds the stop for about five seconds" do
    sup = start_group(:leave)
    assert_receive {:started, {"t", 0}}, 2_000

    {micros, :ok} = :timer.tc(fn -> Supervisor.stop(sup) end)

    assert_received {:leave_held, "m1"}
    assert micros < 7_000_000
  end

  test "starts its consumers while the group supervisor does not answer" do
    {:ok, sup} = Supervisor.start_link([], strategy: :one_for_one)
    Process.unlink(sup)
    :sys.suspend(sup)
    opts = [supervisor_pid: sup, client: mock_client(), test_pid: self(), heartbeat_interval: 60_000]
    {:ok, manager} = Manager.start_link({{ProbeConsumer, NoopConsumer}, "nonblocking-group", ["t"], opts})
    Process.unlink(manager)

    assert_receive {:started, {"t", 0}}, 2_000

    :sys.resume(sup)
    stop_safely(manager)
    stop_safely(sup)
  end
end
