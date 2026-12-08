defmodule KafkaEx.Consumer.ConsumerGroup.ManagerLeaderAssignmentTest do
  use ExUnit.Case, async: false

  setup {KafkaEx.Test.MockClient, :stub_request_globally}

  import KafkaEx.TestSupport.ProcessHelpers

  alias KafkaEx.Cluster.ClusterMetadata
  alias KafkaEx.Cluster.PartitionInfo
  alias KafkaEx.Cluster.Topic
  alias KafkaEx.Consumer.ConsumerGroup.Manager
  alias KafkaEx.Consumer.GenConsumer
  alias KafkaEx.Messages.JoinGroup
  alias KafkaEx.TestSupport.TestGenConsumer

  # Makes the Manager the leader of a group whose other member subscribes to
  # more topics, and sends the leader's SyncGroup assignment to the test.
  defmodule LeaderClient do
    @moduledoc false
    use GenServer

    def start_link(test_pid), do: GenServer.start_link(__MODULE__, test_pid)

    @impl true
    def init(test_pid), do: {:ok, test_pid}

    @impl true
    def handle_call({:join_group, _, _, _}, _from, test_pid) do
      members = [
        %JoinGroup.Member{member_id: "old", subscribed_topic_names: ["t1"]},
        %JoinGroup.Member{member_id: "new", subscribed_topic_names: ["t1", "t2"]}
      ]

      {:reply, {:ok, %JoinGroup{member_id: "old", leader_id: "old", generation_id: 1, members: members}}, test_pid}
    end

    def handle_call({:metadata, _, _, _}, _from, test_pid) do
      topics = Map.new(["t1", "t2"], &{&1, %Topic{name: &1, partitions: [%PartitionInfo{partition_id: 0}]}})
      {:reply, {:ok, %ClusterMetadata{topics: topics}}, test_pid}
    end

    def handle_call({:sync_group, _, _, _, opts}, _from, test_pid) do
      send(test_pid, {:group_assignment, opts[:group_assignment]})
      {:reply, {:error, :fenced_instance_id}, test_pid}
    end
  end

  test "the leader assigns the topics other members subscribe to, only to them" do
    Process.flag(:trap_exit, true)
    {:ok, client} = LeaderClient.start_link(self())
    {:ok, sup} = Supervisor.start_link([], strategy: :one_for_one)
    on_exit(fn -> stop_safely(sup) end)

    opts = [supervisor_pid: sup, client: client, heartbeat_interval: 60_000, session_timeout: 10_000]
    {:ok, _manager} = Manager.start_link({{GenConsumer, TestGenConsumer}, "leader-group", ["t1"], opts})

    assert_receive {:group_assignment, assignment}, 5_000

    assert assignment == [
             %{member_id: "old", topic_partitions: [{"t1", [0]}]},
             %{member_id: "new", topic_partitions: [{"t2", [0]}]}
           ]
  end
end
