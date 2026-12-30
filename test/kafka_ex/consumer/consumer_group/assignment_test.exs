defmodule KafkaEx.Consumer.ConsumerGroup.AssignmentTest do
  use ExUnit.Case, async: true

  alias KafkaEx.Consumer.ConsumerGroup.Assignment
  alias KafkaEx.Consumer.ConsumerGroup.PartitionAssignment
  alias KafkaEx.Messages.JoinGroup

  describe "for_members/3" do
    test "runs the strategy callback and packs each member's assignment by topic" do
      members = ["m1", "m2"]
      partitions = [{"t", 0}, {"t", 1}, {"t", 2}]

      callback = fn _members, _partitions ->
        [{"m1", [{"t", 0}, {"t", 2}]}, {"m2", [{"t", 1}]}]
      end

      assert [{"m1", [{"t", [0, 2]}]}, {"m2", [{"t", [1]}]}] =
               Assignment.for_members(members, partitions, callback)
    end

    test "a member with no assignment gets an empty list" do
      callback = fn _m, _p -> [{"m1", [{"t", 0}]}] end
      assert [{"m1", [{"t", [0]}]}, {"m2", []}] = Assignment.for_members(["m1", "m2"], [{"t", 0}], callback)
    end
  end

  describe "subscriptions/2" do
    test "takes each member's subscribed topics, and the leader's topics when a member's are unknown" do
      members = [
        %JoinGroup.Member{member_id: "m1", subscribed_topic_names: ["t1", "t2"]},
        %JoinGroup.Member{member_id: "m2", subscribed_topic_names: nil}
      ]

      assert [{"m1", ["t1", "t2"]}, {"m2", ["t1"]}] = Assignment.subscriptions(members, ["t1"])
    end
  end

  describe "for_subscriptions/3" do
    @round_robin &PartitionAssignment.round_robin/2

    test "a group whose members share one subscription is assigned as by for_members/3" do
      subscriptions = [{"m1", ["a", "b"]}, {"m2", ["a", "b"]}]
      partitions = [{"a", 0}, {"a", 1}, {"b", 0}]

      assert Assignment.for_subscriptions(subscriptions, partitions, @round_robin) ==
               Assignment.for_members(["m1", "m2"], partitions, @round_robin)
    end

    test "a topic only some members subscribe to goes only to them" do
      subscriptions = [{"old", ["t1"]}, {"new", ["t1", "t2"]}]
      partitions = [{"t1", 0}, {"t2", 0}, {"t2", 1}]

      assert [{"old", [{"t1", [0]}]}, {"new", [{"t2", [0, 1]}]}] =
               Assignment.for_subscriptions(subscriptions, partitions, @round_robin)
    end

    test "a topic a member no longer subscribes to is not assigned to it" do
      subscriptions = [{"old", ["t1", "t2"]}, {"new", ["t1"]}]
      partitions = [{"t1", 0}, {"t2", 0}, {"t2", 1}]

      assert [{"old", [{"t1", [0]}, {"t2", [0, 1]}]}, {"new", []}] =
               Assignment.for_subscriptions(subscriptions, partitions, @round_robin)
    end

    test "round robin keeps one cursor across topics, skipping members not subscribed" do
      subscriptions = [{"o1", ["t1"]}, {"o2", ["t1"]}, {"n1", ["t1", "t2"]}, {"n2", ["t1", "t2"]}]
      partitions = [{"t1", 0}, {"t1", 1}, {"t1", 2}, {"t2", 0}]

      assert [{"o1", [{"t1", [0]}]}, {"o2", [{"t1", [1]}]}, {"n1", [{"t1", [2]}]}, {"n2", [{"t2", [0]}]}] =
               Assignment.for_subscriptions(subscriptions, partitions, @round_robin)
    end

    @tag timeout: 2_000
    test "round robin leaves a topic no member subscribes to unassigned" do
      assert [{"m1", [{"t1", [0]}]}] =
               Assignment.for_subscriptions([{"m1", ["t1"]}], [{"t2", 0}, {"t1", 0}], @round_robin)
    end

    test "a custom strategy is not run for a topic no member subscribes to" do
      callback = fn [member | _], partitions -> %{member => partitions} end

      assert [{"m1", [{"t1", [0]}]}] =
               Assignment.for_subscriptions([{"m1", ["t1"]}], [{"t2", 0}, {"t1", 0}], callback)
    end

    test "a custom strategy is run once per set of members sharing the same topics" do
      test_pid = self()

      callback = fn members, partitions ->
        send(test_pid, {:called, members, partitions})
        %{hd(members) => partitions}
      end

      subscriptions = [{"old", ["t1"]}, {"new", ["t1", "t2"]}]
      partitions = [{"t1", 0}, {"t2", 0}]

      assert [{"old", [{"t1", [0]}]}, {"new", [{"t2", [0]}]}] =
               Assignment.for_subscriptions(subscriptions, partitions, callback)

      assert_received {:called, ["old", "new"], [{"t1", 0}]}
      assert_received {:called, ["new"], [{"t2", 0}]}
    end
  end

  describe "format_for_sync_group/1" do
    test "maps to the protocol-agnostic member/topic_partitions shape" do
      assert [%{member_id: "m1", topic_partitions: [{"t", [0, 1]}]}] =
               Assignment.format_for_sync_group([{"m1", [{"t", [0, 1]}]}])
    end
  end

  describe "from_sync_response/1" do
    test "flattens partition_assignments into {topic, partition} tuples" do
      partition_assignments = [
        %{topic: "t1", partitions: [0, 1]},
        %{topic: "t2", partitions: [3]}
      ]

      assert [{"t1", 0}, {"t1", 1}, {"t2", 3}] = Assignment.from_sync_response(partition_assignments)
    end
  end
end
