defmodule KafkaEx.Consumer.ConsumerGroup.Assignment do
  @moduledoc """
  The group leader's partition-assignment computation, split out of
  `ConsumerGroup.Manager`: fetch the assignable partitions from cluster metadata
  (retrying `UNKNOWN_TOPIC_OR_PARTITION`), run the assignment strategy over the
  members, and translate to/from the SyncGroup wire shape.

  Run only by the group leader, kept separate from the coordinator FSM.
  """

  alias KafkaEx.API, as: KafkaExAPI
  alias KafkaEx.Consumer.ConsumerGroup.PartitionAssignment
  alias KafkaEx.Messages.JoinGroup
  require Logger

  @max_topic_retries 5
  @topic_retry_base_delay_ms 100
  @topic_retry_max_delay_ms 5000

  @doc """
  Topic/partition tuples the leader can assign, from cluster metadata. Retries
  `UNKNOWN_TOPIC_OR_PARTITION` with exponential backoff (Java-client pattern);
  after `#{@max_topic_retries}` attempts it assigns whatever topics were found.

  Runs in the `Manager`'s join process, so its retries do not block the `Manager`.
  """
  @spec assignable_partitions(pid(), [binary()], binary()) :: [{binary(), integer()}]
  def assignable_partitions(client, topics, group_name),
    do: assignable_partitions(client, topics, group_name, 1)

  defp assignable_partitions(client, topics, group_name, attempt) do
    {:ok, cluster_metadata} = KafkaExAPI.metadata(client)
    {found_partitions, missing_topics} = partition_topics_by_availability(cluster_metadata, topics)
    handle_topic_availability(client, topics, group_name, found_partitions, missing_topics, attempt)
  end

  defp partition_topics_by_availability(cluster_metadata, topics) do
    Enum.reduce(topics, {[], []}, fn topic, {found_acc, missing_acc} ->
      case get_partitions_for_topic(cluster_metadata, topic) do
        [] -> {found_acc, [topic | missing_acc]}
        partitions -> {found_acc ++ Enum.map(partitions, &{topic, &1}), missing_acc}
      end
    end)
  end

  defp handle_topic_availability(_client, _topics, _group_name, found_partitions, [], _attempt),
    do: found_partitions

  defp handle_topic_availability(_client, _topics, group_name, found_partitions, missing_topics, attempt)
       when attempt >= @max_topic_retries do
    Logger.warning(
      "Consumer group #{group_name} could not find topics #{Enum.join(missing_topics, ", ")} " <>
        "after #{@max_topic_retries} attempts (UNKNOWN_TOPIC_OR_PARTITION)"
    )

    found_partitions
  end

  defp handle_topic_availability(client, topics, group_name, _found_partitions, missing_topics, attempt) do
    sleep_time = calculate_topic_backoff(attempt)

    Logger.info(
      "Consumer group #{group_name}: topics #{Enum.join(missing_topics, ", ")} not found. " <>
        "Retrying in #{sleep_time}ms (attempt #{attempt}/#{@max_topic_retries})"
    )

    :timer.sleep(sleep_time)
    assignable_partitions(client, topics, group_name, attempt + 1)
  end

  defp calculate_topic_backoff(attempt) do
    delay = @topic_retry_base_delay_ms * round(:math.pow(2, attempt - 1))
    min(delay, @topic_retry_max_delay_ms)
  end

  defp get_partitions_for_topic(cluster_metadata, topic_name) do
    case Map.get(cluster_metadata.topics, topic_name) do
      nil -> []
      topic -> Enum.map(topic.partitions, & &1.partition_id)
    end
  end

  @doc """
  Run the assignment strategy `callback` over `members`/`partitions` (the leader's
  job) and pack each member's result into the SyncGroup wire shape
  `[{member_id, [{topic, [partition]}]}]`.
  """
  @spec for_members([binary()], [{binary(), integer()}], function()) :: [{binary(), list()}]
  def for_members(members, partitions, callback) do
    assignments = Map.new(callback.(members, partitions))
    Enum.map(members, &{&1, pack_assignments(Map.get(assignments, &1, []))})
  end

  @doc """
  Each JoinGroup member's subscribed topics, as `[{member_id, [topic]}]`.
  A member whose subscription could not be decoded gets `default_topics`.
  """
  @spec subscriptions([JoinGroup.Member.t()], [binary()]) :: [{binary(), [binary()]}]
  def subscriptions(members, default_topics) do
    Enum.map(members, &{&1.member_id, &1.subscribed_topic_names || default_topics})
  end

  @doc """
  Like `for_members/3`, but each partition goes only to members subscribed to its
  topic. With the default `PartitionAssignment.round_robin/2`, one round robin
  runs over all partitions and skips members not subscribed to a partition's
  topic. Any other `callback` runs once for each set of members subscribed to the
  same topics, with those topics' partitions. Partitions of a topic no member
  subscribes to are not assigned.
  """
  @spec for_subscriptions([{binary(), [binary()]}], [{binary(), integer()}], function()) :: [{binary(), list()}]
  def for_subscriptions(subscriptions, partitions, callback) do
    members = Enum.map(subscriptions, fn {member_id, _topics} -> member_id end)
    subscribed = for {_member_id, topics} <- subscriptions, topic <- topics, into: MapSet.new(), do: topic
    partitions = Enum.filter(partitions, fn {topic, _partition} -> topic in subscribed end)

    assignments =
      if callback == (&PartitionAssignment.round_robin/2) do
        round_robin(subscriptions, partitions)
      else
        partitions
        |> Enum.group_by(fn {topic, _partition} -> subscribers(subscriptions, topic) end)
        |> Enum.flat_map(fn {subscribers, partitions} -> callback.(subscribers, partitions) end)
        |> Enum.group_by(fn {member_id, _} -> member_id end, fn {_, assigned} -> assigned end)
        |> Map.new(fn {member_id, assigned} -> {member_id, Enum.concat(assigned)} end)
      end

    for_members(members, partitions, fn _members, _partitions -> assignments end)
  end

  defp subscribers(subscriptions, topic) do
    for {member_id, topics} <- subscriptions, topic in topics, do: member_id
  end

  # Every partition's topic must have a subscriber, or next_subscriber/3 never
  # returns; for_subscriptions/3 drops the others.
  defp round_robin(subscriptions, partitions) do
    members = List.to_tuple(subscriptions)

    {assignments, _next} =
      Enum.reduce(partitions, {%{}, 0}, fn {topic, _partition} = partition, {assignments, next} ->
        index = next_subscriber(members, topic, next)
        {member_id, _topics} = elem(members, index)
        {Map.update(assignments, member_id, [partition], &(&1 ++ [partition])), index + 1}
      end)

    assignments
  end

  defp next_subscriber(members, topic, index) do
    index = rem(index, tuple_size(members))
    {_member_id, topics} = elem(members, index)
    if topic in topics, do: index, else: next_subscriber(members, topic, index + 1)
  end

  defp pack_assignments(assignments) do
    assignments
    |> Enum.group_by(fn {topic, _partition} -> topic end, fn {_topic, partition} -> partition end)
    |> Map.to_list()
  end

  @doc "Translate leader assignments to the protocol-agnostic SyncGroup request shape."
  @spec format_for_sync_group([{binary(), list()}]) :: [map()]
  def format_for_sync_group(assignments) do
    Enum.map(assignments, fn {member_id, topic_partitions} ->
      %{member_id: member_id, topic_partitions: topic_partitions}
    end)
  end

  @doc "Flatten a SyncGroup response's partition_assignments into `[{topic, partition}]`."
  @spec from_sync_response([%{topic: binary(), partitions: [integer()]}]) :: [{binary(), integer()}]
  def from_sync_response(partition_assignments) do
    Enum.flat_map(partition_assignments, fn assignment ->
      Enum.map(assignment.partitions, &{assignment.topic, &1})
    end)
  end
end
