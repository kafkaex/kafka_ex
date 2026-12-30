defmodule KafkaEx.Protocol.Kayrock.SyncGroup.NullUserDataTest do
  @moduledoc """
  A Kafka 4.x coordinator sends a null `user_data` to the classic members of a
  group migrating to the consumer protocol (KIP-848).
  """
  use ExUnit.Case, async: true

  alias KafkaEx.Messages.SyncGroup, as: SyncGroupMessage
  alias KafkaEx.Protocol.KayrockProtocol
  alias Kayrock.SyncGroup

  # ConsumerProtocolAssignment v0: topic "t", partitions [0, 3], null user data.
  @assignment <<0::16, 1::32, 1::16, "t", 2::32, 0::32, 3::32, -1::32>>
  @size byte_size(@assignment)

  @v0_response <<7::32, 0::16, @size::32, @assignment::binary>>
  @v1_response <<7::32, 25::32, 0::16, @size::32, @assignment::binary>>
  # Header tags (none), throttle, error, compact bytes (length + 1), tags.
  @v4_response <<7::32, 0, 25::32, 0::16, @size + 1, @assignment::binary, 0>>

  for {request, response} <- [
        {%SyncGroup.V0.Request{}, @v0_response},
        {%SyncGroup.V1.Request{}, @v1_response},
        {%SyncGroup.V2.Request{}, @v1_response},
        {%SyncGroup.V3.Request{}, @v1_response},
        {%SyncGroup.V4.Request{}, @v4_response}
      ] do
    @request request
    @response response
    test "#{inspect(request.__struct__)} gives the member its partitions" do
      assert [%{topic: "t", partitions: partitions}] = partition_assignments(@request, @response)
      assert Enum.sort(partitions) == [0, 3]
    end
  end

  test "the exact SyncGroup v4 response Kafka 4.4.0 sent a classic member of a converted group" do
    topic = "kafka4_migrate_UKICWKBMKTQACGEIBYJG"

    response =
      <<0, 0, 0, 13, 0, 0, 0, 0, 0, 0, 0, 60, 0, 0, 0, 0, 0, 1, 0, 35>> <>
        topic <> <<0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 1, 255, 255, 255, 255, 0>>

    assert [%{topic: ^topic, partitions: partitions}] = partition_assignments(%SyncGroup.V4.Request{}, response)
    assert Enum.sort(partitions) == [0, 1]
  end

  defp partition_assignments(request, response) do
    {decoded, <<>>} = KayrockProtocol.response_deserializer(request).(response)
    {:ok, %SyncGroupMessage{partition_assignments: assignments}} = KayrockProtocol.parse_response(:sync_group, decoded)
    assignments
  end
end
