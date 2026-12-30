defmodule KafkaEx.Protocol.Kayrock.JoinGroup.ResponseHelpers do
  @moduledoc """
  Shared helper functions for parsing JoinGroup responses across all versions.

  Version differences:
  - V0/V1: No throttle_time_ms field
  - V2: Adds throttle_time_ms to the response
  """

  alias KafkaEx.Client.Error
  alias KafkaEx.Messages.JoinGroup
  alias Kayrock.ErrorCode

  @type throttle_time_extractor :: (map() -> non_neg_integer() | nil)

  @doc """
  Parses a V0 or V1 response (no throttle_time_ms).
  """
  @spec parse_v0_or_v1_response(map()) :: {:ok, JoinGroup.t()} | {:error, Error.t()}
  def parse_v0_or_v1_response(response) do
    parse_response(response, fn _resp -> nil end)
  end

  @doc """
  Parses a V2+ response (includes throttle_time_ms).
  """
  @spec parse_v2_plus_response(map()) :: {:ok, JoinGroup.t()} | {:error, Error.t()}
  def parse_v2_plus_response(response) do
    parse_response(response, fn resp -> resp.throttle_time_ms end)
  end

  @doc """
  Parses a JoinGroup response using the provided throttle_time extractor.
  """
  @spec parse_response(map(), throttle_time_extractor()) ::
          {:ok, JoinGroup.t()} | {:error, Error.t()}
  def parse_response(response, throttle_time_extractor) do
    %{
      error_code: error_code,
      generation_id: generation_id,
      protocol_name: protocol_name,
      leader: leader,
      member_id: member_id,
      members: members
    } = response

    case ErrorCode.code_to_atom(error_code) do
      :no_error ->
        parsed_members = extract_members(members)

        {:ok,
         JoinGroup.build(
           throttle_time_ms: throttle_time_extractor.(response),
           generation_id: generation_id,
           group_protocol: protocol_name,
           leader_id: leader,
           member_id: member_id,
           members: parsed_members
         )}

      :member_id_required ->
        # KIP-394: broker returns member_id that must be used in retry
        {:error, Error.build(:member_id_required, %{member_id: member_id})}

      error_atom ->
        {:error, Error.build(error_atom, %{})}
    end
  end

  # ------------------------------------------------------------------------------
  # Private Functions
  # ------------------------------------------------------------------------------

  defp extract_members(kayrock_members) when is_list(kayrock_members) do
    Enum.map(kayrock_members, fn member ->
      %JoinGroup.Member{
        member_id: member.member_id,
        member_metadata: member.metadata,
        subscribed_topic_names: subscribed_topic_names(member.metadata)
      }
    end)
  end

  defp extract_members(_), do: []

  # The topics of a ConsumerProtocolSubscription (version, topics, ...); bytes
  # after the topics, from newer subscription versions, are ignored as Kafka
  # does. Metadata in any other format gives nil.
  defp subscribed_topic_names(<<_version::16-signed, count::32-signed, rest::binary>>) when count >= 0,
    do: topic_names(count, rest, [])

  defp subscribed_topic_names(_), do: nil

  defp topic_names(0, _rest, acc), do: Enum.reverse(acc)

  defp topic_names(count, <<size::16-signed, name::binary-size(size), rest::binary>>, acc) when size >= 0,
    do: topic_names(count - 1, rest, [name | acc])

  defp topic_names(_count, _rest, _acc), do: nil
end
