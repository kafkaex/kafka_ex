defmodule KafkaEx.Client.ResponseParser do
  @moduledoc """
  Reads a broker's response frame for `KafkaEx.Client`; parsing it into a result is
  `KafkaEx.Protocol.KayrockProtocol.parse_response/2,3`.
  """
  require Logger

  alias KafkaEx.Protocol.KayrockProtocol

  @doc false
  @spec deserialize(binary(), term()) :: {:ok, term()} | {:error, :parse_error}
  def deserialize(frame, request) do
    {response, _rest} = KayrockProtocol.response_deserializer(request).(frame)
    {:ok, response}
  rescue
    error ->
      Logger.error(
        "Failed to parse a response from the server: " <>
          inspect(frame, limit: :infinity) <>
          " for request #{inspect(request, limit: :infinity)} " <>
          "error: #{inspect(error)}"
      )

      {:error, :parse_error}
  end
end
