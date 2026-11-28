defmodule KafkaEx.Client.ConnectionRegistry do
  @moduledoc """
  One per client, the first child of its supervisor. It starts every connection of the client,
  `:metadata` included, and lists them as `{{host, port, role}, pid}` in a protected ETS table that
  only it writes. `retain/2` stops the connections to brokers that left the metadata snapshot.
  """
  use GenServer

  alias KafkaEx.Client.ConnectionStateMachine
  alias KafkaEx.Client.Supervisor, as: ClientSupervisor

  @type key :: {binary(), non_neg_integer(), ConnectionStateMachine.role()}

  @spec start_link(map()) :: GenServer.on_start()
  def start_link(args), do: GenServer.start_link(__MODULE__, args)

  @spec connect(pid(), key(), timeout()) :: {:ok, pid()} | :restarting
  def connect(registry, key, timeout), do: GenServer.call(registry, {:connect, key}, timeout)

  @spec unregister(pid(), key()) :: :ok
  def unregister(registry, key), do: GenServer.call(registry, {:unregister, key})

  @spec table(pid(), timeout()) :: :ets.tid()
  def table(registry, timeout), do: GenServer.call(registry, :table, timeout)

  # A snapshot with no brokers says nothing about which brokers left.
  @spec retain(pid(), [{binary(), non_neg_integer()}]) :: :ok
  def retain(_registry, []), do: :ok
  def retain(registry, addresses), do: GenServer.cast(registry, {:retain, MapSet.new(addresses)})

  @impl true
  def init(args) do
    table = :ets.new(:conns, [:set, :protected, read_concurrency: true])
    {:ok, Map.merge(args, %{table: table, connections: nil})}
  end

  @impl true
  def handle_call({:connect, key}, _from, state) do
    {reply, state} = connection(key, state)
    {:reply, reply, state}
  end

  # Deletes only the caller's own row, so a late unregister never removes the connection that replaced it.
  def handle_call({:unregister, key}, {pid, _tag}, state) do
    :ets.delete_object(state.table, {key, pid})
    {:reply, :ok, state}
  end

  def handle_call(:table, _from, state), do: {:reply, state.table, state}

  @impl true
  # Rows go on each connection's :DOWN.
  def handle_cast({:retain, advertised}, state) do
    for {{host, port, _role}, pid} <- :ets.tab2list(state.table), not MapSet.member?(advertised, {host, port}) do
      ConnectionStateMachine.stop(pid, :metadata_update)
    end

    {:noreply, state}
  end

  @impl true
  def handle_info({:DOWN, ref, :process, _pid, _reason}, %{connections: {_connections, ref}} = state) do
    {:noreply, %{state | connections: nil}}
  end

  def handle_info({:DOWN, _ref, :process, pid, _reason}, state) do
    :ets.match_delete(state.table, {:_, pid})
    {:noreply, state}
  end

  # A row outlives its connection until the :DOWN arrives, so only a live pid is a hit.
  defp connection(key, state) do
    case :ets.lookup(state.table, key) do
      [{^key, pid}] -> if(Process.alive?(pid), do: {{:ok, pid}, state}, else: start(key, state))
      [] -> start(key, state)
    end
  end

  defp start({host, port, role} = key, state) do
    args = Map.merge(state.connection, %{client: state.client, registry: self(), host: host, port: port, role: role})
    state = cache_connections(state)

    case start_child(state.connections, args) do
      {:ok, pid} ->
        Process.monitor(pid)
        :ets.insert(state.table, {key, pid})
        {{:ok, pid}, state}

      :restarting ->
        {:restarting, state}
    end
  end

  # The connection supervisor starts after the registry, so its pid is looked up at first use.
  defp cache_connections(%{connections: nil} = state) do
    case ClientSupervisor.connection_supervisor(state.supervisor) do
      nil -> state
      pid -> %{state | connections: {pid, Process.monitor(pid)}}
    end
  end

  defp cache_connections(state), do: state

  defp start_child(nil, _args), do: :restarting

  # A dying connection supervisor exits the call before its :DOWN clears the cache.
  defp start_child({connections, _ref}, args) do
    DynamicSupervisor.start_child(connections, {ConnectionStateMachine, args})
  catch
    :exit, {reason, _call} when reason in [:noproc, :shutdown, :killed] -> :restarting
  end
end
