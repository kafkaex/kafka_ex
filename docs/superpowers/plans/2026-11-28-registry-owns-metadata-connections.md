# Registry Owns Metadata Connections Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `ConnectionRegistry` becomes the only owner of a client's connections, `:metadata` included; the Client does no connection work.

**Architecture:** The registry starts every connection under `:connections` (pid cached with a monitor), lists it in its ETS table, and holds the one "stop connections to brokers that left the snapshot" function (`retain/2`), which the store calls after each applied snapshot. The store asks the registry for its `:metadata` connections instead of starting and monitoring its own. The Client keeps only `ensure_store` on the swap message.

**Tech Stack:** Elixir, GenServer, gen_statem, ETS, Mimic, PinCase/FakeTransport.

**Spec:** architecture report candidate 10 (owner chose the full version on 2026-11-28); recorded earlier decision `docs/superpowers/research/2026-11-25-connection-registry.md:110` ("`:metadata` stays in the store, nobody outside the store looks for these connections") no longer holds: the Client asks for `:metadata` connections through `MetadataStore.connection/3`.

## Global Constraints

- One commit on `fix/pre-rc1` for the whole candidate; no push without the owner's explicit OK.
- No new lib modules; no test-only code in lib; minimal comments (non-obvious "why", one line).
- No `def`/`if` with `, do:` wrapped onto 2+ lines.
- Verify with `mix test.unit --warnings-as-errors` and `bash scripts/check_teardown.sh`; `mix format --check-formatted`; `mix dialyzer`.
- Keep the `{:kafka_ex_metadata_store, :swapped}` message: it is the Client's only re-attach after a store restart.

## Behaviour changes (intended, pinned by tests)

1. A killed store no longer takes its `:metadata` connections with it (owner is now the Client); the restarted store reuses them.
2. A connection that fails to start crashes the registry (as for data connections today), which restarts the connections and the store.
3. The registry table lists `:metadata` rows, so the departed-broker stop covers them in the same pass.
4. The store keeps no connection map: no monitors, no `current` reset on a connection's `:DOWN` (`current_first/2` already ignores a `current` that left the snapshot).

---

### Task 1: Registry starts connections itself, with the `:connections` pid cached

**Files:**
- Modify: `lib/kafka_ex/client/connection_registry.ex`
- Modify: `lib/kafka_ex/client/client.ex` (delete `start_connection/2`)
- Test: existing `test/kafka_ex/client/connection_registry_test.exs`, `test/kafka_ex/client/supervisor_test.exs`, `test/kafka_ex/client/metadata_store_test.exs`

**Interfaces:**
- Produces: `ConnectionRegistry.connect(registry, key, timeout) :: {:ok, pid()} | :restarting` (unchanged signature, now the only start path).

- [ ] **Step 1:** Registry state gets `connections: nil`; `start/2` threads state and uses:

```elixir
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

defp cache_connections(%{connections: nil} = state) do
  case ClientSupervisor.connection_supervisor(state.supervisor) do
    nil -> state
    pid -> %{state | connections: {pid, Process.monitor(pid)}}
  end
end

defp cache_connections(state), do: state

defp start_child(nil, _args), do: :restarting

# A dying connection supervisor exits the call; its :DOWN clears the cache.
defp start_child({connections, _ref}, args) do
  DynamicSupervisor.start_child(connections, {ConnectionStateMachine, args})
catch
  :exit, {reason, _call} when reason in [:noproc, :shutdown, :killed] -> :restarting
end
```

`handle_info({:DOWN, ref, ...}, %{connections: {_pid, ref}} = state)` sets `connections: nil` before the generic `match_delete` clause.

- [ ] **Step 2:** Delete `Client.start_connection/2`; the store still calls it until Task 3, so Task 3 lands in the same commit.
- [ ] **Step 3:** Run `mix test test/kafka_ex/client/connection_registry_test.exs test/kafka_ex/client/supervisor_test.exs` → PASS.

### Task 2: One departed-broker stop, in the registry

**Files:**
- Modify: `lib/kafka_ex/client/connection_registry.ex` (`retain/2`)
- Modify: `lib/kafka_ex/client/client.ex` (swap handler → `ensure_store` only; delete `stop_departed_connections/1`, `stop_unadvertised/2`)
- Test: `test/kafka_ex/client/connection_registry_test.exs`

**Interfaces:**
- Produces: `ConnectionRegistry.retain(registry, [{host, port}]) :: :ok` (cast; `[]` is a no-op).

- [ ] **Step 1: failing tests** in `connection_registry_test.exs`:

```elixir
test "retain stops with :metadata_update every connection to a broker outside the list and keeps the rest", ctx do
  watch_close(ctx.host)
  {:ok, kept} = ConnectionRegistry.connect(ctx.registry, {ctx.host, 9092, :data}, 5_000)
  {:ok, gone} = ConnectionRegistry.connect(ctx.registry, {ctx.host, 9093, :metadata}, 5_000)
  {:ok, _versions} = ConnectionStateMachine.connect(gone, 5_000)
  monitor = Process.monitor(gone)

  :ok = ConnectionRegistry.retain(ctx.registry, [{ctx.host, 9092}])

  assert_receive {:DOWN, ^monitor, :process, ^gone, :normal}, 2_000
  assert_receive {:pin_closed, %{port: 9093, reason: :metadata_update}}, 2_000
  assert Process.alive?(kept)
end

test "retain with no brokers stops nothing", ctx do
  {:ok, conn} = ConnectionRegistry.connect(ctx.registry, {ctx.host, 9093, :data}, 5_000)
  :ok = ConnectionRegistry.retain(ctx.registry, [])
  _ = :sys.get_state(ctx.registry)
  assert Process.alive?(conn)
end
```

- [ ] **Step 2:** Run → FAIL (`retain/2` undefined).
- [ ] **Step 3:** Implement:

```elixir
# A snapshot with no brokers says nothing about which brokers left.
@spec retain(pid(), [{binary(), :inet.port_number()}]) :: :ok
def retain(_registry, []), do: :ok
def retain(registry, addresses), do: GenServer.cast(registry, {:retain, MapSet.new(addresses)})

# The registry deletes each row on the connection's :DOWN.
@impl true
def handle_cast({:retain, advertised}, state) do
  for {{host, port, _role}, pid} <- :ets.tab2list(state.table), not MapSet.member?(advertised, {host, port}) do
    ConnectionStateMachine.stop(pid, :metadata_update)
  end

  {:noreply, state}
end
```

- [ ] **Step 4:** Client: `handle_info({:kafka_ex_metadata_store, :swapped}, state)` → `{:noreply, ensure_store(state)}`; delete `stop_departed_connections/1` and `stop_unadvertised/2`.
- [ ] **Step 5:** Run registry tests → PASS.

### Task 3: The store takes its `:metadata` connections from the registry

**Files:**
- Modify: `lib/kafka_ex/client/metadata_store.ex`, `lib/kafka_ex/client/supervisor.ex`, `lib/kafka_ex/client/client.ex`
- Test: `test/kafka_ex/client/metadata_store_test.exs`, `test/kafka_ex/client/connection_semantics_test.exs`, `test/support/store_case.ex`

**Interfaces:**
- Consumes: `ConnectionRegistry.connect/3`, `ConnectionRegistry.retain/2`.
- Removes: `MetadataStore.connection/3`, the Client's `:metadata` clause of `ensure_connection/2`.

- [ ] **Step 1: failing tests** in `metadata_store_test.exs` "connections" (replacing "the store's :metadata connections stop when the store dies" and "connection/3 hands out ..."):

```elixir
test "the store's :metadata connection is the registry's", ctx do
  %{store: store, registry: registry} = start_store(ctx)
  await!(store)
  table = ConnectionRegistry.table(registry, 1_000)

  assert [{_key, conn}] = :ets.lookup(table, {ctx.host, 9092, :metadata})
  assert {:ok, ^conn} = ConnectionRegistry.connect(registry, {ctx.host, 9092, :metadata}, 1_000)
end

test "a killed store leaves its :metadata connection to the restarted store", ctx do
  watch_close(ctx.host)
  %{store: store, supervisor: supervisor} = start_store(ctx)
  await!(store)
  monitor = Process.monitor(store)

  Process.exit(store, :kill)

  assert_receive {:DOWN, ^monitor, :process, ^store, :killed}, 1_000
  restarted = wait_for_store(supervisor, store)
  assert {:ok, _} = MetadataStore.refresh(restarted, refresh(["pin"]), 5_000)
  refute_received {:pin_closed, _}
  assert [%{port: 9092, role: :metadata}] = FakeTransport.connects(ctx.fake)
end
```

`StoreCase.start_store/2` also returns `registry: ClientSupervisor.connection_registry(supervisor)`; `wait_for_store/2` is a small loop in the test module over `ClientSupervisor.metadata_store/1` until it is a new pid.

- [ ] **Step 2:** Run → FAIL (no `:metadata` row; connection closes with `:shutdown`).
- [ ] **Step 3: store:**
  - `init`: drop `connection:` and `conns:`, add `registry: nil`.
  - `handle_event(:internal, :start, :loading, data)` → `start_load(%{data | registry: ClientSupervisor.connection_registry(data.supervisor)}, [])` (a registry restart restarts the store, so the pid never goes stale).
  - Delete the `{:connection, address}` call handler and `connection/3`.
  - `start_round`: `candidates = Enum.flat_map(addresses, &candidate(data, &1))` (no reverse), with

```elixir
# No connection while the connection supervisor restarts; that restart takes the store along.
defp candidate(data, {host, port} = address) do
  case ConnectionRegistry.connect(data.registry, {host, port, :metadata}, @call_timeout) do
    {:ok, pid} -> [{address, pid}]
    :restarting -> []
  end
catch
  :exit, _reason -> []
end
```

  - `:DOWN` handler: `{nil, _data} -> :keep_state_and_data`.
  - `apply_snapshot`: replace `stop_departed(...)` with `ConnectionRegistry.retain(data.registry, Enum.map(MetadataTable.brokers(data.table), &{&1.host, &1.port}))`.
  - Delete `ensure_connection/2`, `add_candidate/2`, `connection_args/2`, `stop_departed/1`, `connection_down/2`, `unless_current/2`, `format_status/1` + `redact/1`; drop `connection` from `@type args`.
- [ ] **Step 4: supervisor:** store child gets `Map.delete(store, :connection)`; moduledoc unchanged in meaning.
- [ ] **Step 5: client:** delete the `ensure_connection(context, {host, port, :metadata})` clause.
- [ ] **Step 6: tests:** move every `MetadataStore.connection(store, {h, p}, t)` to `ConnectionRegistry.connect(registry, {h, p, :metadata}, t)`; "a connection that fails to start" now asserts the registry crashes and the store is restarted; `connection_semantics_test.exs` `metadata_connection/2` reads the registry; re-check the "three departing pids" count.
- [ ] **Step 7:** Registry moduledoc: "the metadata store keeps its own" sentence → the registry starts every connection, `:metadata` included.
- [ ] **Step 8:** Run `mix test.unit --warnings-as-errors` (output to file) → all green; `bash scripts/check_teardown.sh`; `mix format --check-formatted`; `mix dialyzer`.
- [ ] **Step 9: commit** `refactor(client): the connection registry owns every connection, :metadata included`.

## Review Focus

- Deadlocks: the registry must never call the store or the client; the store calls the registry synchronously.
- `which_children` from the store's `:start` and from the registry while the supervisor restarts children.
- A cached `:connections` pid that died before its `:DOWN` arrived.
- The empty-broker guard in `retain/2`.
