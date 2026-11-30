# Nieblokujący klasyczny Manager — plan implementacji

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Klasyczny `KafkaEx.Consumer.ConsumerGroup.Manager` nie woła swojego rodzica i nie blokuje się w join/sync, więc zamknięcie grupy w trakcie rebalance nie zakleszcza się, `LeaveGroup` jest wysyłany w budżecie zamykania, a zapytania (`generation_id/1` itd.) dostają odpowiedź.

**Architecture:** (1) Manager sam startuje `GenConsumer.Supervisor` przez `start_link` i sam go zatrzymuje (jak `brod_group_subscriber_v2`, który startuje workerów sam), zamiast `ConsumerGroup.start_consumer/stop_consumer` (`Supervisor.start_child/terminate_child` na rodzicu, timeout `:infinity`). (2) JoinGroup + SyncGroup (z ponowieniami i ich `:timer.sleep`) wykonuje krótko żyjący proces połączony linkiem z managerem („joiner”), który wysyła `{:joined, self(), wynik}` i kończy się. Manager po wyniku startuje — jak dziś — niezmieniony `Heartbeat` i konsumentów. Manager zostaje responsywny: obsługuje wywołania, rzutowania i sygnał wyjścia od supervisora.

**Ruling (odstępstwo od raportu):** raport proponował przerobić `Heartbeat` w sekwencyjną sesję (join → sync → heartbeat). Wybrany wariant daje te same cele mniejszą zmianą: `Heartbeat`, `heartbeat_test.exs` (214 linii) i dziewięć klauzul `{:EXIT, …}` managera zostają bez zmian; w danej chwili żyje albo joiner, albo `Heartbeat` (jak dziś jeden proces na generację). Koszt, jeśli źle: drugi typ krótkiego procesu zamiast jednego.

**Tech Stack:** Elixir/OTP, ExUnit, Mimic, `KafkaEx.Test.MockClient`.

**Spec:** raport architektury, kandydat 8 (`/var/folders/7_/03ltf1190kd3jfx_yft57yt80000gp/T/architecture-review-20261127-1508.html`), decyzja właściciela 2026-11-28 („2”: przed rc.1, plan → implementacja → review Fable → simplification, soczewka brod).

## Global Constraints

- Worktree `.claude/worktrees/keyed-produce`, gałąź `fix/pre-rc1`, baza = obecny HEAD (`11c74948`).
- Wynik: **jeden nowy commit** (poprawki przez `--fixup` + autosquash). Bez pusha bez zgody. Nigdy merge.
- Nie commitować `docs/superpowers/**`.
- Komentarze: tylko nieoczywiste „dlaczego”, jedna linia. Bez wielolinijkowych `do:`/`else:`. Bez kodu testowego w `lib`. Bez nowych modułów w `lib`.
- Publiczne opcje `crash_rejoin_*`, zdarzenia `heartbeat_crash`, `rebalance`, `member_terminated` i powody wyjścia managera (`{exception, stacktrace}` przy `JoinGroupError` / `SyncGroupError` / `SyncGroupRetriesExhaustedError`, `{:shutdown, {:terminal, r}}`) zachowują znaczenie.
- Nie zmieniać: ponawiania join bez limitu prób (udokumentowane), `@manager_query_timeout` 30 s, `shutdown: 25_000` dziecka managera, `ConsumerGroup.start_consumer/stop_consumer` (używa ich `ConsumerProtocolManager`).
- Weryfikacja zawsze z `--warnings-as-errors` + `bash scripts/check_teardown.sh`; teardown w testach przez `stop_safely/1`; procesy zatrzymywane w treści testu, gdy `on_exit` trafiłby w zdjęty stub Mimic.
- Testy integracyjne grup (Docker) uruchomić lokalnie przed pushem (decyzja właściciela: opcja 2).

## Fakty z kodu (2026-11-28)

- `manager.ex:741-776` `sync/2` po sukcesie: `start_heartbeat_timer` → `stop_consumer` → `start_consumer`; dwa ostatnie wołają `ConsumerGroup.stop_consumer/start_consumer` (`consumer_group.ex:540, 549`, `Supervisor.terminate_child/start_child` na rodzicu, `:infinity`).
- Join/sync/backoff wykonują się w callbackach (`handle_info(:timeout)`, `handle_cast({:rejoin_required…})`, klauzule EXIT → `rebalance/2` → `join/1`), z `:timer.sleep` w `manager.ex:700, 805, 850`.
- Przy zamykaniu `ConsumerGroup` czeka 25 s na managera zajętego joinem (do `rebalance_timeout`), potem go zabija — bez `LeaveGroup` (`UPGRADING.md:460-464`, komentarze `consumer_group.ex:288-293, 573-578`).
- Akcesory `ConsumerGroup.consumer_supervisor_pid/consumer_pids/active?` pytają managera (`:consumer_supervisor_pid`), nie supervisora grupy.
- Brod (3.16.5): `brod_group_subscriber_v2` startuje workerów sam (`start_worker/6`, linked); `brod_group_coordinator:terminate/2` wysyła LeaveGroup z krótkim timeoutem; join wykonuje sam koordynator (blokująco) — tu idziemy krok dalej, żeby manager odpowiadał na zapytania.

---

### Task 1: Manager sam posiada supervisor konsumentów

**Files:**
- Modify: `lib/kafka_ex/consumer/consumer_group/manager.ex` — `State` (usunąć `:supervisor_pid`), `init/1` (bez `Keyword.fetch!(opts, :supervisor_pid)`; `:supervisor_pid` zostaje w liście `Keyword.drop` opcji konsumenta), `start_consumer/2`, `stop_consumer/1`, `stop_live_consumer/1` (usunąć — `stop_consumer/1` sam sprawdza, czy supervisor żyje), nowa klauzula EXIT supervisora konsumentów, alias `KafkaEx.Consumer.GenConsumer`.
- Test (nowy): `test/kafka_ex/consumer/consumer_group/manager_nonblocking_test.exs`
- Test (dopasować): pliki budujące `%Manager.State{supervisor_pid: …}` (`manager_abnormal_exit_test.exs` `rejoin_state/2`) — usunąć klucz.

**Interfaces:**
- Produces: `start_consumer(state, assignments) :: {:ok, State.t()}` z `consumer_supervisor_pid` = pid linkowanego `GenConsumer.Supervisor`; `stop_consumer(state) :: {:ok, State.t()}` z `consumer_supervisor_pid: nil`.

- [ ] **Step 1: Failing test** — manager startuje konsumentów, gdy supervisor grupy nie odpowiada.

```elixir
defmodule KafkaEx.Consumer.ConsumerGroup.ManagerNonblockingTest do
  use ExUnit.Case, async: false

  setup {KafkaEx.Test.MockClient, :stub_request_globally}

  import KafkaEx.TestSupport.ProcessHelpers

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
    mock
  end

  test "starts its consumers while the group supervisor does not answer" do
    {:ok, sup} = Supervisor.start_link([], strategy: :one_for_one)
    Process.unlink(sup)
    :sys.suspend(sup)
    opts = [supervisor_pid: sup, client: mock_client(), test_pid: self(), heartbeat_interval: 60_000]
    {:ok, manager} = Manager.start_link({{ProbeConsumer, NoopConsumer}, "nonblocking-group", ["t"], opts})
    Process.unlink(manager)

    assert_receive {:started, {"t", 0}}, 2_000

    stop_safely(manager)
    :sys.resume(sup)
    stop_safely(sup)
  end
end
```

- [ ] **Step 2: RED** — `mix test test/kafka_ex/consumer/consumer_group/manager_nonblocking_test.exs` → FAIL: brak `{:started, …}` (manager wisi na `Supervisor.start_child` zawieszonego supervisora).

- [ ] **Step 3: Implementacja**

```elixir
  defp start_consumer(%State{} = state, assignments) do
    consumer_opts =
      Keyword.merge(state.consumer_opts,
        generation_id: state.generation_id,
        member_id: state.member_id,
        group_manager_pid: self()
      )

    {:ok, supervisor_pid} =
      GenConsumer.Supervisor.start_link(%{
        gen_consumer_module: state.gen_consumer_module,
        consumer_module: state.consumer_module,
        group_name: state.group_name,
        assignments: assignments,
        opts: consumer_opts
      })

    {:ok, %State{state | assignments: assignments, consumer_supervisor_pid: supervisor_pid}}
  end

  # Stops consuming from the member's assigned partitions and commits offsets.
  defp stop_consumer(%State{consumer_supervisor_pid: pid} = state) when is_pid(pid) do
    try do
      Supervisor.stop(pid, :shutdown)
    catch
      :exit, _ -> :ok
    end

    {:ok, %State{state | consumer_supervisor_pid: nil}}
  end

  defp stop_consumer(state), do: {:ok, state}
```

Nowa klauzula, przed `handle_info({:EXIT, pid, {:shutdown, _}}, …)`:

```elixir
  # The consumer supervisor gave up on a consumer: the member stops, as when the group supervisor owned it.
  def handle_info({:EXIT, pid, reason}, %State{consumer_supervisor_pid: pid} = state) do
    {:stop, {:shutdown, {:consumer_supervisor_down, reason}}, state}
  end
```

(`stop_consumer/1` zeruje `consumer_supervisor_pid` przed obsługą EXIT własnego zatrzymania, więc ta klauzula łapie tylko nieoczekiwaną śmierć.) W `terminate/2` zamienić `stop_live_consumer(state)` na `stop_consumer(state)`.

- [ ] **Step 4: GREEN + regresja** — `mix test test/kafka_ex/consumer/ --warnings-as-errors` → 0 failures (dopasować testy budujące `State` z `supervisor_pid`).

- [ ] **Step 5: Commit** — `git commit -m "fix(consumer): the classic group manager runs join/sync off its own process and owns its consumers"` (komunikat docelowy całości; kolejne zadania `--fixup`).

---

### Task 2: Join/sync w połączonym procesie (joiner)

**Files:**
- Modify: `lib/kafka_ex/consumer/consumer_group/manager.ex` — `State` (+ `:joiner`), `handle_info(:timeout, …)`, nowe `handle_info({:joined, …})`, `handle_cast({:rejoin_required, …})` (klauzula „już dołącza”), `rebalance/2` → `rebalance/3`, nowe `start_join/2`, `join_and_sync/1`, `joined/2`, `rejoin/2`, `stop_joiner/1`; `sync/2` i `handle_sync_error/3` zwracają wynik zamiast efektów ubocznych; `maybe_crash_rejoin_jitter/1` → opóźnienie przekazane joinerowi; `terminate/2` (oba warianty) zabija joinera.
- Test: `manager_nonblocking_test.exs` (2 nowe testy), dopasować `manager_abnormal_exit_test.exs`, `manager_join_retry_test.exs`, `manager_sync_recovery_test.exs`, `manager_fatal_rejoin_test.exs`, `manager_static_membership_test.exs`, `manager_recoverable_error_test.exs`, `manager_rejoin_test.exs` tam, gdzie zakładają synchroniczny join w callbacku.

**Interfaces:**
- Consumes: `start_consumer/2`, `stop_consumer/1` z Task 1.
- Produces: wiadomość `{:joined, joiner_pid, {:ok, joined_state, assignments} | {:terminal, reason} | {:raised, exception, stacktrace}}`; `State.joiner :: pid() | nil`.

- [ ] **Step 1: Failing tests** (w `manager_nonblocking_test.exs`; `HoldingClient` przetrzymuje odpowiedź na JoinGroup, resztę przekazuje do `MockClient`):

```elixir
  # Holds the n-th JoinGroup reply until the test releases it; every other call goes to the mock.
  defmodule HoldingClient do
    @moduledoc false
    use GenServer

    def start_link(mock, test_pid, hold_join), do: GenServer.start_link(__MODULE__, {mock, test_pid, hold_join})

    @impl true
    def init({mock, test_pid, hold_join}), do: {:ok, %{mock: mock, test: test_pid, joins: 0, hold: hold_join}}

    @impl true
    def handle_call({:join_group, _, _, _} = msg, from, %{joins: joins} = s) do
      s = %{s | joins: joins + 1}

      if s.joins == s.hold do
        send(s.test, {:join_held, from})
        {:noreply, s}
      else
        {:reply, GenServer.call(s.mock, msg), s}
      end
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
    {:ok, sup} = KafkaEx.Consumer.ConsumerGroup.start_link({ProbeConsumer, NoopConsumer}, "nonblocking-group", ["t"], opts)
    Process.unlink(sup)
    on_exit(fn -> stop_safely(sup) end)
    sup
  end

  test "answers queries while a JoinGroup is held" do
    sup = start_group(1)
    assert_receive {:join_held, _from}, 2_000

    assert KafkaEx.Consumer.ConsumerGroup.generation_id(sup, 1_000) == nil

    Supervisor.stop(sup)
  end

  test "a group stopped during a rejoin leaves the group within its shutdown budget" do
    sup = start_group(2)
    assert_receive {:started, {"t", 0}}, 2_000
    manager = KafkaEx.Consumer.ConsumerGroup.get_manager_pid(sup)
    GenServer.cast(manager, {:rejoin_required, :illegal_generation, 1})
    assert_receive {:join_held, _from}, 2_000

    {micros, :ok} = :timer.tc(fn -> Supervisor.stop(sup) end)

    assert_receive {:left, "m1"}, 1_000
    assert micros < 5_000_000
  end
```

(`MockClient` odpowiada na `leave_group` 4-elementowym `{:leave_group, group, member_id, opts}` — sprawdź `test/support/mock_client.ex:101`, dopasuj wzorzec. `test_pid` przechodzi w opcjach konsumenta.)

- [ ] **Step 2: RED** — pierwszy: `GenServer.call` timeout (exit) po 1 s; drugi: `Supervisor.stop` trwa ~25 s, brak `{:left, "m1"}`.

- [ ] **Step 3: Implementacja** (kluczowe fragmenty; reszta to przeniesienie efektów ubocznych z `sync/2` do `joined/2`):

```elixir
  def handle_info(:timeout, %State{generation_id: nil, member_id: nil} = state), do: {:noreply, start_join(state)}

  def handle_info({:joined, joiner, result}, %State{joiner: joiner} = state), do: joined(result, %State{state | joiner: nil})

  def handle_info({:joined, _stale_joiner, _result}, state), do: {:noreply, state}

  defp joined({:ok, %State{} = joined, assignments}, %State{} = state) do
    state = %State{
      state
      | member_id: joined.member_id,
        leader_id: joined.leader_id,
        generation_id: joined.generation_id,
        sync_failures: 0
    }

    {:ok, state} = start_heartbeat_timer(state)
    {:ok, state} = start_consumer(state, assignments)
    {:noreply, state}
  end

  defp joined({:terminal, reason}, state), do: stop_terminal(state, reason)

  defp joined({:raised, exception, stacktrace}, _state), do: reraise(exception, stacktrace)

  # Join and sync run in a linked process, so the manager keeps answering calls and its supervisor's exit signal.
  defp start_join(%State{} = state, delay \\ 0) do
    manager = self()

    joiner =
      spawn_link(fn ->
        Process.sleep(delay)
        send(manager, {:joined, self(), join_and_sync(state)})
      end)

    %State{state | joiner: joiner}
  end

  defp join_and_sync(state) do
    join(state)
  rescue
    exception -> {:raised, exception, __STACKTRACE__}
  end

  defp stop_joiner(%State{joiner: joiner}) when is_pid(joiner), do: Process.exit(joiner, :kill)
  defp stop_joiner(_state), do: :ok
```

`sync/2`, gałąź sukcesu:

```elixir
      {:ok, sync_response} ->
        {:ok, %State{state | sync_failures: 0}, Assignment.from_sync_response(sync_response.partition_assignments)}

      {:error, :rebalance_in_progress} ->
        rejoin(state, :rebalance_in_progress)
```

`handle_sync_error/3`: terminal → `{:terminal, reason}` (bez `send(self(), {:terminal_shutdown, …})`; usunąć klauzulę `handle_info({:terminal_shutdown, …})`), rejoin → `rejoin(%State{state | sync_failures: attempt}, {:sync_error, reason})` (sleep zostaje, teraz w joinerze).

```elixir
  # In the joiner: the manager stopped the heartbeat and the consumers before it started the join.
  defp rejoin(%State{} = state, reason) do
    Telemetry.emit_rebalance(state.group_name, state.member_id || "", state.generation_id, reason)
    join(state)
  end

  defp rebalance(%State{} = state, reason, delay \\ 0) do
    Telemetry.emit_rebalance(state.group_name, state.member_id || "", state.generation_id, reason)
    {:ok, state} = stop_heartbeat_timer(state)
    {:ok, state} = stop_consumer(state)
    start_join(state, delay)
  end
```

Wywołania `{:ok, state} = rebalance(state, r)` → `state = rebalance(state, r)`. Ścieżka crashu heartbeatu: zamiast `maybe_crash_rejoin_jitter(state)` + `rebalance` → `rebalance(state, {:heartbeat_crash, reason}, crash_rejoin_jitter(state))`, gdzie:

```elixir
  defp crash_rejoin_jitter(%State{crash_rejoin_max_jitter_ms: max}) when is_integer(max) and max > 0, do: :rand.uniform(max)
  defp crash_rejoin_jitter(%State{}), do: 0
```

`handle_cast`, nowa pierwsza klauzula:

```elixir
  # Already rejoining: its consumers are stopped, so the cast is from the generation being replaced.
  def handle_cast({:rejoin_required, _reason, _stale_gen}, %State{joiner: joiner} = state) when is_pid(joiner),
    do: {:noreply, state}
```

`terminate/2` — w obu wariantach pierwsze po telemetrii: `stop_joiner(state)`.

- [ ] **Step 4: GREEN + regresja** — `mix test test/kafka_ex/consumer/ --warnings-as-errors`. Testy, które wołały `Manager.handle_info/2` i oczekiwały synchronicznego joina (np. `assert_raise KafkaEx.JoinGroupError` w `manager_abnormal_exit_test.exs:294`), przepisać na asercję wyniku: zwrócony stan ma `joiner` (pid) i z joinera przychodzi `{:joined, ^joiner, {:raised, %KafkaEx.JoinGroupError{}, _}}`. Testy na `Manager.start_link` (EXIT `{%SyncGroupRetriesExhaustedError{}, _}` itd.) mają przejść bez zmian dzięki `reraise`.

- [ ] **Step 5: Commit** — `git commit --fixup=HEAD`.

---

### Task 3: Dokumentacja i pełna weryfikacja

**Files:** `CHANGELOG.md` (Unreleased → Fixed), `lib/kafka_ex/consumer/consumer_group.ex:288-293, 573-578` (komentarze o blokującym managerze).

- [ ] **Step 1: CHANGELOG** (Fixed):

```markdown
* **A classic consumer group stopped during a rebalance leaves the group and stops in time.** The
  member ran JoinGroup and SyncGroup inside its own process and started and stopped its consumers
  through the group's supervisor, so a stop that came during a rebalance waited the whole 25 s
  shutdown and was killed before LeaveGroup; the partitions then waited `session_timeout` to move.
  Join and sync now run in a linked helper process, the member owns its consumer supervisor, and it
  answers `ConsumerGroup.generation_id/1` and the other queries during a rebalance.
```

- [ ] **Step 2: komentarze** w `consumer_group.ex`: przy `@manager_query_timeout` usunąć zdanie o blokującym managerze i „follow-up”, zostawić 30 s jako domyślny limit (bez zmiany wartości); przy `shutdown: 25_000` zostawić tylko powód (LeaveGroup w `terminate/2`, jego recv do `:request_timeout`).

- [ ] **Step 3: weryfikacja lokalna**

```bash
mix format --check-formatted && bash scripts/check_teardown.sh
mix compile --warnings-as-errors
mix test.unit --warnings-as-errors
./scripts/docker_up.sh        # z worktree: -p kafka_ex (pamięć kafka-ex-docker-worktree-compose-gotcha); przed zatrzymaniem cudzych kontenerów — inspekcja
mix test --only consumer_group
```

- [ ] **Step 4: Commit** — `git commit --fixup=HEAD` + `GIT_SEQUENCE_EDITOR=: git rebase -i --autosquash origin/master`; oczekiwane 6 commitów na `origin/master`.

---

## Ryzyka (do przeglądu)

- Joiner ginie w trakcie JoinGroup (rebalance, zamknięcie): żądanie w locie zostaje bez odbiorcy; broker dostaje kolejny JoinGroup / LeaveGroup tego samego `member_id`.
- Zamknięcie w trakcie pierwszego joina (`member_id: nil`): bez LeaveGroup, jak dziś.
- `{:rejoin_required}` w trakcie joina jest odrzucany (konsumenci zatrzymani) — dziś czekał w skrzynce i był odrzucany przez `drain_stale_rejoin_casts/2` po joinie.
- Śmierć `GenConsumer.Supervisor` zatrzymuje managera z `{:shutdown, {:consumer_supervisor_down, reason}}` (wcześniej grupę zatrzymywał supervisor grupy).
