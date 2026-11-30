# Jeden klient na członka grupy — plan implementacji

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Konsumenci partycji (`GenConsumer`) członka grupy używają klienta swojego managera zamiast startować własnego.

**Architecture:** Oba managery (`Manager` — klasyczny protokół, `ConsumerProtocolManager` — KIP-848) wkładają swojego klienta do `consumer_opts` pod kluczem `:client`. `GenConsumer` już to obsługuje (`resolve_client/3` → `owns_client: false`, nie zamyka klienta). Klasyczny `Manager` w `terminate/2` zatrzymuje konsumentów przed `LeaveGroup` i zatrzymaniem klienta, tak jak `ConsumerProtocolManager` już robi. Wzór: brod 3.16.5 (`brod_group_subscriber_v2` przekazuje jednego klienta workerom; koordynator ma jedno połączenie na członka).

**Tech Stack:** Elixir, ExUnit, Mimic, `KafkaEx.Test.MockClient`.

**Spec:** raport architektury, kandydat 2 (`/var/folders/7_/03ltf1190kd3jfx_yft57yt80000gp/T/architecture-review-20261127-1508.html`), decyzja właściciela 2026-11-28 („zróbmy to w ten sposób").

## Global Constraints

- Worktree: `.claude/worktrees/keyed-produce`, gałąź `fix/pre-rc1`, baza `origin/master`.
- Wynik: **jeden nowy commit** na `fix/pre-rc1` (poprawki w trakcie przez `git commit --fixup` + autosquash). Pierwszy commit (`85a3d104`, produce z kluczem) zostaje nietknięty.
- Bez pusha (push tylko za zgodą właściciela w chwili pusha). Nigdy merge.
- Nie commitować `docs/superpowers/**`.
- Komentarze: tylko nieoczywiste „dlaczego", jedna linia. Bez wielolinijkowych form `do:`/`else:`.
- Bez kodu testowego w `lib`.
- Bez nowych modułów w `lib`; każdą nową funkcję uzasadnij.
- Lokalna weryfikacja zawsze z `--warnings-as-errors` (CI tak uruchamia `mix test.unit`).
- Samodzielny `GenConsumer` (bez grupy) zachowuje własnego klienta — bez zmian.

## Fakty z kodu (zweryfikowane 2026-11-28)

- `manager.ex:250-265` i `consumer_protocol_manager.ex:350-352` (`@manager_keys`) usuwają `:client` z opcji konsumenta → `gen_consumer.ex:995` `resolve_client/3` startuje nowego klienta.
- 1.2.0 robi to samo (tag `v1.2.0`), więc to usprawnienie, nie naprawa regresji.
- Połączenie fetch ma klucz `{:fetch, topic, partition}` (`connection_state_machine.ex:43`), więc konsumenci na wspólnym kliencie nadal mają osobne połączenia fetch. Połączenie fetch odebranej partycji zamyka się po `idle_timeout` (60 s, `config.ex:265`).
- `ConsumerGroup` to supervisor `one_for_all`, `max_restarts: 0`. Manager jest dzieckiem statycznym; `GenConsumer.Supervisor` (id `:consumer`) dochodzi później przez `start_child`. Przy zamykaniu supervisora konsumenci kończą się **przed** managerem (odwrotna kolejność startu), więc wspólny klient żyje wtedy dłużej niż konsumenci.
- Problem jest tylko wtedy, gdy klasyczny `Manager` kończy się sam (błąd terminalny, crash): dziś `terminate/2` (`manager.ex:590-607`) wysyła `LeaveGroup` i zatrzymuje klienta, a konsumenci żyją dalej i ich końcowy commit szedłby przez martwego klienta.
- `ConsumerProtocolManager.terminate/2` (`consumer_protocol_manager.ex:1640-1653`) już zatrzymuje konsumentów (`stop_all_consumers`), potem `leave`, potem `stop_client`.
- W `terminate/2` managera nie wolno wołać supervisora `ConsumerGroup`, gdy on sam się zamyka (czeka na managera → zakleszczenie do 25 s). Wtedy jednak `GenConsumer.Supervisor` już nie żyje, więc warunek `Process.alive?(consumer_supervisor_pid)` odróżnia oba przypadki bez patrzenia na powód zakończenia.

---

### Task 1: ConsumerProtocolManager przekazuje klienta konsumentom

**Files:**
- Modify: `lib/kafka_ex/consumer/consumer_group/consumer_protocol_manager.ex:514` (budowa `consumer_opts`) oraz komentarze o „własnym kliencie" konsumenta: linie 116, 283-285, 369-372, 1351-1352
- Test: `test/kafka_ex/consumer/consumer_group/consumer_protocol_manager_test.exs`

**Interfaces:**
- Produces: `consumer_opts[:client] == state.client` dla każdego konsumenta startowanego przez `GenConsumerSupervisor.start_partition/3`.

- [ ] **Step 1: Write the failing test**

W `describe` z testami przydziału (obok testów używających `join_with/2`) dodaj:

```elixir
test "starts each consumer with the member's client" do
  %{client: client} = start_group()
  {from, opts} = next_heartbeat()
  reply_ok(from, opts, 1, assignment([{@id_a, "a", [0, 1]}]))

  for p <- [0, 1] do
    assert_receive {:started, _pid, {"a", ^p}, start_opts}, 5_000
    assert start_opts[:client] == client
  end
end
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mix test test/kafka_ex/consumer/consumer_group/consumer_protocol_manager_test.exs --only line:<linia testu>`
(albo `mix test <plik>:<linia>`)
Expected: FAIL — `start_opts[:client]` to `nil`.

- [ ] **Step 3: Minimal implementation**

`consumer_protocol_manager.ex:514`:

```elixir
        consumer_opts: opts |> Keyword.drop(@manager_keys) |> Keyword.put(:client, client),
```

(`client` jest w zasięgu z `with {:ok, client, owns_client} <- start_client(...)`, linia 504.)

Komentarze, które przestają być prawdziwe (konsument nie łączy się już z brokerami przy starcie):
- linia 116: usuń nawias `(its own client connecting to the brokers)`;
- linie 283-285: `# Async like the assign: a consumer start can take long (the consumer module's init) and the manager must keep heartbeating meanwhile.` — złam na linie jak dziś;
- linie 369-372: zamień „(which starts its own client)" i „about partitions x client connect time" na „about partitions x consumer init time";
- linie 1351-1352: usuń „(its own client connecting to every bootstrap broker)".

- [ ] **Step 4: Run tests**

Run: `mix test test/kafka_ex/consumer/consumer_group/consumer_protocol_manager_test.exs --warnings-as-errors`
Expected: PASS (cały plik).

- [ ] **Step 5: Commit**

```bash
git add lib/kafka_ex/consumer/consumer_group/consumer_protocol_manager.ex test/kafka_ex/consumer/consumer_group/consumer_protocol_manager_test.exs
git commit -m "perf(consumer): a group member's consumers share its client"
```

---

### Task 2: Klasyczny Manager przekazuje klienta i zatrzymuje konsumentów przed nim

**Files:**
- Modify: `lib/kafka_ex/consumer/consumer_group/manager.ex` — `init/1` (pole `consumer_opts` w `%State{}`, ok. linia 287) i `terminate/2` (linie 590-607)
- Create (test): `test/kafka_ex/consumer/consumer_group/manager_shared_client_test.exs`

**Interfaces:**
- Consumes: commit z Task 1 (ten sam commit, poprawka przez `--fixup`).
- Produces: `consumer_opts[:client] == state.client`; w `terminate/2` konsumenci zatrzymani przed `leave/1` i `GenServer.stop(client)`.

- [ ] **Step 1: Write the failing tests**

Nowy plik `test/kafka_ex/consumer/consumer_group/manager_shared_client_test.exs`:

```elixir
defmodule KafkaEx.Consumer.ConsumerGroup.ManagerSharedClientTest do
  use ExUnit.Case, async: false

  setup {KafkaEx.Test.MockClient, :stub_request_globally}

  alias KafkaEx.Consumer.ConsumerGroup
  alias KafkaEx.Messages.ConsumerGroupDescription.Member.MemberAssignment.PartitionAssignment
  alias KafkaEx.Messages.JoinGroup
  alias KafkaEx.Messages.SyncGroup
  alias KafkaEx.Test.MockClient

  defmodule ProbeConsumer do
    use GenServer

    def start_link(_consumer_module, _group, topic, partition, opts),
      do: GenServer.start_link(__MODULE__, {topic, partition, opts})

    def init({topic, partition, opts}) do
      Process.flag(:trap_exit, true)
      send(opts[:test_pid], {:started, {topic, partition}, opts})
      {:ok, opts}
    end

    def terminate(_reason, opts) do
      send(opts[:test_pid], {:terminated, Process.alive?(opts[:client])})
    end
  end

  defmodule NoopConsumer do
  end

  defp start_group do
    {:ok, client} =
      MockClient.start_link(%{
        join_group: {:ok, %JoinGroup{member_id: "m1", leader_id: "m2", generation_id: 1, members: []}},
        sync_group: {:ok, %SyncGroup{partition_assignments: [%PartitionAssignment{topic: "t", partitions: [0]}]}}
      })

    opts = [client: client, test_pid: self(), group_protocol: :classic, heartbeat_interval: 60_000]
    {:ok, sup} = ConsumerGroup.start_link({ProbeConsumer, NoopConsumer}, "shared-client-group", ["t"], opts)
    Process.unlink(sup)
    on_exit(fn -> if Process.alive?(sup), do: Supervisor.stop(sup) end)
    %{sup: sup, client: client}
  end

  test "starts each consumer with the manager's client" do
    %{client: client} = start_group()

    assert_receive {:started, {"t", 0}, opts}, 5_000
    assert opts[:client] == client
  end

  test "a manager that stops on its own stops its consumers before its client" do
    %{sup: sup} = start_group()
    assert_receive {:started, {"t", 0}, _opts}, 5_000

    send(ConsumerGroup.get_manager_pid(sup), {:terminal_shutdown, :test})

    assert_receive {:terminated, true}, 5_000
  end
end
```

(Jeśli `ConsumerGroup.start_link/4` odrzuci któryś klucz — sprawdź `ConsumerGroup` walidację opcji i dopasuj; `test_pid` przechodzi już w `consumer_protocol_manager_test.exs`.)

- [ ] **Step 2: Run tests to verify they fail**

Run: `mix test test/kafka_ex/consumer/consumer_group/manager_shared_client_test.exs`
Expected: oba FAIL — pierwszy: `opts[:client]` to `nil`; drugi: `{:terminated, false}` albo brak wiadomości (klient zatrzymany przed konsumentem; `Process.alive?(nil)` rzuca — wtedy pierwszy fix naprawi to w Step 3a).

- [ ] **Step 3a: Manager przekazuje klienta**

W `init/1`, w `%State{}` (ok. linia 287):

```elixir
          consumer_opts: Keyword.put(consumer_opts, :client, client),
```

Run: `mix test test/kafka_ex/consumer/consumer_group/manager_shared_client_test.exs`
Expected: pierwszy PASS, drugi FAIL z `{:terminated, false}`.

- [ ] **Step 3b: terminate zatrzymuje konsumentów przed klientem**

`manager.ex`, druga klauzula `terminate/2` — wywołanie na początku, przed `leave`:

```elixir
  def terminate(reason, %State{} = state) do
    emit_termination_telemetry(reason, state)
    stop_live_consumer(state)

    if is_nil(state.group_instance_id) do
```

Nowa funkcja (uzasadnienie: jedyne miejsce, gdzie kolejność „konsumenci → leave → klient" jest wymuszana; reużywa istniejące `stop_consumer/1`) obok `stop_consumer/1`:

```elixir
  # A ConsumerGroup shutdown has stopped the consumers already and would deadlock on this call.
  defp stop_live_consumer(%State{consumer_supervisor_pid: pid} = state) when is_pid(pid) do
    if Process.alive?(pid), do: stop_consumer(state)
  end

  defp stop_live_consumer(_state), do: :ok
```

- [ ] **Step 4: Run tests**

Run: `mix test test/kafka_ex/consumer/consumer_group/ --warnings-as-errors`
Expected: PASS (wszystkie testy managerów, łącznie z `manager_*_test.exs` na `MockClient` — ich `GenConsumer` dostają teraz `MockClient` jako `:client`; jeśli któryś padnie na `MockClient.handle_call(:context, ...)`, test musi stubować `KafkaEx.Client.request` dla klienta — `MockClient.stub_request_globally` już to robi; sprawdź, czy dany plik go używa).

- [ ] **Step 5: Commit**

```bash
git add lib/kafka_ex/consumer/consumer_group/manager.ex test/kafka_ex/consumer/consumer_group/manager_shared_client_test.exs
git commit --fixup=HEAD
```

---

### Task 3: Dokumentacja i pełna weryfikacja

**Files:**
- Modify: `CHANGELOG.md` (sekcja `## Unreleased` → `### Changed`)
- Modify: `UPGRADING.md` (sekcja „Every fetched partition has its own connection", linie 39-44)

- [ ] **Step 1: CHANGELOG** — w `### Changed`, obok wpisu o produce z kluczem:

```markdown
* **A consumer group member's consumers share its client.** Both group protocols start each
  partition's `GenConsumer` with the member's client instead of a client of its own, so a member
  of P partitions runs one client, not P + 1: P fewer metadata refreshes, about 2P fewer
  connections, and a rebalance no longer waits for each new consumer to connect. Fetch keeps one
  connection per partition. Heartbeats and every partition's commits go through the member's
  one coordinator connection. A `GenConsumer` started on its own still starts its own client.
```

- [ ] **Step 2: UPGRADING** — na końcu sekcji „Every fetched partition has its own connection" dodaj zdanie:

```markdown
The consumers of a consumer group member share the member's client, so the
member's other connections (metadata, coordinator) are no longer repeated per partition.
```

- [ ] **Step 3: Pełna weryfikacja**

```bash
mix format --check-formatted
mix compile --warnings-as-errors
mix credo --strict
mix test.unit --warnings-as-errors
```

Expected: wszystko zielone, `0 failures`, brak linii „aborted ... due to warnings".

- [ ] **Step 4: Integracja grup konsumentów (Docker)**

```bash
./scripts/docker_up.sh   # z worktree: patrz pamięć kafka-ex-docker-worktree-compose-gotcha (-p kafka_ex)
mix test --only consumer_group
mix test --only kafka4   # jeśli klaster Kafka 4 dostępny; inaczej zostaw CI
```

Przed zatrzymaniem cudzych kontenerów: inspekcja (AutoRemove, bind mounty).

- [ ] **Step 5: Commit i autosquash**

```bash
git add CHANGELOG.md UPGRADING.md
git commit --fixup=HEAD
GIT_SEQUENCE_EDITOR=: git rebase -i --autosquash origin/master
git log --oneline origin/master..HEAD   # oczekiwane: 2 commity (produce z kluczem + ten)
```

---

## Ryzyka (do przeglądu, nie do kodu)

- Heartbeat i commity wszystkich partycji członka idą jednym połączeniem `:coordinator`; broker obsługuje żądania z jednego połączenia po kolei, więc wolny commit może opóźnić heartbeat. Brod działa tak samo (jedno połączenie koordynatora na członka).
- Rejestr połączeń jednego klienta ma teraz P wierszy fetch (znane O(N) `:ets.match_delete` przy `:DOWN`, odłożone do rc.2).
- Wyścig: zamknięcie `ConsumerGroup` dokładnie w chwili, gdy manager kończy się sam, może zablokować `stop_consumer/1` do limitu `shutdown: 25_000`, po czym supervisor zabija managera. Ograniczone czasem; bez osobnej obsługi.

## Poza zakresem

- Usunięcie maszynerii asynchronicznych startów w `ConsumerProtocolManager` (`@start_concurrency`, `run_async`) — możliwe później, osobna decyzja.
- Klasyczny `Manager` zatrzymuje także wstrzyknięty `:client` (`terminate/2`), w przeciwieństwie do `ConsumerProtocolManager` — istniejące zachowanie, bez zmian.
