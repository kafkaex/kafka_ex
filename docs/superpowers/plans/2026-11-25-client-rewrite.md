# Przepisanie klienta: pętla żądania w procesie wywołującego — plan implementacji

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Pętla żądania (`request_spec/1` → `perform/3` → `retry/5`) wykonuje się w procesie, który wywołał `KafkaEx.API`, więc wolny broker nie blokuje żądań do innych brokerów; proces `KafkaEx.Client` zostaje właścicielem danych logowania, połączeń i pozwoleń trybu `:serial`.

**Architecture:** Jeden PR, 9 commitów. Najpierw przypięcie zachowania (1) i szew `Client.request/3` jako cienka nakładka na dzisiejszy `GenServer.call` razem z całą mechaniczną zmianą testów (2). Potem stan współdzielony zamiast pól `State` (3), pozwolenia `:serial` (4) i sprawdzenie żywotności wywołującego w połączeniu (5) — wszystko jeszcze przy pętli w procesie `Client`. Dopiero zadanie 6 przenosi pętlę i usuwa parkowanie, podwójny budżet i tryb zdegradowany. Na końcu wspólny spacer (7), `:not_controller` (8), dokumentacja i benchmark (9).

**Tech Stack:** Elixir 1.17–1.20 / OTP 25+, Kayrock, `Registry`, `:ets`, `:counters`, `:erpc`, Mimic, ExUnit, `bench/` (benchee).

**Spec:** `docs/superpowers/specs/2026-11-25-client-rewrite-spec.md` (wiążąca; numery „Zmiana N", „Usunięcia", „zadeklarowana zmiana N" niżej odnoszą się do niej).

## Global Constraints

- Gałąź `feat/client-caller-loop` w worktree `.claude/worktrees/client-rewrite`, baza `origin/master` `2fa51651`. Ścieżka planu dla agentów jest bezwzględna (katalog `docs/` jest nieśledzony i nie istnieje w worktree). Nigdy nie commitować `docs/superpowers/**`.
- Najwyżej 10 commitów; plan ma 9, jedno zadanie = jeden commit. Poprawki po przeglądzie zadania trafiają do commita tego zadania (`git commit --amend`), dopóki nic nie jest wypchnięte. Bez push i bez PR bez wyraźnej zgody właściciela w chwili pushu. Nigdy merge.
- NIGDY kodu w `lib` tylko dla testów: żadnych opcji, haczyków, publicznych `@doc false` ani wstrzykiwanych parametrów. Wartość potrzebna testowi → `Application.get_env/3` w kodzie i `Application.put_env` w teście `async: false`.
- Prosty, sekwencyjny Elixir. Przed dodaniem modułu, procesu lub protokołu sprawdzić, czy istniejący kod już to robi. Jedyny nowy proces: `Registry` klienta. Bez wieloliniowych `do:`/`else:`; komentarz tylko dla nieoczywistego „dlaczego", jedna linia.
- Dane logowania (`ssl_options`, `auth`, `secrets_fun/1`) nie opuszczają procesów `Client`, `MetadataStore` i połączeń. Mapa kontekstu nie zawiera żadnego z nich.
- Klasyfikacja błędów bez zmian: `retryable?`, `send_once?`, `rediscover_coordinator?` w `request_spec`. Bez bramki produce per partycja. Klucze konfiguracji `:connection` i `:metadata_store` działają jak dziś.
- **Założenie planu (pytanie 1 do właściciela):** liczba prób zostaje jak dziś (`@retry_count` = 3, `@coordinator_max_attempts` = 1, bez nowego backoffu między próbami); deadline tylko przerywa pętlę wcześniej. Dzięki temu przypięcia `today_only` poza zestawem kolejności zostają zielone.
- Rozmiar (liczone `find lib/kafka_ex/client -name '*.ex' | xargs wc -l` oraz `git diff --shortstat origin/master -- lib`): na końcu `lib/kafka_ex/client/**` ≤ 4300 linii (dziś 4636), bilans `lib` ujemny. Każde zadanie ma przedział; wyjście poza przedział w górę = STOP i raport.
- **Bramki stopu** (stop, raport, pytanie do właściciela — bez dopychania): nowa abstrakcja lub moduł; drugi nowy proces; jakikolwiek kod w `lib` dla testów; `lib` powyżej budżetu zadania; czerwone przypięcie, którego plan nie wymienia jako odwracane; 2–3 poprawki w tym samym mechanizmie.
- Weryfikacja po każdym zadaniu: `mix compile --warnings-as-errors`, `mix format --check-formatted`, `mix test.unit` (0 failures). Credo i dialyzer lokalnie na 1.19/OTP 28 są niewiarygodne — rozstrzyga CI.
- Przegląd każdego zadania i całej gałęzi na modelu fable; najwyżej 2 rundy na zadanie, resztę rozstrzyga właściciel.

## Review Focus

1. Sklep metadanych restartuje się w trakcie żądania: wywołujący ma stary `store`/`table` w kontekście. Oczekiwane: żadnego `exit` ani `ArgumentError` z martwej tabeli; ponowne pobranie kontekstu i czekanie do deadline, potem `{:error, :timeout}` (test w zadaniu 6).
2. Tryb `:serial`: wywołujący czeka w kolejce dłużej niż jego budżet i żyje dalej. Oczekiwane: `{:error, :timeout}`, a pozwolenie nigdy nie zostaje u procesu, który go nie używa (test w zadaniu 4).
3. Klient zarejestrowany na innym węźle (`{name, node}` albo zdalny pid). Oczekiwane: pętla wykonuje się na węźle klienta przez `:erpc`, przekroczenie czasu daje `{:error, :timeout}`; połączenie nigdy nie dostaje zdalnego pid (`Process.alive?/1` rzuca dla zdalnego). Dziś nie ma żadnego testu z drugim węzłem (test w zadaniu 6).
4. Proces `Client` umiera w trakcie żądania wywołującego. Oczekiwane: wywołujący dostaje błąd lub `exit` jak dziś przy martwym kliencie, nie wisi do deadline na martwym `Registry` (test w zadaniu 6).
5. Dwa procesy jednocześnie proszą o pierwsze połączenie do tego samego `{host, port, rola}`. Oczekiwane: jedno połączenie, oba żądania obsłużone (test w zadaniu 3).

## Fakty sprawdzone w kodzie (`2fa51651`)

- 83 wywołania `GenServer.call(client, …)` w testach (29 plików) i 23 pliki z `MockClient`/`CapturingMockClient`, które odpowiadają wyłącznie na `handle_call({op, …})`. `test/test_helper.exs:19` ma już `Mimic.copy(KafkaEx.Client, type_check: true)`.
- `ordering_pin_test.exs:76-117` wysyła join surowym `$gen_call` do klienta; po zmianie musi wołać `Client.request/3`. Opis `today_only` ma już `@describetag serial_mode: true` (linia 38), ale `setup` go nie czyta.
- `test/test_helper.exs:13` wyklucza `pin_set: :target_state`. Ten tag mają: zestaw „Goal 1" (`ordering_pin_test.exs:56-71`) oraz `follower_fetch_pin_test.exs:61`, który przeczy przypięciu `today_only` w `preferred_replica_fetch_test.exs:49-60` i nie jest w spec (pytanie 4).
- `RequestBuilder.build/3` bierze `%State{api_versions:, cluster_metadata:}`; `Round` buduje go przez `struct(State, api_versions: versions)` (`round.ex:411`). Zostaje bez zmian.
- `Registry` wymaga nazwy będącej atomem (sprawdzone: `ArgumentError` dla innej wartości); klient bez nazwy (`start_link(args, :no_name)`) nie ma stabilnej tożsamości (pytanie 2).
- Sprawdzone w `elixir -e`: `Registry.lookup/2` na zatrzymanym rejestrze i `:ets.lookup/2` na usuniętej tabeli rzucają `ArgumentError` (nie `exit`); `Registry.lookup/2` tuż po `:DOWN` właściciela potrafi jeszcze zwrócić jego martwy pid.
- Połączenie albo nadzorcę klienta poza `Client.init/1` uruchamiają dziś tylko testy: `test/support/connection_case.ex:67`, `connection_state_machine_test.exs:1165,1178`, `supervisor_test.exs:84` (`ClientSupervisor.start_link()` bez argumentów).
- CreateTopics/DeleteTopics zwracają błędy per temat wewnątrz `{:ok, struct}` (`protocol/kayrock/delete_topics/response_helpers.ex:14-22`, `create_topics/response_helpers.ex:14-28`), więc `retry/5` nigdy nie widzi `:not_controller` (pytanie 3).
- `:update_metadata` (`client.ex:343`) nie ma wywołującego w `lib` — tylko testy.
- `Round.first_response/2` chodzi po `[{address, pid}]` z góry uruchomionych połączeń i woła `ConnectionStateMachine.connect/2`; spacer klienta (`client.ex:1383-1447`) uruchamia połączenie dopiero dla próbowanego kandydata i woła tylko `await/3`.

## Szwy między zadaniami

```elixir
# lib/kafka_ex/client/client.ex — publiczne, z @doc (zadanie 2, ciało zmienia zadanie 6)
@spec request(KafkaEx.API.client(), message :: tuple() | atom(), timeout :: pos_integer()) ::
        {:ok, term()} | {:error, term()}
def request(client, message, timeout)
```

- `message`: dzisiejsze krotki z `spec_for/1` oraz `{:cluster_metadata, opts}`, `{:topic_metadata, topics, opts}`, `{:network_request, request, node_selector, opts}`. Spełniony deadline zawsze daje `{:error, :timeout}` (goły atom, dla każdej wiadomości).
- Wywołania, które zostają w procesie `Client` (bez I/O): `:context`, `{:connection, key}`, `:permit`, `{:release, pid}` (cast), `:correlation_id`, `:consumer_group`, `{:set_consumer_group_for_auto_commit, group}`.
- Kontekst — odpowiedź na `GenServer.call(client, :context)` (zadanie 3):

```elixir
%{
  client: pid(),
  registry: atom(),
  store: pid() | nil,
  table: MetadataTable.t() | nil,
  hints: :ets.tid(),                      # {{topic, partition}, {node_id, stamp}}, :public, właściciel: Client
  correlation: :counters.counters_ref(),  # +1 tam, gdzie dziś State.increment_correlation_id/1
  api_versions: map(),
  allow_auto_topic_creation: boolean(),
  bootstrap_count: pos_integer(),
  connection_options: map(),
  request_concurrency: :multiplexed | :serial
}
```

  `request/3` dokłada `deadline: integer()` (monotoniczne ms, liczone raz). Podpowiedzi czyta się jednym `:ets.lookup(hints, {topic, partition})` i podaje do `MetadataTable.select/3` jako mapę, więc `MetadataTable` się nie zmienia.
- Klucz `Registry`: `{host, port, role}`, wartość `nil`; połączenie rejestruje się samo: `:gen_statem.start_link({:via, Registry, {args.registry, {args.host, args.port, args.role}}}, __MODULE__, args, [])`. Rejestrują się wszystkie role, także `:metadata` uruchamiane przez sklep.
- Pid połączenia w procesie wywołującego: `Registry.lookup(ctx.registry, key)`; brak → dla roli `:metadata` `MetadataStore.connection(ctx.store, {host, port}, timeout)` (jak dziś, sklep jest właścicielem), dla pozostałych `GenServer.call(ctx.client, {:connection, key}, timeout) :: {:ok, pid()} | :restarting`, obsłużone istniejącym `start_connection/2`. Gdy połączenie odpowie `:gone` (dziś `forget_connection`), wywołujący nie pyta ponownie `Registry`, tylko od razu woła `{:connection, key}`. W `Client`: `{:error, {:already_started, pid}}` z żywym pid → `{:ok, pid}`, z martwym → `:restarting`.
- Rejestr jest wymagany wszędzie: `ClientSupervisor.start_link/1` i argumenty połączenia zawsze niosą `:registry`. Żadnej gałęzi „bez rejestru" w `lib` — testy, które same startują połączenie lub nadzorcę, uruchamiają własny `Registry`.
- `ArgumentError` z `Registry.lookup/2` albo z tabeli podpowiedzi oznacza nieaktualny kontekst: wywołujący pobiera kontekst ponownie (`GenServer.call(ctx.client, :context, pozostało)`); gdy klient nie żyje, to wywołanie kończy się `exit` jak dziś.
- Pozwolenie `:serial`: `GenServer.call(ctx.client, :permit, pozostały_czas) :: :ok`; zwolnienie `GenServer.cast(ctx.client, {:release, self()})` w `after`, także po przekroczeniu czasu oczekiwania na pozwolenie.
- Wspólny spacer (zadanie 7): `Round.first_response(walk, build)` — patrz ryzyko w zadaniu 7.

## Przypięcia: co zostaje, co się odwraca

| Przypięcie | Los | Zadanie |
|---|---|---|
| `ordering_pin_test.exs` zestaw `today_only` (35-54) | zostaje; od zadania 4 klient startuje z `request_concurrency: :serial`; w zadaniu 6 tag → `pin_set: :invariant`, bez `retired_by` | 4, 6 |
| `ordering_pin_test.exs` „Goal 1" (56-71) | odwraca się na zielone; tag → `pin_set: :invariant` | 6 |
| `ordering_pin_test.exs` KIP-848 (73-118) | zostaje; join przez `Client.request/3` zamiast `$gen_call` | 2 |
| `today_only_pin_test.exs` ×3, `client_test.exs:87,102` (acks 0), `preferred_replica_fetch_test.exs:38,49` | zostają zielone bez zmian asercji (przy założeniu o próbach) | — |
| `follower_fetch_pin_test.exs:61` (`target_state`) | zostaje wykluczone, bez zmian; wykluczenie w `test_helper.exs:13` zostaje | — |
| `message_shape_pin_test.exs:13-66` (stare kształty, `call_budget`) | usunięte (decyzja 1); test „build error returns before any I/O" (68-84) zostaje | 2, 6 |
| `store_wait_budget_test.exs:16,28` | zostają (`{:error, :timeout}` zamiast `exit`) | — |
| `store_wait_budget_test.exs:45` | odwraca się: `cluster_metadata` przy niedostępnym sklepie → `{:error, :timeout}` | 6 |
| `store_wait_budget_test.exs:65,80`, `request_budget_test.exs:37-59` | usunięte razem z `deadline_budget/1` i `put_call_budget/2` | 6 |
| `call_budget_contract_test.exs` | przepisany: asercja na argument `timeout` w `Client.request/3` | 2 |
| KIP-394 (`contract_requests_pin_test.exs:85`), v10→v9 (`topic_id_version_pin_test.exs:35`), `correlation_id/1` (`today_only_pin_test.exs:37`) | zostają bez zmian | — |

---

### Task 1: Przypięcia przed zmianą

**Files:** tylko `test/**`. Budżet: lib 0; testy +0…+80. Szacunek: 1,5 h.

- [ ] **Step 1:** `mix test.unit` na czystej gałęzi — zapisać liczbę testów i wynik jako bazę.
- [ ] **Step 2:** Dla każdego wiersza „zostaje" z tabeli uruchomić wskazany test (`mix test <plik>:<linia>`) i wpisać wynik do raportu. Brakujące przypięcie dopisać w pliku z tabeli; musi być zielone na kodzie sprzed zmian.
- [ ] **Step 3:** Dopisać przypięcie, którego dziś nie ma: podpowiedź repliki zapisana po fetchu z jednego procesu kieruje fetch z innego procesu do tej repliki (`nodes(fake, :fetch)` kończy się węzłem repliki) — w `follower_fetch_pin_test.exs`, tag `pin_set: :invariant`. Zielone dziś.
- [ ] **Step 4:** Weryfikacja; commit `test(client): pin the behaviour the caller-side request loop must keep`.

### Task 2: Szew `Client.request/3` i cała mechaniczna zmiana testów

**Files:**
- Modify: `lib/kafka_ex/client/client.ex` (`send_request/4` 63-67, klauzule `admit` starych kształtów 243-250), `lib/kafka_ex/api.ex` (`call_client/4` 1256-1258).
- Tests: 29 plików z `GenServer.call(client, {…})`, 23 pliki z mockami, `test/support/mock_client.ex`, `test/support/capturing_mock_client.ex`, `test/kafka_ex/api/call_budget_contract_test.exs`, `test/kafka_ex/pins/message_shape_pin_test.exs`, `test/kafka_ex/pins/ordering_pin_test.exs`, `CHANGELOG.md`.

**Interfaces:**
- Produces: `Client.request/3` (sygnatura w „Szwy"). W tym zadaniu ciało to dzisiejsze `GenServer.call(client, wiadomość_z_call_budget, timeout)`; zachowanie bez zmian.
- Produces (testy): `KafkaEx.Test.MockClient.stub_request/0` w `test/support/mock_client.ex` — `Mimic.stub(KafkaEx.Client, :request, fn client, message, timeout -> GenServer.call(client, message, timeout) end)`. Plik, w którym API woła inny proces niż test (konsument, manager, heartbeat), używa trybu globalnego Mimic i `async: false`; plik wołający API z procesu testu zostaje w trybie prywatnym.

Budżet: lib −15…+15; testy netto ≤ 0. Szacunek: 3 h.

- [ ] **Step 1:** Test w `client_test.exs`: `Client.request(client, {:produce, @topic, 0, [%{value: "v"}], []}, 10_000)` zwraca `{:ok, %RecordMetadata{}}` — FAIL (brak funkcji).
- [ ] **Step 2:** Dodać `request/3`; `call_client/4` i `send_request/4` wołają ją. PASS.
- [ ] **Step 3:** Zamienić w testach wszystkie `GenServer.call(client, {op, …})` na `Client.request/3`; `ordering_pin_test.exs:99-104` — proces `joiner` woła `Client.request(client, join, 10_000)`. Wywołania `:correlation_id`, `:consumer_group`, `{:set_consumer_group_for_auto_commit, _}` zostają.
- [ ] **Step 4:** `stub_request/0` we wszystkich 23 plikach z mockami; `call_budget_contract_test.exs` sprawdza `timeout` przekazany do `request/3` (wartości `RequestBudget.call_budget/2` jak dziś).
- [ ] **Step 5:** Usunąć testy starych kształtów (`message_shape_pin_test.exs:13-33`) i klauzule `admit` z `client.ex:243-250`. `CHANGELOG.md` (Unreleased → Removed): zadeklarowana zmiana 3.
- [ ] **Step 6:** `git grep -n 'GenServer.call(client, {' -- test` zwraca tylko `:set_consumer_group_for_auto_commit`. Weryfikacja; commit `refactor(client): route every request through Client.request/3`.

### Task 3: Stan współdzielony zamiast pól `State` (Zmiany 2, 3, 4)

**Files:**
- Modify: `lib/kafka_ex/client/supervisor.ex` (dziecko `Registry` jako pierwsze, przed `:connections`; `rest_for_one` bez zmian), `connection_state_machine.ex:59` (`start_link` z `:via`), `metadata_store.ex:667-671` (`connection_args` przekazuje `:registry`), `client.ex` (`init` 91-123, `store_args` 125-138, `ensure_connection`/`forget_connection` 1599-1651, `stop_unadvertised` 453-463, `connected_first` 1378-1381, `:correlation_id` 339, podpowiedzi 963-983 i 582-586, `:DOWN` 418-424), `state.ex` (pola `conns`, `correlation_id`, `hints` znikają; dochodzą `registry`, `hints` jako tid, `correlation`).
- Tests: `test/support/connection_case.ex` (uruchamia `Registry` i podaje `:registry` w `args/6`), `supervisor_test.exs`, `topology_pin_test.exs`, `connection_routing_test.exs`, testy czytające `:sys.get_state(client).conns` (4 miejsca) → `Registry.lookup/2`.

**Interfaces:**
- Produces: kontekst, klucz `Registry`, `{:connection, key}` (w „Szwy"). Pętla dalej biegnie w procesie `Client`, ale sama korzysta już z `Registry`, tabeli podpowiedzi i licznika.
- Nazwa `Registry`: generowana w `Client.init/1` i przekazana do `ClientSupervisor.start_link/1` (schemat zależy od pytania 2; do decyzji właściciela zadanie nie startuje).
- Po restarcie sklepu `Client` (dzisiejsze `:DOWN` + `ensure_store`) ustawia nowy `store`/`table` i czyści tabelę podpowiedzi (`:ets.delete_all_objects/1`); `handle_call(:context, …)` wywołuje `ensure_store/1` i zwraca mapę.

Budżet: lib −20…+40; testy −20…+60. Szacunek: 4 h.

- [ ] **Step 1:** Testy (FAIL): (a) po `API.produce/5` `Registry.lookup(registry, {host, 9092, :data})` zwraca jeden pid; (b) `GenServer.call(client, :context)` zwraca mapę z kluczami z „Szwy" i bez `ssl_options`/`auth`/`secrets`; (c) drugie `GenServer.call(client, {:connection, key})` dla tego samego klucza zwraca ten sam pid.
- [ ] **Step 2:** `Registry` w `Client.Supervisor`; połączenia rejestrują się przez `:via`; `ConnectionCase` i trzy miejsca z sekcji faktów podają własny `Registry`.
- [ ] **Step 3:** Usunąć `state.conns`, monitory połączeń i klauzulę `:DOWN` z `client.ex:422-424`; `stop_unadvertised` czyta klucze przez `Registry.select/2` i pomija rolę `:metadata` (tę sprząta sklep).
- [ ] **Step 4:** Licznik (`:counters.new(1, [])`) i tabela podpowiedzi; `API.correlation_id/1` bez zmian wyniku (`today_only_pin_test.exs:37` zielone).
- [ ] **Step 5:** `handle_call(:context, …)` i `handle_call({:connection, key}, …)`. Testy z kroku 1 PASS.
- [ ] **Step 6:** `credential_leak_test.exs` zielony bez zmiany `@baseline`. Weryfikacja; commit `refactor(client): keep connections, hints and the request count outside the client state`.

### Task 4: `request_concurrency: :serial` (Zmiana 5)

**Files:**
- Modify: `lib/kafka_ex/config.ex` (`request_concurrency/0` = `Application.get_env(:kafka_ex, :request_concurrency, :multiplexed)`, z `@doc`), `lib/kafka_ex.ex:45-54` (`worker_setting`), `state.ex` (`request_concurrency`, `permit: nil | {pid(), reference()}`, `waiting: [GenServer.from()]`), `client.ex` (`request/3`, `handle_call(:permit, …)`, `handle_cast({:release, pid}, …)`, klauzula `:DOWN`).
- Tests: `ordering_pin_test.exs` (`setup` czyta `serial_mode` i startuje `start_pinned(client: [request_concurrency: :serial])`), nowy `test/kafka_ex/client/serial_permit_test.exs`.

**Interfaces:**
- Consumes: kontekst z zadania 3 (`request_concurrency`).
- Produces: protokół pozwoleń z „Szwy". `Client`: wolne pozwolenie → `Process.monitor(pid)`, odpowiedź `:ok`; zajęte → `from` na koniec `waiting`, `{:noreply, …}`. `{:release, pid}`: posiadacz → `Process.demonitor(ref, [:flush])` i pozwolenie dla głowy kolejki; czekający → usunięcie z kolejki. `:DOWN` posiadacza → pozwolenie dla głowy kolejki. Martwy proces na głowie kolejki dostaje pozwolenie i od razu je traci przez `:DOWN` — bez osobnej obsługi.

Budżet: lib +35…+60; testy +30…+90. Szacunek: 2 h.

Dopóki pętla biegnie w procesie `Client` (do zadania 6), ten proces i tak serializuje żądania, więc testy z wstrzymanym żądaniem nie mogą tu być czerwone ani sprawdzić `:DOWN`. Dlatego tu testuje się sam protokół na bezczynnym kliencie, a zachowanie z wstrzymanym żądaniem — w zadaniu 6.

- [ ] **Step 1:** Testy w `serial_permit_test.exs` na bezczynnym kliencie `:serial`, procesy testowe wołają `GenServer.call(client, :permit, t)` (FAIL — brak klauzuli): drugi i trzeci proces dostają `:ok` w kolejności próśb, dopiero po `{:release, pid}` poprzednika; zabicie posiadacza daje pozwolenie następnemu; czekający, którego `call` przekroczył czas i który wysłał `{:release, self()}`, znika z kolejki, a następny po nim dostaje pozwolenie (Review Focus 2).
- [ ] **Step 2:** Opcja startu + konfiguracja; `request/3` pobiera kontekst przez `GenServer.call(client, :context, timeout)` (budżet żądania, nie domyślne 5 s — przed zadaniem 6 to wywołanie czeka za żądaniami w toku), w trybie `:serial` bierze pozwolenie i zwalnia je w `after`. Od tego zadania obowiązuje reguła: `exit` z powodem `{:timeout, _}` z wywołania procesu `Client` → `{:error, :timeout}`; każdy inny `exit` przechodzi dalej.
- [ ] **Step 3:** Zestaw `today_only` z `ordering_pin_test.exs` uruchomiony z klientem `:serial` — PASS; niezmiennik KIP-848 — PASS.
- [ ] **Step 4:** `CHANGELOG.md` (Added): opcja `request_concurrency`. Weryfikacja; commit `feat(client): request_concurrency: :serial keeps one request at a time in arrival order`.

### Task 5: Połączenie nie zapisuje żądania martwego wywołującego (Zmiana 6)

**Files:**
- Modify: `lib/kafka_ex/client/connection_state_machine.ex:128-130` — klauzula `{:write, dispatch}` w stanie `:connected`: gdy `Process.alive?(pid)` z `from` jest fałszem, `:keep_state_and_data`.
- Test: `test/kafka_ex/client/connection_state_machine_test.exs`.

Budżet: lib +3…+8; testy +25…+40. Szacunek: 1 h.

- [ ] **Step 1:** Test bez haczyka w `lib`, tylko `:sys` z OTP (FAIL na dzisiejszym kodzie): połączenie z `ConnectionCase` w stanie `:connected`; `:sys.suspend(conn)`; osobny proces woła `ConnectionStateMachine.write(conn, dispatch, 5_000)`; czekać, aż `Process.info(conn, :message_queue_len)` ≥ 1; `Process.exit(caller, :kill)` i `assert_receive {:DOWN, …}`; `:sys.resume(conn)`; `{:ok, _} = ConnectionStateMachine.connect(conn, 5_000)` jako punkt synchronizacji; asercja: fake nie dostał żadnego żądania tego API.
- [ ] **Step 2:** Implementacja; PASS. Testy `Round` i sklepu bez zmian — PASS.
- [ ] **Step 3:** Weryfikacja; commit `fix(connection): never write a request whose caller is already dead`.

### Task 6: Pętla w procesie wywołującego (Zmiany 1, 2; Usunięcia; zadeklarowane zmiany 1, 2, 6)

**Files:**
- Modify: `lib/kafka_ex/client/client.ex` — `request/3` (pełne ciało), usunięte: `handle_call/3` z `admit`/`serve`/`deadline`/`caller_budget`/`within_budget` (217-326), klauzule `handle_client_call` dla żądań (328-394), parkowanie (396-412, 434, 905-925, 1482-1559), `ensure_store`/`drop_store`/`with_store`/`budgeted`/`call_store` po stronie pętli (465-513), `last_view`/`remember_view` (563-580), klauzule `store: nil` (548-601), klauzula `throw` w `opened/2` (1307-1309), `:update_metadata` (343-349); wszystkie funkcje pętli biorą `ctx` zamiast `state` i zwracają sam wynik zamiast `{wynik, state}`.
- Modify: `lib/kafka_ex/client/state.ex` (znikają `parked`, `parking`, `deadline`, `dispatch_stamp`, `last_view`), `lib/kafka_ex/client/request_budget.ex` (znikają `deadline_budget/1`, `put_call_budget/2`), `lib/kafka_ex/api.ex` (`@spec cluster_metadata/1` dopuszcza `{:error, :timeout}`; każda funkcja API ma klauzulę dla gołego `{:error, atom}`).
- Tests: wiersze tabeli przypięć z numerem 6; mocki (`Keyword.delete(opts, :call_budget)` znika); testy czytające `:sys.get_state(client).parked` (7 miejsc) — usunąć albo przerobić na zachowanie; `test/kafka_ex/client/store_wait_budget_test.exs`, `request_budget_test.exs`.

**Interfaces:**
- Consumes: kontekst, `Registry`, `{:connection, key}`, pozwolenia, `Client.request/3` z zadań 2–4.
- Produces — kolejność w `request/3`: (1) `GenServer.whereis(client)`: `{name, node}` albo pid z innego węzła → `:erpc.call(node, KafkaEx.Client, :request, [name_or_pid, message, timeout], timeout + 1_000)`, błąd `{:erpc, :timeout}` → `{:error, :timeout}`; (2) `ctx = GenServer.call(client, :context)` + `deadline`; (3) pozwolenie w trybie `:serial`; (4) dzisiejsze `request_spec/1` → `perform/3` → `retry/5` na `ctx`.
- Reguły deadline: przed każdą próbą `pozostało <= 0` → `{:error, :timeout}`; każde wywołanie sklepu i połączenia ma limit `min(dzisiejszy, pozostało)`; `dispatch.deadline` = `min(dzisiejszy, ctx.deadline)`; żadnego `throw`.
- Reguły błędów wywołań procesu `Client`: jak w zadaniu 4 (`{:timeout, _}` → `{:error, :timeout}`, inny `exit` przechodzi dalej — klient nie żyje, jak dziś); `ArgumentError` z rejestru lub tabeli podpowiedzi → ponowne pobranie kontekstu (patrz „Szwy").
- Brak tabeli (sklep się restartuje, `ctx.table == nil`, `{:error, :unavailable}` z tabeli albo `exit` z wywołania sklepu): `Process.sleep(min(100, pozostało))`, ponowne `GenServer.call(ctx.client, :context)`, dalej od wyboru trasy; po deadline `{:error, :timeout}`. To samo w `{:cluster_metadata, opts}`.
- `{:cluster_metadata, opts}`, `{:topic_metadata, topics, opts}`, `{:network_request, …}` oraz `next_seq`/`merge` dla metadanych (`client.ex:986-1028`) wykonują się w procesie wywołującego, wołając `MetadataStore` bezpośrednio z `ctx.store`.

Budżet: lib −330…−230, `client.ex` ≤ 1420 linii; testy netto ujemne. Szacunek: 8–10 h. **Największe zadanie planu — najbardziej prawdopodobne przekroczenie budżetu czasu.**

- [ ] **Step 0 (przed kodem):** zapisać w raporcie listę funkcji `client.ex`, które przestają zwracać `state`, oraz spodziewany rozmiar. Jeśli przeniesienie wymaga struktury innej niż mapa kontekstu albo funkcji zwrotnych — STOP.
- [ ] **Step 1:** Testy (FAIL): zestaw „Goal 1" z tagiem `pin_set: :invariant`; `store_wait_budget_test.exs:45` z asercją `{:error, :timeout}`; nowy test Review Focus 1 (zabicie sklepu w trakcie żądania wstrzymanego na fake'u → wynik bez `exit`, następne żądanie przechodzi); nowy test Review Focus 4 (`Process.exit(client, :kill)` w trakcie wstrzymanego żądania → wywołujący kończy przed deadline błędem albo `exit`, nigdy `ArgumentError`); test Review Focus 5 (dwa procesy równocześnie robią pierwsze żądanie do tego samego brokera → jedno połączenie tej roli w `FakeTransport.connects/1`, oba wyniki `{:ok, _}`); w trybie `:serial` trzy procesy wołają `API.produce/5` przy wstrzymanym `:produce` → żądania docierają do fake'a po jednym, w kolejności wywołań, a zabicie posiadacza przepuszcza następnego.
- [ ] **Step 2:** Przenieść pętlę: `request/3` pobiera kontekst i wykonuje `request_spec/1` → `perform/3` lokalnie; funkcje pętli na `ctx`.
- [ ] **Step 3:** Usunąć parkowanie, podwójny budżet, `throw`/`catch`, tryb zdegradowany i `:update_metadata` (testy używające go przechodzą na `API.metadata/2`); `RequestBudget` zostaje z samym `call_budget/2`.
- [ ] **Step 4:** Ścieżka `:erpc`. Test Review Focus 3: drugi węzeł przez `:peer` (OTP 25+) tylko jeśli da się go uruchomić w `mix test.unit` bez zmian w `lib` i konfiguracji CI; w przeciwnym razie test jednostkowy wyboru gałęzi dla `{name, node()}` plus wpis w raporcie, że gałąź zdalna nie ma testu z prawdziwym węzłem.
- [ ] **Step 5:** Tabela przypięć: retagowanie zestawów w `ordering_pin_test.exs`, usunięcia z wierszy „6". Zestaw `today_only` (klient `:serial`) — PASS; KIP-848 — PASS; wszystkie pozostałe `today_only` — PASS bez zmiany asercji (inaczej STOP).
- [ ] **Step 6:** `credential_leak_test.exs` zielony; `git grep -n 'parked\|parking\|caller_budget\|last_view\|drop_store\|put_call_budget\|deadline_budget\|:update_metadata\|get_state(client)\.\(conns\|hints\|correlation_id\)' -- lib test bench` pusty (testy integracyjne, kafka4, chaos i `bench/` nie biegną w `mix test.unit`, więc sprawdza je tu tylko grep).
- [ ] **Step 7:** `CHANGELOG.md`: zadeklarowane zmiany 1, 2, 6 oraz `cluster_metadata/1` → `{:error, :timeout}` przy niedostępnym sklepie. Pomiar rozmiaru: jeśli `lib/kafka_ex/client/**` > 4380 linii — STOP (zadania 7–9 dają w najlepszym razie −90 + 10 = −80).
- [ ] **Step 8:** Weryfikacja; commit `feat(client): run each request in the calling process`.

### Task 7: Jeden spacer po brokerach; `metadata` i `api_versions` spacerem `:any` (Zmiany 7, 8)

**Files:**
- Modify: `lib/kafka_ex/client/metadata_store/round.ex` (`first_response/2` 137-151 publiczna z `@doc`, `visit`/`prepare`/`exchange` 153-246), `lib/kafka_ex/client/client.ex` (usunięte `first_available`, `refusal`, `await_candidate`, `write_candidate`, `walk_on` 1383-1447; `targets/3` 1338-1345; `spec_for` dla `:api_versions` i `:metadata` 637-641 → `NodeSelector.first_available()`).
- Tests: `round_span_test.exs`, `request_span_test.exs`, `no_broker_reason_test.exs`, `contract_requests_pin_test.exs:53`, `metadata_contract_pin_test.exs`.

**Interfaces:**
- Produces (cel, do potwierdzenia w kroku 0): `Round.first_response(walk, build) :: {:ok, response, address, versions} | {:bootstrap, address, versions} | {:error, reason}`, gdzie `walk` to dzisiejsza mapa `Round.spec()`, a `build :: (versions -> {:ok, struct()} | {:error, atom()})` — ta sama funkcja, którą obie strony mają już dziś.
- Kolejność kandydatów klienta: dla roli `:metadata` kandydaci sklepu przetasowani (`Enum.shuffle/1`, start od losowego brokera), dla pozostałych dzisiejsze `connected_first` na `Registry`.
- Reguła `:parse_error`: następny kandydat; koniec kandydatów po zapisie → `{:error, :broker_failed}` (dziś już tak w `round.ex:232-233` i `146`).

**Otwarte ryzyko (nie projektować obejścia — STOP w kroku 0).** Przesłanka spec („klient nie przenosi `State`, więc wspólny spacer nie potrzebuje callbacków") nie wynika z kodu: zniknięcie `State` usuwa tylko przenoszenie stanu. Zostają cztery różnice, z których każda może wymagać parametru-funkcji ponad `build`: (a) `Round` dostaje połączenia uruchomione z góry (`round.ex:37`, `153-178`), klient uruchamia je dopiero dla próbowanego kandydata (`client.ex:1395-1398`, `1488-1492`) i nie wolno mu otwierać dodatkowych; leniwy `Enumerable` par byłby funkcją zwrotną pod inną nazwą, więc wymaga zgody właściciela; (b) `Round` woła `ConnectionStateMachine.connect/2` z ponawianiem ApiVersions dla `:load` (`round.ex:326-361`), klient tylko `await/3`; (c) wynik końcowy: `Round` ma `culprit/1` i `:bootstrap` (`round.ex:284-318`), klient `:no_broker` albo ostatnią odmowę (`client.ex:1383-1393`); (d) surowe żądanie `send_request/4` (`as_is?: true`) i licznik korelacji.

Budżet: lib −90…−40; testy −30…+50. Szacunek: 4–5 h. **Drugie zadanie zagrożone przekroczeniem; to ono wypadło z cleanupu.**

- [ ] **Step 0 (przed kodem):** zapisać w raporcie ostateczną sygnaturę i sposób pogodzenia różnic (a)–(d). Jeśli którakolwiek wymaga funkcji zwrotnej, nowego modułu albo gałęzi „klient/sklep" w spacerze — STOP i pytanie do właściciela.
- [ ] **Step 1:** Testy (FAIL): `API.metadata(client)` przy pierwszym kandydacie odpowiadającym `:close` → `{:ok, _}` od drugiego i jeden span żądania; to samo dla `API.api_versions(client)`; wszyscy kandydaci z ramką nieparsowalną → `{:error, :broker_failed}`.
- [ ] **Step 2:** Wspólny spacer; usunąć wersję z `client.ex`. Testy `Round` i spanów bez zmiany asercji — PASS.
- [ ] **Step 3:** `metadata` i `api_versions` przez spacer. `CHANGELOG.md` (Changed): zadeklarowana zmiana 4.
- [ ] **Step 4:** Weryfikacja; commit `refactor(client): one broker walk for the client and the metadata store`.

### Task 8: `:not_controller` — odśwież metadane i ponów (Zmiana 9)

**Files:**
- Modify: `lib/kafka_ex/client/client.ex` — klauzula `perform/3` dla `{api, topics, timeout, opts}` przy `api in [:create_topics, :delete_topics]`, wzorem `join/3` (KIP-394, `client.ex:834-848`).
- Test: `test/kafka_ex/client/not_controller_retry_test.exs` (PinCase).

**Interfaces:**
- Consumes: pętla i kontekst z zadania 6, `MetadataStore.refresh/3`.
- Produces: gdy wynik `{:ok, result}` ma temat z błędem `:not_controller` i zostały próby (`@retry_count`) oraz czas, klient odświeża metadane i wysyła żądanie ponownie do nowego kontrolera. Kształt wyniku po wyczerpaniu prób zależy od pytania 3; domyślnie w planie: ostatni `{:ok, result}` (bez zmiany kształtu API).

Budżet: lib +10…+20; testy +40…+70. Szacunek: 1,5 h.

- [ ] **Step 1:** Test (FAIL): fake odpowiada na `:delete_topics` kodem 41 z węzła 1 i kodem 0 z węzła 2; metadane po odświeżeniu wskazują kontroler 2 → `{:ok, %DeleteTopics{}}` bez błędów, `nodes(fake, :delete_topics) == [1, 2]`. To samo dla `:create_topics`.
- [ ] **Step 2:** Implementacja; PASS. `CHANGELOG.md` (Changed): zadeklarowana zmiana 5.
- [ ] **Step 3:** Weryfikacja; commit `fix(client): refresh metadata and retry when a broker answers not_controller`.

### Task 9: Dokumentacja, integracja, benchmark

**Files:** `lib/kafka_ex/client/client.ex` (`@moduledoc`, `@doc` dla `request/3`), `CHANGELOG.md`, `UPGRADING.md`, `usage-rules.md`, `AGENTS.md` (sekcja Architecture: kto wykonuje pętlę), `README.md` (opcja `request_concurrency`), `bench/README.md` (sekcja „Known limits": jeden proces klienta już nie serializuje żądań).

Budżet: lib −10…+10; testy 0. Szacunek: 3 h (w tym ok. 25 min benchmarku i ok. 20 min integracji).

- [ ] **Step 1:** `UPGRADING.md`: zadeklarowane zmiany 1–6, po jednej pozycji; `CHANGELOG.md` sprawdzony względem tej samej listy.
- [ ] **Step 2:** `./scripts/docker_up.sh`, potem `mix test.integration` — 0 failures. Z worktree stos Dockera uruchamiać z `-p kafka_ex` (kolizja nazw projektu).
- [ ] **Step 3:** Pomiar rozmiaru: `lib/kafka_ex/client/**` ≤ 4300 i `git diff --shortstat origin/master -- lib` ujemny. Niespełnione — STOP i raport z rozbiciem na zadania.
- [ ] **Step 4:** Benchmark (kandydat musi być zacommitowany; pełne porównanie trwa ok. 100 min, więc tylko jeden scenariusz i jeden profil):

```bash
bench/scripts/cluster_up.sh
cd bench && mix deps.get
mix bench.compare --base origin/master --candidate .. --scenarios basic --profiles latency --out results/tmp/client-rewrite
```

Kryterium odbioru: w `results/tmp/client-rewrite/compare.md` zadania `produce_c1` i `fetch_c1` (jeden wywołujący) mają p50 PASS albo IMPROVEMENT (limit = max(5 %, 2 × szum)). Wyniki `c10`/`c100` i bramki `vm_reductions_per_op` idą do raportu, ale nie są kryterium odbioru — polecenie może zakończyć się kodem 1 przy zielonym p50 dla jednego wywołującego. FAIL liczy się dopiero po powtórzeniu tego samego polecenia; INCONCLUSIVE = powtórzyć na spokojniejszej maszynie. Katalog `results/tmp` nie trafia do gita.
- [ ] **Step 5:** Commit `docs: describe the caller-side request loop and request_concurrency`.

## Po zadaniu 9

- Przegląd Fable całej gałęzi: poprawność (kolejność, deadline, pozwolenia, restart sklepu, dane logowania) i „czy da się prościej"; najwyżej 2 rundy.
- Raport dla właściciela: rozmiar `lib` i `test` względem budżetów, tabela przypięć ze stanem końcowym, wynik benchmarku, lista odstępstw.
- Push i PR dopiero po wyraźnym „wypchnij" właściciela; pełne CI (macierz 1.17–1.20, dialyzer, credo, chaos, Kafka 4, integracja) jest częścią kryteriów odbioru i biegnie dopiero wtedy. RFC 0001 aktualizowane osobno, poza tym PR.

## Szacunek

| Zadanie | Godziny pracy agenta | lib (linie) |
|---|---|---|
| 1 Przypięcia | 1,5 | 0 |
| 2 Szew `request/3` + testy | 3 | −15…+15 |
| 3 Stan współdzielony | 4 | −20…+40 |
| 4 `:serial` | 2 | +35…+60 |
| 5 Żywotność wywołującego | 1 | +3…+8 |
| 6 Pętla w wywołującym | 8–10 | −330…−230 |
| 7 Wspólny spacer | 4–5 | −90…−40 |
| 8 `:not_controller` | 1,5 | +10…+20 |
| 9 Dokumentacja, benchmark | 3 | −10…+10 |
| Przeglądy Fable (9 zadań + gałąź) | ok. 5 | — |
| **Razem** | **33–36** | **−417…−117** |

Środek przedziałów daje ok. −270 linii w `lib`, z czego ok. 12 poza `lib/kafka_ex/client/**` (`config.ex`). Cel 4300 wymaga −336 w `lib/kafka_ex/client/**`, czyli zadania 6 i 7 muszą trafić w dolne połowy swoich przedziałów. Stąd bramka w zadaniu 6, krok 7 (4380 linii). Przy typowym przebiegu cel 4300 jest zagrożony o ok. 50–100 linii.

## Pytania do właściciela

1. **Liczba prób.** Dziś `retry/5` (`client.ex:1062-1094`) robi najwyżej `@retry_count` = 3 próby bez przerwy między nimi; krok 6 w spec mówi „backoff → od 3. do deadline". Plan zakłada dzisiejszą liczbę prób bez nowego backoffu, z deadline jako dodatkowym ograniczeniem. Czy tak ma zostać?
2. **Nazwa `Registry`.** `Registry` wymaga nazwy-atomu, a klient bez nazwy (`start_link(args, :no_name)`) nie ma stabilnej tożsamości, więc każdy start i restart takiego klienta tworzy nowe atomy (nazwa rejestru i jego tabel), których maszyna wirtualna nigdy nie zwalnia. Czy przyjmujemy ten koszt (nazwa z `System.unique_integer/1`), czy wolisz jeden `Registry` pod nadzorcą aplikacji (`mix.exs:52` `mod: {KafkaEx, []}`) z kluczem `{pid_klienta, host, port, rola}`?
3. **`:not_controller` po wyczerpaniu prób.** Dziś `delete_topics`/`create_topics` zwracają `{:ok, %DeleteTopics{topic_results: [%{error: :not_controller}]}}` (`delete_topics/response_helpers.ex:14-22`, `create_topics/response_helpers.ex:14-28`). Po trzech nieudanych próbach ma zostać ten kształt (założenie planu), czy `{:error, :not_controller}`?
4. **`follower_fetch_pin_test.exs:61`** ma tag `target_state` i przeczy przypięciu `preferred_replica_fetch_test.exs:49-60`; spec go nie wymienia. Plan zostawia je wykluczone i bez zmian. Czy to poprawne?
