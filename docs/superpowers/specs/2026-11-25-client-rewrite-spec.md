# Przepisanie klienta: pętla żądania w procesie wywołującego — specyfikacja (RC1)

Lokalny dokument roboczy, nie trafia do gita. Baza: `master` `2fa51651` (PR 633, 634, 635, 638). Decyzje właściciela: notatki trackera 4645–4667. Zastępuje `spec-client-rewrite-v1.3.0.md` w pamięci (tamten zostaje jako historia).

## Cel

Wolny lub niemy broker nie blokuje żądań do innych brokerów (cel 1 RFC). Dziś każde żądanie wykonuje się w procesie `KafkaEx.Client` (`api.ex:1256-1257` → `client.ex:219` `handle_call` → `request_spec/1` → `perform/3` → `retry/5`), więc jedno wolne żądanie zatrzymuje wszystkie. Po zmianie pętla wykonuje się w procesie, który wywołał `KafkaEx.API`. Kod pętli zostaje w module `KafkaEx.Client`.

Wynik trafia do `1.3.0-rc.1` (RC1 = `master` + ten PR; notatka 4664).

## Jak to ma działać

```text
proces wywołującego
 │ KafkaEx.API.produce(client, …)
 ▼
KafkaEx.Client.request(client, message, timeout)        ← funkcja modułu, nie wiadomość
 │ 1. kontekst: jedno GenServer.call(client, :context), bez I/O
 │    (Registry połączeń, pid i tabela sklepu, licznik korelacji, tabela podpowiedzi replik)
 │ 2. deadline = teraz + timeout (liczony raz)
 │ 3. request_spec(message) → trasa z tabeli metadanych (ETS)
 │ 4. pid połączenia: Registry.lookup; brak → GenServer.call(client, {:connection, klucz})
 │ 5. ConnectionStateMachine.await → zbuduj dla wersji połączenia → write → parse
 │ 6. błąd ponawialny → odśwież (MetadataStore.refresh / koordynator) → backoff → od 3. do deadline
 ▼
{:ok, wynik} | {:error, powód}     (po deadline zawsze {:error, :timeout})
```

Klient na innym węźle: `:erpc.call(węzeł, KafkaEx.Client, :request, [client, message, timeout], timeout + margines)`; przekroczenie czasu `:erpc` → `{:error, :timeout}` (notatka 4665).

## Zakres

### Zmiany
1. **`KafkaEx.Client.request/3`** (publiczna, z `@doc`): jedyne wejście dla `KafkaEx.API` i `KafkaEx.Client.send_request/4`. `KafkaEx.API` liczy budżet jak dziś (`RequestBudget.call_budget/2`) i przekazuje go jako `timeout`.
2. **Kontekst klienta** (notatka 4667): `handle_call(:context, …)` zwraca dane potrzebne pętli; nie robi I/O. Po restarcie sklepu metadanych `Client` aktualizuje tabelę w kontekście (dziś `:DOWN` + `ensure_store`, `client.ex:418`, `465-478`).
3. **`Registry` per klient** w `Client.Supervisor` (notatki 4663, 4667). Połączenia rejestrują się pod `{host, port, rola}`. Brakujące uruchamia proces `Client` (dane logowania zostają w nim; `credential_leak_test.exs:141-144`). `state.conns`, monitory i porządki mapy znikają.
4. **Licznik korelacji i podpowiedzi replik** (KIP-392) przenoszą się ze stanu `Client` do struktur współdzielonych przez kontekst. `KafkaEx.API.correlation_id/1` dalej zwraca liczbę przyjętych żądań.
5. **`request_concurrency: :serial`** (notatka 4646): opcja startu klienta z domyślną `:multiplexed` z konfiguracji aplikacji. W `:serial` `Client` wydaje jedno pozwolenie naraz, w kolejności przyjścia, monitoruje posiadacza i zwalnia pozwolenie po zakończeniu żądania albo po `:DOWN`. Przypięte przez zestaw `today_only` w `ordering_pin_test.exs:35-38` uruchamiany w trybie `:serial`.
6. **Niezmiennik zamknięcia KIP-848** (`ordering_pin_test.exs:73-76`): połączenie nie zapisuje żądania, którego wywołujący już nie żyje (sprawdzenie tuż przed zapisem).
7. **Jeden spacer po brokerach** dla `Client` i `MetadataStore.Round` (odłożony z cleanupu, notatka 4654) — po zmianie klient nie przenosi `State`, więc wspólny spacer nie potrzebuje callbacków. Reguła `:parse_error`: następny broker, wynik końcowy `:broker_failed` (notatki 4649, 4655).
8. **`metadata` i `api_versions` wspólnym spacerem `:any`** od losowego brokera (decyzja 3).
9. **`:not_controller`**: odśwież metadane i ponów (decyzja 5).
10. **Fetch per partycja** (notatka 4670): połączenie fetch na każdą konsumowaną partycję, klucz `{host, port, {:fetch, temat, partycja}}` (RFC D1, decyzja z 18.11). Wycofane tymczasowo 20.11 (commit `afc50874`) z powodu połączeń nawiązywanych po kolei w blokującym kliencie; ten powód znika. Test: długi fetch partycji A nie opóźnia fetchu partycji B z tego samego brokera.
11. **Ponawianie z backoffem aż do deadline** (notatka 4669) zamiast 3 natychmiastowych prób: `Retry.backoff_delay_jittered/3`, start 100 ms, górna granica 1 s [granice: moja decyzja]. Bez zmian: błędy niepowtarzalne, zbiory send-once, JoinGroup/SyncGroup jedna próba.

### Usunięcia
- Parkowanie fetcha (`client.ex:396-434`, `912-916`): wywołujący po prostu czeka w `await`.
- Podwójny budżet: `admit`, `deadline`, `caller_budget`, `throw`/`catch` `:caller_budget_spent` (`client.ex:220-326`, `336-368`, `502-511`); `RequestBudget.deadline_budget/1` i `put_call_budget/2`.
- Tryb zdegradowany klienta: `store: nil`, `last_view`, `drop_store`; brak tabeli = brak trasy, czekanie do deadline, także w `cluster_metadata` (decyzje 2 i 8).
- Obsługa bezpośrednich `GenServer.call(client, {op, …})` i stare kształty wiadomości, z `message_shape_pin_test.exs` (decyzja 1).

### Bez zmian (świadomie)
- Klasyfikacja błędów zostaje jak dziś: predykaty per żądanie w `request_spec` (`retryable?`, `send_once?`, `rediscover_coordinator?`). Punkt 7 starej specyfikacji (`actions/resend?`) wypada — zmieniałby zachowanie (commit przy `unknown_topic`, ścieżka `:raised`) bez decyzji właściciela. **[moja propozycja — do potwierdzenia przy przeglądzie]**
- Bez bramki produce per partycja (notatka 4647).
- Klucze `:connection` i `:metadata_store` (udokumentowane, notatka 4659) działają jak dziś.

## Zadeklarowane zmiany zachowania (CHANGELOG i UPGRADING)
1. Kolejność tylko w obrębie jednego wywołującego; stara globalna kolejność dostępna przez `request_concurrency: :serial`.
2. Po przekroczeniu czasu zawsze `{:error, :timeout}`, nigdy `exit` z `GenServer.call`.
3. Bezpośrednie `GenServer.call(client, {op, …})` nie są obsługiwane.
4. `metadata/2,3` i `api_versions/2` przy padniętym brokerze próbują kolejnego.
5. `:not_controller` jest ponawiany po odświeżeniu metadanych.
6. Logi żądań mają pid wywołującego (notatka 4666).
7. Błędy ponawialne są ponawiane z backoffem aż do końca budżetu, a nie 3 razy od razu (notatka 4669).
8. Fetch ma osobne połączenie na partycję: więcej gniazd i handshake'ów u konsumentów wielu partycji (notatka 4670).

## Kryteria odbioru
- `ordering_pin_test.exs`: zestaw `target_state` (cel 1: żądania nie czekają za długim fetchem) przechodzi; zestaw `today_only` przechodzi w trybie `:serial`; niezmiennik KIP-848 przechodzi.
- Pełne CI zielone (macierz 1.17–1.20, dialyzer, credo, chaos, Kafka 4, integracja).
- Brak nowego kodu w `lib` tylko dla testów; brak nowego procesu poza `Registry`.
- Rozmiar: `lib/kafka_ex/client/**` ≤ 4300 linii (dziś 4636); bilans `lib` ujemny. Przekroczenie = stop i pytanie.
- Najwyżej 10 commitów; review Fable po każdym zadaniu i całej gałęzi; benchmark pojedynczego wywołującego bez regresji > 5 % (narzędzie z zadania 1484).

## Proces
Świeża gałąź od `origin/master`; plan zadań z budżetem linii (writing-plans); implementacja przez subagentów; bramki stopu jak w cleanupie (nowa abstrakcja, wzrost `lib`, kod dla testów). RFC 0001 (§4.1–4.2, D3, D4, D7, D8, D9, D11, D24, D26, D27) aktualizowane osobno po zakończeniu kodu.
