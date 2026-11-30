# kafka_ex 1.3.0-rc.1 — wymagania

Lokalny dokument roboczy (nie trafia do gita). Źródła: decyzje właściciela w trackerze (projekt `kafkaex-non-blocking-client-rfc-0001-v1-3-0`, notatki 4645–4679), RFC 0001. Stan bazowy: `master` `2fa51651`.

## Cel rc.1

Wolny lub niemy broker nie blokuje żądań do innych brokerów ani do innych partycji (cel 1 RFC). Istniejący kod użytkowników działa bez zmian, poza zadeklarowanymi zmianami niżej. rc.1 wychodzi dopiero po zmergowaniu PR przepisania (notatka 4664).

## Już na `master` (wchodzi do rc.1 bez dalszej pracy)

| PR | Co |
|---|---|
| 633 `3bb19671` | `ConnectionStateMachine` — proces na połączenie (broker × rola), SASL, ApiVersions per połączenie, liveness, reconnect backoff |
| 634 `875a4f47` | `MetadataStore` (gen_statem) + `MetadataTable` (ETS) + `Round`; stan `:degraded`; nieznany temat = błąd; nieudane odświeżenie = `{:error, :timeout}` |
| 635 `7fc04234` | budżet czasu wywołania przekazywany do klienta |
| 638 `2fa51651` | cleanup: `request_spec/1`, `RequestBuilder.build/3`; usunięte `Network.Behaviour`, `Network.Transport`, opcje `:transport`/`:connection`/`:store`, `RequestContext`; `:parse_error` w spacerze `:first_available` → następny broker, wynik końcowy `:broker_failed`; udokumentowane `:connection` i `:metadata_store` |

## Do zrobienia w rc.1: jeden PR przepisania (notatka 4668)

### Model
1. **Pętla żądania w module `KafkaEx.Client`, wykonywana w procesie wywołującego** (4662). Wejście: `KafkaEx.Client.request(client, message, timeout)`; `KafkaEx.API` i `send_request/4` przechodzą przez nią. Brak `GenServer.call` do klienta na czas I/O.
2. **Kontekst klienta przez jedno wywołanie procesu `Client` bez I/O** na żądanie (4667): tabela metadanych sklepu (odświeżana po restarcie sklepu), mapa połączeń, licznik korelacji, podpowiedzi replik.
3. **Mapa połączeń = proces `ConnectionRegistry` per klient** (4671): pierwsze dziecko `Client.Supervisor` (`:rest_for_one`); nienazwana tabela ETS `:protected` (pisze tylko rejestr, tid w kontekście żądania); brak wpisu → `{:connect, key}` do rejestru, który startuje, monitoruje i wpisuje połączenie; `:DOWN` → usunięcie wiersza; stop z bezczynności: wyrejestrowanie → `{:error, :not_connected}` dla skrzynki → koniec. Znika `state.conns` w `Client`.
4. **Dane logowania**: `Client` przekazuje funkcję `secrets` rejestrowi (jak dziś połączeniom); brakujące połączenie uruchamia `ConnectionRegistry` (4671, zmienia 4667).
5. **Klient na innym węźle**: jedno `:erpc.call`; przekroczenie czasu → `{:error, :timeout}` (4665).

### Zachowanie
6. **Fetch per partycja**: połączenie `{host, port, {:fetch, temat, partycja}}` (4670); długi fetch partycji A nie opóźnia fetchu partycji B.
7. **Ponawianie wg liczby prób z backoffem** (4679, zastępuje 4669): błędy ponawialne wg `retryable?` z `request_spec`; najwyżej `@retry_count` prób (dziś 3), między nimi `Retry.backoff_delay_jittered/3` (rosnący czas z jitterem). Po wyczerpaniu prób ostatni błąd, jak dziś. Bez zmian: błędy niepowtarzalne, send-once, JoinGroup/SyncGroup jedna próba.
8. **Gdy deadline przerwie wcześniej: `{:error, :timeout}`**, nigdy `exit` (4665).
9. **Brak trasy (brak tabeli metadanych) = czekanie do deadline**, także `cluster_metadata`; usunięty tryb zdegradowany klienta (`store: nil`, `last_view`) (decyzje 2 i 8).
10. **`request_concurrency: :serial`** (4646): opcja startu klienta, domyślnie `:multiplexed`; w `:serial` `Client` wydaje jedno pozwolenie naraz (FIFO), monitoruje posiadacza.
11. **Bez bramki produce per partycja** (4647).
12. **Niezmiennik zamknięcia KIP-848**: połączenie nie zapisuje żądania martwego wywołującego (`ordering_pin_test.exs:73-118`).
13. **Jeden spacer po brokerach** dla `Client` i `Round` (4654, 4682): bez funkcji zwrotnych, czwarty `kind` w `Round`; zmiana zadeklarowana 11.
14. **`metadata` i `api_versions` wspólnym spacerem `:any`** od losowego brokera (decyzja 3).
15. **`:not_controller`**: odśwież metadane i ponów (decyzja 5); te same `@retry_count` prób z backoffem, potem `{:error, :not_controller}` (4672, 4679).

### Usunięcia
16. Parkowanie fetcha; podwójny budżet (`admit`, `deadline`, `caller_budget`, `throw`); `RequestBudget.deadline_budget/1`, `put_call_budget/2`; `state.conns` w obecnej postaci; obsługa bezpośrednich `GenServer.call(client, {op, …})` (decyzja 1) z `message_shape_pin_test.exs`.

### Świadomie bez zmian
17. **Klasyfikacja błędów jak dziś** (predykaty per żądanie w `request_spec`, `retry.ex`), plus `:not_controller` (4672) i kasowanie podpowiedzi repliki (4673); ujednolicenie predykatów → rc.2 (4675).
18. Klucze `:connection` i `:metadata_store` (udokumentowane) działają jak dziś (4659).

## Zadeklarowane zmiany (CHANGELOG + UPGRADING)
1. Kolejność tylko w obrębie jednego wywołującego; globalna kolejność przez `:serial`.
2. Po przekroczeniu czasu `{:error, :timeout}` zamiast `exit`.
3. Bezpośrednie `GenServer.call(client, {op, …})` oraz `GenServer.call(client, :update_metadata)` nieobsługiwane; zamiennik `:update_metadata` to `API.metadata/2` (4681).
4. Między próbami ponowienia jest backoff z jitterem (dziś próby szły natychmiast); liczba prób bez zmian (4679).
5. Fetch ma połączenie na partycję (więcej gniazd i handshake'ów).
6. `metadata/2,3` i `api_versions/2` próbują kolejnego brokera; `:not_controller` ponawiany.
7. Logi żądań mają pid wywołującego (4666).
8. `create_topics`, `delete_topics`: `:not_controller` do końca budżetu → `{:error, :not_controller}` zamiast `{:ok, struct}` z błędem per temat (4672).
9. Fetch z preferowanej repliki: po jej błędzie lider odpowiada w tym samym wywołaniu zamiast `{:error, %{error: :closed}}` (4673).
11. Wspólny spacer po brokerach (`Client` + `Round`): `find_coordinator`, `metadata`, `api_versions` przy niedostępnym brokerze czekają na połączenie do `connect_timeout`, zamiast od razu pomijać niepołączonego (4682).
10. `cluster_metadata/1` bez tabeli metadanych do deadline → `{:error, :timeout}` zamiast `{:ok, last_view}`; nowy `@spec`; `list_groups/2` przekazuje błąd dalej (4680).

## Kryteria odbioru
- `ordering_pin_test.exs`: „Goal 1" zielony; grupa `serial_mode: true` (`ordering_pin_test.exs:35-38`) zielona w `:serial`; niezmiennik KIP-848 zielony. `:serial` = tylko „jedno żądanie naraz” (4676); pozostałe `today_only` (`retired_by: 1497`) usunięte albo przeniesione do `invariant`, każde z uzasadnieniem.
- Nowy test: długi fetch partycji A nie opóźnia fetchu partycji B (ten sam broker).
- Pełne CI zielone (macierz 1.17–1.20, dialyzer, credo, chaos, Kafka 4, integracja).
- Benchmark `bench/`: pojedynczy wywołujący bez regresji > 5 %.
- Brak kodu w `lib` tylko dla testów; jedyny nowy proces to ewentualny rejestr połączeń.
- Bez limitu linii (4678). Kod czytelny i zorientowany domenowo; żadnych nowych modułów poza `ConnectionRegistry`; każda nowa funkcja z uzasadnieniem; istniejące helpery zamiast duplikatów (np. `Retry.backoff_delay_jittered/3`, nie nowy backoff); ≤ 10 commitów.

## Otwarte pytania (przed startem implementacji)
1. ~~Mechanizm mapy połączeń~~ — rozstrzygnięte 2026-11-25: `ConnectionRegistry` per klient (4671).
2. ~~`:not_controller` po wyczerpaniu budżetu~~ — rozstrzygnięte 2026-11-25: `{:error, :not_controller}` (4672).
3. ~~Replika KIP-392 po błędzie~~ — rozstrzygnięte 2026-11-25: lider w tym samym wywołaniu; `follower_fetch_pin_test.exs:61` włączony, dwa `today_only` z `preferred_replica_fetch_test.exs:38-60` usunięte (4673).
4. ~~Punkt 17~~ — rozstrzygnięte 2026-11-25: klasyfikacja bez zmian w rc.1, ujednolicenie w rc.2 (4675, koryguje 4674).

## Po rc.1 (z trackera)
Wydanie `1.3.0-rc.1` (właściciel), obserwacja w aplikacji względem 1.2.0, potem `1.3.0`. Zakres rc.2 — `rc2-requirements.md`.
