# kafka_ex 1.3.0-rc.2 — wymagania (kandydaci)

Lokalny dokument roboczy (nie trafia do gita). Zakres rc.1: `rc1-requirements.md`.

**Stan decyzji:** plan inicjatywy zakłada jedno rc (`1.3.0-rc.1`), a regresje z rc.1 diagnozujemy przez `request_concurrency: :serial` (decyzja z 2026-11-16, pamięć `kafka-ex-rfc0001-v1.3.0-initiative-plan`). rc.2 powstaje tylko wtedy, gdy obserwacja rc.1 albo decyzja właściciela tego wymaga. Każda pozycja niżej to **kandydat do decyzji właściciela**, nie zobowiązanie.

## A. Wyzwalacz: wyniki obserwacji rc.1 (tracker 1501)
- Poprawki regresji znalezionych w aplikacji względem 1.2.0. Zakres nieznany do czasu obserwacji. Źródło metryk i aplikacja nadal nieustalone.

## B. Odłożone z rc.1 (pytania otwarte, jeśli nie rozstrzygnięte przed implementacją)
(brak — pytania 2 i 3 rozstrzygnięte w rc.1, notatki 4672, 4673)
## C. Dokumentacja i porządki release'u (tracker 1499, może też wejść do rc.1)
3. Aktualizacja RFC 0001 do stanu kodu (§4.1–4.2, D3, D4, D7, D8, D9, D11, D24, D26, D27).
4. `mix.exs @version 1.2.0` vs UPGRADING 1.3.0 — podbicie wersji.
5. Martwy warunek `Version.match? >= 1.7.0` w `gen_consumer_supervisor.ex:76`.
6. Testy chaos z pustym `assert result`.

## D. Kandydaci do oceny (bez decyzji)
7. Benchmark kopii `PartitionInfo` z tabeli metadanych.
8. Niezacommitowane testy D11 z gałęzi `backup/d11-uncommitted-entry-tests-2026-11-22` — co z nich jeszcze ma wartość po przepisaniu.
9. Limit liczby połączeń fetch per partycja (jeśli obserwacja rc.1 pokaże za dużo gniazd lub handshake'ów u konsumentów wielu partycji).
11. Z przeglądów Fable PR przepisania (2026-11-26/27), odłożone świadomie:
    - ścieżka jednego brokera przez wspólny spacer (`client.ex` send_to/rebuild vs `round.ex`), ok. −100…−120 linii; zmienia `wait?` i mapowanie błędów;
    - `Round.carrying/2` przenieść do `ConnectionStateMachine` (właściciel typu `dispatch`);
    - margines 0,5 s ponad deadline przy ostatniej próbie (`@deadline_margin`);
    - `ConnectionRegistry`: `:ets.match_delete` skanuje tabelę przy każdym `:DOWN` (O(N) per połączenie; przy tysiącach połączeń fetch); brak klauzuli `{:error, _}` w `start/2`;
    - wyścig: bezczynne połączenie fetch zamyka się między `await` a `write` → `:closed` zużywa próbę (przezbroić timer idle w `await`);
    - niezmiennik KIP-848 dla klienta na innym węźle: `Process.alive?` widzi proces `:erpc`, nie pierwotnego wywołującego;
    - `ensure_store` w `Client` z `Supervisor.which_children` bez limitu (klient stoi przy restarcie dzieci);
    - `topic_metadata` przy sklepie padającym w trakcie żądania odpowiada `:timeout` od razu, nie czeka do deadline;
    - po nieudanej próbie restart sklepu daje `:no_broker` w pozostałych próbach (kompromis chroniący join przed przebudową);
    - drobne nieaktualne zdania z master: `usage-rules.md:357` (domyślny `sync_timeout`), `bench/README.md:62`, README `sleep_for_reconnect`.
10. Przegląd i ujednolicenie predykatów ponawiania z `lib/kafka_ex/support/retry.ex` (np. jedna klasyfikacja w stylu librdkafka); ryzyko cichych zmian commit/heartbeat grup konsumentów (właściciel 2026-11-25, notatka 4675).

## Poza 1.3.x
- Deprecjacja `ClusterMetadata` — dopiero 1.4.0 (decyzja właściciela; 1.3.x bez zmian).

## Tracker (nie ruszać bez właściciela)
Zadania 1497 („PR 6") i 1498 („PR 7") opisują porzucony podział; 1491–1494 w review mimo merge'a lub zamknięcia. Ich stan trzeba uzgodnić z jednym PR przepisania przed rc.1.
