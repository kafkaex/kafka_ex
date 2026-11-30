# kafka_ex 1.3.0-rc.3 — usprawnienia

Lokalny dokument roboczy (nie trafia do gita). Zakres rc.1: `rc1-requirements.md`, kandydaci rc.2: `rc2-requirements.md`.

**Decyzja właściciela (2026-11-28):** „Nie chcę wypuszczać wersji v1.3.0 w ten sposób." Usprawnienia notujemy tutaj; każda pozycja wymaga decyzji właściciela przed implementacją.

## 1. Jeden klient na członka grupy konsumentów (kandydat 2 z raportu architektury)

**Stan dziś (master, tak samo w 1.2.0).** Oba managery (`Manager`, `ConsumerProtocolManager`) usuwają `:client` z opcji konsumenta (`manager.ex` lista `Keyword.drop` w `init/1`, `consumer_protocol_manager.ex` `@manager_keys`), więc każdy `GenConsumer` startuje własnego klienta (`gen_consumer.ex` `resolve_client/3`). Członek z P partycjami ma P + 1 klientów: P dodatkowych odświeżań metadanych co 30 s, ok. 2P dodatkowych połączeń (metadata + koordynator), a każdy nowy konsument przy rebalance czeka na połączenie i handshake TLS/SASL w `GenConsumer.init`.

**Próba (2026-11-28), wycofana z rc.1.** Commit `c6c400b0` „perf(consumer): a group member's consumers share its client", zachowany na lokalnej gałęzi `backup/shared-group-client`. Plan: `plans/2026-11-28-shared-group-client.md`. Managery wkładały swojego klienta do `consumer_opts`; `GenConsumer` już to obsługuje (`owns_client: false`).

**Dlaczego wycofana (przegląd Fable, fakty sprawdzone w kodzie).**
- Każdy `GenConsumer` sam, synchronicznie wysyła OffsetCommit swojej partycji (`commit_with_retry` w `gen_consumer.ex`): co `commit_threshold` (100) wiadomości lub `commit_interval` (5 s), a przy `:sync_commit` po każdej paczce.
- Na wspólnym kliencie wszystkie te commity i heartbeat managera idą jednym połączeniem `:coordinator`. Broker obsługuje żądania z jednego połączenia po kolei, więc czekają w jednej kolejce (wcześniej P połączeń równolegle).
- Heartbeat klasycznego protokołu czeka najwyżej `heartbeat_interval` (3 s, `heartbeat.ex` `network_timeout: heartbeat_interval`); każdy błąd, także `:timeout`, kończy go `{:shutdown, {:error, reason}}` i manager robi rebalance. Szacunek (niezmierzony): 100 aktywnych partycji × 30 ms na commit ≈ 3 s → niepotrzebny rebalance.
- Jedna spóźniona odpowiedź zamyka całe połączenie koordynatora (liveness), co daje `:timeout` wszystkim commitom w locie.
- Brod (3.16.5) tego nie ma: `brod_group_coordinator` zbiera potwierdzone offsety wszystkich partycji (`acked_offsets`, `merge_acked_offsets/2`) i wysyła jeden OffsetCommit na członka co `offset_commit_interval_seconds` (5 s, `do_commit_offsets/1`). Połączenie koordynatora jest osobne na członka.

**Warunek powrotu (do decyzji właściciela).** Wspólny klient wymaga, żeby commity partycji nie stały w kolejce przed heartbeatem. Możliwe kierunki, bez rozstrzygnięcia:
- commity zbierane przez członka i wysyłane jednym OffsetCommit (jak brod i klient Java); zmienia znaczenie `:sync_commit` (dziś „commit teraz, synchronicznie");
- heartbeat na osobnym połączeniu niż commity;
- limit czasu heartbeatu niezależny od `heartbeat_interval`.

**Przed powrotem do kodu.** Pomiar na Dockerze: jeden członek z co najmniej 50 partycjami pod stałym ruchem, czas commitu i liczba rebalance'ów przed zmianą i po niej.

**Uwagi z przeglądu do wzięcia przy powrocie.**
- Test kolejności w `manager_shared_client_test.exs` ma sprawdzać, że konsument kończy pracę przed `LeaveGroup`, a nie tylko przed zamknięciem klienta.
- Konsument zabity w trakcie długiego fetcha (shutdown 5 s < `max_wait_time` 10 s) zostawia żądanie w locie na połączeniu, które przy wspólnym kliencie przeżywa; następca czeka do ok. 5 s.
- Śmierć wspólnego klienta: P konsumentów pada i restartuje się na martwym pidzie, zanim grupa się zamknie (stan końcowy jak dziś, więcej logów).
- Komentarz `manager.ex` o wstrzykiwanym `:client` („test-only… inert in prod") — wstrzyknięty klient trafiałby też do konsumentów.

**Co z próby zostaje w rc.1.** Kolejność zamykania w klasycznym `Manager.terminate/2` (konsumenci przed `LeaveGroup` i zamknięciem klienta) jako osobna poprawka na `fix/pre-rc1` — nie zależy od wspólnego klienta.

## 2. Opcja `:client` w managerach grup — kod tylko dla testów w `lib`

**Stan dziś.** `Manager.init/1` (`manager.ex`, komentarz „test-only dependency injection") i `ConsumerProtocolManager.start_client/3` („A pre-supplied `:client` (tests)") przyjmują gotowego klienta zamiast go startować. W produkcji nikt tego nie ustawia; korzysta z tego ok. 10 plików testów managerów (`MockClient`, `ScriptedClient`). Narusza regułę właściciela „w lib tylko to, czego używa produkcja".

**Kierunek.** Usunąć opcję z obu managerów; testy podmieniają `KafkaEx.Client.start_link/2` przez Mimic (jak już `KafkaEx.Client.request/3`).

**Decyzja właściciela (2026-11-28).** Przed rc.1 tylko `commit_for_test/2` i `drain_for_test/1` (kandydat 4, opcja 1); `:client` tutaj, bo przepina ok. 10 plików testów managerów tuż przed rc.1.

## 3. Jedna decyzja „błąd → akcja" zamiast pięciu miejsc (kandydat 7 z raportu architektury)

**Stan dziś.** Co się dzieje po błędzie odpowiedzi (ponowienie, send-once, odświeżenie metadanych, koordynator, porażka) wynika z pięciu źródeł składanych w kolejności z `client.ex` (`attempted/6` → `handle_request_error/6`): `retryable?` w specyfikacji żądania, `send_once?` + dwie zaszyte gałęzie, `ClusterMetadata.error_actions`, listy atomów w `Heartbeat` / `Manager` / `ConsumerProtocolManager`, osobne `Retry.with_retry` w `GenConsumer` i `Stream`. `retry.ex` ma ok. 23 predykaty.

**Fakty sprawdzone 2026-11-28.**
- Commit ponawiany na dwóch poziomach: klient do 3 prób (`spec_for({:offset_commit, ...})`, `Retry.commit_retryable?/1`), a `GenConsumer.commit_with_retry/1` dookoła 3 próby z tym samym predykatem → jeden commit do 9 wysłań. Offset fetch analogicznie do 6×3.
- Odświeżenie metadanych zagnieżdżone w ponowieniu: commit z `:unknown_topic_or_partition` kończy się bez refreshu.
- Martwe: `Retry.consumer_group_retryable?/1` (brak wywołań), `Retry.consumer_group_heartbeat_terminal_error?/1` (tylko w dokumentacji `api.ex` i `retry.ex` — usunięcie trzeba opisać). Duplikat: `fetch_retryable?/1` = `data_plane_retryable?/1`.
- Managery grup powtarzają listy atomów z `Retry`.

**Kierunek (z raportu, bez decyzji).**
1. Najpierw test tablicowy przypinający dzisiejszą macierz (żądanie, błąd) → wynik przez fake transport (ok. 80 linii).
2. Bez zmiany zachowania: jeden prywatny klasyfikator `:rejoin | :retry | :terminal` w CPM, jedna wspólna lista błędów członkostwa dla heartbeat/sync, usunięcie martwych/zdublowanych predykatów.
3. Jedna funkcja w `Retry`: rodzaj żądania × błąd → retry / send-once / refresh / coordinator / fail; Client wykonuje, managery pytają tę samą funkcję. Przewidywalna liczba wysłań commitu (koniec 9 wysłań). Ok. −60…−100 linii.
4. Przeniesienie `error_actions` z `ClusterMetadata` dopiero po 1.3.x (deprecjacja `ClusterMetadata` w 1.4.0).

**Decyzje właściciela.** 2026-11-25: klasyfikacja bez zmian w rc.1, ujednolicenie później (ryzyko cichych zmian commit/heartbeat; notatka 4675, `rc2-requirements.md` pozycja 10). 2026-11-28: przed rc.1 nic, całość tutaj.

## 4. Commity w managerze grupy zamiast w każdym konsumencie (kandydat 11, opcja C)

**Stan dziś.** Każdy `GenConsumer` sam wysyła OffsetCommit swojej partycji (`commit_with_retry`). Członek z P partycjami wysyła do P commitów na interwał do koordynatora; obsługa `:stale_member_epoch` / fencingu jest rozproszona po konsumentach.

**Jak robią inni (źródła sprawdzone 2026-11-29).** librdkafka (`rdkafka_cgrp.c`, `rd_kafka_cgrp_offsets_commit` z `rkcg_generation_id`), Java (`CommitRequestManager` / `ConsumerCoordinator`), franz-go (`groupConsumer.commit`) i brod (`brod_group_coordinator`, `acked_offsets` + `do_commit_offsets/1`) commitują z jednego miejsca na członka, jednym OffsetCommit, z bieżącą generacją/epoką.

**Kierunek.** `GenConsumer` w grupie zgłasza ack do managera; manager zbiera offsety i wysyła jeden OffsetCommit z bieżącą generacją/epoką, commituje przed potwierdzeniem revoke. Domyka też pozycję 3 (jedno miejsce decyzji o błędach commitu) i jest warunkiem powrotu pozycji 1 (wspólny klient).

**Koszt i ryzyko.** 1–2 dni z przeglądem. `{:sync_commit, state}` musiałby czekać na wynik commitu w managerze; samodzielny `GenConsumer` dalej commituje sam (dwie ścieżki). Przed zmianą pomiar: członek z ≥ 50 partycjami, liczba żądań OffsetCommit i czas commitu.

**Decyzja właściciela (2026-11-29).** Przed 1.3.0 tylko opcja B (wspólna epoka w `:atomics`, commity zostają w konsumentach); C jako kierunek po 1.3.0.
