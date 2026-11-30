# Handoff: kafka_ex 1.3.0-rc.1 — przepisanie klienta

Lokalny dokument roboczy (nie trafia do gita). Dla następnego agenta, który prowadzi rc.1. Data: 2026-11-25.

## Co czytać, w tej kolejności
1. Pamięć: `START-HERE-v1.3.0-resume.md`, `role-senior-kafka-engineer-v1.3.0.md`, `lessons-v1.3.0-summary.md` (katalog pamięci projektu).
2. `docs/superpowers/rc1-requirements.md` — co wchodzi do rc.1 (jedyne źródło zakresu).
3. `docs/superpowers/rc2-requirements.md` — co jest poza rc.1.
4. `docs/superpowers/specs/2026-11-25-client-rewrite-spec.md` — szczegóły przepisania z odwołaniami do linii kodu.
5. `docs/superpowers/research/2026-11-25-connection-registry.md` — mapa połączeń bez `Registry` z nazwą-atomem.
6. Plan zadań (gdy powstanie) w `docs/superpowers/plans/`.
7. Tracker: projekt `kafkaex-non-blocking-client-rfc-0001-v1-3-0`, notatki decyzji 4645–4670; strony wiedzy 40 (plan vs RFC), 41 (plan vs brod), 42 (plan vs librdkafka).

## Stan
- `origin/master` = `2fa51651` (PR 633, 634, 635, 638 zmergowane). Otwarty tylko PR 592 (RFC, draft — nie ruszać).
- rc.1 = `master` + jeden PR przepisania (notatka 4668). Planowane jedno rc; regresje diagnozujemy przez `request_concurrency: :serial`.
- Główny checkout stoi na starej gałęzi `feat/pr1b-fake-transport`. Pracuj w świeżym worktree od `origin/master`. Około 29 starych worktree w `.claude/worktrees/` — sprzątanie tylko za zgodą właściciela.

## Reguły korzystania z brod, kafka_protocol i librdkafka

### 1. Źródła są przypięte
| Projekt | Commit | Repozytorium |
|---|---|---|
| brod | `d3e467b` | `github.com/kafka4beam/brod` |
| kafka_protocol (kpro) | `f3d2516` | `github.com/kafka4beam/kafka_protocol` |
| librdkafka | `74c5840` | `github.com/confluentinc/librdkafka` |

Pobierz do scratchpadu (`git clone`, potem `git checkout <commit>`). Nie cytuj z pamięci ani z bieżącego `master` tych projektów. Każde twierdzenie o ich zachowaniu ma `plik:linia` na przypiętym commicie. Twierdzenie bez linii nie trafia do specyfikacji, planu ani pytania do właściciela.

### 2. Do czego służą
- Odpowiadają na **jedno konkretne pytanie o zachowanie**: co robi dojrzały klient, gdy broker milknie, lider się przenosi, odpowiedź przychodzi po czasie itd.
- **Nie są wzorcem architektury.** Cel rc.1 to prosty kod. brod blokuje wydawanie połączeń w `gen_server` klienta (`brod_client.erl:130, 229-230, 406-414, 712-835`) — dokładnie to, czego się pozbywamy.
- **Nie uzasadniają wzrostu kodu.** Funkcja, której nie ma w `rc1-requirements.md` (np. kolejka ponowień w wątku brokera librdkafka, idempotentny producent, KIP-368 re-auth), to propozycja usprawnienia: zgłoś ją właścicielowi jako jedną informację i nie implementuj.

### 3. Kto rozstrzyga, gdy się różnią
1. Decyzja właściciela (tracker, `rc1-requirements.md`) wygrywa ze wszystkim.
2. Semantyka protokołu (ponawianie, „zapisane vs niezapisane", backoff, czasy) — librdkafka.
3. Kształt OTP (proces na gniazdo, odczyt z ETS, dane logowania jako funkcja) — brod/kpro.
Rozbieżność, której nie da się rozstrzygnąć tą kolejnością, to pytanie do właściciela — z cytatami z obu stron.

### 4. Budżet researchu
Jedno pytanie, najwyżej około 30 minut. Brak odpowiedzi w tym czasie = pytanie do właściciela, nie kolejny research. Poprzedni agent zboczył z planu (research KIP-392, porównania klientów, issue 445) — to była pomyłka.

### 5. Strony wiedzy 40–42 w trackerze
Mają zweryfikowane cytaty — czytaj je przed własnym researchem. Uwaga: powstały 2026-11-15 dla porzuconego planu (stos PR 3→7, front D11, parkowanie fetcha). **Fakty o brod i librdkafka są aktualne; rekomendacje dotyczące tamtego planu nie.**

### 6. Fakty istotne dla rc.1 (z cytatami)
| Wymaganie rc.1 | Fakt w klientach referencyjnych |
|---|---|
| Pętla w procesie wywołującego | brod: wywołujący sam robi `request_sync` (`brod_utils.erl:324-331, 662-667`); `brod_producer` trzyma pid połączenia (`brod_producer.erl:97, 343-354, 500-531`) |
| Mapa połączeń | brod: `payload_conns` w stanie `brod_client`, wydawane przez `gen_server` call (wyżej); tabela ETS workerów nazwana atomem klienta (`brod_client.erl:438-439, 525-552`) — u nas klienci nie mają nazw, stąd research |
| Fetch per partycja | brod `share_leader_conn = false` (`brod_consumer.erl:144, 334`, od brod 4.2.0); koszt: 2 handshake'i na połączenie, brak zamykania bezczynnych |
| Backoff do deadline | librdkafka: backoff ponowień z jitterem ±20 % (`rdkafka_int.h:1189, 1204`); zapytanie o koordynatora najwyżej 1/s (`rdkafka_coord.c:519`) |
| Czas próby ≤ reszta budżetu | librdkafka `rd_kafka_buf_calc_timeout` = min(socket timeout, pozostały czas) (`rdkafka_buf.c:363`) |
| Zapisane vs niezapisane | librdkafka `RD_KAFKA_OP_F_SENT` dopiero po pełnym zapisie (`rdkafka_broker.c:2985`); ponowienie liczone tylko po wysłaniu (`rdkafka_buf.c:392`) |
| `:serial` | brod nie ma takiego przełącznika; `partition_onwire_limit` domyślnie 1 (`brod_producer.erl:59`) |
| Dane logowania | brod: funkcja zeroargumentowa (`brod_utils.erl:408-411`); u nas zostają w procesie `Client` (`credential_leak_test.exs:141-144`) |
| Brak cykli wywołań | brod issue 662: zakleszczenie przez synchroniczne wywołania w kółko; żadnych `:infinity` |

### 7. Świadome rozbieżności (nie „naprawiać" pod referencję)
- Gniazdo zostaje otwarte po przekroczeniu czasu pojedynczego żądania (librdkafka zamyka przy `socket.max.fails = 1`); trzymamy zarejestrowane identyfikatory korelacji i liveness bound.
- Produce nigdy nie ponawia przekroczenia czasu transportu (librdkafka ponawia `__TIMED_OUT`).
- Odświeżanie metadanych z dowolnego znanego brokera (brod tylko bootstrap, issue 656).
- `:not_controller` i `:parse_error` przechodzą do następnego brokera / są ponawiane (decyzje 3, 5; notatka 4655).

### 8. Błędne twierdzenia, których nie powtarzać
- brod nie ma cache liderów — wysyła blokujące Metadata na każde wyszukanie w `handle_call` (`brod_client.erl:712-719`).
- brod nie cache'uje koordynatorów (`brod_client.erl:723-732`).
- `share_leader_conn` dotyczy tylko `brod_consumer`; `brod_producer` zawsze używa wspólnych `payload_conns` (`brod_producer.erl:529`).
- librdkafka nie odrzuca szybko żądań do niepołączonego brokera — kolejkuje je (`rdkafka_broker.c:1238`).
- Bez idempotencji librdkafka nie ma limitu w locie per partycja (`max.in.flight` 1 000 000 na połączenie); z idempotencją 5.

## Reguły pracy (twarde)
- Nigdy merge do `master`. Push i PR tylko po wyraźnym „tak" w chwili pushu.
- Nie commituj `docs/superpowers/**` ani dokumentów projektowych.
- Po polsku, pełnymi zdaniami, **jedna informacja albo jedna decyzja na wiadomość**. Pytaj tylko o stan kodu, po weryfikacji. Nie zamykaj decyzji za właściciela.
- Mechanizm tłumacz diagramem przepływu danych dla konkretnego przypadku.
- Zadanie > 1 h: najpierw opcje z czasem i rekomendacją.
- Nic w `lib` tylko dla testów. Komentarze tylko jednolinijkowe „dlaczego". Bez form `do:`/`else:` zawiniętych na dwie linie.
- Każdy brief agenta ma budżet linii `lib`/`test` i zakaz osłon „na zapas". Review przez model Fable; najwyżej 2 rundy na fazę, 5 na zadanie.
- Bez limitu linii (właściciel 2026-11-26, notatka 4678): kod czytelny, zorientowany domenowo, bez nowych modułów (poza `ConnectionRegistry`), każda nowa funkcja z uzasadnieniem, istniejące helpery zamiast duplikatów (poprzedni agent pisał backoff od nowa).
- Lokalnie Credo z `--ignore-checks DuplicatedCode`; dialyzerowi lokalnemu (1.19/OTP 28) nie ufamy — sprawdza CI.

## Pomyłki poprzedniego agenta (nie powtarzać)
1. Rozrost kodu: PR 633 6218 linii, 634 5082, 636 2704; `lib/kafka_ex/client/**` 2989 → 5962 linii. Front D11 odtwarzał czekanie, które już robią `ConnectionStateMachine.await` i `MetadataStore.refresh`.
2. Kod w `lib` tylko dla testów (opcje `:connection`, `:store`, `:transport`; publiczne `@doc false`) — usunięte w PR 638.
3. Puste pytania decyzyjne (np. „pid w telemetrii", gdy metadane nie mają pidu).
4. Zamykanie decyzji za właściciela; „ustalenia" w specyfikacji, które były propozycjami agenta.
5. Pętle review dokładające osłony (83 rozstrzygnięcia w PR 6); błędna diagnoza regresji chaos.
6. Zbaczanie z planu na research.
7. Moje (2026-11-25): przepisanie „backoff do deadline" ze starej specyfikacji bez decyzji właściciela; pytanie o `Registry` bez uwzględnienia klientów bez nazw i danych logowania w `Client`. Oba poprawione (4667, 4669).

## Otwarte przed implementacją
Lista w `rc1-requirements.md`, sekcja „Otwarte pytania". Zadawać po jednym.
