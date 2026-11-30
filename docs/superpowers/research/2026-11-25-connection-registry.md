# Rejestr połączeń bez nazwanego `Registry` — research 2026-11-25

## Problem
Pętla żądania działa w procesie wywołującego, więc to on musi znaleźć pid `ConnectionStateMachine`
dla klucza `{host, port, role}` (setki wpisów przy `{:fetch, topic, partition}`). RFC 0001 zakładało
`Registry` per klient, ale `Registry` wymaga atomu jako nazwy, a większość klientów jest nienazwana.
Szukamy mechanizmu, który zachowuje pięć bonusów `Registry` bez atomu per start klienta.

## Porównanie
Bonusy: 1 = lookup bez wiadomości, 2 = automatyczne usuwanie martwego wpisu, 3 = stop bez wyścigu,
4 = start bez wyścigu, 5 = izolacja per klient (D2).

| Kandydat | 1 | 2 | 3 | 4 | 5 | Uwagi |
|---|---|---|---|---|---|---|
| a) nienazwana tabela ETS klienta | tak | częściowo: 1 monitor + 1 linia `match_delete` w Kliencie, bez mapy ref→klucz | tak, identycznie jak `Registry` (E5) | tak: start i tak serializuje Klient, `insert_new` jako bezpiecznik | tak | zero atomów, zero nowych procesów |
| b) `Registry` per klient | tak | tak, ale asynchronicznie (E3) | tak | tak | tak | **niewykonalne**: nazwa musi być atomem, lookup po pidzie nie działa (E1); 4,8 atomu na start (E2) |
| c) jedno `Registry` na węzeł | tak | tak, asynchronicznie | tak | tak (`:via`) | **nie** | awaria rejestru osieroca połączenia wszystkich klientów (E4) |
| d) `:pg` ze scope per klient | tak | tak | nie | nie (grupy, brak unikalności) | tak | scope też musi być atomem (E1) |

`:global`, `:persistent_term` i zwracanie mapy pidów w kontekście odpadają: pierwsze to wiadomości i
współdzielenie, drugie kopiuje setki wpisów przy każdym żądaniu.

## Dowody (Elixir 1.19.5 / OTP 28; `mix.exs` wymaga `~> 1.17`)
Skrypty: `/private/tmp/claude-502/-Users-piotr-r-Desktop-Projects-kafka-ex/0d4aa142-4ae8-4eed-9947-ec50c85d825d/scratchpad/regexp/e1.exs`,
`e2.exs`, `e3.exs` w tym samym katalogu; uruchamiane przez `elixir eN.exs`.

**E1 — nazwy (`e1.exs`).**
```
Registry.start_link(name: self())              => ArgumentError "expected :name to be an atom, got: #PID<0.94.0>"
Registry.start_link(name: {:via, :global, :x}) => ArgumentError "expected :name to be an atom, got: {:via, :global, :x}"
Registry.start_link(keys: :unique)             => ArgumentError "expected :name option to be present"
Registry.lookup(registry_pid, :k)              => FunctionClauseError (no function clause matching in Registry.lookup/2)
:pg.start_link(self()) / :pg.start_link({:scope, 1}) => FunctionClauseError
```
**E2 — wyciek atomów.** 100 startów `Registry` z unikalną nazwą: `atoms leaked by 100 registry starts: 480`.

**E3 — „automatyczne usuwanie" w `Registry` nie jest natychmiastowe.** Proces zabity, wywołujący
odebrał już jego `:DOWN`, dopiero potem `Registry.lookup/2`:
`lookups returning a pid AFTER caller already saw its :DOWN: 1422/2000`. `lookup/2` nie sprawdza
żywotności; robi to tylko `whereis_name/2` (`registry.ex:263`, `Process.alive?`). Wywołujący musi
więc obsłużyć martwy pid przy każdym mechanizmie.

**E4 — jedno `Registry` na węzeł (`e3.exs`).** Domyślnie 1 partycja; lookup to odczyt ETS, więc
liczba partycji wpływa tylko na rejestrację. Po śmierci klienta jego połączenia giną, wpisy znikają
(`entries: 1 -> 0`). Po zabiciu procesu partycji rejestru:
```
trapping conn got EXIT :killed from registry partition, still running
after registry partition kill: conn alive=true, registry restarted=true, entries=0
```
Połączenie łapie exity i ignoruje obcy `{:EXIT, …}` (`connection_state_machine.ex:201`), więc żyje
dalej z otwartym socketem, ale bez wpisu; następny lookup chybia i powstaje drugie połączenie pod
tym samym kluczem. Dotyczy naraz wszystkich klientów w węźle — to jest konkretna cena złamania D2.

**E5 — wyścig przy stopie (`e2.exs`).** 8 wywołujących przez 3 s robi `lookup → :gen_statem.call`,
połączenie zatrzymuje się z bezczynności co 1–3 ms, start serializuje jeden proces (jak Klient).
```
ETS      plain stop (no delete)        : ok 1947586, exit :noproc 31741, exit :normal 1958
ETS      delete-first + drain marker   : ok 2126522, {:error, :not_connected} 3473, exit :noproc 32, exit :normal 12
Registry plain stop (auto-monitor only): ok 2012756, exit :noproc 15366, exit :normal 1762
Registry unregister-first + drain      : ok 1955944, {:error, :not_connected} 5714, exit :noproc 29, exit :normal 10
```
„Najpierw wyrejestruj, potem odpowiedz" zmniejsza liczbę trafień w zatrzymujące się połączenie
około 800 razy i działa tak samo na ETS jak na `Registry`. Nie daje zera w żadnym wariancie:
wywołujący, który odczytał pid przed usunięciem, a wysłał po znaczniku, dostaje `:noproc`/`:normal`.
Tej luki nie zamyka żaden rejestr; zamyka ją ponowienie po stronie wywołującego.

**E6 — ETS (`e1.exs`, `e2.exs`).** Tid nienazwanej tabeli jest referencją (0 atomów).
`50 concurrent insert_new: %{false: 49, true: 1}`. `:ets.delete_object(tab, {key, self()})` nie
usuwa wpisu następcy (`delete_object with a foreign pid leaves the entry: true`). Lookup
0,18 µs; `match_delete` po pidzie na 500 wierszach 24 µs. Po śmierci właściciela tabeli lookup rzuca
`ArgumentError` — dokładnie jak `Registry.lookup/2` na martwym rejestrze (`unknown registry`).

## brod / kafka_protocol
`kafka_protocol` nie ma rejestru: połączenie to goły pid trzymany przez właściciela. `brod_client`
trzyma `payload_conns` w swoim stanie i wydaje pid przez `gen_server:call`
(`get_leader_connection`, `brod_client.erl:406-414`, który potrafi przy tym zrobić I/O:
`kpro:discover_partition_leader`, 712-719). Producent płaci to wywołanie raz: cache'uje pid,
monitoruje go i pyta ponownie dopiero po `'DOWN'` (`brod_producer.erl:343-354, 500-531`). W kafka_ex
wywołujący to krótkotrwałe procesy użytkownika bez stanu między żądaniami, więc cache brod-a
zastępuje tabela; reszta wzorca (mapa u klienta, monitor, ponowne pytanie po śmierci) zostaje.

## Rekomendacja: kandydat (a)
Nienazwana tabela ETS per klient. Zachowuje bonusy 1, 3, 4, 5 w całości i bonus 2 w wersji
„jeden monitor i jedna linia", bez konfliktu z D2 i bez atomów.

- **Tabela:** Klient tworzy w `init` `:ets.new(:conns, [:set, :public, read_concurrency: true])`.
  Musi być `:public`, bo połączenie samo usuwa swój wpis. Tid trafia do kontekstu żądania.
  Wiersz: `{{host, port, role}, pid}`.
- **Insert:** połączenie w `init/1` robi `true = :ets.insert_new(conns, {key, self()})`, więc wpis
  istnieje, zanim `start_child` zwróci pid. Tid dochodzi w `args` obok `secrets`.
- **Lookup:** wywołujący `:ets.lookup(conns, key)`; trafienie → `:gen_statem.call` wprost do pidu.
- **Start (bonus 4):** chybienie → `GenServer.call(client, {:connect, key})`. Klient sprawdza
  tabelę; trafienie liczy się tylko przy `Process.alive?(pid)` (ta sama reguła co
  `Registry.whereis_name/2`), inaczej `start_child` + `Process.monitor(pid)`. Dwóch wywołujących
  dostaje ten sam pid, bo Klient obsługuje ich po kolei; wywołanie nie robi I/O (`init/1`
  połączenia nie otwiera socketu, stan startowy to `:disconnected`).
- **Stop (bonus 3):** w obu ścieżkach własnego stopu — timeout `:idle`
  (`connection_state_machine.ex:181`) i `stopped/2` (652) — połączenie najpierw robi
  `:ets.delete_object(conns, {key, self()})`, potem `send(self(), :drained)`, odpowiada
  `{:error, :not_connected}` na wszystko, co przyjdzie przed znacznikiem, i kończy się na znaczniku.
  Dziś ścieżka `:idle` kończy proces od razu, bez odpowiadania skrzynce.
- **Awaria (bonus 2):** Klient w `:DOWN` robi `:ets.match_delete(conns, {:_, pid})`. Znika mapa
  `state.conns`, `forget_connection/3` i wszystkie `demonitor`.
- **Wywołujący zawsze** traktuje `exit :noproc | :normal` oraz `ArgumentError` z lookupu jako
  „połączenia nie ma" i idzie ścieżką startu. To dzisiejsze `:gone` z `call_connection`
  (`client.ex:1592-1597`) przeniesione do pętli wywołującego. Ponowienie jest bezpieczne, bo
  zatrzymujące się połączenie nie zapisało tego żądania na socket.
- **Pułapka:** gdy Klient padnie, tabela znika, a `delete_object` w połączeniu rzuci `ArgumentError`.
  Połączenie i tak się wtedy kończy (monitor `owner_ref`), ale usuwanie musi to znieść po cichu.
- **`:metadata`:** zostaje w `MetadataStore` (`metadata_store.ex:661`), poza tabelą — nikt poza
  store nie szuka tych połączeń.
- **Fetch per partycja:** setki wierszy nic nie kosztują (E6); idle-close to zwykła ścieżka stopu
  powyżej, a ponowny fetch po zamknięciu to jedno wywołanie `{:connect, key}`.
- **Rozmiar:** około +20 / −30 linii w `lib`. Trzy odczyty `state.conns` przechodzą na tabelę:
  `client.ex:455` (`stop_unadvertised` → `:ets.tab2list`), `1379` i `1505` (`:ets.member`).

## Decyzje dla właściciela
1. Chybienie i `:gone` wymagają drugiego wywołania Klienta (`{:connect, key}`), bo tylko on ma poświadczenia — wyjątek od „jedno wywołanie, potem same odczyty tabeli".
2. RFC §4.3, tabela cyklu życia i D24 tracą dziecko `Registry` oraz zdanie „no hand-rolled table"; w zamian jest tabela ETS i jedna linia sprzątania w `:DOWN`.
3. Sformułowanie RFC „race-free stop" jest zbyt mocne dla każdego mechanizmu (E5): zostaje „rzadki wyścig zamykany ponowieniem u wywołującego".
4. Ścieżka `:idle` w `ConnectionStateMachine` zmienia zachowanie: odpowiada oczekującym zamiast kończyć proces natychmiast.
5. Czy tabela ma być `:public` (połączenie usuwa wpis samo, bonus 3) — alternatywa `:protected` wymagałaby wiadomości do Klienta przed stopem i traci bonus 3.
