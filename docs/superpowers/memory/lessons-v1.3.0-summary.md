---
name: lessons-v1-3-0-summary
description: "Podsumowanie wszystkich lekcji z pracy nad kafka_ex v1.3.0 (rc1, PR 633–636), spisane 2026-11-24 na prośbę właściciela — czytać przed każdym projektem i każdym briefem agenta"
metadata:
  node_type: memory
  type: feedback
  originSessionId: 3a93cd56-00af-435e-b5d8-86a1f0e8ec89
  modified: 2026-11-24T12:29:30.430Z
---

Spisane 2026-11-24 po werdykcie właściciela: „Twoja strategia rozrosła kod bez większej potrzeby, dodała masę linii i utrudniła maintenance”. Szczegóły w [[feedback-simplicity-over-layers]], [[feedback-size-budget-for-agents]], [[feedback-no-keyword-if-else]], [[prefers-self-documenting-code]].

## 1. Projekt: prostota przed warstwami (najważniejsze)
- **Najpierw sprawdź, co już istnieje.** Front z RFC (D11: jeden proces, jawna maszyna stanów) odtwarzał czekanie i budzenie, które robiły już `ConnectionStateMachine.await` i `MetadataStore.refresh`. Przed każdym nowym modułem, procesem lub protokołem: czy istniejące wywołanie blokujące albo proces już to robi?
- **Kod sekwencyjny zamiast maszyny stanów.** Pola typu `phase`, `seq`, `token`, `epoch`, „odrzuć spóźnioną odpowiedź” to sygnał, że ręcznie odtwarzam to, co w Elixirze daje proces z `receive ... after`.
- **RFC to nie świętość.** Zaakceptowana decyzja może być błędna. Gdy implementacja puchnie, wracam do decyzji z RFC, zamiast ją wiernie realizować.
- **Najprostsza alternatywa na stół, zanim powstanie kod.** Każdy projekt pokazuję właścicielowi z wariantem najprostszym i budżetem linii.
- **Przypadki brzegowe dostają jedną linię, nie projekt.** Wywołujący z innego węzła = jedno `:erpc.call`. Właściciel: „po co komplikujesz”.
- **Moduł z jednym wywołującym = podejrzany.** `Admission` i `Front.Backoff` (duplikat jittera z `Retry`) do usunięcia. Zasada usunięcia: gdy po skasowaniu modułu złożoność znika, był zbędny.
- **Jedno źródło prawdy.** `State.cluster_metadata`/`last_view` obok `MetadataStore` to dwie kopie, które mogą się rozjechać.
- **Nie dodawaj kodu, którego nikt nie woła w tym PR.** PR 636 wprowadzał moduły używane dopiero w niewystawionym PR 6.

## 2. Rozmiar
- PR 633 (6218 linii) i 634 (5082) wywołały „slop”. Nadzorowałem poprawność, nie objętość.
- Każdy brief agenta ma budżet linii lib/test i zakaz spekulatywnych funkcji i osłon. Przed ogłoszeniem PR gotowym sprawdzam `git diff --shortstat` względem budżetu.
- Maszyneria testowa większa niż testowany kod (model 379 + trace 522 linii przy ~860 liniach frontu) to sygnał, że logika jest za skomplikowana.
- Zamiast agenta, który przepisuje, często wystarczy usunąć: seqlock, zdublowane testy, martwe funkcje.

## 3. Review i proces
- **Pętla review dokłada osłony zamiast podważać projekt.** 83 rozstrzygnięcia w PR 6, trzy rundy o jedną klasę błędów. Gdy przy jednym mechanizmie zbiorą się więcej niż 2–3 poprawki, zatrzymuję się i pytam właściciela o projekt.
- Przeglądy Fable mają sprawdzać także „czy da się prościej”, nie tylko poprawność.
- Limity: najwyżej 10 commitów na PR, ograniczona liczba rund review ([[review-round-limit]], [[rc-phase-supervisor-rules]]).
- Review właściciela: poprawki zbieram i wprowadzam jednym commitem po „to wszystko” (633–635), albo po jednej z natychmiastowym pushem, gdy tak każe (636).
- Diagnozuj, zanim ogłosisz regresję. Chaos w PR 634 to była zależność od kolejności testów, a nie regresja w `Round`. Przeprosiny za błędną diagnozę.

## 4. Styl kodu
- Bez wieloliniowych form `do:`/`else:`; jedna linia OK, dłużej to blok.
- Komentarze tylko dla nieoczywistego „dlaczego”, w jednej linii.
- Nazwy mają mówić, czym coś jest: `Pacing` → `ReconnectBackoff`, `Connection` → `ConnectionStateMachine`, `Infra` → `Client.Supervisor`, `Snapshot` → `MetadataTable`. Moduł bez `@moduledoc` to sygnał, że nazwa nie wystarcza.
- Używaj istniejących helperów (`Retry.backoff_delay_jittered`); agent dopisał duplikat.

## 5. Git, CI, uprawnienia
- Nigdy merge do master/main. Push i PR tylko za wyraźną zgodą (przepływ „wypchnij na GH, jedno po drugim” obejmuje stos).
- Po squash merge: `git rebase --onto origin/master <stara-głowa-rodzica>`. **Najpierw zmień bazę PR na master, potem push**, bo inaczej CI nie rusza.
- Kopie zapasowe jako gałęzie `tmp/*`, nie tagi (podpisywanie psuje `tag -f`).
- Lokalnie: Credo na 1.19 pada w DuplicatedCode, a dialyzer na 1.19/OTP 28 daje fałszywe ostrzeżenia, więc ufam CI. Chaos z Testcontainers na ARM jest niewiarygodny ([[kafka-ex-local-dialyzer-mapset-gotcha]], [[kafka-ex-docker-worktree-compose-gotcha]]).
- `perl -CSD` z ENV psuje polskie znaki; edytuję przez Edit albo perl bez `-C`.

## 6. Komunikacja z właścicielem
- **Sprawdź fakty, zanim zadasz pytanie decyzyjne.** 2026-11-24 pytałem o „pid w telemetrii”, choć metadane nie mają żadnego pidu — pusta decyzja. Najpierw kod, potem pytanie; jeśli nie ma realnej różnicy dla użytkownika, nie pytam.
- Zawsze po polsku, pełnymi zdaniami, jedna informacja albo jedna decyzja na wiadomość.
- Gdy właściciel rozmawia, nie pracuję; zmiany robię dopiero po „rób”.
- Odpowiadam na pytanie, zanim zaproponuję działanie („Nie usuwaj, najpierw odpowiedz”).
- Tłumaczę prosto, czym coś jest i po co. „Nie rozumiem” oznacza, że moje wyjaśnienie było złe.
- Mechanizm tłumaczę diagramem przepływu danych dla konkretnego przypadku (kto woła kogo, co gdzie leży), nie listą zalet. Właściciel 2026-11-25: „nie rozumiem problemu, jaki jest przepływ danych”.
- Przegląd PR przez właściciela: tryb poprawek ustala właściciel na starcie (PR 633–635: zbierać i jeden commit po zakończeniu; PR 636: każda od razu). Nie zgaduję, pytam.
- O każdej możliwej poprawie mówię ([[improvements-allowed-no-regressions]]), ale bez łamania publicznego API i bez pogarszania usługi.
