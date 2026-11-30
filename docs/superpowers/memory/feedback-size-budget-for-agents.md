---
name: feedback-size-budget-for-agents
description: "Owner is angry about bloated PRs (\"5000 lines of slop\"); every agent brief carries a simplicity check — since 2026-11-26 no hard line limit, the bar is readable domain code, no new modules, every new function justified, reuse helpers"
metadata:
  node_type: memory
  type: feedback
  originSessionId: fe6e7932-7712-4a87-8521-f17dce18a062
  modified: 2026-11-26T06:53:22.288Z
---

Every implementing or fixing agent brief must forbid speculative features and defensive guards, forbid new modules (unless the owner approved one), require a justification for every new function, and require reuse of existing helpers instead of re-implementing them. Line counts are an estimate to report, not a gate.

**Why:** 2026-11-23 the owner reviewed PR 633 (6218 lines) and PR 634 (5082 lines) and called it "5000 linii kurwa kodu … slop" — I had supervised for correctness only. 2026-11-26 the owner clarified (tracker note 4678): "Nie mamy limitu, po prostu kod ma być czytelny, zorientowany domenowo, żeby nie tworzył modułów i nowe funkcje mają mieć uzasadnienie. Poprzedni agent np. dodawał backoff od nowa za każdym razem." So the problem is duplication and needless structure, not a number.

**How to apply:** in every kafka_ex brief state: domain-oriented naming, no new modules, justify each new function in the task report, reuse e.g. `Retry.backoff_delay_jittered/3`; still report `git diff --shortstat` so growth is visible. See [[rc-phase-supervisor-rules]], [[feedback-simplicity-over-layers]].
