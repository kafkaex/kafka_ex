---
name: feedback-questions-only-about-code-state
description: Owner 2026-11-24 — ask ONLY about current or target code state, and only after verifying facts in code; never ask about release timing, process, or things already decided
metadata:
  type: feedback
---

Owner (angry): "MASZ MNIE PYTAĆ tylko o aktualny stan kodu lub docelowy stan kodu. ZANIM zadasz pytanie, weryfikujesz je."

**Why:** I asked empty or misframed decisions: telemetry pid (metadata has no pid), timeout exit (docs already decide it), Network.Behaviour deprecation timing (release mechanics; precedent already set by ClusterMetadata decision).

**How to apply:** before any question: (1) verify in code/docs; (2) NEVER close a decision myself — not by docs, not by precedent, not by "obvious"; I present the verified facts and a recommendation, the OWNER decides (global rule: "Nie podejmujesz decyzji za użytkownika"); (3) if I think there is nothing to decide, I say so and let the owner confirm; (4) frame the question as "what should the code look like" (current vs target), never "when to release/deprecate". Related: [[lessons-v1.3.0-summary]], [[feedback-no-test-only-code-in-lib]].
