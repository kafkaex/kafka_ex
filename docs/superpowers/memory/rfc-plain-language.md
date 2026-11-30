---
name: rfc-plain-language
description: "RFC docs must be simple — cut freely but never lose meaning; no slang, no excess prose; show diffs for each edit"
metadata:
  node_type: memory
  type: feedback
  originSessionId: 1636688c-6306-4182-a532-a92e331a1103
  modified: 2026-10-27T11:53:21.837Z
---

When editing an RFC (RFC 0001 in particular), the user wants a **simple document**: cut dense prose
and slang ("dumb pipe", "terminal path", "hot-path", "fails closed", "a cap, not a second path"),
but **never lose meaning** — every invariant, function name and atom stays. Show the diff after each
edit before moving on.

**Why:** the user judged the RFC readable sentence-by-sentence but too heavy for human reviewers;
said "Możemy ciąć ale nie możemy stracić sensu… unikaj zbytniej prozy i slangu, to ma być prosty
dokument" (2026-10-27).

**How to apply:** prefer splitting walls into short paragraphs or one-line pointer bullets; keep
exact technical names (e.g. ETS `heir`, "coalesce" when explained in place); retitling a decision
block means updating its anchor link in "Decisions at a glance" and re-checking all links resolve.
Related: [[rfc-scope-problem-state-changes]], [[kafka-ex-1-2-0-tracker-epic0]].
