---
name: prefers-self-documenting-code
description: "User wants terse, self-documenting code — minimal comments; names/structure carry meaning"
metadata: 
  node_type: memory
  type: feedback
  originSessionId: 0bd190d6-0f68-4826-adad-4c39e2f7d150
---

The user finds my code comments too verbose/rich and repeatedly pushed back
("za dużo komentarzy", then firmer: "jesteś zbyt gadatliwy w komentarzach; kod
powinien być po pierwsze samokomentujący się").

**Why:** comments that restate what the code says are noise and drift out of
date (a stale `@coordinator_call_timeout_buffer` comment survived a rename and a
reviewer caught it). Good names + small functions + clear structure should carry
the meaning.

**How to apply:** default to NO comment. Prefer a precise function/variable name
or a small extracted function over an explanatory comment. Keep `@spec`s and
`@moduledoc`/`@doc` short. Comment ONLY the genuinely non-obvious: a why (not a
what), a protocol quirk, a cross-module invariant, a deliberate non-obvious
choice. When in doubt, cut it. Applies across this codebase (KafkaEx) and my work
generally. Related: [[kafka-ex-consumer-group-resilience]].
