---
name: elixir-testing-and-style-prefs
description: "User's Elixir code-style and testing rules for kafka_ex PRs"
metadata: 
  node_type: memory
  type: feedback
  originSessionId: 21d0676f-a6ac-4c08-807b-85400e64b8f4
---

For kafka_ex (and Elixir work generally), the user requires:

1. **No comments and no `@spec` on private functions** (`defp`). Keep privates bare; put rationale in the commit/PR description, not inline.
2. **Never expose a private function as public just to test it** (e.g. no `foo_for_test/1` delegate, even with `@doc false`). If a private needs coverage, test it **through behavior** — drive the real public entrypoint (e.g. `GenServer.handle_info/2`) with a `KafkaEx.Test.MockClient` + bare `Supervisor`, and assert observable outcomes (`{:stop, …}` vs rejoin, recorded MockClient calls, raised errors).

**Why:** privates are implementation detail; comments/specs/test-seams on them add noise and couple tests to internals.

**How to apply:** when adding a `defp`, no doc/spec/comment. When tempted to expose a private for a test, build a behavioral harness instead. Related: [[no-commit-design-docs]], [[no-pr-without-explicit-ok]], and the no-Claude-attribution rule in [[kafka-ex-consumer-group-resilience]].
