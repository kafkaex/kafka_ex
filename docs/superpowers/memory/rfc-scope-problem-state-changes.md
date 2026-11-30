---
name: rfc-scope-problem-state-changes
description: "What an RFC document should and should not contain (user's scope rule)"
metadata:
  node_type: memory
  type: feedback
  originSessionId: 1636688c-6306-4182-a532-a92e331a1103
  modified: 2026-09-23T14:53:04.613Z
---

An RFC (for open-source maintainers) shows exactly three things: **1. the problem, 2. the current
state, 3. the changes and what they fix / resolve.** Nothing else belongs in the document.

**Why:** release mechanics — CHANGELOG entries, UPGRADING notes, "we commit to documenting X at
cutover" — are implementation/release concerns that travel with the PR that ships the change, not
content of the design proposal. Padding an RFC with them dilutes it and confuses the maintainer's
job (evaluating the design), which is the RFC's only purpose.

**How to apply:** when preparing or reviewing an RFC, keep it to problem / current state / changes +
what-they-fix. Do NOT propose adding CHANGELOG/UPGRADING promises, rollout checklists, or other
release-time artifacts to the RFC body. Those get handled when the implementing PR lands.

User stated this directly on 2026-09-23, rejecting a proposed "CHANGELOG/UPGRADING commitment" for
RFC 0001's per-caller ordering change. Related: [[kafka-ex-1-2-0-tracker-epic0]],
[[kafka-ex-rfc-0001-maintainer-review]].
