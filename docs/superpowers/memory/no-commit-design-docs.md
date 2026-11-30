---
name: no-commit-design-docs
description: Never commit design/planning docs to the repo
metadata: 
  node_type: memory
  type: feedback
  originSessionId: a3ffe1de-9fd2-4a93-a5ce-513783c24b5c
---

User instruction: "NEVER COMMIT design DOCS."

**Why:** Design docs, planning write-ups, and similar artifacts should not land in the kafka_ex repo's git history. Keep them out of commits.

**How to apply:** When producing design notes, plans, or analysis, keep them in chat or in memory — do not write them into the repo and commit them. Only commit actual code/test/config changes the user asked for. Related: [[no-pr-without-explicit-ok]].

**SCOPE CLARIFICATION (2026-06-28, user):** the "no .md on feature branches" rule is ONLY about skill/superpowers artifacts — `docs/superpowers/**` design docs, plans, brainstorming. **Legitimate project documentation IS valid PR content and SHOULD be added** when a change warrants it: CHANGELOG.md, UPGRADING.md, README.md, AUTH.md, moduledocs, config comments. Do NOT defer a real CHANGELOG/UPGRADING entry to "release time" — add it in the PR. Only `docs/superpowers/**` (and the global "never add superpowers docs to a PR" rule) is off-limits.
