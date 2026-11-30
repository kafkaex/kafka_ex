---
name: feedback-no-asking-for-plain-push-to-open-pr
description: "Owner 2026-11-29: don't ask before a plain (non-force) push of verified commits to an already-open PR branch; force-push and new PRs still need consent"
metadata:
  node_type: memory
  type: feedback
  originSessionId: fe6e7932-7712-4a87-8521-f17dce18a062
  modified: 2026-11-28T23:16:22.484Z
---

Owner (2026-11-29, angry: "tak, po chuj sie mnie pytasz") when I asked permission to plain-push a verified, Fable-reviewed commit onto the already-open PR branch `fix/pre-rc1`.

**Why:** the owner had already authorized that PR and the per-candidate pipeline; asking again per commit is noise. The global "ask before push/PR" rule targets opening a PR and rewriting history.

**How to apply:** once a PR branch is open and the owner asked for the work, push verified commits (fast-forward) without asking and just report it. Still ask before: force-push / history rewrite, opening a new PR, pushing to a new remote branch, anything touching master. Never merge. Related: [[no-pr-without-explicit-ok]], [[rc-phase-supervisor-rules]].
