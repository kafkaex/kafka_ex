---
name: no-pr-without-explicit-ok
description: "Do not create/push PRs without an explicit, unambiguous go-ahead at push time"
metadata: 
  node_type: memory
  type: feedback
  originSessionId: a3ffe1de-9fd2-4a93-a5ce-513783c24b5c
---

The user reacted strongly ("I DO NOT AGREE FOR PR!") after I opened a PR. This happened even though an earlier AskUserQuestion answer included "Full fix + tests + PR".

**Why:** An option selected in an AskUserQuestion is NOT sufficient authorization to push a branch and open a PR. The user wants to review the diff locally first and explicitly say "open the PR" before anything goes to the remote.

**How to apply:** Make code changes and commit locally if asked, but STOP before `git push` / `gh pr create`. Ask for explicit confirmation right before the outward-facing step. When undoing, close the PR and delete the remote branch, but keep the local commit. See [[no-commit-design-docs]].
