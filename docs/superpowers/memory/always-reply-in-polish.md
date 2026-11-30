---
name: always-reply-in-polish
description: "Always talk to the user in Polish, including status updates mid-task; slipping into English upsets them"
metadata:
  node_type: memory
  type: feedback
  originSessionId: 1636688c-6306-4182-a532-a92e331a1103
  modified: 2026-11-08T13:48:21.573Z
---

Every message to the user must be in Polish: answers, status updates, CI reports and questions.
Code, commit messages and PR text stay in the repository's language (English).

**Why:** on 2026-11-08 I drifted into English twice during a long CI/rebase loop. The user asked
"PO polsku prosze" and then "Rozmawiamy po polsku blagam".

**How to apply:** before sending a message, check that the prose is Polish, especially after long
stretches of tool output in English. Related: [[kafka-ex-kip848-stack-review]].

Third drift on 2026-11-10: a technical explanation written right after reading English source code came out in English. Check the language of every reply, explanations included.

**2026-11-18:** drifted to English again during the long PR 3 SDD run (status lines after subagent hand-backs); the owner said "Po polsku!". Every user-facing line, including one-line status after a notification, must be in Polish.
