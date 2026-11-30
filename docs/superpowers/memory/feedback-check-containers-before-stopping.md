---
name: feedback-check-containers-before-stopping
description: "Before stopping another project's Docker containers (e.g. for a benchmark), check AutoRemove and bind-mount sources — a stop can be irreversible"
metadata:
  node_type: memory
  type: feedback
  originSessionId: fe6e7932-7712-4a87-8521-f17dce18a062
  modified: 2026-11-26T13:31:01.391Z
---

Before `docker stop` on containers that are not mine, check each one: `docker inspect -f '{{.HostConfig.AutoRemove}}'` (true = the stop deletes the container) and that every bind-mount source still exists on the host (a container can keep running on files whose directory was deleted; once stopped it cannot start again). Report both risks to the owner before asking to stop.

**Why:** 2026-11-26 the owner allowed stopping 16 `fabryka-*` containers for the kafka_ex rc.1 benchmark. 5 of them were auto-remove (`fabryka-option-a-*`, `fabryka-grafana-preview.*`) and vanished on stop; the other 11 (`fabryka-platform-*`) could not restart because their compose directory `~/termic/tasks/fabryka-ai/feat-admin-panel-platform/` had been deleted earlier — and my `docker start` made Docker create empty placeholder dirs there (`.certs`, `Caddyfile`).

**How to apply:** for any request to stop/restart foreign containers, inspect first and state "these N will be deleted / cannot be restarted" in the question; never assume stop+start is reversible.
