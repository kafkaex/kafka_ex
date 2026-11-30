---
name: kafka-ex-docker-worktree-compose-gotcha
description: scripts/docker_up.sh run from a .claude/worktrees/* dir uses the dir name as compose project and collides with the main kafka_ex cluster; reset with -p kafka_ex
metadata:
  type: reference
---

Running `./scripts/docker_up.sh` from a worktree such as `.claude/worktrees/pr4-1492` names the compose project after that directory (`pr4-1492`). The new project collides on port 32181 with the existing `kafka_ex` project, and `down -v` under the worktree's name leaves the `kafka_ex` project untouched.

To reset the real test cluster from any worktree:

    docker compose -p kafka_ex -f docker-compose-arm.yml down -v
    docker compose -p kafka_ex -f docker-compose-arm.yml up -d

Integration test files are excluded by tag, so they need `--only <tag>` (lifecycle, consumer_group, …). Without it they run 0 tests.

Found on 2026-11-20 during the PR 4 early integration run; see [[kafka-ex-1.2.0-tracker-epic0]].
