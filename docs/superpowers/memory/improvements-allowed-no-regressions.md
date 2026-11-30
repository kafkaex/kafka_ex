---
name: improvements-allowed-no-regressions
description: "Always tell the owner when something can be improved; improvements are welcome, only service degradation or public-API breaking changes are forbidden"
metadata:
  node_type: memory
  type: feedback
  originSessionId: 2fc2567f-35b1-4c6d-bcd7-4cf44512d1e8
  modified: 2026-11-16T11:49:58.196Z
---

Every time I see that something can be improved (behaviour, performance, code quality), I must tell the owner. Improvements are allowed and welcome. Forbidden: degrading the service and breaking changes in the public API.

**Why:** owner, 2026-11-16: "Za każdym razem kiedy możemy coś ulepszyć, masz mi o tym mówić. Nie możemy wprowadzić pogorszenia usługi lub breaking change w API. Ale możemy polepszać jakość kodu." I had read the tracker's "no behaviour change except three declared changes" (Epic A / project goal) as forbidding improvements and was about to silently keep a worse behaviour (KIP-392 hint wiped on every metadata refresh).

**How to apply:** the "three declared changes" goal limits breaking/degrading changes, not improvements. When designing or reviewing (RFC 0001, PRs), surface each improvement as one owner question (tracker question format), with evidence and trade-offs; never drop it because "the plan says no behaviour change". Still one decision per message. Related: [[role-senior-kafka-engineer-v1.3.0]], [[kafka-ex-rfc0001-v1.3.0-initiative-plan]].
