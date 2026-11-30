---
name: kafka-ex-1-2-0-tracker-epic0
description: Release 1.2.0 workflow-tracker Initiative structure + Epic 0 population + fresh RFC review findings
metadata: 
  node_type: memory
  type: project
  originSessionId: 1636688c-6306-4182-a532-a92e331a1103
  modified: 2026-10-30T14:19:02.185Z
---

Workflow-tracker Initiative **"KafkaEx release 1.2.0"** (project slug `kafkaex-release-1-2-0`) = the
tracker projection of [[kafka-ex-1-2-0-rfc-decisions]] / RFC 0001. Eight epics (milestones 6–13), the
RFC's 7-PR delivery plan plus Epic 0: Epic 0 publish/accept RFC · 1 Pure Broker+Transport seam · 2
Selection+coordinator cache · 3 Connection :gen_statem · 4 MetadataStore :gen_statem · 5 Telemetry
split+deadline · 6 Cutover (single semantic step) · 7 Cleanup. As of 2026-09-10 all epics were bare
skeletons (0 tasks, boilerplate bodies, no links, no deps) — created 2026-08-26, migration note
2026-08-28.

**Epic 0 populated (2026-09-10, this session):** milestone body rewritten to real state + findings;
link to draft PR #592 added; two tasks created — **487** "Apply RFC 0001 review fixes and prepare the
PR for acceptance", **488** "Obtain maintainer acceptance" (488 depends_on 487). Both stuck in
`listed`: **task `groom`/`write_content` needs the milestone `active`, and activation is human-only
(UI).** So Epic 0 ends task-bearing but still `planned` until the user activates it. Full task specs
saved to session scratchpad `epic0-task-specs.md` (paste on activation).

**Tracker mechanics learned:** planned milestone accepts `task create` + `set_dependencies` but NOT
`groom`/`write_content` (needs active). Milestone activation = human UI only. Task flow listed→
grooming→ready→in_progress→code_review→merged→done.

**RFC review findings (maintainer pass):**
0. **Companions eliminated — DONE (2026-09-24), user directive "żadnych companionów, wszystko w
   głównym pliku":** the four `docs/references/0001/*` companions + README folded back into the RFC as
   one `## How it works, in detail` section (4 `###` subsections: Request lifecycle / Supervision /
   Startup / State machines); `docs/references/0001/` deleted. RFC now 734→~1203 lines, self-contained.
   Commit `6bc46fd`. This reverts the last pre-existing branch commit ("move the mechanism into
   companion references"). Findings 1 & 2 were fixed *during* the fold:
1. **Stale per-partition-connection text — FIXED in fold:** removed the "per-partition (default)…
   share_leader_conn" sentence, the KIP-227 paragraph, and "N per-partition `:ssl.close`". Kept the
   correct per-role point (one broker backs several sockets by role). Per-broker model (one multiplexed
   `:data` conn per `{node,role}`) now consistent throughout. (Remaining "per-partition" hits in the RFC
   are the legit produce-ordering GATE, decision #13 — not connections.)
2. **Infra.Supervisor child order — FIXED in fold:** both mermaid diagrams reordered to
   `Registry→ConnectionSupervisor→MetadataStore` (matches prose + decision #12; load-bearing under
   `:rest_for_one`).
3. **Acceptance metadata — DONE (2026-09-23):** Author = **Argonus** (user's OSS handle, explicitly
   NOT the real name); Reviewers = `_(open — filled as reviewers pick it up)_`; Review deadline =
   `_(open — closes once discussion settles)_`. Reviewer shortlist dropped in favour of open, by user
   choice.
4. **Rebase + citation refresh — DONE (2026-09-23):** `feat/release-1-2-0` rebased cleanly onto master
   `d9d6e40` (was v1.1.1 `3f1c5a6`; master had advanced through v1.1.2 `2e9ce8b` + #599). All 12 docs
   commits replayed; only overlapping file `usage-rules.md` auto-merged. **Every bare line-number
   citation had rotted** (client.ex heavily changed by #593/#595/#596/#599) → converted the WHOLE RFC
   to module+function/clause anchors (e.g. decision 21 now cites `handle_produce_request/3` acks:0
   clause, not `client.ex:1356`/`:851-853`; PR 2 cites `select_broker_with_update/3` + `broker_for_*_
   with_update` + `refresh_for_error/3`). New local commit `9754298`. Branch now DIVERGED from
   `origin/feat/release-1-2-0` → reconciling draft PR #592 needs a force-push, NOT yet OK'd
   ([[no-pr-without-explicit-ok]]).
5. **REJECTED by user (2026-09-23) as out of RFC scope:** a CHANGELOG/UPGRADING commitment for the
   per-caller ordering change does NOT belong in the RFC — that is release mechanics for PR 6's
   implementation. RFC shows only problem / current state / changes + what they fix. See
   [[rfc-scope-problem-state-changes]]. → RFC-file prep is now COMPLETE (header + rebase + citations);
   nothing else to add to the document itself.

6. **Full rewrite — DONE (2026-09-27), user brief "review i uproszczenie": casual engineering
   register, ONE md file, four sections (Introduction / Problem / What we have today / Target
   architecture in 8 subsections), 26 decision blocks D1–D26 each "What / Why / Others (brod, Java,
   librdkafka) / Risk / Trade-off", comparison table at the end of §4, delivery plan kept as short
   §4.7 "containing the risk" (quorum 3/3). Old sections (Trade-offs, Alternatives, Prior art,
   Security, Forward compat, Success criteria, Test strategy, Benchmarks) folded in. Committed
   locally on feat/release-1-2-0; still unpushed, PR #592 still needs force-push OK.
   **Design decisions taken by subagent quorum WITHOUT the user (user said "rozwiązuj je quorum
   subagentów") — user must confirm or revert:** (a) quorum kept per-(node, role) 2:1, but the USER
   OVERRODE it on 2026-09-27 ("Mamy OTP więc wolę iść ścieżką brod"): fetch now has its OWN
   connection per consumed partition `{:fetch, topic, partition}`, lazily created, idles out; produce
   and short requests stay on the shared `:data` socket (no per-partition producer connection, D9
   gate orders produce in the front). Reason: the broker processes one request per connection at a
   time, so a 10 s long-poll on a shared socket queued produce/list_offsets/other fetches; Java and
   librdkafka avoid it with one fetch per broker + 500 ms waits + separate producer/consumer
   instances, brod (10 s waits like us) with per-partition leader connections. Roles are now four:
   data, fetch(per partition), coordinator, metadata. (b) Connection crash = failed attempt (`:timeout`, attempt spent),
   not caller-visible failure; D8 has four terminal paths; (c) Connection does ALL codec work (build
   at its negotiated versions, serialise, deserialise, decompress, ResponseParser); front only routes
   and classifies; `send_request/4` is a pass-through; (d) degraded store PARKS (no fail-fast
   `:no_broker` until deadline); (e) produce-gate slot held until the in-flight dispatch reports back
   (for the future N≤5 idempotent gate); (f) per-request timeout fails only that request, socket
   closed only on transport error or a per-socket liveness bound; (g) `Broker.socket` kept always
   nil, `correlation_id/1` = admitted-request count, `api_versions/2` = metadata connection's;
   (h) second declared behaviour change: failing periodic refresh → `:degraded` instead of
   `MetadataUpdateError` crash. Verified code facts used: produce uses `Retry.produce_retryable?/1`;
   `call_budget = per_attempt×attempts + 5_000`; 28 direct `Client.handle_call/3` tests in 8 files;
   10 NetworkClient stub sites in 7 files.

7. **Two-review pass — DONE (2026-09-28), user fed two external reviews of the .pl.md ("i kolejne"):**
   a formal PL review (`.review.pl.md`, 4 blocking B1–B4 + 6 major M1–M6 + 6 drobiazgi) and a pasted
   P1/P2 review. All findings verified against code, then applied to the CANONICAL EN `.md` (commit
   `cdca294`); nothing pushed. Key fixes: D7 carries remaining-budget-as-duration from send time
   (cross-node safe) + Connection deadline check before write — the deadline guarantee was CONDITIONAL
   on front queue delay < 5s buffer, not impossible (first review overstated); D15 postpone gets a
   pre-write validity check (Why reworded — Connection learns deadline but never waits on it); D21 must
   guard the ETS read itself (catch ArgumentError), NOT `:ets.whereis`-then-lookup (TOCTOU) + owner-death
   test; D13/D16/D19 `:metadata` connection fails over across brokers (today `retrieve_metadata` uses
   `first_available`); D8/D9/D12 split caller-wait-end from physical-dispatch-end, gate slot released via
   `{:dispatch_done, ref}` not on attempt timeout; §4.7 PR1 = option 3 (connected?/has_socket? read the
   node_id⇒conn map, socket→nil at PR3) so PR1 is behaviour-preserving; `:first_available` = front
   fan-out (D5 exception), atoms `:broker_failed`/`:no_connected_broker` named; `api_versions/2` stays a
   LIVE query (I'd wrongly written cache-read); #445 downgraded to hypothesis pending repro on current
   code (single-GenServer already updates immutable state); Declared change 2 rescoped — ordinary
   unreachability already keeps state today, only the RAISING refresh path crashes; `:no_broker` parking
   = declared change 3; D20 coalesces only compatible refreshes (same allow_auto_topic_creation/api_version).
   Verified in code: fetch uses default `data_plane_retryable?` (not `fetch_retryable?`);
   `consumer_group_retryable?` unused in lib; `first_broker_response/4` returns `:broker_failed`/
   `:no_connected_broker`; `api_versions_request/2` uses `NodeSelector.random()`. Polish mirror `.pl.md`
   being regenerated from the corrected EN. `.pl.md` + both review files stay OUT of git (working artifacts).

8. **Readability pass — 2026-10-27, commit `c9aa4d3` (local, unpushed):** §1 "What changes" → pointer
   list; §4.1 declared change 1 split; introspection bullet → 3 sub-bullets; 12 decision titles
   de-slanged (D3–D6, D8, D9, D14, D15, D17, D20, D23, D26) with anchors fixed (40/40 resolve). Polish
   mirror `.pl.md` NOT updated — it now drifts from EN titles. See [[rfc-plain-language]].
   Then option B (user chose, 2026-10-30): "What" of the 8 heaviest blocks (D7, D8, D12, D13, D15,
   D16, D20, D21) split into lead + one-rule sub-points, commit `a1d42c7` (local, unpushed). Why/Risk/
   Trade-off untouched; remaining 18 blocks left as-is by choice.
   Polish mirror `.pl.md` DELETED 2026-10-30 at user's request ("nie trzeba, można go usunąć") — no
   Polish mirror is maintained; EN `.md` is the only version. `.review.pl.md` still untracked, kept.
   **PUSHED 2026-10-30** (user OK'd force-push explicitly): `git push --force-with-lease` of
   feat/release-1-2-0, `1dea3d6...a1d42c7`; all 12 old remote commits verified replayed first. PR #592
   still OPEN + draft, head `a1d42c7`, local == origin. Un-draft / merge NOT authorised.

PR #592 body already lists 3 maintainer open questions (metadata; stream_data+benchee dev deps;
single-caller latency threshold). Architecture itself not in question — only doc fixes + acceptance
prep remain. Editing the RFC needs `git checkout -b feat/release-1-2-0 origin/feat/release-1-2-0`
(currently detached HEAD). No push / no un-draft / no merge without explicit OK ([[no-pr-without-explicit-ok]]).
