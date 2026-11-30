---
name: kafka-ex-local-dialyzer-mapset-gotcha
description: "local mix dialyzer on Elixir 1.19/OTP 28 gives false opaque-MapSet warnings for Client.State — trust CI, not local"
metadata: 
  node_type: memory
  type: reference
  originSessionId: 02e10233-acf5-4f8e-96b9-c999db2e0e4b
  modified: 2026-07-27T11:00:07.417Z
---

Running `mix dialyzer` **locally on Elixir 1.19.5 / OTP 28** in kafka_ex emits a
**false** opaque-type warning and exits non-zero:

`client.ex:131 The call get_api_versions_with_retry(state) does not have a term
of type … 'metadata_missing':=#{map := 'Elixir.MapSet':internal(_)} …
'ssl_options':=[{atom(),_}] … (with opaque subterms)`

It is a **local-only artifact of newer dialyzer's stricter opaque-MapSet
handling** (the `State` struct's `metadata_missing` / `tracked_topics` MapSet
fields), **not a real defect**. Proven twice on 2026-07-27: (1) commit `14ab264`,
whose **CI Dialyzer job passed**, fails the local dialyzer with the byte-identical
error; (2) the pushed `ed24ac5` (release/v1.1.1) **passes Dialyzer on CI**. CI runs
older Elixir (1.14/1.16/1.18) and is green.

The `[{atom(),_}]` in the expected contract comes from `Config.ssl_options/0` /
the `State` field type, **not** from `KafkaEx.ssl_options()` — so broadening that
public type does not cause it (a red herring I chased once — don't repeat).

**Rule:** for the metadata/`Client.State` modules, **trust CI dialyzer, not local**
on 1.19/OTP 28. Don't "fix" this by reverting type changes. See [[kafka-ex-v1-1-1-v1-0-2-patch]].
