---
name: kayrock-null-handling-scan
description: "2026-11-10 scan of Kayrock for nullable-field bugs after the null user_data fix; closed, 2 fixes in PR 67, 3 findings skipped by user"
metadata:
  node_type: memory
  type: project
  originSessionId: 3ad4cf7a-2935-4419-9cfa-d5a2ae87b125
  modified: 2026-11-10T13:47:13.009Z
---

Scan of all generated fields (4873, incl. 154 tagged) vs Kafka JSON specs 4.4.0 and 3.9.1, plus hand-written codecs. No other nullable string/bytes field is decoded as non-null.

Fixed: Fetch v0-v11 null `records` raised MatchError. Branch `fix/fetch-null-records` in ~/Desktop/Projects/kayrock (commit 78b0caa, local only), stacked on `fix/member-assignment-null-user-data` and shipping in 1.1.1 (user decision 2026-11-10; CHANGELOG entry sits under [1.1.1]). User accepted changing 12 already-generated decoders, which goes against the "don't touch generated versions" rule.

Fixed (commit cddd611, same branch, user OK): Fetch v7-v11 request `forgotten_topics_data[].partitions` corrected from kpro's struct to {:array, :int32} in `SchemaSource.req/2`; CLAUDE.md quirk line rewritten.

Left as is (user decision): `GroupProtocolMetadata.serialize` and `MemberAssignment.serialize` crash on `user_data: nil`. This is send-side only, a broker can't trigger it, and the typespec says binary.

Left as is (user decision): `generate.ex:1034` decoder for non-compact primitive arrays calls `Enum.reverse(nil)` on length -1. The 5 response fields that use it are non-nullable per spec.

Left as is (user decision): non-compact struct arrays decode -1 as [] and lose the nil (Fetch aborted_transactions v4-v11, DescribeClientQuotas v0). Benign.

All findings resolved 2026-11-10. `fix/fetch-null-records` pushed (user OK) and opened as kafkaex/kayrock PR 67, stacked on the user_data PR 66 (base fix/member-assignment-null-user-data). Never merge; the user decides.

**Why:** the user asked to make sure no more bugs like the null user_data one exist, and wants one item per message.
**How to apply:** present the remaining items one per message and ask before fixing. No push or PR without an explicit OK.
