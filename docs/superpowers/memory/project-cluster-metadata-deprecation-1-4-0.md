---
name: project-cluster-metadata-deprecation-1-4-0
description: Owner decision 2026-11-23 — KafkaEx.Cluster.ClusterMetadata gets @deprecated in v1.4.0; not part of v1.3.0
metadata:
  type: project
---

`KafkaEx.Cluster.ClusterMetadata` (public struct returned by `KafkaEx.API.metadata/…` and `cluster_metadata/1`, plus its public functions such as `select_node/2`) is to be marked deprecated in **v1.4.0**. Not in the v1.3.0 rc stack.

**Why:** after RFC 0001 PR 634 the cluster metadata lives in the metadata store's ETS table; the struct and its selection rules are a second source of truth the owner does not want to maintain ("nie chcę mieć dwóch źródeł prawdy").
**How to apply:** do not remove or change ClusterMetadata's public behaviour in 1.3.x; plan the deprecation (CHANGELOG/UPGRADING, replacement API) as a v1.4.0 task. Owner said during the PR 634 review: "nie chcę dwóch źródeł prawdy", but select_node is public API, so no removal in 1.3.x. See [[START-HERE-v1.3.0-resume]].
