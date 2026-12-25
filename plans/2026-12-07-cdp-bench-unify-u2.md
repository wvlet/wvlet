# cdp-bench U2: persistent ids, enrichment, master table, and high-water-mark runs

## Goals

- Finish row U2 of [`2026-12-06-cdp-bench-reanchor.md`](2026-12-06-cdp-bench-reanchor.md), so cdp-bench's unification job has every output of the production job and `B` runs its incremental mode.
- Show with numbers what each id policy costs: how often an identifier's canonical id changes between epochs, against its persistent id.
- Measure on the Wvlet engine over L-Store (#2892). DuckDB runs the oracle.

## Background

- U1 (`2026-12-06-cdp-bench-unify-u1.md`) gives the leader/follower graph, the pass Flow, `id_lookup(id, id_type, canonical_id)`, and the key statistics. `B` caps passes at `merge_iterations`; `L0` runs to the fixpoint.
- The production job, in generic terms:
  - Canonical ids and persistent ids are computed in parallel. The persistent-id graph is the same graph with each leader's first-seen time, and a follower adopts the leader seen first, so a group keeps its id when it grows or merges with a younger group.
  - A run is a full refresh (cap 3) or incremental (cap 2). An incremental run reads only source rows after the saved high-water mark and adds their edges to the previous graph. The mark bounds what is read, not what is written.
  - After the lookup, enrichment writes each event source again with its canonical id, and the master table has one row per canonical id with its configured attributes.
- An identifier's first-seen time: a CRM record's `created_at`, or an event's `event_sec`; the earliest wins.

## Design

Lane: Standard, inside row U2 of the re-anchor plan, which the user approved with auto-merge. Two PRs.

### U2a: persistent ids, enrichment, and the master table (every strategy)

- **First seen.** `cdp_unify_first_seen` writes `unify_first_seen(node, first_seen_sec)`, the earliest time of each identifier over the CRM and the accepted events. A late event can move a first sighting earlier.
- **Persistent ids.** `persistent_id_lookup(id, id_type, persistent_id)`: the identifier of the component with the smallest `(first_seen_sec, node)`. At a fixpoint, this equals running the passes with leaders ordered by first-seen time, so it is computed from the canonical groups in one step, not a second graph. For `B`, the groups are its capped canonical groups, so a split person also has two persistent ids.
- **Stability report.** Per epoch and strategy: identifiers whose canonical id changed since the previous epoch, and those whose persistent id changed. A persistent id changes only when its group merges with an older one, erasure removes its oldest identifier, or a late event shows an earlier first sighting. The counts go to `state.tsv` (`canonical_changed`, `persistent_changed`).
- **Enrichment.** `events_enriched`: every accepted event with the canonical id of its customer id, else of its device id.
- **Master table.** `unify_master(canonical_id, persistent_id, customer_id, ids, first_seen_sec)`: one row per canonical id, with the smallest customer id of the group (null for an anonymous-only group) as the configured alias. A1 builds `customers` on it and adds the configured attributes.
- **Strategies.** Every strategy publishes these with the same full Flows after the lookup. `L1` maintaining them incrementally is a later candidate.
- **Oracle.** `oracle/unify/` gains the first-seen times, the persistent lookup, the enriched events, and the master table, written from the policies.
- **Tiny expectations.** A hand-derived test of the id changes per epoch: epoch 4 (anonymous device `a-e5c3` logs in as c005), epoch 5 (device `a-c18f` merges c007 into c003, whose oldest identifier is `c:c003`), and epoch 6 (c003's erasure leaves c007's group with the device). On the tiny fixture canonical and persistent ids change together; they part where a younger group with a smaller identifier absorbs an older one.

### U2b: `B`'s high-water-mark runs

- `B` runs a full refresh at epoch 1 and in any epoch with an erasure, and an incremental run otherwise.
- An incremental run extracts edges only from the accepted events that arrived after `B`'s saved mark (`unify_marks(epoch, since_sec, mark_sec, source_rows)`), adds them to the previous graph, and runs at most `merge_iterations_incremental` passes (default 2). The CRM is loaded once at init, so only a full run reads it.
- The extraction decides the mode from data (the last mark and the epoch's `batch_erasures`), since the erasures are computed in the same prep transaction; `cdp_unify_extract(epoch, incremental)` is one Flow for both modes, so `L0` and `B` share the ranking.
- The extraction reads only the rows after the mark, which is the cost difference measured against `L0`'s full extraction.
- Findings: per epoch, rows read by the extraction, passes, and unconverged edges against `L0`.

## Alternatives and Why Not?

- **A second pass graph ordered by first-seen time, as production runs it.** It doubles the passes for the same fixpoint result. One step from the canonical groups is enough while the groups match; `B`'s capped groups make the persistent ids split the same way.
- **Hashed canonical and persistent ids.** Cosmetic, and they hide which identifier won (U1 decision).
- **Incremental runs that also apply erasures.** Production's handling isn't documented; a full refresh after an erasure keeps `B`'s identity defined, and the PR records it.
