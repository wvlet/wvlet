# Graph engines for ID unification: survey and options for Wvlet

## Goal

cdp-bench's ID unification job (row U1 of [`2026-12-06-cdp-bench-reanchor.md`](2026-12-06-cdp-bench-reanchor.md)) computes connected components over an identity graph. Today each pass is a self-join over the whole `(follower, leader)` edge table, repeated until no edge changes, and the number of passes grows with component diameter (7 rounds of min-label propagation at 10K people, 11 at 100K). This note surveys how graph databases, graph engines, and recursive-query engines compute connected components, including incremental maintenance under inserts and deletions, and proposes how to add such an engine (or optimization) to Wvlet. The user asked for it on 2026-12-06.

## The job as a graph problem

- Nodes are typed identifiers (customer id, email, phone, device). Edges come from source rows: each row's leader and its followers. Components are persons, so there are many small components and, with dirty data, a few hubs (a shared device or a placeholder email) that join many persons.
- One pass of the current form is a join of every edge with the current labels, then a group-by per node: O(|E|) work per pass, and the passes grow with the diameter d, so a full run is O(d·|E|). Inside the prep `transaction { … }` each pass also stages its output as L-Store files.
- The production pass lets a follower adopt the smallest of its leaders and its leaders' leaders, which is one hooking step plus one shortcut. It converges faster than plain min-label propagation but still needs a pass count that depends on the graph; U1 measures it.
- The oracle's `WITH RECURSIVE reach(node, root)` (`spec/cdp-bench/oracle/epoch.sql`) materializes every (node, reachable node) pair: O(Σ|C|²) rows. That is fine for person-sized components and blows up on a hub.
- Epochs mostly add edges (new events and CRM rows). Erasure requests remove nodes, and only the components holding them can split.
- The Wvlet engine rejects recursive CTEs today (`RuntimeBinder`: "recursive CTEs are not supported by the wvlet engine"), so a fixpoint runs only as a script loop. PR [#2893](https://github.com/wvlet/wvlet/pull/2893) adds `for … until` early exit for that loop.

## Systems

| System | How it computes components | Incremental | Lesson for Wvlet |
| --- | --- | --- | --- |
| Neo4j Graph Data Science [WCC](https://neo4j.com/docs/graph-data-science/current/algorithms/wcc/) | Parallel union-find over an in-memory projection of the stored graph | `seedProperty`: start from the previous run's component ids, so new nodes and edges only merge into existing components; the lower id wins a merge | Project the graph into dense arrays once and run union-find; reuse old labels as seeds for inserts |
| TigerGraph ([`tg_wcc`](https://github.com/tigergraph/gsql-graph-algorithms)) | Vertex `MinAccum` label propagation until no label changes, one hop per iteration | Re-run | Resident vertex state and accumulators avoid shuffling the edge table, but the hop count still follows the diameter |
| Kùzu ([WCC](https://kuzudb.github.io/docs/extensions/algo/wcc/)) | `algo` extension over a projected graph inside an embedded columnar DB | Re-run | Closest in shape to Wvlet (embedded, columnar, Cypher over tables); its [repository](https://github.com/kuzudb/kuzu/releases) is archived at v0.11.3 |
| DuckDB `WITH RECURSIVE … USING KEY` ([blog](https://duckdb.org/2025/05/23/using-key), [paper](https://db.cs.uni-tuebingen.de/publications/2025/using-key/), [docs](https://www.duckdb.org/docs/1.4/sql/query_syntax/with)) | A keyed working table updated in place, with a `recurring` reference to the whole state, so min-label propagation keeps one row per node instead of appending | Re-run | The SQL form a resident label table compiles to on DuckDB (since v1.3) |
| DuckPGQ ([CIDR 2023](https://www.cidrdb.org/cidr2023/papers/p66-wolde.pdf), [VLDB 2023](https://www.vldb.org/pvldb/vol16/p4034-wolde.pdf), [graph functions](https://duckpgq.org/documentation/graph_functions/)) | SQL/PGQ on DuckDB; path finding builds a CSR on the fly inside UDFs and runs multi-source BFS; `weakly_connected_component` is a table function | Re-run | Even a SQL/PGQ system exposes components as a function over a CSR built per query, not as pattern matching |
| HyPer `ITERATE` ([Passing et al., EDBT 2017](https://openproceedings.org/2017/conf/edbt/paper-36.pdf)) | A non-appending iteration operator: each step replaces the state instead of adding to it | — | An iterate operator with replace semantics fits label propagation better than appending recursion |
| Umbra ([Recursive SQL for data mining, SSDBM 2022](https://db.in.tum.de/~schuele/data/ssdbm2022.pdf)) | Graph and clustering algorithms as recursive SQL in a compiling engine | — | Recursive SQL is expressive enough; the cost is the per-iteration plan, not the language |
| Spark GraphX ([guide](https://spark.apache.org/docs/latest/graphx-programming-guide.html)) | Pregel min-label propagation, one superstep per hop | Re-run | The diameter-bound shape the current passes have |
| GraphFrames ([guide](https://graphframes.io/04-user-guide/05-traversals.html)) | Large-star/small-star ([Kiveris et al.](https://research.google/pubs/connected-components-in-mapreduce-and-beyond/)) over DataFrames, with checkpoints | Re-run | Rewiring edges toward the smallest label converges in far fewer rounds than one hop per round, and still runs as joins |
| Spark SQL 4.1 ([release notes](https://spark.apache.org/releases/spark-release-4.1.0.html)) | `WITH RECURSIVE`, `UNION ALL` only, no aggregation over the recursive reference, level and row limits | — | Engines with SQL recursion often can't express min-label propagation directly |
| Pregel ([Malewicz et al., SIGMOD 2010](https://research.google/pubs/pregel-a-system-for-large-scale-graph-processing/)) | Bulk-synchronous supersteps; vertices vote to halt | — | Only active vertices do work, which is semi-naive evaluation in vertex form |
| Flink / Stratosphere delta iterations ([Ewen et al., VLDB 2012](https://www.vldb.org/pvldb/vol5/p1268_stephanewen_vldb2012.pdf), [Gelly](https://nightlies.apache.org/flink/flink-docs-release-1.15/docs/libs/gelly/library_methods/)) | A solution set (node → label) kept indexed across iterations and a workset of changed nodes; only the workset joins the edges | Re-run | The delta form of the current pass, with the label table resident between iterations |
| Differential Dataflow / timely ([paper](https://www.microsoft.com/en-us/research/wp-content/uploads/2013/01/differentialdataflow.pdf), [walkthrough](https://github.com/frankmcsherry/blog/blob/master/posts/2019-02-09.md)) | Label propagation over indexed arrangements, with prioritized (smallest label first) propagation | Fully incremental, deletions included, by retractions | The reference for maintenance with deletions; it needs a dataflow runtime that keeps all iterations' differences |
| Materialize `WITH MUTUALLY RECURSIVE` ([docs](https://materialize.com/docs/sql/select/recursive-ctes/)) | Recursive SQL with arbitrary operators (aggregation included), maintained by Differential Dataflow | Incremental, deletions included | The SQL face of the above |
| Soufflé `eqrel` ([docs](https://souffle-lang.github.io/relations)) | Equivalence relations stored as union-find, not as pairs; reflexivity, symmetry and transitivity are implicit | Semi-naive evaluation around it | Store "same person" as union-find, never as a closure; the oracle's `reach` table is the closure |
| RecStep ([Fan et al., VLDB 2019](https://www.vldb.org/pvldb/vol12/p695-fan.pdf)) | Semi-naive Datalog on a parallel in-memory relational engine | — | Semi-naive iteration on a columnar engine works if set difference, dedup and per-iteration planning are cheap |
| SQL/PGQ ([ISO/IEC 9075-16:2023](https://standards.iteh.ai/catalog/standards/iso/18b367c8-7aaa-44c5-8456-435700f4f1a7/iso-iec-9075-16-2023)) and GQL ([ISO/IEC 39075:2024](https://www.iso.org/standard/76120.html)) | `GRAPH_TABLE` pattern matching over property graphs defined on tables ([Spanner Graph](https://docs.cloud.google.com/spanner/docs/graph/overview), [BigQuery Graph](https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/graph-sql-queries)) | — | Path and pattern queries, not graph algorithms: components stay a function |
| Trino ([WITH RECURSIVE](https://trino.io/docs/current/sql/select.html#with-recursive-clause)) | `UNION ALL` recursion with a depth limit, no aggregation over the recursive reference | — | A fixpoint on Trino stays a client-side loop of pass queries |

## Algorithms

- **Min-label propagation** (Pregel's HashMin, the current pass): O(d) rounds of O(|E|) work. Simple and deterministic; the round count is the diameter.
- **Hooking and pointer jumping** ([Shiloach–Vishkin](https://oar.princeton.edu/bitstream/88435/pr1hr8j/1/ConnectedComponentPramLogDiameterTime.pdf)): parent pointers, hook roots onto smaller neighbors, then halve paths; O(log n) rounds. [FastSV](https://zhenjiang888.github.io/pub/pp20.pdf) adds stochastic and aggressive hooking for fewer rounds in distributed memory. Large-star/small-star is the MapReduce relative. All of these still run as joins per round, so they fit SQL, at O(log n) instead of O(d) rounds.
- **Union-find** (disjoint sets with path compression or halving): one pass over the edges, near-linear O(|E|·α(n)). It is sequential, but a lock-free variant with randomized linking and one CAS per union ([Jayanti–Tarjan](https://oar.princeton.edu/bitstream/88435/pr1bn78/1/RandomizedConcurrentAlgorithmDisjointSetUnion.pdf)) scales on multicore. [ConnectIt](https://www.vldb.org/pvldb/vol14/p653-dhulipala.pdf) and [Afforest](https://cris.huji.ac.il/en/publications/optimizing-parallel-graph-connectivity-computation-via-subgraph-s/) ([GAP's `cc.cc`](https://github.com/sbeamer/gapbs/blob/master/src/cc.cc)) sample a few edges per vertex first, find the giant component, and skip its vertices in the finish phase; [GBBS](https://paralg.github.io/gbbs/docs/benchmarks/connectivity/connectivity/) benchmarks these. Union-find needs random access to a node array, so it is an operator, not a query.
- **Semi-naive (delta) evaluation**: each round joins only the nodes whose label changed in the previous round, so total work is about Σ(changes × degree) instead of d·|E|. Rounds still follow the diameter, but late rounds touch few rows.
- **Incremental (insert-only) connectivity**: union-find is optimal: each new edge is one union, and old labels are the seed (Neo4j's `seedProperty`, ConnectIt's incremental mode).
- **Deletions**: fully dynamic connectivity has polylogarithmic amortized bounds ([Holm–de Lichtenberg–Thorup](https://www.cs.princeton.edu/courses/archive/fall03/cs528/handouts/Poly%20logarithmic.pdf)), at a large constant and implementation cost. Differential Dataflow handles deletions by retracting and re-deriving. For person-sized components, recomputing only the components that held a deleted node is local, cheap, and simple; it is what `L1` already does for erasure, and it degrades only on hubs.

## What fits Wvlet

Every option is checked the same way: equal to `L0`'s `id_lookup` after every epoch (erasure epochs included), on the tiny fixture and the 100-person dataset in CI and at 10K and 100K locally. The Wvlet engine over L-Store is the target; DuckDB and Trino are secondary, for public use.

### (a) A resident connected-components operator in the engine

- **What.** A relation function that takes an edge relation and two key columns and returns `(node, component)`, where `component` is the smallest node of its component under the key order (the same rule as `L0`, so ids are deterministic and equal). Syntax to settle in its design PR: a pipe operator (`from unify_edges | connected_components(follower, leader)`) or a table function over a relation.
- **Engine.** One operator that dictionary-encodes the keys into dense ints (the engine's hash tables already do this for joins and group-by), runs union-find with union by smaller root and path halving, and emits each node with its root's key. A first version runs on one thread on every platform; a ConnectIt-style CAS version can follow on the JVM. Per [`design/engine.md`](../design/engine.md) it sits behind an `Optimization` toggle (listed in `OptimizerOptionsTest`), for example `union_find_components`: off runs in-memory min-label propagation inside the same operator, which gives both the toggle and a one-JVM A/B of the algorithm (`WVLET_ENGINE_BENCH_AB=union_find_components`).
- **DuckDB.** Compiles to a `WITH RECURSIVE … USING KEY` min-label CTE (DuckDB ≥ 1.3; the repo's tests use duckdb_jdbc 2.x). **Trino, Snowflake, Hive:** no aggregating recursion, so SQL generation reports an error that names the engine and the script-loop form (`for … until` over a pass query) as the portable alternative.
- **Cost.** O(|E|·α) time after one hash per key; about 16–24 bytes per node plus the key dictionary, so 100M identifiers fit in a few GB. One read of the edges, no passes, no staged files per pass.
- **Checks.** Equal to `L0` per epoch; a randomized property test against a naive closure on generated graphs (long chains, stars, hubs, self loops, NULL keys) on JVM, JS and Native; the DuckDB compile compared with the engine on the same graphs.
- **cdp-bench strategy.** `L2-uf`: a full rebuild each epoch with the operator, costed against `B`'s capped passes and `L0`'s passes to fixpoint.

### (b) Semi-naive iteration for the `for … until` loop

- **What.** First at the strategy level, with no language change: a pass Flow that joins the edges with only the labels changed in the previous pass (Flink's workset) and merges the improvements into the label table; `until` stops on an empty delta. Later, if worthwhile, a loop that keeps its state relation in memory between iterations instead of staging it to L-Store every pass.
- **SQL engines.** A script of ordinary queries, so it compiles to DuckDB and Trino as `#2893`'s loop does.
- **Cost.** Rounds still follow the diameter; work falls to about Σ(changes × degree). Each pass still plans and stages a table, which is the overhead to measure.
- **Checks.** Same fixpoint as `L0`, so equal by construction; tests compare per epoch.
- **cdp-bench strategy.** `L1-delta`: the cheapest candidate, and the yardstick for how much of (a)'s gain is iteration count versus per-pass overhead.

### (c) A language construct for recursion

- **What.** Engine support for `WITH RECURSIVE` (semi-naive for `UNION`, keyed replace semantics like `USING KEY` or HyPer's `ITERATE`), and a Wvlet form for it (a `recursive` model or an `iterate` relation). SQL/PGQ `GRAPH_TABLE` matching is a separate, larger feature for path queries.
- **SQL engines.** Direct on DuckDB; limited on Trino (no aggregation in the recursive part, depth limit) and Spark 4.1.
- **Cost.** Large: a fixpoint operator in the planner, per-iteration planning, shared-CTE and name-lookup changes (name lookup is a Lean-gated area in [`design/formal-verification.md`](../design/formal-verification.md)). The result still iterates O(d) rounds for components. It would let the oracle's `reach` query and imported DuckDB SQL run on the engine.
- **cdp-bench strategy.** None of its own: it is a way to write `L0`, not a faster strategy. Defer until another job needs general recursion; SQL/PGQ only if path queries appear (no cdp-bench job needs them).

### (d) L-Store-resident graph state with incremental maintenance

- **What.** Keep `unify_edges` and `id_lookup` in L-Store as the graph's state between epochs. `id_lookup` is the flattened union-find (every node points at its root). Store each edge with its component id and keep the table sorted by it (`call rewrite_files('unify_edges', sort_by: 'canonical_id')`), so reading one component's edges skips other row groups through the key-set row-group filters (`key_set_row_groups`).
- **Inserts.** New edges, seeded with their endpoints' current components from `id_lookup`, go through (a)'s operator over the new edges plus one edge from each touched component to its root; only the merged components' lookup rows are rewritten. Cost: O(new edges + rows of merged components).
- **Deletions (erasure).** For each component holding an erased node, read its remaining edges, rerun (a) on that subgraph, and relabel; a split keeps the old id on the part that holds the old root and gives the other parts their own smallest node, or follows U2's persistent-id rule once it lands. Cost: the touched components' edges, not the graph.
- **SQL engines.** A Flow of ordinary queries plus (a)'s operator, which compiles to the `USING KEY` CTE over the small touched subgraph on DuckDB.
- **Checks.** Equal to `L0` after every epoch, erasure epochs included; a randomized test applying insert and erasure batches against a full recompute; the hub case (one node joining many persons, then erased).
- **cdp-bench strategy.** `L2-resident`: `L1`'s scope (touched components only) with union-find instead of passes.
- **Not proposed:** a long-lived in-memory graph across runs (a server-held graph). Wvlet runs are batches over a transactional store, and L-Store is where the state must be durable; caching the decoded lookup between epochs is a later optimization.

## Recommendation

- Build (a) and then (d); run (b) as a strategy first, because it needs no engine change and separates iteration count from per-pass overhead. Defer (c) and SQL/PGQ.
- Why (a): every system that computes components fast (Neo4j GDS, Kùzu, DuckPGQ, GBBS/ConnectIt, Soufflé's `eqrel`) does it as a function over a resident array, not as a query. It turns O(d·|E|) into one pass, removes the per-pass staged files, makes `L0` cheap enough to run at 100K and beyond, and gives a deterministic result equal to `L0` by construction of the min-root rule.
- Why (d): epochs mostly add edges, which union-find absorbs at the cost of the new edges; erasure touches a few person-sized components, so local rebuild beats fully dynamic connectivity in simplicity at the same asymptotics for this graph. Clustering edges by component in L-Store makes the rebuild read only those components.
- Why not (c) now: it is the most general feature but doesn't change the round count for components, and its cost lands in Lean-gated planner areas.
- `B` stays the production shape. The findings are `B`'s split persons per cap (U1) and the cost of `B` against `L1-delta`, `L2-uf`, and `L2-resident`.

## Phased plan

| Phase | Content | Gate to continue |
| --- | --- | --- |
| G0 (in U1) | Record per pass: time, rows read, edges changed, staged bytes; per epoch: |V|, |E|, component size distribution (max, p99), passes to fixpoint, unification's share of prep time | Unification is a large share of prep at 100K, or passes grow with size as the generator suggests |
| G1 | `L1-delta` as a pass Flow over changed labels; no engine change | Measure its rounds, rows, and time against `L0`'s full passes |
| G2 | The connected-components operator behind `union_find_components`, its DuckDB `USING KEY` compile, tests, and the docs, `for-ai-agents.md`, and the bundled skill; strategy `L2-uf` | Equal to `L0` everywhere; time against `L0` and `B` |
| G3 | `L2-resident` on L-Store: seeded inserts, erasure rebuild of touched components, edges clustered by component | Equal to `L0` over all epochs; per-epoch cost against `L1` and `L2-uf` |
| G4 (optional) | Parallel union-find (CAS, sampling), hub guardrails (a cap on ids per canonical id, reported as a finding), and recursion (c) only if another job needs it | — |

### Measurements on cdp-bench

- Scales: tiny, 100, 10K, 100K people, and 1M if `L2-uf` makes it practical; one dirty-data run with injected hubs (a shared device, a placeholder email).
- Per strategy (`B` at caps 1–12, `L0`, `L1`, `L1-delta`, `L2-uf`, `L2-resident`): unification wall and CPU time, rounds, rows read and written, staged L-Store bytes, peak memory, and equality with `L0`.
- On the Wvlet engine over L-Store first; the DuckDB compile of `L2-uf` as a secondary run, recorded but not steering the work.

## Open questions

- Syntax of (a): pipe operator or table function, and whether the component rule (min node, key order) is fixed or a parameter.
- How U2's persistent ids (leader by first-seen time) compose with (d)'s split rule.
- Whether hubs should be cut by a policy (production has none in the jobs U1 mirrors) or only reported.
