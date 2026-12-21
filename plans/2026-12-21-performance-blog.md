# Wvlet query performance blog post

## Goal

Announce that Wvlet's in-process columnar engine runs TPC-H and TPC-DS at DuckDB-level speed, explain how, and let readers reproduce it with `engine-bench`. One post on `website/blog`, author `xerial`, tags `tech, performance`.

## Headline numbers (as of 2026-12-21; re-measure on the release commit)

NVIDIA DGX Spark (20 Arm cores, 121 GB), JDK 25, Parquet, sum of median times, every engine on the same machine:

| Suite | Wvlet | DuckDB 2.0.1 | ClickHouse 26.11 (chDB) | DataFusion 55 |
| --- | --- | --- | --- | --- |
| TPC-H SF10 (22) | 4.1 s (1.03x) | 4.0 s | 6.8 s | 7.0 s |
| TPC-DS SF10 (99) | 9.1 s (0.85x) | 10.7 s | 27.9 s | 37.7 s |
| TPC-H SF100 | 33.6 s (1.18x) | 28.4 s | 510 s | 70 s |
| TPC-DS SF100 | 66.5 s (0.92x) | 72.6 s | 290 s | 835 s |

- SF10: commit 8e1797df (#3434). SF100: commit 18ec6a57 (2026-12-01), stale; re-run on the release commit.
- Results are compared with DuckDB's by contents, not row counts. All 121 queries pass on Wvlet.

## Story

Title candidates (no "built in weeks"; claims go in the body):

- "Wvlet Engine: TPC-DS Faster Than DuckDB on the JVM"
- "How Fast Is Wvlet? TPC-H and TPC-DS at SF10 and SF100"

Outline:

1. **Lead:** one chart (per-suite total vs DuckDB) and one sentence: TPC-DS 15% faster than DuckDB at SF10, TPC-H at parity, on a pure Scala engine.
2. **Why Wvlet has its own engine:** one language from laptop to warehouse; run the same `.wv` on DuckDB, Trino, Snowflake, or in process; federation and the Scala.js/Native story in one paragraph, with links.
3. **Methodology:** machine, data generation, warm-up and runs per query, contents check, default settings for every engine, reference engines in separate runs each paired with DuckDB, memory not equalized at SF100 (Wvlet 48 GB heap). Link the `engine-bench` CLI so readers can reproduce.
4. **Results:** totals table, per-query ratio chart (sorted), the queries where Wvlet still loses (TPC-H q-numbers from the dashboard) and why.
5. **What made it fast:** 4–6 techniques, each with a before/after number from its PR. Candidates: join ordering with footer statistics and implied join equalities (#2542), runtime row-key filters, morsel-driven parallel scans and Parquet decode budget (#2601), shared CTE results, fused arithmetic and compiled expression programs (#3434, #3437, #3439), query fusion.
6. **How it was built:** agent-driven optimization loop with A/A-checked A/B toggles, golden plans, and Lean models for the optimizer rules. State that this produced a prototype at benchmark parity; a product still needs years of work.
7. **Limits and next steps:** spilling and memory at larger scales, workloads beyond TPC, distributed execution (link the dist bench), GPU work.
8. **Try it:** install the CLI, run a TPC-H query, run `engine-bench`.

## Work items

1. Re-run SF10 and SF100 on the DGX Spark at the release commit, with contents compared; refresh the reference engines only if their versions moved.
2. Export charts as static SVG/PNG from the dashboard data (the React dashboard does not embed in Docusaurus).
3. Collect per-technique numbers from the merged PRs.
4. Draft the post; review it for claims each sentence can back with a number.
5. Check that `engine-bench` and the CLI install steps work from a clean machine as the post describes.
6. PR to `website/blog/YYYY-MM-DD-engine-performance/index.md`; preview with `pnpm --filter website run start`.

## Decisions (2026-12-21)

- The thesis is portability with performance: one Scala engine on Uni runs everywhere, beats DuckDB (C++) and DataFusion (Rust) on the JVM, and runs in the browser as JavaScript without WASM. Benchmark details stay short and link to the performance docs page. Native code on the JVM (snappy-java) is normal and needs no caveat; the fair preset is not reported in the post.
- Headline both SF10 and SF100. The SF100 methodology states the memory difference (Wvlet 48 GB heap, other engines at their defaults) and explains why TPC-H SF100 is 1.18x.
- Show ClickHouse and DataFusion in the full table, labeled as default settings through their Python/chDB bindings, each paired with DuckDB in its own run, with a reproduction link.
- Publish this week (decided 2026-12-21), not with the next release: the post uses SF10 at 8e1797df (2026-12-20) and SF100 at 486f0758 (2026-12-21), with no re-measurement.

## Open questions

- Include the Mac (Apple Silicon) numbers alongside the DGX Spark?
- Publish the dashboard itself (static page on wvlet.org) for ongoing tracking?
