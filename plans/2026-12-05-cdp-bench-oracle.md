# cdp-bench M2: correctness beyond L0

Roadmap row M2 of [`2026-12-05-cdp-bench-survey.md`](2026-12-05-cdp-bench-survey.md). Lane: Express (the roadmap is the approved direction; no Flow language change).

## Goals

- An independent oracle: hand-written DuckDB SQL of the README policies over the same dataset files, compared with L0 after every epoch, for the tiny fixture (CSV and Parquet), its unsubscribe variant, and the 100-person CI dataset.
- Identity scored by partition equivalence as well as pairs, in `scores.tsv`.
- Intents emitted at most once across retries, for both journeys.

## Background

- Today every strategy is compared with L0, and L0 with hand-derived files only on the tiny fixture. At scale, a policy bug shared by every Flow (they share models such as `cdp_identity_nodes` and `cdp_event_sources`) goes unnoticed.
- Identity uses four rounds of min-label propagation plus a conflict audit; a component that needs more rounds fails the audit, but nothing computes the true components.
- The journey block already audits `intents` for one row per (customer, action); `recovery_intents` has no such audit.

## Design

### Oracle (`CdpOracle`, test scope)

- One in-memory DuckDB connection through `duckdb_jdbc` (already a runner test dependency). It reads the dataset's files itself (`read_csv` with all columns as text, or `read_parquet` over a file or folder) with the same file lookup as the harness, and casts times to epoch seconds. It never reads the Wvlet database.
- SQL lives in `spec/cdp-bench/oracle/epoch.sql`, run once per epoch with the run values as DuckDB variables (`getvariable('cutoff')`). It follows the README's Policies section, not the Flows:
  - Stateless outputs are queries over all inputs at the cutoff: events (first delivery per event id among deliveries sealed so far, minus snapshot ids; sealed epoch and lateness from the clock), identity, profiles, profile events, recent activity, cart window, cart customers, audiences, statistics. Membership changes diff the audiences with the previous epoch's, kept in the oracle.
  - Identity components come from a recursive CTE (reachability to a fixpoint, component = smallest reachable node), not a fixed number of rounds.
  - Journeys are step functions over the oracle's own state tables (`journey_state`, `intents`, `recovery_state`, `recovery_intents`), which persist across epochs in the oracle's connection.
- `CdpBenchTest.assertOracle(ref, oracle, e)` compares every output of `outputs` (same columns) as sorted text rows, with integral numbers normalized, and names the first differing table and row.
- Runs in `runAndCheck` (tiny, CSV and Parquet), the unsubscribe test, and the generated CI run. Not in the sweep (the gate is strategies vs L0 there).
- A later PR that changes a policy updates `epoch.sql` in the same PR; the README says so.

### Identity partition scores

- New measurement model `cdp_identity_partition` over (component, person) cells of mapped keys: `persons`, `components`, `split_persons` (persons whose keys span more than one component), `merging_components` (components holding keys of more than one person), `exact_persons` (persons whose keys form exactly one component holding nothing else).
- `CdpIdentityScore` gains these, plus `exactPartition = split_persons = 0 and merging_components = 0`. `scores.tsv` gains the columns.
- tiny `expected/identity_score.csv` gains hand-derived columns: epochs 1–3 split 2 (P3: `c003`/`c007`; P5: `c005`/`a-e5c3`), epoch 4 split 1, epochs 5–6 an exact partition.

### Intents at most once across retries

- Journey-block audit: `recovery_intents` has at most one row per (customer, action) (a customer enters once, so each action happens once); `intents` already has it.
- Test: epoch 4 of tiny issues both a reminder and a recovery intent. Its journey block fails an audit after the flows, publishes nothing, then the retried block commits each intent once: both tables equal the expected files and no (customer, action) repeats.

## Alternatives and why not

- **Oracle in Scala collections.** Readable for small data, but slow on the CI dataset and further from "SQL of the policies" that a reader can check against the README line by line.
- **Oracle as another Wvlet strategy.** Shares the compiler, engine, and models with what it checks, so it is not independent.
- **Compare by fingerprints.** The oracle's tables are small in CI; full rows give the first differing row directly.

## Out of scope

- M3 (sweeps on the bench hosts) is the next PR.
- An oracle in the interval sweep and at sf1+: the oracle is a CI correctness check.
