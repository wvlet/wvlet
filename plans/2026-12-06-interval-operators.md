# Interval operators

## Goals

- Let Wvlet answer time-series questions about intervals (jobs, sessions, bookings, validity periods) that SQL handles poorly or not at all: how many intervals are open at each moment, which intervals form one busy period, which lane each interval goes in for a timeline view, and what would have happened under a fixed concurrency limit.
- Phase 1 ships the two operators that also compile to portable SQL, `interval_depth` and `interval_merge`, so they run on every engine. Later phases add the sweep-only operators on the Wvlet engine.

## Background

- td-system-insight's `timeline/` package implements these as in-memory sweeps over sorted intervals: `Interval.sweep` (open intervals at each change point, used for peak-time reports), `IntervalLayout.layout` (lane per interval), and `TimelineAnalysis.simulateWithFixedCQ` (queue simulation under a concurrency cap). Each runs per account after a DuckDB query fetches the rows.
- Depth and merge are expressible with window functions (an event running sum, gaps-and-islands), but the SQL is easy to get wrong at boundaries and is rewritten per query. Layout and simulation carry state across rows (free lanes, a waiting queue) and can't be written as one SQL query.
- `connected_components(src, dst)` set the pipe-operator pattern: `| name(args)` resolves to a built-in when no partial query of that name is in scope. Partial queries (`def name(a: any) = where ... | select ...`) are inlined in the typer before typing.

## Design

Lane: Standard — new user-facing syntax; the user approved the operators, the `interval_depth` name, and phase 1 without grouping.

- Syntax: pipe operators over a relation of intervals, `from jobs | interval_depth(started_at, ended_at)`. The whole input is one timeline; per-group runs are not in phase 1 (the user's call), and can come later from a preceding `group by` or a trait.
- Intervals are half-open `[start, end)`. Rows with a NULL bound or `end <= start` are dropped.
- `interval_depth` returns a step function `(at, depth)`: one row per distinct start or end, where `depth` is how many intervals cover `[at, next at)`. An interval ending at `t` doesn't cover `t`, so the last row has depth 0.
- `interval_merge` returns the maximal ranges the intervals cover, `(start_at, end_at, intervals)` (`end` is a keyword in Wvlet and SQL), where `intervals` counts the inputs in a range. Touching intervals merge (`[1, 3)` and `[3, 5)` give `[1, 5)`), since the result is the covered set.
- "How many at time t" needs no new operator. The docs show the portable form (`where start <= t and end > t` then count), and an asof join over `interval_depth` for many points, which compiles only for DuckDB and the Wvlet engine.
- Both are built-in partial queries: Wvlet source in the compiler, inlined exactly like a user's `def name(a, b) = ...`, so a user's own definition of the same name still wins, as with `connected_components`. Every dialect and the Wvlet engine run the inlined steps with no new SQL generator or engine code:
  - depth: each interval crossed with `[[1], [-1]]` gives a +1 event at its start and a −1 at its end, summed per `at`, then a running sum over `at`.
  - merge: the max end of earlier intervals in (start, end) order starts a new range when it is below the start; ranges are grouped.
- Checked by hand as a user partial query: the same rows on the Wvlet engine and DuckDB, with ints and timestamps; Trino, Snowflake and Hive get `values` cross joins and `sum() over (rows between unbounded preceding and current row)`.
- No `Optimization` toggle: the engine runs only existing operators. A sweep operator comes with `interval_layout`, which can't be written this way.
- Tests: spec cases for boundaries (touching, nested, equal ends, NULL, empty, timestamps), SQL tests per dialect, and the engine compared with DuckDB on random intervals.
- Docs: a `website/docs/syntax/intervals.md` page, plus `for-ai-agents.md` and the bundled skill.

### Later phases (separate PRs)

- Per-group runs (e.g. per account), via a preceding `group by` or an interval trait on the row type.
- `interval_layout(start, end)`: the input rows plus `lane`, the smallest lane free at the interval's start (greedy in start order, so lanes = peak depth). Wvlet engine only, as a sweep operator with a toggle.
- `interval_simulate(created_at, duration, slots)`: the input rows plus simulated start and end times when at most `slots` run at once, in arrival order. Wvlet engine only.
- Interval overlap joins (`a.start < b.end and b.start < a.end`) are an engine join strategy, not a pipe operator; tracked separately.

## Alternatives and Why Not?

- **A relation node with its own SQL generator and engine operator, like `connected_components`**: depth and merge are exact as ordinary steps, so a node would add per-dialect SQL and an operator with nothing to gain yet.
- **Ship them as stdlib `.wv` definitions**: the stdlib's catalog, reference-page, and Snowflake golden generators treat stdlib defs as functions; a compiler built-in avoids that machinery for two definitions.
- **Table function `from interval_depth(jobs, …)`**: needs a relation-valued argument the typer doesn't take.
- **Emit only rows where depth changes**: drops boundaries where one interval ends as another starts; that needs an extra window for little gain, and users can filter with `lag`.
- **Merge only overlapping, not touching, intervals**: gives two ranges for one continuous busy period, which is rarely what a gaps-and-islands query wants.
