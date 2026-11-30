# sqllogictest corpora of SQLite and DuckDB

## Goals

- Check the engine against queries and expected rows that others wrote. The generated queries share our idea of which shapes matter; these don't.
- Expected rows come from the files, so they pass neither through our parser nor through DuckDB.
- A failure is a file, a line, the SQL, both results, and one replay command.

## Background

- SQLite's files are taken from `apache/datafusion-testing` at 64e2529880 (MIT by its `data/sqlite/NOTICE.txt`): 595 files, 5.6M queries, 810 MB. DuckDB's `test/sql` (MIT), at the tag of the DuckDB we run, v2.0.1, is PR 2.
- They aren't SQLite's word everywhere. DataFusion's maintainers replaced about 56K results by DataFusion's own error messages, retyped the columns of 174K queries, and replaced 2,251 results by another database's. Comments in the files say where.
- SQLite divides integers as integers. DuckDB 2.0.1 and Wvlet return doubles, so files disagree with both.
- Compiling on several threads of one JVM isn't safe: names are interned in an unsynchronized map and compared by identity. A run with 4 threads broke one compiler for 1,999 queries. The same table keeps every name for the life of the JVM: on spark2 a worker held 5 million after 11 minutes, about 700 MB, and on x64 three workers of 2 GB ran out of heap. So a worker runs at most 16 files. Filed as an item; not fixed here.

## Design

Lane: Express — test code and a workflow only; the requirements and merge authorization come with the work item. Accepted differences are the exception: each one is asked for.

**Running a file**

- DuckDB runs the statements. Before the next query its tables are written to Parquet and handed to the engine. The engine runs the query as SQL.
- A query is skipped, with the reason counted, when it names a relation that isn't what the file says: a view, a table whose types Parquet changes, or anything a statement touched that DuckDB rejected (or accepted, when an error was expected).
- A directive the parser doesn't know skips the rest of the file, because it may change what later records mean.
- `FLOAT` in SQLite's DDL becomes `DOUBLE` for DuckDB: SQLite's has 8 bytes.

**Outcomes, all counted apart**

- Compared; empty; only NULLs; rejected, exception, and skipped by reason; timed out. Only compared is evidence. Rejections and exceptions don't fail by themselves: a query that stops working lowers its folder's floor.
- Failing: rows differ; the same values in a column of another type class; only the file differs (DuckDB returns the engine's rows); timed out.
- DuckDB is asked only when the engine isn't the file's, so a disagreement between the file and DuckDB is seen only then.
- An accepted difference is a narrow rule with a reason, a ceiling that only goes down, and the maintainer's approval.

**What runs where**

- PRs: a fixed sample of every folder, in the repository, in one JVM.
- Weekly (the user's choice, 2026-11-30: it takes a runner for hours) and on dispatch: everything, fetched by git at the pinned commit, on several JVMs of one job. Not part of "CI passed".

**Pull requests**

1. Parser, runner, SQLite. 2. DuckDB's files and their dialect. 3. `replay/run.py` runs the suite; the table of which bugs and mutants it finds.

**DuckDB's files**

- Their letters give no types, so typed rows come from DuckDB: its text must be the file's, and its rows the engine's. A renderer of our own for nested values and intervals would be the code under test twice.
- Differences are listed one by one with a hash of both results. Narrow rules, as for SQLite, can't separate 2,300 differences of about 80 causes without hiding new ones.
- Files of others may name any path: DuckDB reads and writes the run's folder only.

## Alternatives and Why Not?

- **Ask DuckDB for every query.** Doubles the time, and a file that agrees with the engine needs no second opinion.
- **Give the engine a view's rows as a table.** The view's body would run on DuckDB only, and the query would count as evidence for it.
- **Take SQLite's results back out of DataFusion's comments.** They have no types; 1% of the queries.
- **Vendor the corpus.** 91 MB compressed.
