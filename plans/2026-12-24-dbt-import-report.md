# List everything `wvlet import dbt` leaves out

## Goals

- A user who migrates a dbt project can trust the report: whatever isn't in the Wvlet folder is listed.
- Names that are Wvlet keywords, such as a CTE named `agg`, convert.

## Background

- `design/dbt-import.md` promises that nothing is dropped silently. The importer kept a list of keys to ignore and never read snapshots, sources' other keys, or descriptions, so each new dbt feature was a silent gap.
- Snapshots get a Wvlet counterpart in another session. Until then they are only reported.

## Design

Lane: Express. A fix with a clear diagnosis; the direction is approved in the goal wvlet-dbt-replacement.

- List what the importer converts instead of what it ignores, and note every other key that has a value. A dbt feature the importer doesn't know then shows up by itself.
- A snapshot is a TODO of its own, with its code. Models that read it say so.
- Descriptions, tags, hooks, freshness, and the like are notes, since the converted model still returns the same rows.
- Data tests of seeds convert like those of models; before, they were dropped.
- `WvletGenerator` puts backquotes around names that are reserved words of Wvlet, except after a dot, where the parser accepts them.

## Alternatives and Why Not?

- Turn descriptions into `---` doc comments: useful, but a new conversion rather than a report fix.
