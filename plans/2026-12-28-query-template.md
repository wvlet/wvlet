# A template for repeated queries

## Goals

- Recognize a repeated query, such as a daily one with a new date, so that a later policy can learn from its past runs.
- Never store or show a query's text or literals, and never mix the runs of two owners or profiles.

## Background

- SQL and flow queries of one plan compile to similar trees, but with other aliases, subqueries, and function forms.
- The engine's bound plan is no base for a hash. It has computed subqueries into constants, so two different subqueries look the same, and a query that Trino runs has none.
- The fingerprints of built models hash SQL with its literals.

## Design

- Lane: Standard, pre-approved with the goal. Nothing a user sees changes, and nothing is stored or used yet.
- Write the compiler's plan in a normal form, with models expanded, and hash that with the owner, the profile, and a version.
- Literals become a mark. A column is written as what computes it, so projections, subqueries, and aliases vanish. Conditions are sorted.
- Safe direction: what no rule covers is written with all of its fields, which gives two forms of a query two templates rather than two plans one. A template shared by mistake only makes a prediction worse.
- Dates in table and file names are left out, since daily tables would otherwise make a new template every day.
- A flow stage also gets a template of its name, without run or attempt ids.
- Numbers of the plan come along: counts of its parts from the compiler, and input bytes and rows from the engine.
- Tests: literals, layout, SQL and flow forms, restarts, over 100 plans that must differ, and all TPC-H and TPC-DS queries against their generated SQL.

## Alternatives and Why Not?

- Hash the generated SQL text with literals masked: aliases and nesting still differ between SQL and flow.
- Hash the optimized plan: its join order follows literals and statistics, so one query would have several templates.
