# A shop project checked against dbt over three days

## Goals
- Prove the dbt parity claims with a project of realistic shape, not one feature at a time.
- Turn each difference from dbt into a fix or a filed finding.

## Background
- `spec/dbt/expected` checks one build of a small converted project. It has no changing sources, so it says nothing about incremental models, late updates, or deletes.
- CI has no dbt, so its results must be checked in.

## Design
- Lane: Express. Tests, docs, and spec files only; the engine fix it found is a PR of its own.
- `spec/dbt/shop` holds one dbt project, its native Wvlet version, three days of inserts, updates, and deletes, and the rows of `dbt build` after each day.
- The models are written as a user would write them, without workarounds. Expected rows change only by running dbt again.
- The native project runs on both builders, and the converted project on one. Converted models left as a TODO come from the native project.
- Snapshots, data tests, and variables join the native project as Wvlet gets them.

## Alternatives and Why Not?
- Running dbt in CI: slower, and it fails for reasons outside Wvlet.
