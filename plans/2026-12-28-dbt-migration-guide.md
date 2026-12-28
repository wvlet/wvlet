# Migrate a dbt project with the guide alone

## Goals

- An AI agent migrates a dbt project from its files and the bundled skill, without `wvlet import dbt`.
- The result is written as a Wvlet project, not as a line-by-line translation, and has the same rows and data tests.

## Background

- `references/dbt-migration.md` begins with the converter's output, so it is no use without the converter. The user decided on 2026-12-28 to remove the converter once an agent has done its job with the guide.
- Some rules are only in the converter's code: config precedence, dbt's default materialization, snapshot configs, test severity, and what a project can lose silently.

## Design

Lane: Express. Docs only, and the direction was approved with the goal `wvlet-beyond-dbt`.

- The guide's workflow follows the dependency order: take stock, `wvlet init`, sources and seeds, staging, marts, snapshots, tests, build, compare.
- The first step lists what the project uses, and the last one reports what was left out, since hooks, tags, freshness, and exposures get lost silently otherwise.
- It says where to redesign: incremental models without filters, keys as declarations, helper models in place of CTEs, variables with types.
- Trial: a fresh subagent gets the skill and a copy of a dbt project, without the expected rows, the native project, or the converter. Its rows are compared with dbt's after each of the shop's three days. What went wrong is fixed in the guide in general terms, and another fresh subagent repeats it.

## Alternatives and Why Not?

- **Keep the converter as a first step.** It needs upkeep with each syntax change, and an agent covers more of a project.
- **Describe the sample projects in the guide.** The trial would pass without showing that the guide works for other projects.
