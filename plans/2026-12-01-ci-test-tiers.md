# CI test tiers

## Goals

- Shorten CI: a run takes a median of 13.2 minutes (40 runs), and Scala 3 and Scala Native take over 10 each.
- Say where a test belongs, so that new heavy tests don't all land on pull requests.

## Background

- Engine tests run serially in one JVM, and alone for the last 4.5-7 minutes of the Scala 3 job.
- `projectNative/test` links `wvcLib`, which has no Scala tests, for 80-170 s, competing with the other links.
- The wvlet org runs at most 20 jobs at once, so more runners per PR isn't free.

## Design

- Lane: Standard. The direction was agreed with the maintainer; merging isn't authorized.
- Three tiers: PR (default), daily (`daily-tests.yml`), and the existing nightly and weekly workflows.
- uni-test's `Integration` tag marks daily JVM tests: suites from Wvlet or SQL text to the engine that aren't the only check of a row.
- The engine is tested on the JVM on PRs, and daily on JS and Native.
- Row comparisons with an independent oracle, ratchets, golden plans, and optimizer toggles stay on PRs.

## Alternatives and Why Not?

- Aggregate projects for PRs (`prJS`, `prNative`): would also skip the engine's Native link, but add noise to `build.sbt`.
- A class list in `build.sbt`: far from the tests it names.
- The `Slow` tag: says nothing about what a test is.
