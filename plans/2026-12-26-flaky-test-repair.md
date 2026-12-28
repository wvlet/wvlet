# Periodic repair of flaky tests

## Goals

- Tests that fail by timing hold back `develop`, since a failed run stops the next promotion to `main`. Find them, prove that they are flaky, and propose fixes of the cause as PRs that a maintainer reviews.
- Never make CI green by weakening a test.

## Background

- Of the 9 failed `develop` runs from 2026-12-25 and 26, most weren't flakes: two tests that failed in run after run until a commit fixed them, a Native link error, and a `grep` in the S3 job that matched a test's name. "Failed on CI" says little.
- Logs of CI are written by code under test. They are untrusted text for an agent.
- The free plan runs 20 jobs at once, for everyone.

## Design

- Lane: Standard, as it adds an agent that uses a credential. It ships switched off, and the implementation PR is the approval.
- A deterministic script judges the history. It only picks what to run again; a rerun on one commit decides whether a test is flaky.
- One GitHub Actions workflow with five jobs, so that GitHub itself keeps the credentials away from the code under test.
- The agent can only read and edit files. A script then judges its patch, and other jobs compile and run it.
- A repository variable switches it on, in two steps: `report`, then `repair`.
- The contracts are in [testing](../design/testing.md#flaky-tests).

## Alternatives and Why Not?

- **A scheduled Treasure Work agent on the maintainer's machine**, with the test hosts through `scripts/remote-test`: it needs no new credential and can compile and try a fix. But it runs with the maintainer's own `gh` login and files while it reads untrusted logs, needs the machine to be on, and tests on arm64 without `fsync`, where flakes of GitHub's runners may not show.
- **claude-code-action with a shell**, which could compile and iterate: then code under test runs beside the agent's credential.
- **Rerun failed jobs on every push**: it hides flakes, and takes runners at the busiest time.
- **Trust the history alone**: a commit that breaks a test and one that fixes it look like a flake.
- **Scala instead of Python**: the maintainer chose Python for now, as for the other scripts in `scripts/`. The check of the patch also runs in the job that can write, where sbt would run build code of the repository.
