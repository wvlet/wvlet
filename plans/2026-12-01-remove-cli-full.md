# Remove the full JVM CLI pack

## Goals

- Ship one JVM CLI distribution. DuckDB no longer needs to be bundled in it, so `wvlet-cli-full` goes away.

## Background

- The full pack has never been released: v2026.3.0, the latest release, predates the lite/full split and ships one tarball.
- It bundles DuckDB and Snowflake, so it was also going to be the only packaged JVM CLI with Snowflake. The npm CLI includes DuckDB but not Snowflake.
- The connector modules are published to repo.wvlet.org from the next tag on.

## Design

- Lane: Standard, direction pre-approved in the launch request (packaging is an always-gate area). The PR stays a draft and is not merged by the session.
- Remove the `cliFull` project and its tarball from the build, CI, and the release. Keep both connector modules; `cli` uses them in Test scope only.
- Opting in means copying the connector jar and its JDBC driver into the CLI's `lib/`. The install page and the missing-connector error say so.

## Alternatives and Why Not?

- Keep the full pack for Snowflake only: still a second distribution, for one connector that two jars add.
