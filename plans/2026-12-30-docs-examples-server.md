# Run the docs examples that need a server, several connectors, or script functions

## Goals

- **CI notices** when an example on six more pages stops working. Today `DocPagesTest` only lists them in `notRunPages`: they are parsed, so a wrong name or an outdated statement passes.

## Background

- `usage/remote-server.md` and `usage/team-server.md` are about who may do what. Running their blocks as an admin would prove nothing: each block needs the right person, and someone who is refused without it.
- The pages also show the settings files that the grants name (locations, admins, groups). `DocSettingsTest` reads each file alone, so nothing checks that a grant and the file above it use the same names.
- Federated examples name a Trino warehouse, Snowflake, and Slack.
- The server's tests have a CI job with a time limit, so the added time has to be small.

## Design

Lane: Express — tests, with fixes of the pages where an example is wrong.

- **Server pages:** a test in `wvlet-server` starts a server from the settings files of the page itself, with a local S3 stand-in, and runs each block as the person that the text names. It fails when a block of the page isn't run.
- **Refusals:** what a grant allows is tried before it, and must fail with an access error, then after it, and must work. Any other error fails the test.
- **Federated pages:** stay in `DocPagesTest`. DuckDB databases have the names `td`, `sf`, and `local`, and the Slack connector gets a client with fixed answers. Blocks in Trino's own SQL are only parsed, and are listed with that reason.
- **Script functions:** the page's own scripts run from its folder, which the test allows as `--allow-udf-dir` does.
- **Catalog import:** the shown files are compared with what the importer writes for such tables, and the queries compile against them without a database.
- **IAM roles** of locations are left out here. `TwoOrgsServerTest` covers them with a stand-in for STS.

## Alternatives and Why Not?

- **An embedded Trino as `td`:** closer to the page, but slow to start, and the page's Trino-only functions are those of one hosted service, which it lacks too.
- **Only checking that grants parse:** they do already. The names and the effect are what goes stale.
