# Let in-process JDBC connections open a profile

## Goals

- `jdbc:wvlet:<folder>?profile=<name>` reaches the tables of a profile's connectors, first of all OLTP tables, from DBeaver, Spark, or Java code. Today only `WvletEmbed.open(baseDir, profile)` does.

## Background

- `profile` already exists for `jdbc:wvlet://host`, where it names a server profile. That meaning stays.
- The single driver jar doesn't contain the `oltp` connector, and `wvlet-oltp` isn't published to Maven.
- An OLTP store folder can be open once. JDBC tools open several connections, each with its own engine, so the second one would fail.

## Design

Lane: Standard, pre-approved by the goal run.

- **User flow.** Add the profile to `~/.wvlet/profiles.json`, put `profile=<name>` in the URL, and query `app.accounts`. An unknown profile fails the connection. Removing the parameter restores today's behavior.
- **One jar.** `allInOneJar` includes `wvlet-oltp`; the POM lists it only as `provided`.
- **Shared store.** Connectors of one process on the same folder share one open store when their tables and isolation agree. The folder lock still keeps other processes out.
- **Streaming.** A profile engine spools results, so `stream_results=true` is accepted and has no effect.

## Alternatives and Why Not?

- Publish `wvlet-oltp`: a new public artifact is a separate decision.
- Share one engine between connections: definitions and saved tables would leak between sessions.
