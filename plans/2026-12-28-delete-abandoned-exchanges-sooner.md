# Delete the exchanges of a crashed server's queries sooner

## Goals

- After a crash, objects of queries that can't resume go within about an hour, not a day. They may be hundreds of GB.
- A query that a restarted server can go on with stays resumable for more than a day, also when servers share the location.

## Background

- A query can go on after a restart only if its server kept a record of it under `_server/`. Scripts of several queries, debug blocks, and queries of unrecorded users have none.
- A running query renews `_alive` every 10 minutes.

## Design

- **Express lane**: small and pre-approved in the goal's seventh run.
- Without a record, a folder is deleted once nothing wrote to it for 1 hour. With one, after 3 days, which covers a server that is down over a weekend.
- Leftovers are looked for every 15 minutes.
- Signs of life get a thread of their own. They shared one with the deletes, and a long delete could hold them up for an hour.

## Alternatives and Why Not?

- One shorter limit for all: a server that is down for some hours would lose its queries.
