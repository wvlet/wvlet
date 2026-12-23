# Read only the OLTP rows a join can match

## Goals

- `from app.stock join app.accounts on stock.w_id = accounts.id where accounts.id = 1` reads one warehouse's stock instead of the whole table.

## Background

- `key_range_scans` narrows a scan by filters on its own columns. A join's equality isn't one of them.
- Remote scans in federated statements already take a join's build keys at run time (`remote_key_filters`), only when the build is estimated small, because their query has to wait for it.

## Design

Lane: Standard, pre-approved by the goal run.

- **Runtime keys.** Keyed scans take the build's distinct keys through the same path, behind a new toggle, `keyed_join_filters`. The keys come from any build: a Parquet file, inline rows, or another OLTP table.
- **No size gate.** The scan runs in this process after the build, so the number of keys at run time decides how to read: point gets, key-prefix ranges, index lookups, or a key range.
- **Combined with filters.** Filters on the scan and build keys on different key columns together can fix a whole key.
- **`int` and `bigint`.** An `int` key column joined with `bigint` keys is narrowed too.
- **Proof first.** A Lean model shows that reading once per distinct key gives the rows that filtering the table by those keys gives.

## Alternatives and Why Not?

- Derive a transitive key filter while planning: it covers only constants (`accounts.id = 1`), and `join_key_filters` already does part of it. Runtime keys also cover filters on non-key columns and joins with files.
- Reuse `remote_key_filters`: its estimate gate would skip most OLTP joins, since a store has no row counts.
