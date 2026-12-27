# L-Store Iceberg export follow-ups

Follow-ups of #2887 (`call export_iceberg`), item `2026-12-06-l-store-iceberg-export-follow-ups`.

## Goals

- An export that follows the latest version is current after a `transaction { … }` block or a `wvlet build`, not only after writes outside blocks.
- Exports work on branches and on object-store databases (`s3://`, `gs://`, `az://`), and expiry keeps their files there too.
- Refreshing an export adds no listing to the commit path: object-store listings are slow and paged.
- Trino reads the exports with the same rows as the L-Store read, checked in CI.

## Background

- Refresh after a write lists `iceberg/` to find the following exports, and each export lists its `metadata/` folder to delete the replaced metadata. On S3 both are LIST requests on every write.
- Exports are refused on branches: `iceberg/<table>` is one folder per database.
- The metadata names data files by `file:` URIs under an absolute local path, and the field-id check opens footers by local path, so object-store databases can't export.
- Writes in a transaction block or build skip refresh because they commit in `endTransaction`, not through `TableWriter`. Another session is making after-write maintenance run after blocks and builds; whichever lands second reuses the other's hook.
- Trino's Iceberg connector reads `file:` locations with `fs.local.enabled`, and `register_table` takes an export's folder and metadata file. Trino 484's plugin resolves as a test dependency, next to `trino-testing`.

## Design

Lane: Standard (database layout and retention). The launch prompt set the direction and authorized merge.

- **Export index.** Each export also writes `exports/<table_id>.json`, listing the export folders of that table id. Refresh after a commit reads only the index of each written table: one GET (a 404 when the table has no export), and no LIST. `drop_iceberg_export` removes the folder from the index.
- **No listing in export, refresh, or drop.** The replaced export's metadata, manifest, and manifest list names follow from its `export.json` (metadata version and exported version), so they are deleted by name.
- **Branches.** A branch's exports live under its own folder: `branches/<name>/<branch_id>/iceberg/<table>/`, with the index at `branches/<name>/<branch_id>/exports/`. Main keeps `iceberg/<table>/` and `exports/`. Dropping a branch drops its exports with it, since garbage collection deletes the branch's folder.
- **Object stores.** Metadata names files by the database's URI (`s3://bucket/prefix/db/data/…`), and footers for the field-id check are read by ranged GETs.
- **Retention.** Expiry and garbage collection keep the files of every export of main and of each live branch, found by listing the export folders. These are maintenance passes, which already list. Retention semantics are unchanged (a pin by path), so the Lean `export_keeps` model stays as it is.
- **Transaction blocks and builds.** After a block or build commits, the session refreshes the following exports of the tables the block changed, behind the same `log_iceberg_export_refresh` toggle.
- **Format.** The index and branch export folders are new paths. Spec update and a golden database with a main and a branch export. Not a reader feature: builds without exports ignore these folders.
- **Trino.** A runner test registers each export in Trino's Iceberg connector over a file metastore and compares rows after append, delete, rename/add/exclude column, `rewrite_files`, expiry, a transaction block, and a branch export.
- Other tests: refresh after a block, branch exports, and an object-store export over the in-memory store, asserting that commits with exports make no LIST requests.

## Alternatives and Why Not?

- **Record exports as table properties in the catalog.** Refresh would need no request at all, but each export and drop would become a commit, which changes the version it exports.
- **One shared index file of all exports.** Concurrent exports of different tables would race on one object; per-table files race only on the same table.
- **Branch exports as `iceberg/<table>@<branch>/`.** Nothing would drop them with the branch, and `@` in locations is fragile for some readers.
