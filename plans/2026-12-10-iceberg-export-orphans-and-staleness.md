# Iceberg export: sweep orphaned metadata, close the staleness window

## Goals

- (A) Garbage collection removes export metadata files that nothing names, so a crashed or lost export race doesn't leave files under `iceberg/<table>/metadata/` forever.
- (B) A following export never stays behind a newer export that finished during its final puts.
- Each case gets a test that reproduces it (fails on main, passes after).

## Background

- An export claims metadata version `N` by putting `metadata/<N>-m0.avro` if absent, then writes the manifest list and `v<N>.metadata.json`, checks `version-hint.text`, puts the hint and `export.json`, and deletes the replaced export's three files by name.
- After its puts, a following export reads claim `N + 1`; a different manifest there means a newer export ran, so it exports again above it.
- The window (spec, Iceberg export): writer W at `N` passes its hint check; V exports at `N + 1`; X exports at `N + 2` and deletes V's files, claim `N + 1` included, as the export it replaced. W then puts hint `N` over X's `N + 2`, finds no claim `N + 1`, and stops. The table's export reads version `N` until the next write. X's `v<N+2>` files are now named by nothing.
- GC (`CatalogOrphans.remove`) lists `data/`, `partition_sets/`, `segments/`, `staging/`, `root/`, `branches/`. It reads `export.json` files only to keep their data files; it deletes nothing under main's `iceberg/`, and a live branch's export files (in the `branches/` listing) are used only when the branch is dropped. It deletes only files older than the grace period (3 days), so writes in progress are safe.

## Design

- Lane: **Standard**. GC deletes files in a new folder (deletion of user data), and the export protocol changes which files it deletes.
- (B) An export that replaces another deletes only the replaced metadata and manifest list, not its claim `<N>-m0.avro`. Claims stay until GC removes them after the grace period.
  - Claims above `N` are then dense within the grace period: every export picks `N` from a hint, `export.json`, or a lost claim at `N - 1`, all of which leave claim `N - 1` in place.
  - After its puts, a following export reads claims `N + 1`, `N + 2`, … until one is missing (today it reads only `N + 1`) and exports again above the newest when any of them holds another manifest. Checking only `N + 1` is not enough: an export of the same files can take `N + 1` with equal bytes while a newer one is at `N + 2`.
  - The last export to finish names the latest version; no reader-side repair is needed.
  - Remaining contract, which the spec states: an export's last (16th) try skips these checks, so it can still leave an older version current until the next refresh. Exports at an explicit version keep today's contract: the last to finish is current.
  - Kept claims are full manifests (kilobytes per export). A table exported often keeps up to 3 days of them until GC removes them. I chose this over replacing them with a small marker, which would make retries happen when the bytes are equal.
- `drop_iceberg_export` stays list-free (`LogObjectStoreDatabaseTest` checks this): it deletes the hint, the current metadata, and `export.json` as today, and leaves the claims of replaced exports for GC. A lost claim makes an export read the claims above it by name and retry above the newest, so a new export into the same folder skips past the old claims.
- (A) GC lists main's `iceberg/` with the other folders and takes a live branch's export files from the existing `branches/` listing, before it reads what names them. In each export folder it keeps:
  - `export.json` and `version-hint.text`;
  - the three files of the version `export.json` names;
  - `v<N>.metadata.json`, `<N>-m0.avro`, and `snap-*-<N>.avro` for the `N` the hint names.
  It deletes other files older than the grace period, including files in a folder that has no `export.json`.
  - A pinned in-flight export names its predecessor in `export.json`; its own new files are younger than the grace period, so they stay.
- Docs: update the spec's Iceberg export section (claims kept until GC, which closes the window; GC sweeps export folders; what drop deletes), the GC lists in `design/engine.md`, and the `CatalogOrphans` Scaladoc. This is not a codec change. The golden copies leave out `metadata/` already, so a new golden would be byte-identical to `iceberg-export-2`; I'll add none and say so in the PR.
- Tests:
  - A storage hook runs V and X between W's hint check and its puts; the export must end at the head version.
  - A claim, manifest list, and metadata left by a "crashed" try are swept once they are past the grace period, and kept before then; the current export still reads through DuckDB.
  - Drop, then export again into the same folder.

## Alternatives and Why Not?

- Probe `N + 1, N + 2, …` after the puts: a deleted claim at `N + 1` stops the probe, so it can't see `N + 2`.
- Make the hint a put-if-absent or versioned file: a protocol change for Iceberg readers, which read `version-hint.text` as-is.
- Repair on the next read: readers are external engines; only the next refresh could repair, which is today's behaviour.
