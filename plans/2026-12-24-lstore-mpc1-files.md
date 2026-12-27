# Read MPC1 files in place from L-Store tables

## Goals

- Put existing MPC1 files, such as Plazma partition files, into an L-Store table without copying them, and query them with Parquet files of the same table.
- Change nothing for databases that hold only Parquet: same bytes, same plans, same speed, and older builds still open them.

## Background

- [2026-12-24-lstore-data-file-formats.md](2026-12-24-lstore-data-file-formats.md) is the approved direction: a format per file entry, a reader feature per format, and entries that name a file outside the database.
- MPC1 has no schema, row count, statistics, row groups, decimals, or dates, and its values carry their own types. uni's reader turns a value of another type into NULL without an error.
- Expiry, garbage collection, and `check` work on paths relative to the database folder, and storage refuses any other path.

## Design

Lane: Standard, approved before this note.

- **User flow.** `create table events (time long, name string)`, then `call add_files('events', files: '/plazma/part-1.mpc1')`. `files` takes a file, a folder, or a glob in the last part of a path, local or on S3. The result row counts the files and rows added. Queries, deletes, upserts, branches, clones, and time travel then work as for any table. `call remove_files('events', files: ...)` takes files out without reading them, also when they are gone; the files themselves are never touched.
- **What an add checks.** It reads each file once for its rows, statistics, and checksum, and fails, committing nothing, when a value doesn't fit the column's type, since it would otherwise read as NULL. It also fails when a file has a column the table lacks, unless `ignore_extra_columns: true`. A column the file lacks is NULL. Column types: int, long, double, boolean, string, binary.
- **Adding twice.** A file that the table holds is skipped, so the same call can be repeated as new files arrive. A file that a retained version held, but the current one doesn't, is an error unless `add_again: true`: after `rewrite_files` or a delete, its rows may be in other files, and adding it would repeat them. Once expiry has truncated the log, the table no longer knows. Tables with a declared key are refused, since nothing would check the key.
- **Stored form.** A sixth field `"mpc1"` of the file entry, absent for Parquet; an optional `format` column in partition sets; the path of such an entry is absolute (`/...` or `s3://...`), and that of a Parquet entry stays relative. The state hash covers the format when there is one. The feature `data_file_mpc1` is added before the first commit with one, also when its files are in a partition set. The spec and a new golden database come with it.
- **Never deleted.** A path outside the database is left out where expiry collects what to delete, and storage refuses it as a second barrier. The Lean model of expiry states it.
- **Names.** Columns match by the names and types of the schema version the entry records, then by id to today's columns, so a later rename, drop, or widening changes no row.
- **Reading.** A table with an MPC1 file reads its Parquet files as today and each MPC1 file as one part, merged in file order. Tables with only Parquet files take the same code as before.
- **Compaction.** `call rewrite_files('events')` turns every MPC1 file into Parquet, also a large or single one. The automatic rewrite after writes leaves them alone and doesn't count them as small files: it would copy the files that the user chose to read in place.
- **Other paths.** Iceberg export fails and names `rewrite_files`. `check` reads the files outside too. They get no text index, so a search scans them, and still uses the index of the Parquet files. Workers get each file's format and names. A copy of the database folder doesn't hold them.
- **S3.** Files outside are read with the database's S3 settings when it is on S3, and with the process's own otherwise, on workers too. Files on `gs://` and `az://` are refused for now.
- **Access.** `add_files` needs an admin where a policy is set, since it names files that the server reads. A database on an object store can't name local files.

## Alternatives and Why Not?

- **Let values of another type read as NULL**, as Plazma queries do: rows would lose values without a sign of it. An option can add this later.
- **Create the table from the files' columns:** MPC1 has no types to trust, and one file may lack a column that the next one has.
- **Index files for MPC1 files:** their names derive from paths under `data/`, and a file outside may be replaced.
