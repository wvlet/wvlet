# Nested columns in L-Store tables

Goal: an L-Store table keeps list, struct, and map columns with their types, and older builds refuse the database instead of misreading it. Approved by the maintainer on 2026-12-23, after Iceberg tables (#3661).

- **Types.** The catalog stores a nested type as a string of its parts, such as `struct("x" int, "y" string[])`. Struct field names are always quoted, so any name reads back.
- **Feature.** The first commit with such a column adds the reader feature `nested_columns`. Databases without one stay readable by older builds.
- **Field ids.** The fields inside column id `c` get the Parquet field ids `(c + 1) * 65536 + k`. They need no place in the catalog, and they let `export_iceberg` describe nested columns without rewriting files.
- **Changes.** A nested type widens to no other type. A change inside it makes a new column and rewrites the files, as other type changes do. So the rules that `Schema.lean` models stay the same, and the Lean model doesn't change.
- **Statistics.** Nested columns have none, as the spec already said.
- **Gate.** The spec is `design/lstore-format.md`; the golden database is `spec/lstore/1.0-nested`.

Not in scope: adding a field to a struct without rewriting files, and top-level `time` columns.
