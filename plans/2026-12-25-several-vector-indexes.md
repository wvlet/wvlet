# Several vector indexes per table

A table could declare one vector index, so searching two columns, or one column by two metrics, left one of them scanning. Decision F2 of the vector search goal: change the stored declaration now, and keep reading the present one.

- **Format.** One index stays the object it is today, byte for byte. Several are a JSON array of these objects in the same property `index.vector`. Segment names already hash the column and the metric, so segments of several indexes don't collide.
- **Older builds.** A build that knows only the object takes an array as a declaration it can't read: it scans, and its garbage collection leaves the segments alone.
- **Unknown entries.** A build ignores the entries of an array that it can't read, and keeps them when it adds or drops others.
- **Calls.** `create_vector_index` adds an index. `drop_vector_index('t')` drops all of them, and `column:` or `metric:` limit it to those that match.
- **Mirrors.** `MirrorTable.withVectorIndexes` takes several, and the table gets exactly these.
- **Text index.** Stays one per table: it already covers several columns.
- **Checks.** `IndexSegments.lean` proves that declaring or dropping one index keeps the others and that a sweep keeps their segments, `TableIndexHistory` creates and drops several at random, and the golden database `1.0-vector-indexes` holds the format.
