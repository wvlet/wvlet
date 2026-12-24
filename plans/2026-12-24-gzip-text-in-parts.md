# Read large gzipped CSV and JSON Lines files in parts

A `.csv.gz` or `.jsonl.gz` file is inflated in memory, and then held as rows, so that a file whose text is larger than the heap can't be read.

- A gzipped file larger than `CsvLayout.PartBytes` is inflated once to a file in a spill folder, a buffer at a time. The two passes of a plain file then read it: the layout, and the rows, a part per task.
- The file lives in the process (`InflatedFiles`), by path and version. It is deleted a minute after its last read, or as the process exits. The passes, a query's tasks, and the next query share it, and no operator has to release it.
- `Gunzip` inflates local and remote files alike. It checks every member's checksum, so a cut or changed file fails.
- At compile time, the types of a gzipped JSON file come from its start, as those of a plain one do (`SourceIO.readGzipPrefix`), and one that is an array is read whole without a copy.
- Smaller gzipped files, and all of them on Scala.js, are read as before.

Not chosen: inflating twice without a file. It needs no disk, but inflating is the slowest step and can't run in parallel, so it would double the time.
