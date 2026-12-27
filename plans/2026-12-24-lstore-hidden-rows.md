# L-Store: remember the rows that delete files hide

## Goals

- `aggregate` on a table with 10% of its rows upserted takes at most 1.5 times the compacted table's time (1.50x after 1 commit and 1.56x after 10 before this change).

## Background

- A scan of a table with delete files reads the key columns of every data file and looks each row up in the delete files' keys. In a profile of the 10-commit case, reading the keys was 45% of the extra work, hashing and looking them up 44%, and dropping the hidden rows 12%.
- Data files and delete files never change, so every scan finds the same rows.

## Design

- The first scan of a row group remembers its hidden rows, one bit per row. Later scans read only the query's columns and drop those positions.
- Remembered by data file and the names of the delete files that apply to it, so a new commit needs no invalidation.
- At most 64 MB per warehouse (about 500 million rows), dropping the files read least recently.
- Toggle `lstore_hidden_rows`. No stored-format change.

## Alternatives and Why Not?

- Faster hashing and lookups: at most half of the extra work, and every scan still reads the keys.
- Storing positions at commit: an upsert would have to read the table, and the format would change.

## Limits

- The first scan after each upsert costs as much as before. So do scans with a row filter, and scans in worker processes.
