# Text index segments for L-Store data files

## Goals

- `apply search(...)` over an L-Store table can skip reading text: one index file ("segment") per data file, built once and never stale.
- This PR makes, keeps, and deletes segments. The next one reads them in queries.

## Background

- Data files are immutable and their paths are never reused for other content (only a restore names a path again), so a segment built from a file stays right for every version, branch, clone, and restore that names the file.
- The user approved index files as a new kind of file in format 1 (2026-12-24). No feature, log operation, or other format change is covered.
- Older builds list only the folders they know in garbage collection, so a new top-level folder is left alone. This is checked by running an older build.
- Vector search plans a second kind of index file with the same life cycle.

## Design

Lane: Standard; the direction is pre-approved by the goal (`wvlet-full-text-search`, D2).

- **User flow.** `call create_text_index('articles', columns: 'title, body')` declares the index and builds it for the files there are. Later writes build it for the files they add. `call build_text_index('articles')` builds what is missing, and `drop_text_index` removes the declaration. Each returns JSON with the files built, so the user sees that it worked. A failed build only warns: files without a segment are scanned.
- **Declaration** is the table property `index.text`, with column ids (a rename keeps the index) and the tokenizer. Properties are already in the format, follow restores and branches, and older builds keep them.
- **Name:** `indexes/<table>/<data file>.<kind>-<settings>`, from the data file's path and the declaration. A reader computes the name and never lists. Other settings give another name, so a changed declaration makes old segments unused, never wrong. The kind leaves room for other index kinds.
- **Content:** chunks of at most about 1M rows, each with its own dictionary, lengths, and postings with positions. Chunks are built and written one after another, so a build of a large file needs memory for a few chunks, and a query can read them in parallel. Blocks of 128 rows carry the highest frequency and smallest length for top-k. Every byte is covered by a CRC.
- **Deletion:** garbage collection deletes a segment once its data file is gone, whatever its kind, and a text segment that no live table declares after the grace period. It lists `indexes/` before `data/`, so a file it finds missing was deleted, not just written.
- **Lean first:** a read with any subset of right segments equals the scan, and collection keeps every segment right.
- Tests: codec against `ScannedPostings` on random texts, a randomized history of the segments' life cycle, a new golden database, and an older build that opens, writes, and collects such a database.

## Alternatives and Why Not?

- Naming segments in the log: needs a log operation, which older builds reject.
- One dictionary per data file: smaller, but a build must hold or spill all postings of a large file, and one query thread reads them.
- A segment next to the data file under `data/`: older builds would delete it as an orphan.
