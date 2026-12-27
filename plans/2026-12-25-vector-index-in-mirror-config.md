# Declare the vector index of a mirrored table in the mirror's config

## Goals

- Whoever sets up an OLTP mirror can give its L-Store table a vector index at any time, also when the table is already mirrored, as they can a [text index](2026-12-24-text-index-in-mirror-config.md).

## Background

- An index is declared in a table property, and the `oltp_mirror` commit rule lets only the mirror's subscriber set one, in a commit that moves the table to a newer OLTP version. So `create_vector_index` fails on a mirrored table.
- The mirror's background thread already builds the segments of every kind of index, and `rebuild()` already carries a declared vector index over to the new table.

## Design

Lane: Standard, a new setting. The user approved the direction and auto-merge on 2026-12-25 ("add the mirror setting for vector indexes too").

- The owner of a mirror names one column and optionally a metric (cosine by default) on the `MirrorTable`. The next cut declares the index in its own commit, and the background thread builds it for all files, old and new.
- The rest is as for text: no setting keeps what the table declares, `MirrorVectorIndex.none` removes the index with the next cut, a changed column or metric replaces it, an unchanged setting writes nothing, and a setting waits while the store has nothing new to copy.
- The setting is the list of the table's vector indexes, of which a table has at most one today. More than one fails, so allowing several later breaks no caller. `MirrorVectorIndex.none` is the empty list.
- A table can have both settings. One cut declares both indexes.
- A missing column, or one that isn't a list of numbers, fails when the `MirrorTable` is made, and again in the cut against the table's real columns, before the commit.
- `rebuild()` carries the old table's vector index over only without a setting, so a changed or removed one isn't overwritten.
- `create_vector_index` and `drop_vector_index` still fail on a mirrored table when they would change its declaration, and now say to set the index in the mirror's configuration.
- Tests mirror those of the text setting, plus both indexes on one table, a rebuild with a changed and a removed setting, and `nearest` through the index against the exact scan.

## Alternatives and Why Not?

- **A setting of a single index.** Separate work will let a table declare several vector indexes, and this setting would have to change then.
- **One setting for all kinds of indexes.** Text and vector indexes have different options, and it would change the setting of #3792.
