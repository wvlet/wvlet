# Declare the text index of a mirrored table in the mirror's config

## Goals

- Whoever sets up an OLTP mirror can give its L-Store table a text index at any time, also when the table is already mirrored. Today the index has to be declared before the first copy, on a table made for it.

## Background

- An index is declared in a table property. The `oltp_mirror` commit rule lets only the mirror's subscriber change a mirrored table, and only in a commit that moves the table to a newer OLTP version. So `create_text_index` fails there.
- The rule is part of the stored format and stays as it is.
- The mirror's background thread already builds the segments that a table's files lack, after each cut.

## Design

Lane: Standard, a new setting. The user chose the direction and allowed auto-merge on 2026-12-24 ("In the mirror's config").

- The owner of a mirror names the text columns, and optionally a tokenizer, on the `MirrorTable`. The next cut declares the index in its own commit, and the background thread builds it for all files, old and new. `call build_text_index(...)` on the table shows that it is there.
- With nothing new to copy, the setting waits for the next change of the store. The commit rule accepts nothing else. Until then, `build_text_index` says that the table has no index and that the mirror's configuration declares it with the next changes it copies.
- A changed setting replaces the index with the next cut. An unchanged one writes nothing.
- A table without the setting keeps whatever it declares, so indexes declared before the first copy survive. Leaving the setting out therefore can't remove an index; removing one is its own value, `MirrorTextIndex.none`.
- An unknown column or one that isn't text fails when the `MirrorTable` is made, and again in the cut against the table's real columns, before the commit. The message names the table and the column.
- On a large table that is already mirrored, the first build takes a while. It shares the mirror's one background thread, so compactions wait for it, and so does `close()`. Without the background thread, it runs in the cut's call.
- `create_text_index` and `drop_text_index` still fail on a mirrored table when they would change its declaration, and now say to set the index in the mirror's configuration.
- The commit carries one more property and is otherwise the same cut, so the mirror protocol and its Lean model don't change. The server's job store gets no index.
- `design/oltp.md` and the L-Store page of the website, which say to declare the index before the first copy, describe the setting instead.
- Tests cover a table already mirrored, the first copy, both kinds of cuts, a catch-up in several commits, a full replace, changes and removal, and the errors.

## Alternatives and Why Not?

- **Allow index properties from any writer.** Older builds would reject such commits when they read the log, so it needs a protocol feature.
- **No setting means no index.** It would drop indexes that were declared before the first copy.
- **Apply the setting in a commit of its own.** The commit rule rejects it, as it doesn't move the version.
