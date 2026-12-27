# L-Store follow-ups: workspace retention and cross-database model pins

Follow-ups left by workspaces phase 1 (#3345) and changesets phase 3 (#3355). Goal: L-Store reliability and format 1.0. One PR per item.

## 1. Workspace retention and `dropped_days` for workspaces

Today a workspace's floor is the branch floor: its `retention.*` properties are ignored, and a dropped workspace has no `dropped_days` protection, so `drop workspace` followed by an expiry pass with `days: 0` deletes its objects.

- `CatalogExpiry.floorOf` reads `retention.days` / `retention.versions` from workspace rows as from table rows, counting the workspace's own versions (its `changes` rows, which `PutFiles`, `DeleteFiles`, and relation operations touch).
- `CatalogExpiry.dropped` lists dropped workspaces too (`Dropped` carries name, schema, properties, and a kind). `protectedDrops` groups both kinds by (schema id, name ignoring case), since a table and a workspace share the schema's names: the latest drop of a name is protected whichever kind it is.
- `WorkspaceGc.kept` already reads `floor.of(id)`, so a protected or overridden workspace floor keeps its objects through mark and sweep.
- `call set_retention(table: 'docs', ...)` sets a workspace's properties as a table's. `restore table docs` restores the latest dropped workspace named `docs` when that drop is newer than any table's of the name (or `at version` names a workspace); `system.dropped_tables` stays tables-only, with `restorable_until` computed over both kinds.
- Format: no codec change. The retention record's per-branch `tables` list may name workspace ids; the spec says so. Lean: `Expiry.lean`'s `Drop.name` already abstracts the name key, so only its doc changes (no new definitions, no trace change).

## 2. Subscription records for incremental models' cross-database sources

`LogSubscriptions.modelPins` pins same-database sources from the model's recorded `wvlet.incremental.base`. A source in another L-Store database isn't pinned, so builds further apart than that database's `retention.days` rebuild.

- After a build commits, for each source in another L-Store database, create or advance a subscription in that database named `model:<model database>/<model table id>` (a reserved prefix that user names can't take: `checkName` refuses `:`), following the source table, at the version the build read, with the default `max_lag` (7 days).
- Record path: `subscriptions/<branch id>/<name>/<n>.json`. `:` is not portable (Windows paths), so the stored name encodes it: the record folder uses a filename-safe encoding of the reserved name. Details settle in the PR after reading `LogSubscriptions`.
- Drop the subscription when the model stops reading the source (a later build whose sources omit it) or the model is dropped.
- Lean: `Subscriptions.lean` already models pins by cursor; a model's subscription is an ordinary one, so no model change unless the PR finds one.
- Docs: design/incremental.md and "When a model rebuilds".
