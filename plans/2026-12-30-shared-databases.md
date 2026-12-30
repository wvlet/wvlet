# Shared databases of a server

An L-Store database on S3 reaches a server's users only after an admin runs `import database`, and is gone after a restart. This adds a list of databases that the server opens itself, so that every user with a grant reads them by name.

## Direction

- **The list is `databases.json`** in the server's settings folder, beside `access.json`, and works like it: the operator edits it, or `create database '<path>' as <name>` adds to it. Entries are `"<name>": {"path": "<folder>"}`. Without the settings folder or an access policy there is no list, and nothing changes.
- **`import database` stays as it is**: for admins, until a restart. Only `create database` is recorded.
- **One owner.** `SharedDatabases` holds the open catalogs. The engine sessions of clients, of compiling flows, and of flow runs attach them, so a run opens nothing again. A database that can't be opened is retried in the background. Its name stays reserved meanwhile, so it never means something else.
- **Who may create:** `create` on their org, and `read` and `write` on the location of the path. The user gets `ownership` of the new database. Store options, and paths where a database exists already, need an admin.
- **Names.** A new name can't be one of the profile, of an engine's schema, of another database, or, for users who aren't admins, one that any grant is on. All get the same refusal. When an edit of the file names a schema that an engine has, the schema keeps its name, for the access check and the engine alike.
- **Paths.** A shared database can't be inside another one, or around it.
- **Stages on a pool** that read a shared database run on the server, as for other catalogs that the process doesn't have.

## Not in this change

Databases in a location with a role (vended credentials need them: catalog 3), `drop database`, and the list on S3 (durable lane).

## Tests

Two orgs over HTTP, JDBC, and flows; a restart; name clashes in both directions; creation with each grant missing; a database that can't be opened; and no list without a policy. Refusals run on the unfixed code first.
