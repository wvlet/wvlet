# Open a database in one step, pass parameters, and cancel, in every embedded binding

## Goals

- A program opens an L-Store database, queries it with values from its own variables, and stops a running query, without building query text by hand. Python, Node.js, and Rust build on this, so the options are defined once, in `WvletEmbed` and the C API.

## Background

- Databases already work through statements (`create database '<folder>' if not exists`, then `use`). Each program has to repeat them, quote the path, and find an alias when the folder's name isn't one.
- The JDBC driver turns `?` into literals by scanning SQL quotes. The rules of Wvlet text differ (`"""`, `---` comments, `${...}`), its `DATE '…'` literals don't parse in Wvlet, and it binds a double as a decimal.
- `wvlet_engine_open` returns 0 without a reason, which is not enough once opening can fail on a folder or a profile.

## Design

Lane: Standard, approved in advance by the goal's authorization.

- **Open:** `baseDir`, `database`, and `profile`. `database` runs the two statements above, so it accepts what they accept (a folder or an object-store URI), and tables behave as after `use`. The alias is the folder's name, or `db` when the name can't be an alias.
- **Query:** `params` and `language`. Parameters are positional `?`, as in JDBC. Named ones would collide with Wvlet's `:type` casts and would be new syntax.
- **Binding:** each value becomes a typed literal at a place found by the language's own scanner, so a value can't end a string or start a comment. A `?` inside `${...}` is refused, since a `sql"..."` string would paste the value. The JDBC driver uses the same code.
- **Errors** point at the text the caller wrote, with its `?`, so values don't move the position or show up in the quoted line.
- **C API:** new functions beside the existing ones. `wvlet_engine_open_json` returns the handle or the error. `wvlet_engine_query_json_with` and `wvlet_engine_query_arrow_with` take a JSON object of query options. `wvlet_engine_cancel` stops the running query from another thread. A host finds out whether a library has them by looking up the symbols.
- An unknown option name is an error. With a misspelled `database`, tables would otherwise go to memory and be lost.

## Alternatives and Why Not?

- **Parameters as plan nodes:** kept definitions are stored as text, and the server takes text, so both would need another form.
- **The connector's `lstore` property for `database`:** the database would have no alias, unlike after the statements.
- **A new C struct for options:** every new option would change the ABI.
