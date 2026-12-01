# Type an inlined model's columns without the parameters of the models that read it

## Goals

- A column read by a model has the type of that column, whatever the parameters of the models that read it are called.
- #2752 did this for values. Types still come from the caller's parameters, and this gives wrong rows, not only wrong schemas.

## Background

- `GenSQL.inlineModel` types the inlined body again in the caller's context. The identifier rule looks at the scope before the input columns, so a column without a type takes that of a caller's parameter of its name.
- Method variants are chosen by type, so the generated SQL changes:
  - Wrong rows: `from_unixtime` of a double column 7.5 returns 00:00:08, when the caller has an int parameter of the column's name; 00:00:07.5 is right.
  - Wrong errors: `truncate` of a double column, `from_unixtime` of an int column, when that parameter is a string.
- Found by a probe that renames the caller's parameter: 10,080 comparisons of schemas, engine rows, and SQL for DuckDB, Trino, and Hive. A parameter's name must not matter, so the renamed query is the control.

## Design

Lane: Standard. The item's fix contradicts its own constraint, so the direction needs the user. Merging isn't authorized; ask.

- The item's fix (type in `contextOutsideModels`) is not safe. A caller's parameter also hides a val, model, or flow of its name in another file or later in the file. Without it, those type the column:
  - Right rows become wrong ones: double column `d`, parameter `d: double`, `val d = 1` in another file: `from_unixtime` gives 00:00:08 instead of 00:00:07.5. On the engine also with the val before the query.
  - Right rows become errors with a model or flow of that name, and with no such name when the column's type isn't known (a table missing from the catalog, a `sql"..."` column) but the parameter's happens to be right.
- Approved by the user: when an inlined body is typed again, a name that is a column of the input takes the column's type if that type is known. Names bound to values were substituted before, so what is left of that name is the column. Else as on main.
  - Built narrower than the prototype: only a model argument gives way, marked on its symbol where GenSQL binds it. A flag on the typing pass would also let columns shadow lambda parameters, aliases, and vals.
  - It is the identifier rule, so the Lean name-lookup model is updated first.
  - Known types are listed, so a type that is missing there stays as on main: built-in value types and arrays and maps of them, but not `any`, `null`, or an unbound `A`.
  - Remaining: a column of unknown type still takes the parameter's type, as on main.
- Measured on the rows and SQL of 1680 cases with such names: no right row changes. With a known schema, all of the 10,080 comparisons with a renamed parameter agree (6132 of the controls compile). With an unknown one, results are those of main. Types and SQL of spec/ are those of main, but for three generated ULIDs (10 of 1634 queries fail in both).
- Tests: schemas, rows, and SQL per target, each failing on main; the cases above that the item's fix breaks; the Lean conformance test.

## Alternatives and Why Not?

- **The item's fix.** Above.
- **Input columns first without asking for a known type.** Right rows of `sql"..."` columns become errors.
- **Input columns first in every typing.** Changes how names outside of models are typed.
