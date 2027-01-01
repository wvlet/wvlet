---
description: "The reserved keywords of Wvlet, and how to use one of them as a column or table name."
sidebar_label: "A. Keywords"
title: "Keywords"
---

# Keywords

A *keyword* has a fixed meaning in a query. These words are reserved:

| | Keywords |
| --- | --- |
| A | `add`, `agg`, `all`, `and`, `append`, `as`, `asc`, `asof` |
| B | `be`, `between`, `by` |
| C | `case`, `contain`, `create`, `cross` |
| D | `debug`, `dedup`, `def`, `delete`, `desc`, `describe`, `distinct`, `drop` |
| E | `else`, `escape`, `except`, `exclude`, `execute`, `exists`, `explain`, `export`, `extends` |
| F | `false`, `first`, `for`, `from`, `full` |
| G | `group` |
| H | `having` |
| I | `if`, `import`, `in`, `inline`, `inner`, `intersect`, `is` |
| J | `join` |
| L | `last`, `left`, `let`, `like`, `limit` |
| M | `map`, `model` |
| N | `native`, `not`, `null`, `nulls` |
| O | `of`, `on`, `or`, `order`, `over` |
| P | `package`, `partition`, `pivot` |
| R | `rename`, `right`, `rows`, `run` |
| S | `sample`, `save`, `select`, `shift`, `should`, `show` |
| T | `test`, `then`, `this`, `to`, `true`, `truncate`, `type` |
| U | `unpivot`, `update`, `use` |
| V | `val` |
| W | `when`, `where`, `with` |

If a column or a table has one of these names, put the name in backquotes wherever you use it:

```wvlet run
val tasks(id, `order`) = [
  [1, 20],
  [2, 10],
]

from tasks
order by `order`
```

These keywords are not reserved, so you can use them as names without backquotes: `activate`, `activity`, `call`, `concat`, `count`, `depends`, `each`, `end`, `flow`, `fork`, `merge`, `route`, `stage`, `wait`.

After a comma, such a word is a name, too: `exclude user_id, count` leaves out two columns. If a list ends with a comma, start the next operator with `|`, and leave the comma out before the next `stage` of a flow.

`to` and `from` need no backquotes as names of arguments before a colon, as in `call mail.send(to: 'a@example.com')`.

Some words have a meaning only in certain places, such as `table`, `trait`, `apply`, and `unnest`. You can use them as names too.
