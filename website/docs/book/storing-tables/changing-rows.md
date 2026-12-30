---
description: "Add rows to a table with append to, and remove rows with delete."
sidebar_label: "11.3 Changing Rows"
title: "Changing Rows"
---

# Changing Rows

Run these examples in the same folder as those of the previous section.

`save to` replaces the whole table. To add rows and keep the old ones, use `append to`. To remove rows, select them with a query and end it with `delete`:

```wvlet title="change.wv"
import database 'data/mydb'
use mydb

from [['pad', 5]] as t(item, amount)
append to sales

from sales
where item = 'ink'
delete

from sales
order by item desc
```

```bash
wvlet run -f change.wv
```

```bash
┌────────┬────────┐
│  item  │ amount │
│ string │  int   │
├────────┼────────┤
│ pad    │      5 │
│ pen    │     10 │
├────────┴────────┤
│ 2 rows          │
└─────────────────┘
```

`delete` removes every row that the query above it returns. Before you delete, run the query without its last line and check the rows.

If you run `change.wv` again, the table gets a second row for the pad, because `append to` adds the row each time. Don't run it again now, because the next section shows the versions after one run. A file that uses only `save to` returns the same table on each run.
