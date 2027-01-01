---
description: "Summarize rows in Wvlet: group by keeps the grouping keys, agg adds aggregates such as _.count and amount.sum, a where after agg filters groups, and pivot and unpivot reshape the result."
sidebar_label: Grouping and Aggregation
---

# Grouping and aggregation

To summarize rows, such as counting orders per customer or summing sales per month, group the rows with `group by` and compute values for each group with `agg`. The result has one row per group:

```wvlet run
from orders
group by o_orderstatus
agg
  _.count as orders,
  o_totalprice.sum as total
order by o_orderstatus
```

This page shows how `group by` and `agg` work together, how to filter groups, and how to count, pivot, and unpivot.

## group by keeps the keys, agg adds to them

`group by` turns the rows into one row per distinct key. Its output already holds the key columns, so you don't repeat them in a `select` as SQL does. `agg` then adds aggregate columns next to the keys:

```wvlet run
val data(id, category, value) = [
  [1, "A", 100],
  [2, "B", 200],
  [1, "A", 150],
  [2, "B", 50],
  [3, "C", 300]
]

from data
group by category
agg
  _.count as item_count,
  value.sum as total_value,
  value.avg as avg_value;
```

Read `agg` as "add aggregates". In an `agg` expression:

- `_` is the rows of the group, so `_.count` counts them, the same as `count(*)`.
- A column name with a function aggregates that column over the group: `value.sum`, `value.avg`.
- SQL aggregate functions also work, such as `count(distinct product)`.

A grouping key can be an expression. Name it with `as`:

```wvlet run
from nation
group by n_name.substring(1, 1) as initial
agg _.count as nations
order by nations desc
limit 3
```

A key read from one input of a join, such as `a.id`, is named by its column, `id`. When two keys have the same column name, name them, so that the next lines and a saved table can tell them apart:

```wvlet
from orders as a
join returns as b on a.id < b.id
group by a.id as a_id, b.id as b_id
agg _.count as pairs
```

With `group by a.id, b.id`, both columns are named `id`. Reading `id` after the `agg` is then an error, and so is saving the result to a table on the Wvlet engine.

### group by without agg

`group by` alone returns each key with the rows of its group. The rows are in the column `_`, a list with one struct per row:

```wvlet
val sales(id, category, value) = [
  [1, "A", 100],
  [2, "B", 200],
  [3, "A", 150]
]

from sales
group by category
```

| category | _ |
| --- | --- |
| A | `[{id: 1, category: A, value: 100}, {id: 3, category: A, value: 150}]` |
| B | `[{id: 2, category: B, value: 200}]` |

`wvlet run` and the REPL don't print the lists. When a query ends in a `group by`, they show the keys and a sample of each column, under a name such as `arbitrary(value)`. An operator that follows, `save to`, and a `test` read the rows.

Select what you need from a group:

| Expression | Value for each group |
| --- | --- |
| `category` | The key |
| `_ as items` | The rows, as the column `items` |
| `value` | The list of the values of a column that isn't a key |
| `value.sum`, `_.count` | An aggregate, as in `agg` |
| `*` | The keys and the rows |

```wvlet
from sales
group by category
select category, _ as items, value, value.sum as total
```

These values also work inside a larger expression, and in `where`, `order by`, and `add`:

```wvlet
from sales
group by category
where _.count > 1
add array_length(array_distinct(value)) as distinct_values
order by value.sum desc
```

After a join, a row has one struct per joined table, under the name of the table, and the columns that you add after the join come next to them:

```wvlet
from orders as o
join customers as c on o.customer_id = c.id
add o.price * o.qty as amount
group by c.region
-- each row of _ is {o: {...}, c: {...}, amount: ...}
```

To keep only the keys, follow `group by` with a `select` of the keys.

:::note
DuckDB, the Wvlet engine, and Trino 479 or later return the rows of a group. On other databases, such as Snowflake, a query that reads the rows or the list of a column fails to compile: add `agg`, or select only the keys.
:::

### Order of the rows in a group

The rows of a group are in no particular order, unless you sort them before the `group by`. The rows, the lists of columns, and the aggregates that depend on the order (`first`, `last`, `to_array`, and `string_agg`) then follow the sort, also when a later line drops the sort key:

```wvlet
from sales
order by value desc
group by category
agg id.first as top_sale, id.to_array as sales_by_value
```

### Refer to grouping keys {#refer-to-grouping-keys}

After grouping, refer to a key by its column name:

```wvlet run
val data(id, category, value) = [
  [1, "A", 100],
  [2, "B", 200],
  [1, "A", 150],
  [2, "B", 50]
]

from data
group by id, category
select id, category;
```

:::tip
You can also refer to the keys of the line right after `group by` as `_1`, `_2`, and so on, in the order they appear in the `group by` clause. Column names are easier to read and keep working when the keys change order, so prefer them.
:::

## Filter groups with where after agg

A `where` after `agg` filters groups, because its input is the grouped relation: one row per group, with the aggregate columns. This is what SQL's `HAVING` does. A `where` before `group by` filters input rows:

```wvlet run
val orders(id, category, amount) = [
  [1, "Electronics", 1000],
  [2, "Books", 50],
  [3, "Electronics", 2000],
  [4, "Books", 75],
  [5, "Toys", 500],
  [6, "Electronics", 1500]
]

from orders
group by category
agg
  _.count as order_count,
  amount.sum as total_amount
where total_amount > 1000
order by total_amount desc;
```

The two kinds of `where` often appear in one query. Filter the input, group it, aggregate, then filter and sort the groups:

```wvlet
from sales
where date >= '2024-01-01':date
group by product_category
agg
  _.count as num_sales,
  revenue.sum as total_revenue
order by total_revenue desc
limit 10
```

## Aggregate every row

Without `group by`, `agg` treats all input rows as one group and returns one row:

```wvlet run
val data(id, value) = [
  [1, 100],
  [2, 200],
  [3, 300],
  [4, 400],
  [5, 500]
]

from data
agg
  _.count as total_rows,
  value.sum as sum_all,
  value.avg as average;
```

### Count rows with count

`count` is a shorthand that counts the input rows:

```wvlet run
from nation
count
```

It is the same as:

```wvlet run
from nation
select _.count
```

The SQL form works too:

```wvlet run
from nation
select count(*)
```

For clarity, you can put a pipe `|` before `count`. The pipe is required after a trailing comma:

```wvlet run
from nation
select n_name, n_regionkey,
-- pipe (|) is required after trailing comma
| count
```

## Aggregate functions

The most common aggregate functions:

- `_.count`: count rows in the group
- `column.sum`: sum of column values
- `column.avg`: average of column values
- `column.min` / `column.max`: min and max values
- `column.count_distinct`: count distinct values
- `column.to_array`: collect values into an array
- `column.max_by(other)` / `column.min_by(other)`: value of `column` at the max or min of `other`, skipping rows where either is NULL

```wvlet run
val sales(store_id, amount, product) = [
  [1, 10, "A"],
  [2, 20, "B"],
  [1, 30, "C"],
  [2, 40, "D"],
  [1, 50, "E"]
]

from sales
group by store_id
agg
  _.count as transaction_count,
  amount.sum as total_sales,
  amount.avg as avg_sale,
  amount.min as min_sale,
  amount.max as max_sale,
  product.count_distinct as unique_products,
  product.max_by(amount) as best_product,
  product.min_by(amount) as worst_product;
```

`to_array` collects the values of a group into an array. With several keys, each combination of key values is a group:

```wvlet run
val sales(date, store, category, amount) = [
  ["2024-01-01", "A", "Electronics", 100],
  ["2024-01-01", "B", "Books", 50],
  ["2024-01-02", "A", "Electronics", 200],
  ["2024-01-02", "A", "Books", 75],
  ["2024-01-03", "B", "Electronics", 150]
]

from sales
group by date, store
agg
  _.count as transactions,
  amount.sum as daily_total,
  category.to_array as categories_sold,
  amount.to_array as amounts;
```

An aggregate can take an expression, such as `(quantity * unit_price).sum`. This sales report combines grouping, aggregation, and a group filter:

```wvlet run
val sales(month, region, product, quantity, unit_price) = [
  ["2024-01", "North", "Laptop", 5, 1200],
  ["2024-01", "North", "Phone", 10, 800],
  ["2024-01", "South", "Laptop", 3, 1200],
  ["2024-01", "South", "Tablet", 7, 600],
  ["2024-02", "North", "Laptop", 8, 1200],
  ["2024-02", "North", "Tablet", 5, 600],
  ["2024-02", "South", "Phone", 12, 800],
  ["2024-02", "South", "Laptop", 4, 1200]
]

from sales
group by month, region
agg
  _.count as num_orders,
  quantity.sum as total_units_sold,
  (quantity * unit_price).sum as total_revenue,
  product.count_distinct as unique_products
where total_revenue > 10000
order by month, total_revenue desc;
```

The [standard library](./stdlib.md#aggregate) lists every aggregate function. To compute an aggregate for each row while keeping all rows, such as a running total, use a [window function](./window.md).

## Turn values into columns with pivot

`pivot on col` turns each value of a column into a column of its own. Follow it with `group by` for the row keys and `agg` for the cell values:

```wvlet run
from orders
pivot on o_orderpriority
group by o_orderstatus
agg _.count;
```

To choose which values become columns, add `in`. Trino needs this list, because it can't find the values itself, and a `pivot` without it is a compile error there. Trino also needs a `group by` when Wvlet doesn't know the columns of the input, as with raw SQL:

```wvlet run
from orders
pivot on o_orderpriority in ('1-URGENT', '2-HIGH')
group by o_orderstatus
agg _.count;
```

Rows with another value are in no column, but their group keeps its row. `null` in the list makes a column for the rows whose value is null.

A cross-tab report of revenue per product and month:

```wvlet
from sales_data
pivot on month
group by product
agg revenue.sum
```

## Turn columns into rows with unpivot

`unpivot` turns columns into rows, which changes a wide table into a long one. `unpivot sales for month in (jan, feb, ...)` gives one row for each input row and listed column. `month` holds the column name and `sales` its value. Without a value column name (`unpivot for month in (...)`), the value column is `value`:

```wvlet run
val monthly(id, dept, jan, feb, mar, apr, may, jun) = [
  [1, 'electronics', 1, 2, 3, 4, 5, 6],
  [2, 'clothes', 10, 20, 30, 40, 50, 60],
  [3, 'cars', 100, 200, 300, 400, 500, 600]
]

from monthly
unpivot
  sales for month in (jan, feb, mar, apr, may, jun)
```

The rows come in no fixed order. Add `order by` when the order matters. `unpivot` runs on the Wvlet engine and DuckDB. The SQL that Wvlet generates for it uses DuckDB's `UNPIVOT` syntax, which Trino and Snowflake reject.
