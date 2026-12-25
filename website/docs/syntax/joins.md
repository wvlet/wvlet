---
description: "Combine tables in Wvlet: inner, left, right, and cross joins, join conditions, columns both inputs share, self joins, and the set operators concat, intersect, and except."
sidebar_label: Combining Tables
---

# Combining tables

Data you need often sits in more than one table: orders in one, customers in another. A join puts their columns side by side by matching rows. A set operator, such as `concat`, stacks their rows. This page covers both.

```wvlet run
from nation
join region on n_regionkey = r_regionkey
select n_name, r_name
limit 5
```

## A join is one more step in the flow

In SQL, a join is part of the `FROM` clause. In Wvlet, `join` is an operator like `where`: it takes the relation from the line above and returns a wider one, with the columns of both inputs. Operators after the join see all of those columns:

```wvlet run
from nation
join region on n_regionkey = r_regionkey
where r_name = 'ASIA'
group by r_name
agg _.count as nations
```

Because the join is a step, you can build a query one line at a time: start from one table, check the rows, then add the join and check again.

## Choose a join kind

The kind of join decides what happens to rows that have no match.

### Inner join

`join` keeps only the rows that have a match in both inputs:

```wvlet
val fruit(id, name, price) = [
  [1, "apple", 50],
  [2, "banana", 10],
  [3, "cherry", 70]
]

val fruit_order(order_id, fruit_id, qty) = [
  ["o1", 1, 10],
  ["o2", 2, 5]
]

from fruit
join fruit_order
on fruit.id = fruit_order.fruit_id
select fruit.name, fruit_order.qty, fruit.price * fruit_order.qty as total_price;

┌────────┬─────┬─────────────┐
│  name  │ qty │ total_price │
│ string │ int │     int     │
├────────┼─────┼─────────────┤
│ apple  │  10 │         500 │
│ banana │   5 │          50 │
├────────┴─────┴─────────────┤
│ 2 rows                     │
└────────────────────────────┘
```

`cherry` has no order, so the result leaves it out.

### Left join

`left join` keeps every row of the left input, the relation from the line above. When a row has no match, the right input's columns are NULL:

```wvlet
val users(id, name) = [
  [1, "Alice"],
  [2, "Bob"],
  [3, "Charlie"]
]

val orders(user_id, order_id) = [
  [1, "order1"],
  [1, "order2"],
  [3, "order3"]
]

from users
left join orders
on users.id = orders.user_id
select users.name, orders.order_id;

┌─────────┬──────────┐
│  name   │ order_id │
│ string  │  string  │
├─────────┼──────────┤
│ Alice   │ order1   │
│ Alice   │ order2   │
│ Bob     │ null     │
│ Charlie │ order3   │
├─────────┴──────────┤
│ 4 rows             │
└────────────────────┘
```

Alice has two orders, so she appears twice. A join returns one row for each matching pair.

### Right join

`right join` keeps every row of the right input, the table after `join`:

```wvlet
val orders(user_id, order_id) = [
  [1, "order1"],
  [1, "order2"],
  [3, "order3"],
  [4, "order4"]
]

val users(id, name) = [
  [1, "Alice"],
  [2, "Bob"],
  [3, "Charlie"]
]

from orders
right join users
on orders.user_id = users.id
select users.name, orders.order_id;

┌─────────┬──────────┐
│  name   │ order_id │
│ string  │  string  │
├─────────┼──────────┤
│ Alice   │ order1   │
│ Alice   │ order2   │
│ Bob     │ null     │
│ Charlie │ order3   │
├─────────┴──────────┤
│ 4 rows             │
└────────────────────┘
```

### Cross join

`cross join` pairs every row of the left input with every row of the right input, so it has no `on` condition:

```wvlet
val t1(id, val) = [
  [1, "A"],
  [2, "B"]
]

val t2(letter) = [
  ["X"],
  ["Y"],
  ["Z"]
]

from t1
cross join t2
select t1.val, t2.letter;

┌────────┬────────┐
│  val   │ letter │
│ string │ string │
├────────┼────────┤
│ A      │ X      │
│ A      │ Y      │
│ A      │ Z      │
│ B      │ X      │
│ B      │ Y      │
│ B      │ Z      │
├────────┴────────┤
│ 6 rows          │
└─────────────────┘
```

With `unnest`, a cross join expands an array column into rows; see [Unnest](./unnest.md).

## Write the join condition

`on` takes any condition. Combine several with `and` and `or`:

```wvlet
val t1(id, code, value) = [
  [1, "A", 100],
  [2, "B", 200],
  [3, "C", 300]
]

val t2(id, code, qty) = [
  [1, "A", 10],
  [2, "B", 20],
  [3, "D", 30]
]

from t1
join t2
on t1.id = t2.id and t1.code = t2.code
select t1.id, t1.code, t1.value, t2.qty;

┌─────┬────────┬───────┬─────┐
│ id  │  code  │ value │ qty │
│ int │ string │  int  │ int │
├─────┼────────┼───────┼─────┤
│   1 │ A      │   100 │  10 │
│   2 │ B      │   200 │  20 │
├─────┴────────┴───────┴─────┤
│ 2 rows                     │
└────────────────────────────┘
```

To match each row with the latest row of another table at that row's time, such as the price of a stock on a date, use an [AsOf Join](./asof-join.md).

## Name the inputs when column names collide

When both inputs of a join have a column of the same name, qualify it with the input's name, as in `fruit.id`. Reading the name alone is an error, as it could mean either column. The error names both choices:

```text
Ambiguous column reference: n_name. Qualify it: a.n_name or b.n_name
```

On the Wvlet engine, one exception applies: a key that the `on` condition of a `join`, `left join`, or `asof join` makes equal, such as `id` after `on a.id = b.id`, reads as one column with the left input's value.

`as` gives an input a short name. A table can then be joined with itself, which a self join needs:

```wvlet
val employees(id, name, manager_id) = [
  [1, "Alice", 2],
  [2, "Bob", 3],
  [3, "Charlie", null]
]

from employees as emp
left join employees as mgr
  on emp.manager_id = mgr.id
select emp.name as employee, mgr.name as manager;

┌──────────┬─────────┐
│ employee │ manager │
│  string  │ string  │
├──────────┼─────────┤
│ Alice    │ Bob     │
│ Bob      │ Charlie │
│ Charlie  │ null    │
├──────────┴─────────┤
│ 3 rows             │
└────────────────────┘
```

## Join a query, not only a table

The input after `join` can be a query in braces. Filter it before the join, and give it a name with `as`:

```wvlet run
from nation
join {
  from region
  where r_name = 'ASIA'
} as r on n_regionkey = r.r_regionkey
select n_name, r.r_name
```

The same pattern joins customers with their completed orders:

```wvlet
from customers
join {
  from orders
  where status = 'completed'
}
on customers.id = orders.customer_id
select
  customers.name,
  orders.total,
  orders.created_at
order by orders.created_at desc
```

To use the same subquery in several places, name it with `with`; see [Naming and Reusing Queries](./data-models.md#name-a-subquery-with-with).

## Chain joins and other operators

Joins chain like any other operator. Each `join` adds the columns of one more input:

```wvlet
val users(id, name) = [
  [1, "Alice"],
  [2, "Bob"],
  [3, "Charlie"]
]

val accounts(user_id, account_id) = [
  [1, 101],
  [2, 102],
  [3, 103]
]

val balances(account_id, amount) = [
  [101, 1000],
  [102, 2000],
  [103, 1500]
]

from users
join accounts
on users.id = accounts.user_id
join balances
on accounts.account_id = balances.account_id
select users.name, accounts.account_id, balances.amount;

┌─────────┬────────────┬────────┐
│  name   │ account_id │ amount │
│ string  │    int     │  int   │
├─────────┼────────────┼────────┤
│ Alice   │        101 │   1000 │
│ Bob     │        102 │   2000 │
│ Charlie │        103 │   1500 │
├─────────┴────────────┴────────┤
│ 3 rows                        │
└───────────────────────────────┘
```

A join is followed by `where`, `group by`, and `agg` like any other step. Here, `where products.price != null` drops the categories that the left join didn't match:

```wvlet
val categories(id, name, budget) = [
  [1, "Electronics", 1000],
  [2, "Books", 500],
  [3, "Clothing", 750]
]

val products(category_id, name, price) = [
  [1, "Laptop", 800],
  [1, "Phone", 600],
  [2, "Novel", 20],
  [4, "Unknown", 100]
]

from categories
left join products
on categories.id = products.category_id
where products.price != null
group by categories.name
agg
  _.count as product_count,
  products.price.sum as total_price
order by product_count desc;

┌─────────────┬───────────────┬─────────────┐
│    name     │ product_count │ total_price │
│   string    │     long      │     int     │
├─────────────┼───────────────┼─────────────┤
│ Electronics │             2 │        1400 │
│ Books       │             1 │          20 │
├─────────────┴───────────────┴─────────────┤
│ 2 rows                                    │
└───────────────────────────────────────────┘
```

## Stack rows with concat

`concat { query }` appends the rows of another query, the same as SQL's `UNION ALL`. As in SQL, the inputs are matched by column position, so give both the same columns in the same order. Inputs with different numbers of columns are a compile error:

```wvlet
val t1(id, val) = [
  [1, "A"],
  [2, "B"]
]

val t2(id, val) = [
  [3, "C"],
  [4, "D"]
]

from t1
concat {
  from t2
}
order by id;

┌─────┬────────┐
│ id  │  val   │
│ int │ string │
├─────┼────────┤
│   1 │ A      │
│   2 │ B      │
│   3 │ C      │
│   4 │ D      │
├─────┴────────┤
│ 4 rows       │
└──────────────┘
```

`concat` doesn't keep the order of rows. To sort the output, add `order by` after it. To concatenate several queries, repeat `concat`:

```wvlet run
from nation
where n_regionkey = 0
concat {
  from nation
  where n_regionkey = 1
}
concat {
  from nation
  where n_regionkey = 2
}
select n_name, n_regionkey
order by n_regionkey, n_name
```

## Compare rows with intersect and except

`intersect { query }` keeps the rows that appear in both inputs. `except { query }` keeps the rows of the first input that don't appear in the second. Both remove duplicates by default (set semantics):

```wvlet
val t1(id, val) = [
  [1, "A"],
  [2, "B"],
  [3, "C"],
  [4, "D"]
]

val t2(id, val) = [
  [2, "B"],
  [3, "C"],
  [5, "E"]
]

from t1
intersect {
  from t2
};

┌─────┬────────┐
│ id  │  val   │
│ int │ string │
├─────┼────────┤
│   2 │ B      │
│   3 │ C      │
├─────┴────────┤
│ 2 rows       │
└──────────────┘
```

```wvlet
val t1(id, val) = [
  [1, "A"],
  [2, "B"],
  [3, "C"],
  [4, "D"]
]

val t2(id, val) = [
  [2, "B"],
  [4, "D"]
]

from t1
except {
  from t2
};

┌─────┬────────┐
│ id  │  val   │
│ int │ string │
├─────┼────────┤
│   1 │ A      │
│   3 │ C      │
├─────┴────────┤
│ 2 rows       │
└──────────────┘
```

With `all`, duplicates count (bag semantics). `intersect all` keeps a row as many times as it appears in both inputs:

```wvlet
val t1(id, val) = [
  [1, "A"],
  [2, "B"],
  [2, "B"],
  [3, "C"]
]

val t2(id, val) = [
  [2, "B"],
  [2, "B"],
  [3, "C"],
  [3, "C"]
]

from t1
intersect all {
  from t2
};

┌─────┬────────┐
│ id  │  val   │
│ int │ string │
├─────┼────────┤
│   2 │ B      │
│   2 │ B      │
│   3 │ C      │
├─────┴────────┤
│ 3 rows       │
└──────────────┘
```

`except all` removes one copy of a row for each copy in the second input:

```wvlet
val t1(id, val) = [
  [1, "A"],
  [2, "B"],
  [2, "B"],
  [3, "C"]
]

val t2(id, val) = [
  [2, "B"]
]

from t1
except all {
  from t2
};

┌─────┬────────┐
│ id  │  val   │
│ int │ string │
├─────┼────────┤
│   1 │ A      │
│   2 │ B      │
│   3 │ C      │
├─────┴────────┤
│ 3 rows       │
└──────────────┘
```
