---
description: "Test each part of the report, and find an order that a join left out."
sidebar_label: "13.4 Testing the Report"
title: "Testing the Report"
---

# Testing the Report

Test the two parts separately. For `city_totals`, use three rows that you can add up yourself. For `order_cities`, work out the result from the clean orders. All five should still be there, and their amounts should add up to 120 + 80 + 200 + 60 + 40, which is 500:

```wvlet title="report_test.wv"
from [
  ['Oslo', 1, 10],
  ['Oslo', 1, 30],
  ['Rome', 1, 20],
] as t(city, month, amount)
apply city_totals
test _.rows should be {['Oslo', 1, 2, 40], ['Rome', 1, 1, 20]}

from order_cities
agg _.count as num_orders, amount.sum as total
test _.rows should be [[5, 500]]
```

```bash
wvlet run -f report_test.wv
```

The first test passes, and the second one fails:

```bash
[TEST_FAILED] [[4, 460]] was not equal to [[5, 500]]
```

One order is missing, and its amount is 40. That is order `a6`. Its customer has the ID 9, and `customers.csv` has no such customer. The `join` found no pair for the order, so it left the order out. This is the fourth problem in the data.

Should the report include an order from an unknown customer? The money was paid, so this report shows it with the city `unknown`. Change the model to use a `left join`, and replace the null city:

```wvlet title="report.wv"
model order_cities = {
  from clean_orders as o
  left join 'data/customers.csv' as c on o.customer_id = c.customer_id
  select
    o.order_id,
    c.city.or_else('unknown') as city,
    o.ordered_on.month as month,
    o.amount
}

def city_totals =
  group by city, month
  | agg _.count as num_orders, amount.sum as total

model city_report = {
  from order_cities
  apply city_totals
  order by month, total desc
}
```

Run the tests again:

```bash
wvlet run -f report_test.wv
```

Both pass now:

```bash
[ok]: The rows are the same (report_test.wv:7:13)
[ok]: [[5, 500]] was equal to [[5, 500]] (report_test.wv:11:13)
```
