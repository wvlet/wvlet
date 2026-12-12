
# AsOf Join

An AsOf join matches each row with the most recent row of another table at that row's time (_as of_ that time). For example, to value a stock holding on each date, join the holdings with the latest stock price on or before the holding date:
```wvlet run
val holding(symbol, date, shares) = [
  ['AAPL', '2024-11-07', 1.0],
  ['AAPL', '2024-11-08', 2.0],
  ['AAPL', '2024-11-09', 3.0],
  ['AAPL', '2024-11-10', 4.0],
]

val stock(symbol, date, price) = [
  ['AAPL', '2024-11-07', 10],
  ['AAPL', '2024-11-08', 50],
  ['AAPL', '2024-11-09', 100],
]

from holding
asof join stock
  on stock.symbol = holding.symbol
  and stock.date <= holding.date
add stock.price * holding.shares as holding_value
select symbol, date, shares, price, holding_value
```

This query looks up the most recent stock price from the stock table, and compute the holding_value at each date:
```
┌────────┬────────────┬──────────────┬───────┬───────────────┐
│ symbol │    date    │    shares    │ price │ holding_value │
│ string │   string   │ decimal(2,1) │  int  │ decimal(12,1) │
├────────┼────────────┼──────────────┼───────┼───────────────┤
│ AAPL   │ 2024-11-07 │          1.0 │    10 │          10.0 │
│ AAPL   │ 2024-11-08 │          2.0 │    50 │         100.0 │
│ AAPL   │ 2024-11-09 │          3.0 │   100 │         300.0 │
│ AAPL   │ 2024-11-10 │          4.0 │   100 │         400.0 │
├────────┴────────────┴──────────────┴───────┴───────────────┤
│ 4 rows                                                     │
└────────────────────────────────────────────────────────────┘
```


AsOf joins run on the Wvlet engine, DuckDB, and Snowflake. Trino and Hive don't support them yet ([trinodb/trino#21759](https://github.com/trinodb/trino/issues/21759)).
