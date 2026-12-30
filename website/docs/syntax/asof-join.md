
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
select holding.symbol, holding.date, holding.shares, stock.price
add price * shares as holding_value
```

For each holding date, the query picks the latest stock price on or before that date and computes `holding_value`.

AsOf joins run on the Wvlet engine and DuckDB. Wvlet doesn't generate them for Snowflake yet. Trino and Hive don't support them yet ([trinodb/trino#21759](https://github.com/trinodb/trino/issues/21759)).
