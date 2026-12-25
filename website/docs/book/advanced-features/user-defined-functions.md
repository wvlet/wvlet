---
description: "Call a script of your own from a Wvlet query with a native def, and allow its folder when you run the query."
sidebar_label: "17.4 User-Defined Functions"
title: "User-Defined Functions"
---

# User-Defined Functions

You may already have a program that does a calculation, or the calculation may be hard to write as an expression. A *user-defined function* calls your own code from a query. If a `def` with an expression can do the work, prefer it, because Wvlet can translate such a `def` for every engine. A user-defined function runs only on the Wvlet engine.

For this section, you need a terminal on macOS or Linux, Python 3, and the Homebrew or release package of Wvlet. The npm package can't run your scripts. Create an empty folder, and a folder `udf` inside it.

This script checks the last digit of a card number, which is computed from the other digits. For each row, it reads a line with the arguments in JSON and prints a line with the result:

```python title="udf/check_digit.py"
#!/usr/bin/env python3
import json, sys

def is_valid(number):
    total = 0
    for i, c in enumerate(reversed(number)):
        n = int(c) * (2 if i % 2 == 1 else 1)
        total += n - 9 if n > 9 else n
    return total % 10 == 0

for line in sys.stdin:
    number = json.loads(line)["number"]
    print(json.dumps(is_valid(number)), flush=True)
```

Allow your computer to run the file as a program:

```bash
chmod +x udf/check_digit.py
```

In the query, declare the function with `native` and the path of the script. The name of the parameter is the name that the script reads:

```wvlet title="cards.wv"
def is_valid_card(number: string): boolean = native 'udf/check_digit.py'

from [
  ['79927398713'],
  ['79927398710'],
] as t(card)
select card, is_valid_card(card) as valid
```

A script can do anything that you can do on your computer. Wvlet therefore runs scripts only from the folders that you allow:

```bash
wvlet run -f cards.wv --allow-udf-dir udf
```

```bash
┌─────────────┬─────────┐
│    card     │  valid  │
│   string    │ boolean │
├─────────────┼─────────┤
│ 79927398713 │ true    │
│ 79927398710 │ false   │
├─────────────┴─────────┤
│ 2 rows                │
└───────────────────────┘
```

Wvlet also prints a line that says which script it started. If it can't find Python, write the full path of your `python3` in the first line of the script.

Before you allow a folder that you got from someone else, read its scripts.

## Summary

An operator after `apply` takes the table from the line above and returns a new table:

- `search` returns the rows that contain some words, with a `score`. `nearest` returns the rows whose vectors are closest to yours, with a `distance`.
- `interval_depth` counts the intervals that overlap at each moment, and `interval_merge` combines them into ranges.
- `reachable` follows links for any number of steps, and `connected_components` finds what is linked together.

A `def` with `native` calls your own script and returns a value for each row. You allow its folder with `--allow-udf-dir`.

[User-Defined Functions](../../syntax/user-defined-functions.md) covers functions that return tables, and functions for programs that use Wvlet as a library.

In [Chapter 18](../final-project/index.md), you use models, tests, a build, and a flow in one project.
