---
description: "Give the parameters of a model or function a type, so that Wvlet checks the values you pass."
sidebar_label: "10.2 Typed Parameters"
title: "Typed Parameters"
---

# Typed Parameters

Run this example in the same folder as those of the previous section, because it reads the table `orders` that you declared there.

In [Chapter 9](../naming-queries/index.md), each parameter of a model or a `def` had a type. Wvlet compares the value you pass with that type:

```wvlet title="wrong_argument.wv"
model orders_after(first_id: int) = {
  from orders
  where order_id > first_id
}

from orders_after('ten')
```

```bash
wvlet compile --strict -f wrong_argument.wv
```

```bash
[TYPE_ERROR] Type mismatch: parameter 'first_id' of 'orders_after' is int, got string
from orders_after('ten') (wrong_argument.wv:6:19)
                  ^
```

The type of a parameter also tells the next reader what to pass.
