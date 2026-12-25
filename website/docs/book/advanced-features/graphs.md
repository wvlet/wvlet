---
description: "Follow links between rows to find everyone below a manager, or all the ids that belong together."
sidebar_label: "17.3 Graphs"
title: "Graphs"
---

# Graphs

A row can link two things, such as a manager and an employee. The rows together form a *graph*, which is a set of things and the links between them. A `join` follows one link. To list everyone who works under a manager, you have to follow a chain of links, and you don't know in advance how long it is.

`reachable` follows the links for any number of steps. In this table, Ann manages Bob and Cat, Bob manages Dan, and Dan manages Eve:

```wvlet run
val reports_to(manager, employee) = [
  ['ann', 'bob'],
  ['ann', 'cat'],
  ['bob', 'dan'],
  ['dan', 'eve'],
]

from reports_to
apply reachable(manager, employee)
where origin = 'ann'
order by depth, node
```

`origin` is the person from whom the chain starts, `node` is a person whom it reaches, and `depth` is the number of steps. Eve is three steps below Ann.

Without the `where`, the result has the chains that start from every person. On a large graph this can be many more rows than the table has, so filter on `origin` when you can.

## Finding What Belongs Together

`connected_components` finds everything that is linked. Sometimes the direction of a link doesn't matter. In the next table, each row says that an email address and a device were used together. Which of them belong to the same person? The operator puts everything that is linked, directly or through other rows, into one component:

```wvlet run
val logins(email, device) = [
  ['ann@example.com', 'phone1'],
  ['ann@example.com', 'laptop1'],
  ['ann@work.example', 'laptop1'],
  ['bob@example.com', 'phone2'],
]

from logins
apply connected_components(email, device)
order by component, node
```

The result has a row for each address and each device, in the column `node`. `component` is the same for all the nodes that are linked, and it is the first of their names in alphabetical order.

The two addresses of Ann were never in the same row. Both were used on `laptop1`, so they are in the same component.

[Graphs](../../syntax/graphs.md) lists the engines that run each operator.
