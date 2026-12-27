---
description: "Save Wvlet models as tables with wvlet build, which writes them in the right order and can process only the rows that changed."
sidebar_label: "14. Building Pipelines"
title: "Building Pipelines"
---

# Building Pipelines

In [Chapter 9](../naming-queries/models.md), you learned that a model runs its query at each read. What do you do when that takes too long? You can save each result with `save to`, but then you have to save the tables again, in the right order, whenever the data changes. *A build does this for you. `wvlet build` saves the models that you mark as tables, and it saves each model after the models that it reads.*

Open a terminal, create an empty folder, and create a folder `data` inside it.

This chapter has these sections:

- [Saved Models](./saved-models.md) marks the models to save.
- [`wvlet build`](./wvlet-build.md) saves the models in order, and shows what happens when one fails.
- [Incremental Models](./incremental-models.md) updates a table from only the rows that changed.
