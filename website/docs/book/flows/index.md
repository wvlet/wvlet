---
description: "Run Wvlet steps in order with a flow, retry a step that fails, and start the flow on a schedule. Flows are experimental."
sidebar_label: "15. Running Flows"
title: "Running Flows"
---

# Running Flows

What happens to a report when the data file is late, or when nobody is there to run the command? The query is right, but the result is missing. *A flow is a list of steps with rules about when each one runs. The rules cover the order, the time, and what to do after a failure.*

:::info Experimental
Flows are experimental, and their syntax can still change. [Flows and Stages](../../syntax/flow.md) describes the current state.
:::

The npm package doesn't have the command `wvlet flow`. If you installed Wvlet with npm, install one of the other packages for this chapter, as [Installation](../../usage/install.md) describes.

Open a terminal, create an empty folder, and create a folder `data` inside it. Don't put a file in `data` yet.

This chapter has these sections:

- [Stages](./stages.md) runs a list of steps in order.
- [Handling Failures](./handling-failures.md) retries a stage, or runs another one instead.
- [Schedules](./schedules.md) starts a flow at a fixed time, and lists past runs.
