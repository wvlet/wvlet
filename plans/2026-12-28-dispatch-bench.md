# Benchmark: choose among four engines from history

## Goals

- Measure how close the learned choice comes to the best engine of each query, and to the best single engine, on public workloads.
- Report where it fails, and what each query costs on each engine, so that anyone can replay another policy without the engines.

## Background

- `DispatchPolicy` meets its bars in simulation, where the engines' times are made up. No real times of four engines on the same machines exist yet.
- By default every measured TPC-H query stays on the local engine on two hosts. If one engine is the fastest everywhere, no policy can beat it: the result then is that the policy does no harm, and must be reported as that.

## Design

- **Express lane**: measurement only, no change of behavior. Pre-approved in the goal.
- **Three steps**, each usable alone:
  1. *Measure*: every query on every engine alone. One line per run: suite, scale, query, parameters, engine, run, time, CPU time, peak memory, input bytes, outcome, and a hash of the rows.
  2. *Replay*: policies over that matrix, without engines: each engine alone, the size rule, the learned policy with and without trials, and the best engine per query.
  3. *Confirm*: a live run of the learned policy.
- **Through the server**, not through each engine's own client, so that times, templates, and outcomes are those that the history gets.
- **Same machines and files**: Wvlet local uses one host, the others both. That is what a user with two hosts has, and it is stated with the numbers.
- **Queries**: TPC-H and TPC-DS at several scales, with the parameters the specifications allow. Each scale is its own template, since its tables differ. cdp-bench's batch queries run on its dataset files, as Trino and Hive can't read its database.
- **Held-out split fixed first**: a hash of the query's name puts it in tuning or held-out before the first timing. The policy's defaults don't change after looking at the held-out part.
- **Arrival order**: templates repeat with a skewed frequency, from several seeds. The report gives the spread over the seeds.
- **Failures count**: a query that runs out of memory costs its time there plus its time on the next engine.
- **Rows**: a query whose rows differ between engines is listed and left out of the engines that disagree.

## Alternatives and Why Not?

- Published numbers of other systems: other machines and data.
- Only a live run: hours per policy and seed, so no comparison of policies.
