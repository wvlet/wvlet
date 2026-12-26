# A cancelled build publishes nothing

## Goals

- A cancelled `wvlet build` publishes none of the models it writes to L-Store, says that it was cancelled, and exits with 1, on the JVM and the Native CLI.

## Background

- A build stages its L-Store writes and commits them together at its end. The JVM commits unless the flow result has an error, and only failed stages count as errors. A cancelled stage doesn't, so the finished models are published and the command exits with 0.
- The Native CLI reports a cancelled step as failed, so it publishes nothing. But it looks at the request only before a step, so a cancel during the last model is ignored.
- Reproduced with `WVLET_NATIVE=off`: exit code 0, and the finished model was in the L-Store.
- A cancel that arrives just before the last model ends is lost on the JVM too: the run store is polled every 500 ms, and the request is deleted at the end of the run.
- Flows share the executor and its result type. For them, a cancelled run isn't an error (exit code, `on_failure` hooks), and that stays.

## Design

Lane: **Express**. The diagnosis is clear, and the user approved the direction and the merge into `develop`.

- User flow: `wvlet flow session cancel <run>` during a build. The build stops, prints which models finished and which were cancelled, `Build cancelled: 1 of 3 models built`, and (when it writes to L-Store) `Nothing was published`, and exits with 1. Run `wvlet build` again to build.
- In a build only, a cancelled stage carries the error "The build was cancelled". That one error stops the commit and sets the exit code. A flow's cancelled stage carries none, so flows behave as before.
- The Native builder reports the same cancelled state in place of a failure.
- Both builders look at the request once more before they commit, so a cancel during the last model counts. Once the commit starts, it is too late.
- Other early ends: a timeout ends as a failed stage, which already stops the commit, and stages after a cancelled one are covered by its error. Ctrl-C ends the process before the commit.
- Tests cancel a build midway and during its last model on both builders, and check the tables, the run record, the report, and that a cancelled flow still has no error.
- SQL engines write each model when it is built, so there a cancelled build keeps the finished ones, as a failed build does.

## Alternatives and Why Not?

- Count cancelled stages as errors in every flow: changes the exit code and hooks of cancelled flows.
- Report cancelled steps as failed on the JVM too: the output would suggest `See its SQL` for models that have no problem.
