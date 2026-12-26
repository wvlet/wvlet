# Flows without JDBC

## Goals

- `wvlet flow` runs on the npm and Native CLIs, which have no JDBC, with the flow rules that the JVM uses.
- The JVM's flows keep their behavior: parallel stages, timeouts, heartbeats, cancellation, activities, and every connector.

## Background

- Queries, the REPL, and `wvlet build` already run without JDBC. `flow` is the main command left out.
- `plans/2026-11-26-shared-build.md` rejected porting `FlowExecutor`, because Node.js can't use its worker threads. That still holds. What a second runner needs are the rules in it, not the threads.
- `FlowStageEngine` already separates a flow from its engine, but its implementations take `DBConnector` (JDBC), so it lives in the JVM's folder.
- The cross-platform `SqlConnector` returns every value as text, and its DuckDB reader on Node.js can't read decimals, dates, or timestamps.

## Design

Lane: Standard, approved in advance by the goal. Steps 1 and 2 are refactorings of the JVM without a change in behavior.

- **Step 1: stage engines and lowering in shared code.**
  - Lowering, the stage engine contract, activation requests, and the file activation move to shared code without JDBC types.
  - The SQL text of a stage is written once, for JDBC connectors and for `SqlConnector`.
  - Reading tables of another connector stays a JVM addition to the contract.
  - On DuckDB, the shared engine asks for the column types first and reads the types that Node.js can't as text, so an activation sends the same JSON on each CLI.
- **Step 2: one set of scheduling rules.** A pure state machine decides which stages start, skip, retry, or end, and builds the run record. It has no threads and reads no clock. `FlowExecutor` keeps its event loop and asks it.
- **Step 3: a sequential runner** on both, and the commands `run`, `list`, `show`, `session list`, and `session show` on npm and Native. What it doesn't support fails before the first stage.
- Run records keep their format and folder, and the ownership rules don't change.

## Alternatives and Why Not?

- **Port `FlowExecutor` with a one-thread pool.** Timers, interrupts, and blocking queues don't exist on Node.js.
- **A second set of rules in the sequential runner.** The two would drift apart in triggers, retries, and end states.
