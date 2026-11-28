# Wvlet server UI: jobs to be done for an AI-native DBMS

## Goals

- Replace the stage 2b "visual redesign" of the [server UI plan](2026-11-27-server-ui.md) with a rethink of what the UI is for. When agents issue most queries, a human cannot read a query list. The UI should answer the questions a human still has to answer.
- Show data pipelines as flows from sources to outcomes, laid out horizontally and compactly, with volume, rate, and an SLO band per step.
- Bring the playground's notebook to the server as the place to explore data, and close the loop so that an answer can become a monitored model.
- Concept mockup (sample data): https://claude.ai/artifact/DvGHAtgEuu1ZkGnS7prYc8

## Jobs to be done

Each job is one view. The raw query list, plans, and SQL stay one click away from every view as drill-downs, not as the landing page.

| View | Job (the question a person brings) | Unit on screen |
|---|---|---|
| **Pulse** (landing) | What needs me right now? | Attention cards: SLO drift, stale sources, approvals, budgets, kills. One-sentence summary of the last hour |
| **Flows** | Is my data fresh and on time, and what does a slow step block? | Horizontal lanes: source → staging → models → outcomes (dashboards, activations, agents) |
| **Agents** | What are agents doing, why, and at what cost? | Agent session → declared goal → plan signatures, plus approval gates and budget meters |
| **Explore** | Answer a question and keep the answer | Notebook cells (Wvlet and text) seeded from a flow step or an agent's signature, with provenance, "promote to model" |

## Design

Lane: **Standard**: new screens and navigation for the server UI. The user approved the concept mockup and asked to start PR 1 with the real Wvlet logo and uni-ui components.

### Signatures, not queries

- A query's **plan signature** groups recurring queries, following the [query-signature paper](https://arxiv.org/html/2205.08664v1). The plan becomes a letter notation (`G(S(T))`) plus input and output tables. Literals and date-like table names are masked. That paper found over 97% of queries recur.
- Each signature has an implicit SLO: **median ± MAD** of its recent runs. Median and MAD resist outliers better than mean and SD. Runs more than 3 MAD away are anomalies. When MAD/median > 1, the signature is marked "unstable" and its SLO is not trusted.
- The SLO bar is shared by every view: a track scaled to about 2× the median, a shaded ±1 MAD band, a median tick, and the run's fill. The fill is green inside the band, amber at 1–3 MAD, and red above 3 MAD or on failure. A running query or step shows striped progress. This matches the existing TD progress monitor.

### Pulse

- One sentence summarizes the last hour: queries, agents, signatures, and flow health. Below it are 4 KPI sparklines: queries per minute, data scanned, flow steps on time, and spilled bytes.
- **Needs a human** shows cards sorted by downstream impact. Each card has a severity stripe, a reason with numbers, and its actions inline (Approve, Open in Flows, Show cause, Snooze). Handled cards fade out.
- **Workload by intent** shows one row per agent goal with a rate sparkline, so 4,800 queries read as about 9 lines.

### Flows

- A lane per flow, with fixed columns Sources / Staging / Models / Outcomes. A lane's name and schedule sit in its left gutter.
- Edge width shows data volume. Edges into a running step animate and carry a rows/s label. Edges out of a stale source or into a step that broke its SLO turn red.
- Each node shows its name, kind (table, view, incremental, connector), row and byte counts, and the SLO bar. Agents and outputs are nodes too, so it is visible who consumes a model. A filter keeps only drifting lanes.
- A side drawer shows the step's facts, recent runs as SLO bars, and a likely cause derived by rules from engine stats: input growth, spill, and whether the plan changed. Actions open the plan, the step's queries, or the step as a notebook cell.

### Agents

- A list of agents with a goal, query count, and budget meter. The selected agent has a header with its model, session, and budget, the goal it declared, and a 60-minute timeline with one row of ticks per signature.
- **Approval gates**: writes (`save to`, `append to`, DDL) and scans over a set cost are held. The gate shows a dry-run row count, the schema diff, and downstream consumers, with Approve / Approve as new table / Deny.
- **Advice**: detects patterns such as N runs of one signature that differ only in a literal, and offers a batched rewrite the person can send back to the agent.
- A signature table lists runs, latency against usual (SLO bar), p50, and rows.

### Explore

- Builds on the playground notebook (`NotebookView`, `Cell`): a cell is a Wvlet query or text. No chat box: conversational AI lives in Treasure Work and other agents, which reach the server over MCP and show up in the Agents view.
- A cell can start from a flow step or an agent's query signature ("+ From a flow step", "+ From an agent signature"), so a person picks up an agent's work instead of retyping it. Each query cell records who wrote it (you, or the agent whose signature it came from), the engine, run time, rows scanned, and tables read, and shows a table plus a chart.
- **Promote to model** turns a cell into a `model` with a materialization and schedule ([model pipelines](2026-11-18-dbt-style-model-pipelines.md)). The model then appears in Flows. This closes the explore → pipeline → monitor loop.

### Vendor patterns adopted

- Worst-of health status per asset on the graph, home page, and catalog (Dagster). Freshness as a target-lag SLO, not a schedule (Snowflake Dynamic Tables).
- Highlighting the cause in the plan: the operator with the most time or memory, and nodes with insights (Databricks Query Profile, Snowflake Query Insights). This applies to stage 3's plan view.
- Agent work as a reviewable trace with citations (Genie agent mode), and observability over agent sessions (Hex Context Studio).
- Approval of a proposed diff before side effects (dbt Canvas Copilot, Databricks agent mode). Per-agent budgets with alerts (Genie budgets).
- Answers that link back to a reproducible view (Rill).
- Not adopted: chat panels and NL-to-SQL assistants (Genie, Cortex Analyst, Hex Threads). Treasure Work already provides chat, and a chat box makes the UI look like every other AI product. Results that update as you type (MotherDuck Instant SQL) remain an option for Explore.

## Backend gaps (phased)

1. **Signatures and history.** Compute a signature per statement from the resolved plan in `QueryRecorder`. Keep per-signature run stats (median, MAD, count) built from the daily `query-events` logs at startup and updated on completion, outside the 1 h query retention. New API calls: `listSignatures(filter)` and `getSignatureHistory(sig)`.
2. **Session provenance.** Add an optional `QueryRequest.client` (agent name, model, session goal) set by the MCP server and SDKs, carried on events. Today only a session id exists.
3. **Flow graph.** `getFlowGraph` derives lanes from the server folder's models and flows (`ModelBuildPlanner` / `ModelLineage`, already used by the playground) and joins them with flow-run stage durations from the run store. Volumes come from `QueryInfo` rows and bytes.
4. **Freshness.** Record each source's last-modified time or watermark at scan time, and compare it with the usual gap between updates.
5. **Approval gates and budgets.** Admission holds statements with side effects from agent clients in a new `HELD` status. Per-client CPU and scan budgets come from task-runner run time. Both need care: `HELD` touches the `QueryStatus` contract in [server](../design/server.md).
6. **Likely causes.** Rule-based facts (input growth, spill bytes, plan diff against the signature's last plan), exposed over the API so that Treasure Work or other agents can narrate them.

## Delivery

- **PR 1 (#2610, shipped):** the four views and the shared SLO bar on today's API, plus the read-only `FlowApi.getFlowGraph` for the lanes. Pulse and Agents group by session and the masked query head as a stand-in signature. Explore is a light server notebook (Monaco cells, result tables, cell provenance). The workload console moved under "Queries" as the drill-down.
- **Stage metrics (chosen at the PR 1 prototype gate, [note](2026-11-28-flow-stage-metrics.md)):** stage start/finish times and row counts in the flow run store, edge width = rows, average rows/s on edges into running stages, and a run-time bar per stage. Bytes wait until engines report table sizes. Explore charts and "+ From a flow step" starters come later.
- **PR 2:** signatures and history (gap 1), with real SLO bars.
- **PR 3:** client provenance and the Agents view on real data (gap 2).
- **PR 4+:** freshness, approval gates, budgets, and explain.

## Alternatives and Why Not?

- **Keep the workload console and restyle it.** The user rejected two rounds of that ("still reads like Trino's coordinator UI"). The problem is the unit (a query row), not the styling.
- **A vertical, top-to-bottom lineage graph** (like the playground's `LineageView`). It uses too much vertical space for many flows. Horizontal lanes stack several flows on one screen.
- **Mean ± SD for SLOs.** Mean and SD are skewed by one bad run. Median ± MAD is robust and matches the paper. The UI can still label the band "usual".
- **A chat box (landing page or in Explore).** The user rejected it: Treasure Work already gives a chat interface, and chat UIs are becoming common and dull. The server UI shows state and takes actions; agents talk.

## Open questions

- Should agents declare a goal explicitly in the protocol (MCP tool argument), or should the server infer it from the session's first prompt?
- Should approval gates be on by default for agent writes?

## Preferences learned

- Context: AI features in the server UI. Chose: an Explore notebook with an "ask in words" composer, plus "Explain with AI" buttons. User chose: no chat-like interface, because Treasure Work already provides chat and chat UIs are getting common and boring. Principle: the wvlet UI shows state and takes actions. AI appears as agents being monitored and as provenance, not as a chat box.
- Context: Explore in PR 1. Chose: a light server notebook instead of embedding the playground notebook. User chose: keep it, charts later. Principle: ship the job's core loop first; richer output can follow.
- Context: the brand in the rail. Chose: lowercase "wvlet" wordmark. User chose: "Wvlet" (capitalized). Principle: write the product name as Wvlet in UI text.
