# ADR: Find the file of an error by looking its nodes up in the parsed files

Date: 2026-11-30 · PR #2753

## Context

- Planning inlines the bodies of models and defs. A node keeps its span, an offset without a file, so errors of the engine had no place, and errors of the compiler could name a line of the wrong file.
- Inlining rewrites a node's arguments and children, SQL text has offsets of its own, and the planner saves errors, probes further, and rethrows them.

## Decision

- **An error records the nodes it passes through, innermost first.** The record is on the error itself (`TracedError`), so a saved and rethrown error keeps its own. It is written only when a bind fails.
- **`SourceLocator` matches a node by span, kind, and own name** in the parsed definitions that the failing statement reaches by name. What inlining rewrites is not compared. The first node that exactly one file has gives the place.
- **No place is better than a wrong one.** A node of two files or of the standard library has no place, the next one around it is tried, and the statement is linked at the end. Nodes parsed from SQL text are marked, since their offsets can equal those of a real node.
- **A parameter without an argument is a mistake of the call.** A column that wasn't found and has the name of a parameter of its definition gives no place in that definition.

## Consequences

- Error sites stay as they are, and a new one gets a place without any code.
- A rewrite that changes a node's span or name loses its place and not its correctness: the error links to a node around it. One that makes a node from SQL text with `copy` or a constructor must keep the mark (`withSqlTextMarkOf`).
- Putting the file in spans or nodes would be exact, but spans are packed 64-bit values, and code that rebuilds nodes would drop a per-node field silently, so that the place would be wrong rather than missing.
- Errors that depend on the data keep the statement's place: only batches of values are left at that point.
- JavaScript errors are wrapped anew at each catch on Scala.js, so one that gets a node becomes an `IOException` of the same message.
