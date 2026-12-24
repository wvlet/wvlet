# Type remote files in flows and model builds

## Goals

- A flow stage and a model that call a method on a remote Parquet file's column run without a cast, as a query does since #3642.
- Loading flows, planning a build, `--dry-run`, and the editor still send no request.

## Background

`RuntimeBinder` fails a query whose remote file got other columns after it was compiled. A query runs right after its compile, so that is rare. A flow doesn't: a scheduler loads it once and runs it for days, a server's queue holds it, and a stage may read a file that an earlier stage wrote. Typing flows once when they load would break runs that work today.

## Design

Lane: Standard, pre-approved in the lane prompt (2026-12-24).

- `CompileResult.withRemoteTypes` compiles a unit again with `typeRemoteFiles`, in a compiler of its own, from the text it was loaded with, so an edit during a run changes nothing. It gives None when the stage or model to run reaches no remote file, itself or through the stages and definitions it may use (by name, `UnitNames`), so the others cost nothing.
- `FlowExecutor` asks for it (`StageTyping`) before each attempt of a stage and each sensor poll, and takes the stage of the same name. A retry sees the file as it is then.
- `ModelBuildPlan.withRemoteTypes(name)` does the same for one model, for the JVM build and `ModelBuilder`.
- When the unit doesn't compile with the types, the stage runs as before, without them.

## Alternatives and Why Not?

- Type when loading: fails later runs, as above.
- Retype the lowered stage alone: the typer needs the models and definitions around it, and typing a typed tree again keeps old types.
- Use the footer cache's types in the editor: what a query means would depend on what the process read before.
