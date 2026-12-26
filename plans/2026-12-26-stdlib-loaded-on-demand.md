# Compile a standard library file only when a query uses it

## Goals

- A new `wvlet` process, and a new compiler in an editor, start the first query sooner, with the same results.
- Measured on a DGX Spark (`develop` at a8fab8a26, `select 1 as a`, medians of 7): the standard library costs 35 of 47 ms on the native binary, 129 of 541 ms on the JVM with its AOT cache, and 109 of 859 ms on Node.

## Background

- Each compiler parses, labels, and types all 24 files (216 KB). Only about half of the cost is the parse; typing is a quarter or more.
- Since #3924, `wvlet run` and `build` use the native binary, so the library is most of what a short command waits for.
- Units can't be shared between compilers, as they hold symbols of one compiler.

## Design

Lane: Standard. The work item approves the direction, so this is an FYI.

- All lookups of a definition by its name go through `GlobalSymbolIndex`. It loads the files that define the name before it answers.
- A loaded file goes at once through the phases that the compilation has begun, so a lookup finds what it found before. Later phases run on it with the query.
- The build writes the names of each file next to the embedded sources, so they can't be older than the sources. A test compares them with the names that the parser finds.
- Files with models are always loaded, as builds and `show models` list the models without a name.
- One thread loads at a time. The others see a file only when it is complete, as plans of the server and of flows run on threads.
- A test compiles the files under `spec/` with the whole library and with the used files, and compares plans, SQL, and errors.

## Alternatives and Why Not?

- **Store the parsed library:** needs a format for every node on three platforms, and leaves the typing.
- **Skip only the later phases for unused files:** keeps the parse, half of the cost.
- **Find the names at run time by reading the lines:** a few ms on a cold JVM for something the build knows.
