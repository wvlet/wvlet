# A name defined again in a session means its newest definition

## Goals

- In a session, `from a` reads the `a` that the user defined last. Today it returns the rows of the first one, without an error.
- A name whose first definition failed can be defined again and read.

## Background

- Each statement of a session is a compilation unit with a generated file name, and one compiler holds all of them.
- Name lookup sorts same-named definitions by file name, so the oldest statement wins. For the files of a project this order is intended: the first file wins, with a warning.
- A statement that failed still left its definition behind.
- Model bodies are read when a query runs, but their types are fixed when the model is compiled.

## Design

- Lane: Express. A fix with a reproduced cause, pre-approved in the goal.
- The compiler knows which units are statements of a session. Their definitions come before those of files, the newest first. The order of files stays as it is.
- A statement that doesn't compile defines nothing, so the earlier definition stays.
- Models and functions follow the newest definitions: those that use a redefined name are typed again, also those in files.
- A result named with `select as` keeps the definitions it was made with, so `from a ... select as a` reads the earlier `a`.
- A parameter of a model comes before a definition of the same name.
- Definitions that nothing can read any more are released, so a long session doesn't grow.
- The Lean model of name lookup gets the same rules, and its conformance test replays them.

## Alternatives and Why Not?

- Releasing the earlier statement at once: results and models made from it still refer to it.
- Giving statements file names that sort in reverse: it hides the rule in a name, and still mixes statements with files.
- Making named results follow new definitions too: `from a ... select as a` would then read itself.
