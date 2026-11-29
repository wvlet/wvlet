# Playground: write a free query, livelier examples, one open category

## Goals

- Let a reader write their own query without first overwriting an example.
- Make the Text function examples worth reading: most of them used the string "Wvlet".
- Keep the Functions list short: opening a category folds the others.

## Background

- The playground opened only examples, function pages, tables, and shared links. There was no blank page.
- Function examples come from the stdlib's `-- @example` lines. The docs reference page is generated from the same lines, with results computed by the engine.

## Design

- Lane: Standard, because a blank notebook is a new flow. The user gave the direction, and the prototype gate decides.
- User flow: a reader clicks **+ New** in the header, types into the focused editor, and sees the result below it after typing stops. **Share** keeps the query; opening an example goes back.
- **+ New** keeps the current language, and `#new` links to the blank notebook.
- A blank cell doesn't run, and the right panel and the status bar don't stay on the previous query.
- Opening a category (or jumping to a function in it) folds the others. The arrow folds or unfolds one category alone, and the matches of a search stay unfolded.
- Folding moves rows under the pointer, so the second click of a double click is ignored on another row.
- Examples use short realistic values that show what the function does. The first one is in English.

## Alternatives and Why Not?

- Keep drafts in the browser: useful, but it needs decisions on naming, listing, and deleting them. Today an edited example isn't kept either.
