# Replace Monaco with Uni's CodeEditor

## Goals

- Finish the user's goal of moving Wvlet's editors from Monaco to Uni: the playground, the server UI's query editor, and its Explore notebook cells.
- Drop the Monaco npm dependency, its Vite plugin, its web worker, and the TypeScript glue, so the UI is Scala.js + uni-ui only.
- Keep what the playground has today: Wvlet and SQL coloring, the current colors in light and dark, run/describe key bindings, test and debug gutter markers, hover docs, and completion.

## Background

- Monaco reaches Scala.js through `MonacoEditor.ts` (a global class), `WvletLanguage.ts` (a Monarch grammar), and a 150–300 ms poll that copies the text back, because the facade has no change callback.
- Uni main now has `wvlet.uni.ui.CodeEditor` bound to an `RxVar[String]`, with `Language` (a `RuleTokenizer`), `LanguageSupport` (completion and hover), gutter `LineMarker`s, key bindings including chords, read-only, and auto-height.
- Uni's default `--uni-code-*` palette was derived from the playground's Monaco palette (keyword, type, string, number, comment, operator match in light and dark); function color and the editor background differ.
- Uni rules can't use look-around (Scala Native's regex), and the Monarch grammar's "name before `(` is a call" rule uses a look-ahead.
- Wvlet pins Uni 2026.12.1, which predates CodeEditor; merging needs a new Uni release.

## Design

- Lane: UI. The launch prompt carries the direction, and the prototype gate decides.
- A shared `WvletSyntax` in `wvlet-ui` defines the Wvlet `Language`: the same keyword, type keyword, and operator lists, `--` and `--- … ---` comments, `"`/`"""` strings with `${…}` interpolation, quoted and backquoted strings, and numbers.
- Calls are colored without look-ahead: a thin tokenizer wraps the `RuleTokenizer` and recolors an identifier as a function when the next non-space character is `(`, or when it follows a dot and is a standard library member function.
- Token mapping: keyword → Keyword, type keyword → Constant (its color matches Monaco's type keyword), capitalized names → Type, function → Function, `true`/`false`/`null` → Keyword (as today), strings and backquoted names → String, numbers → Number, comments → Comment, operators → Operator, other text → Identifier.
- Colors: the default palette, no `data-code-theme`, with one playground override: `--uni-code-function` takes the keyword color, as in Monaco. The editor follows the page's `data-theme` through CSS, so the Scala-side dark-mode switching goes away. The docs highlighter's `--wv-*` colors already match.
- SQL mode uses Uni's built-in `Language.sql`.
- Each Monaco use becomes a `CodeEditor` on the cell's own `RxVar`: the playground cells and translation pane (read-only, word wrap), the server query editor, and Explore cells. The text polls go away; focus selects a notebook cell via `onFocus`; runs of the selection or statement at the cursor use `selectedText` and `cursor`.
- The playground's own `CodeEditor` wrapper stays as a thin layer (its languages and key bindings) over uni's; its `LineMarker` is replaced by uni's, which has the same fields.
- Monaco leftovers go too: `monaco-editor` and `vite-plugin-monaco-editor` in package.json and pnpm-lock.yaml, the worker setup in both `main.js` files, the Vite plugin, the iPad keyboard CSS, and the server console's `.monaco-editor` shortcut guard (now `.uni-code-editor`). ARCHITECTURE.md and vscode-wvlet/BUILD.md drop their Monaco references.
- Key bindings stay the same: ⌘↵ run, ⇧↵ describe, Ctrl↵ run subquery, ⇧⌘↵ run in production mode, and the `Ctrl-J Ctrl-R` / `Ctrl-J Ctrl-D` chords.
- Hover and completion move to a `LanguageSupport` built from the playground engine; a call with arguments still inserts `name($0)` with the cursor inside.
- Gutter markers keep their ✓ / ✗ / ◆ look, restyled from `wv-line-marker--*` onto Uni's `uni-code-marker--*` classes.
- Tests: a `wvlet-ui` test of the Wvlet tokenizer (Scala.js, headless Chromium), plus a headless Chromium check of the built playground.
- Develop against a locally published Uni snapshot that stays uncommitted; after a Uni release (asked on a card first), the PR bumps `UNI_VERSION` in build.sbt and project/plugin.sbt, checking the release's Scala version against `SCALA_VERSION`.

## Gaps to list as follow-ups

- Editor background and font: Monaco used `#202124` and 0.8rem Monaco/Consolas; uni uses its surface color and mono font.
- `${…}` interpolation inside strings colors its contents but doesn't track nested braces (Monaco didn't either).

## Alternatives and Why Not?

- Keep Monaco for the server UI only: leaves the npm dependency and worker setup in the build, against the goal.
- Use `data-code-theme="quiet"` or another preset: changes the familiar colors; the default already matches.
