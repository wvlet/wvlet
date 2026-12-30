# Check every Wvlet example of the docs in CI

## Goals

- An example on the site or in `README.md` that no longer parses fails CI, also on a docs-only PR to `main`.
- Then: examples that need no outside system run, and settings examples load with the real reader.

## Background

- `DocExamplesTest` runs the `wvlet run` blocks in the browser engine. It is the only test that docs-only PRs start.
- Plain fences are checked only in `flow.md`, `for-ai-agents.md`, and the skill. About 390 others have no gate.

## Design

- Lane: Express. Tests and docs only, no change of the CLI or the language.
- `DocExamplesTest` gets the plain fences too, and parses them. No new checker, and no new CI job.
- The fence rules stay as `design/agent-docs.md` has them: `run`, plain, `skip` for a fragment.
- An outdated example is fixed, not skipped. An example that shows a bug of the code becomes a work item.
- Second PR: pages with files, L-Store, or sessions run in order on the JVM engine, and settings examples go through the product's own readers.

## Alternatives and Why Not?

- Extend `SkillSnippetTest` (JVM): docs-only PRs don't run it, so it would need another job.
