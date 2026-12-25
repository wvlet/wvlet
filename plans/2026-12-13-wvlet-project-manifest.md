# Wvlet projects: `wvlet.json` manifest and root discovery (PR 1)

## Goals

- Give a folder of `.wv` files an identity: a `wvlet.json` at its root names the project and sets where its models and flows write, so a hosted server can later grant, deploy, and roll back it as one unit.
- Let users run `wvlet build` and `wvlet flow` from any subfolder of a project, as `git` and `dbt` do.
- Keep local use unchanged: a folder without `wvlet.json` is an unnamed project, exactly as today.

## Background

- Today a project is implicit: `-w` (default `.`) is the root, its `.wv` files resolve as modules (skipping `spec/`, `target/`), outputs go to `<root>/target` (L-Store in `target/lstore/<schema>`), and connections live in `~/.wvlet/profiles.json`.
- `wvlet build` and every `wvlet flow` subcommand already resolve their profile through one function (`ModelBuildPlan.resolveProfile`), which applies `--catalog` / `--schema` and the L-Store default, so the manifest's `target` has one place to plug in.
- `--schema` already chooses where a build's unqualified models land (`target/lstore/dev-1` with `--schema dev-1`); `target` in the manifest is the project's default for the same thing.
- The permission design (goal "Wvlet permission control for hosted servers") fixes the manifest's shape: `name`, `target {catalog, schema}`, `runAs`, JSONC like `profiles.json`, read without the compiler.
- Server-side revisions, `wvlet deploy`, and grants on projects are later PRs; grants come from the permission-control core (another session).

## Design

Lane: Standard — new user-facing behaviour (a new project file and where commands find the root).

- **User flow.** A user adds `wvlet.json` at the repo's project folder, e.g. `{"name": "finance_etl", "target": {"schema": "finance"}}`. From `models/marts/`, `wvlet build` finds the root, builds every model of the project into schema `finance` (L-Store `target/lstore/finance` on the wvlet engine; `catalog` matters on Trino or Snowflake), and writes `target/` at the root. `wvlet flow list` / `run` do the same. Deleting the file restores today's behaviour.
- **Root discovery.** With `-w .` (the default), `build` and `flow` look for the nearest `wvlet.json` in the current folder or above; found, its folder is the work folder, otherwise the current folder as today. Any other `-w <dir>` names the root directly, and its `wvlet.json` is read if present (no upward search).
- **Resolved once per command.** The build and flow options resolve the project (root and manifest) once, and every use of the work folder (compile, `target/`, run stores, the scheduler's reloader) reads the root from it.
- **Scope of discovery: `build` and `flow` only.** `run`, `compile`, and the REPL keep `-w .`: their `-f file` and the REPL's file paths are relative to the work folder, so moving the root would break `wvlet run -f q.wv` in a subfolder. They don't read the manifest in this PR.
- **Precedence of catalog/schema:** `--catalog` / `--schema` > manifest `target` > the profile's connector default, for every profile (like dbt's target schema). A model's own `with { schema: ... }` still wins for that model, as today.
- **Naming.** The manifest's `target` is the catalog/schema to write into, not the engine `-t, --target` picks; docs and the skill say so.
- **Fields.** `name` is optional locally (`wvlet deploy` will require it) and identifier-safe: a letter or `_`, then letters, digits, `_`. `target` and its keys are optional. `runAs` is parsed and kept but unused locally (the server applies it in a later PR). Unknown keys warn instead of failing, so an older CLI can read a newer manifest.
- **Errors.** Malformed JSON or a bad `name` fails the command with `INVALID_ARGUMENT` naming the file.
- **Hooks, not checks.** A `WvletProject` value (root, manifest or none) is what later PRs hand to `wvlet deploy` and to project grants; this PR adds no permission checks.
- **Shared, cross-platform.** The manifest reader lives in `wvlet-lang` and reads through uni `IO`, so the npm, Native, and JVM `wvlet` behave the same.
- **Docs.** A "Projects" section on the model pipelines page, the flow page, the CLI reference's `-w`, `for-ai-agents.md`, and the skill's `cli.md` / `models.md`.
- Tests cover discovery from a subfolder, `-w` overriding, no manifest, precedence of flags over `target`, and malformed manifests.

## Alternatives and Why Not?

- **A Wvlet `project` statement in a `.wv` file.** Editors, CI, and the server would need the compiler to read it; the permission design chose JSON.
- **`wvlet.yml` / `profile.yml`-style YAML.** Profiles moved from YAML to JSONC; one config format.
- **Discovery for every command, resolving `-f` against the current folder.** Changes path resolution for `run`/REPL users; can follow if wanted.
- **Unknown keys fail.** Catches typos, but locks older CLIs out of newer manifests once `deploy` adds keys.
