# Publish the VS Code extension with OIDC trusted publishing

## Goals

- Publish the extension without a stored token: `VSCE_PAT` expired once already (v2026.12.0 failed to publish), and the replacement is a global Azure DevOps PAT, which Microsoft retires on 2027-01-27.
- Keep the release flow from #2778 unchanged: a `vX.Y.Z` tag publishes, `-rc` tags publish pre-releases, published versions are skipped, the smoke-tested vsix is what ships.

## Background

- The pinned `@vscode/vsce` 4.1.1 supports `vsce publish --oidc`: it requests a GitHub Actions OIDC token (audience `marketplace.visualstudio.com`) and exchanges it for a 15-minute Marketplace credential. It works with `--packagePath` and `--pre-release`, and never falls back to a PAT.
- The Marketplace side is a trusted publishing policy on the `wvlet` publisher: repository owner, repository, workflow file name, and an optional GitHub environment. Only a publisher owner can add it, on the Marketplace's publisher management page.
- The job that publishes needs `id-token: write`. `vscode-extension.yml` also runs as a reusable workflow from `test.yml` on every PR, and a called workflow can't request a permission its caller doesn't grant, even for a job that is skipped.
- `npm-publish.yml` already uses OIDC trusted publishing (`id-token: write`); `python-publish.yml` does too, with a `pypi` environment.

## Design

Lane: **Standard** — changes the publishing credential (always-gate area).

Maintainer flow:

- One-time setup by a publisher owner: add a trusted publishing policy on the Marketplace for `wvlet/wvlet`, workflow `vscode-extension.yml`, environment `vscode-marketplace`.
- Releases stay the same: push the tag; the run's publish job shows "Published wvlet.wvlet vX.Y.Z".
- If the policy is missing or wrong, the publish job fails with the exchange error; fix the policy and re-run the failed job.
- After the first OIDC publish succeeds, delete the `VSCE_PAT` secret.

Decisions:

- Split publishing out of the build job into a `publish` job that downloads the smoke-tested vsix artifact and runs `vsce publish --oidc --packagePath`. Only this job gets `id-token: write`; the build job (which runs on PRs) keeps read-only permissions.
- The publish job runs in a new GitHub environment `vscode-marketplace`, whose deployment rule allows only `v*` tags and `main` (for the out-of-band dispatch). The Marketplace policy names the environment, so a token minted from a PR branch can't publish even if a workflow edit drops the job's `if`.
- `test.yml` grants `id-token: write` to its `vscode` call so the workflow still loads on PRs; the publish job stays skipped there.
- No PAT fallback: one credential path, and a failed exchange is fixed in Marketplace settings and re-run, not in code.
- Validation: actionlint, a branch dispatch dry run (build, smoke tests, plan; the publish job is skipped), and a PR run proving the workflow still loads under `test.yml`. The OIDC exchange itself can't be tested before a publish; the first real check is the next release (or a dispatched patch release).
- Docs: `design/releasing.md` (credential and the one-time policy), `website/docs/development/release.md` if it mentions the token.

## Alternatives and Why Not?

- Keep a PAT, but renew it yearly as an organization-scoped one: still a secret to rotate, and vsce's docs still ask for a global PAT.
- `--azure-credential` (Entra ID): needs an Azure subscription and service connection; built for Azure Pipelines.
- A separate publish workflow file triggered by `workflow_run`: avoids granting `id-token` in `test.yml`, but has to find the right build run and its artifact; more moving parts than one gated job.
