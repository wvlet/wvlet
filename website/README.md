# Website

This website is built using [Docusaurus](https://docusaurus.io/). Run these commands at the root of the repository, which is a pnpm workspace.

```
$ pnpm install                       # once
$ pnpm --filter website run start    # a local server that shows most changes live
$ pnpm --filter website run build    # static files in website/build
```

A push to `main` deploys the site (`.github/workflows/website.yml`). See [AGENTS.md](AGENTS.md) for how to write the pages.
