# Log with LogSupport in tests

## Goals

- Diagnostics of tests go through the logger, so that they carry a level and source and can be filtered with `-l` and `-L`.
- New tests follow the same rule without a reviewer having to ask.

## Background

- `UniTest` already mixes in `LogSupport`; the generators that write golden files are plain objects and don't.
- Some test code prints to stdout as its interface: a parent test or script reads the lines, or a person runs the tool for its report.

## Design

- Lane: Express. Tests and one contributor rule only, no change in behavior, no always-gate area.
- Status messages and replay output of tests and golden-file generators become `info`, which must stay visible at the default level.
- Output that a process or script reads, and the reports of command-line benchmarks and simulators, stays `println`.
- `AGENTS.md` states the rule and its exception.

## Alternatives and Why Not?

- Convert everything: log prefixes would break the tests and scripts that parse stdout.
- Enforce with a lint: the exceptions would need a list of their own; the written rule is enough for now.
