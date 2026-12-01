# Architecture Decision Records

Source code and tests are authoritative for what Wvlet does. An ADR records why, for the few decisions whose reason has no better home. It is a dated record, not documentation of the current code.

The language-wide design principles (left-to-right flow, modularity, composability) are on the [Design Philosophy](https://wvlet.org/wvlet/docs/development/design/) page ([source](../website/docs/development/design.md)); ADRs record individual decisions made within them.

## Where a reason goes

Most PRs need no ADR and no new comment. Keep each reason in one place:

| Reason | Home |
| --- | --- |
| A constraint that a name, type, or test can carry | That name, type, or test |
| A trap they can't carry, where an editor would make a specific mistake | A one- or two-line comment at that code |
| A contract or gate of an area | [`design/<area>.md`](../design/README.md) |
| Other reasons, alternatives, measurements, and rollout | The PR description, which the squash commit keeps |
| A decision that passes the test below | An ADR |

Write an ADR only when all three hold:

1. A real alternative was rejected.
2. Someone could plausibly undo the choice by mistake.
3. No single code location can hold the reason.

## Writing an ADR

- File name: `adr/YYYY-MM-DD-(topic).md`. There is no index: the names sort by date, and `git grep <term> adr/` finds a topic.
- Start with `# ADR: <title>`, then `Date: YYYY-MM-DD · PR #<number>`. Sections: **Context**, **Decision**, **Consequences**. Aim for at most 300 words, and leave out how the code implements it.
- Link it from the code where someone would break the decision: `// See adr/YYYY-MM-DD-(topic).md`.
- Don't edit a merged ADR to follow the code. When a decision changes, write a new ADR if it passes the test, and add only a `Superseded by` line to the old one.

## Older records

Records that predate this test were checked against it on 2026-12-01: those that failed were deleted, with the reasons that still held moved to their homes above. Find one with `git log --diff-filter=D --name-only -- adr/`.

When a PR makes a remaining record obsolete, do the same: move any reason that still holds, and delete the file along with links to it. Git history keeps it.
