# Security policy

## Supported versions

Security fixes go into the next release, so use the [latest release](https://github.com/wvlet/wvlet/releases/latest). Releases are tagged from `main`, and older versions have no maintenance branches. No longer support period is defined. See [releasing](design/releasing.md#versioning) for the version scheme.

## Reporting a vulnerability

[Report it privately on GitHub](https://github.com/wvlet/wvlet/security/advisories/new). Only you and the maintainers can see the report. Don't post the details in a public issue, pull request, or discussion before a fix is released.

Include the Wvlet version, the database or engine, and the shortest query or steps that show the problem.

## Principles for contributors

Wvlet runs text that others wrote: queries from users and agents, project files, and values from tables. Assume that any of it is hostile, above all on a shared server. The first concerns are injection, remote code execution, the access boundary, data leaks, unintended data flows, and memory exhaustion. A change that breaks a rule below is a security bug, even if every test passes. The linked page owns each contract and its tests.

### Injection

- **A value never becomes code.** Pass it as a parameter or as a literal of the plan. When generated text must hold it, escape it for the language and dialect that will read it, with the shared function for that target, and add a test with a hostile value. Don't concatenate or write another quoting function.
- **Names are values too.** Quote identifiers, paths, and options that come from a query, a catalog, or a file.
- **Refuse what can't be escaped safely.** Shell stages do this: a value reaches the command as [a variable, never as script text](website/docs/syntax/flow.md).
- **A query's comments don't go into its SQL.** Engines disagree on where a comment ends. Wvlet's own comments, such as the header, go through `SqlComment.line`.
- **`sql"..."` is code that its author vouches for.** It needs `usage` on the connection, since Wvlet checks no tables inside it. Never build its text from input.

### Remote code execution

- **Running code takes an explicit permission from the operator, never from query text.** The server runs no user-defined functions: `udf.enabled` is off there, and nothing in a session or a query may turn it on. See [the UDF policy](design/udf.md#policy).
- **Shell commands need a grant of their own.** `run_task` on a machine isn't implied by any other grant. See [tasks on machines](design/jobs.md#tasks-on-machines).
- **A new way to start a process or load code gets a security review.** This includes extensions, plugins, and drivers. Leave it off in the server by default.

### Access boundary

- **A configured policy fails closed.** When the policy file is missing or invalid at startup, refuse to start. When a later edit is invalid, keep the last good policy. Never fall back to allow-all. See [access control](design/access-control.md#contracts).
- **With no policy configured, everything is allowed and the check does nothing.** Local and embedded use depend on this, so don't add work or partial checks to that path. It isn't a safe default for a shared server, which [refuses to start](design/server.md#identity) on a non-loopback address without user authentication and a policy.
- **An admin's queries compile to the same SQL with and without a policy.** A check that rewrites a plan for an admin is a bug.
- **Every new way to read or write data needs an access check.** Add the plan node to `AccessCheck` as [described here](design/access-control.md#adding-a-plan-node). The SQL that is sent must read only what was checked, so an injection is also a way around the policy.
- **The server's own access isn't the user's.** It reads remote locations only under the prefixes its operator allows, and code that opens a remote or local file for a query must [respect that](design/server.md#remote-access).

### Data leaks

- **Hidden means absent.** An object that the user has no `usage` on must look the same as one that doesn't exist, in errors and in listings. `information_schema` is [a known gap](design/access-control.md#not-yet).
- **Never commit credentials.** Refer to an environment variable as `${VAR_NAME}` in a profile, as [`AGENTS.md`](AGENTS.md#workflow) requires.
- **Keep secrets out of what Wvlet shows, logs, and sends.** Redact URLs in messages, and name a credential instead of [carrying its value](design/connectors.md#rules) in settings or plan fragments.
- **Query text and logs are data.** Only the people who may see a query may see its text, errors, plan, and history. Metrics hold [counts only](design/server.md#monitoring).

### Unintended data flows

Rows of the user's tables must not reach another system unless the user or the operator meant them to.

- **Sending rows out takes a decision that someone can see.** It is a statement or a flow step that names the target, or a setting of the operator. An optimization, a retry, a fallback, or an error report must never be the reason that rows reach a new system.
- **Count every form of a row.** Join keys, literals in generated SQL, samples, statistics such as minimum and maximum values, error messages, and logs all carry table data. Another system may keep them in its query history.
- **A path between systems respects [the data boundary](website/docs/usage/federated-queries.md#the-data-boundary).** A feature that sends rows to another connector goes through it, and `explain` shows what may be sent, and where. See [small-side shipping](design/federation.md#small-side-shipping).
- **Never send table data or query text to Wvlet's maintainers.** [Activity logs](design/principles.md#activity-logs) hold both, so they stay in the storage of whoever runs Wvlet.
- **A new sink or connector states what it sends, where, and who may use it.** On a server, check the user's grants on the target, since the request goes out with the server's network access.

### Memory exhaustion

- **One query must not take down the server.** An operator that holds rows in proportion to the data [counts them](design/engine-memory.md#counting), then spills or fails with `RESOURCE_EXHAUSTED`.
- **Bound every input before reading it.** Request bodies, decompressed sizes, nesting depth, and results all need a limit, above all [before authentication](design/server.md#http-server).
- **A shared server sets its limits.** There is no memory limit per query [by default](design/server.md#limits), so its operator should set `--max-query-memory`.

For what users can restrict, see [UDF security](website/docs/syntax/udf-security.md) and [server setup](website/docs/usage/server-setup.md).
