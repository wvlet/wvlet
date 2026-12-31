# Security policy

## Supported versions

Security fixes go into the next release, so use the [latest release](https://github.com/wvlet/wvlet/releases/latest). Releases are tagged from `main`, and older versions have no maintenance branches. No longer support period is defined. See [releasing](design/releasing.md#versioning) for the version scheme.

## Reporting a vulnerability

[Report it privately on GitHub](https://github.com/wvlet/wvlet/security/advisories/new). Only you and the maintainers can see the report. Don't post the details in a public issue, pull request, or discussion before a fix is released.

Include the Wvlet version, the database or engine, and the shortest query or steps that show the problem.

## Threat model

Use this section to judge whether a problem is a vulnerability, and to see what you have to isolate yourself.

### Who is trusted

A query is code. What it may do depends on how Wvlet runs:

| Wvlet runs as | Trusted | Not trusted |
| --- | --- | --- |
| The `wvlet` command, the REPL, or the VS Code extension | You, and the queries and projects you choose to run. They have [your files, network, and credentials](website/docs/usage/vscode.md#running-queries) | The contents of data files, values from tables, and answers of remote services |
| A library in an application (Python, JVM, JDBC, C) | The application, its [functions](website/docs/syntax/udf-security.md#defaults), and every query it passes on. Wvlet doesn't know the application's users | The same |
| A server without authentication, which listens only on its own host | Every user and program of that host: [each request is the admin's](design/server.md#identity) | Web pages open in a browser on that host, and the above |
| A server with only a static token | Its operator, and every holder of the token: [each is an admin](website/docs/usage/remote-server.md#access-control) | Everyone without the token, and the above |
| A server with an access policy | Its operator, server admins, and the holders of the static token | All other users, with their queries, names, and requests. This includes org admins outside of their org. And the above |

- **A project from someone else is a program from someone else.** Read it before you run it, or run it in a container or as a user with few rights. Its script functions stay off [until you allow their folder](website/docs/syntax/udf-security.md#allow-script-folders).
- **Some grants pass trust on.** `usage` on a connection reaches [all that the connection's credential does](website/docs/usage/remote-server.md#snowflake-and-trino-connections). `run_task` runs commands as [the account of the machine's runner](website/docs/usage/remote-server.md#commands-on-machines). `deploy` runs code as [the identity of the project](website/docs/usage/remote-server.md#access-control).
- **Cluster processes trust each other.** They share one token, workers see the rows they process, and access is checked [before a plan reaches them](design/server.md#cluster). Whoever holds the token can act as a worker, and so read those rows and change results.
- **Servers that keep one OLTP store trust each other.** They share [a token](website/docs/connectors/oltp.md#survive-the-loss-of-a-machine), and whoever holds it can read and replace the store's log. Their requests aren't encrypted, so keep them on a private network.
- **Whoever can write a table's storage can change its rows.** The checksums of L-Store find damage, not tampering. A local table can also [name files outside its folder](design/lstore-format.md#files-outside-the-database), so open only those of people you trust.

### What is a vulnerability

- **Everywhere:** a value, a name, or a comment becomes code. A data file or a remote service makes Wvlet run code, or write where the query didn't say. A remote table makes it read files of its own host. Wvlet shows or sends a secret that it should hide.
- **On a server with a policy:** a user reads, changes, or learns of an object beyond their grants, also through an error message or a listing. A user reaches files, addresses, or commands that the operator didn't allow. A user acts as someone else.
- **Also on a server with a policy:** a query, file, or request from a user who isn't a server admin gets past [a limit](design/server.md#limits) that is set, or ends the process although the operator set limits for queries and memory.
- **On any server that asks for a token:** a request without a valid one does more than sign in or load the web UI and the health checks.
- **On any server:** a web page of another site makes a browser run or change something there.

### What isn't

These are still bugs, or limits of the design. Report them as [an issue](https://github.com/wvlet/wvlet/issues).

- A crash, a hang, or running out of memory in the command or in a library, whether from a query or from a file.
- A costly query that stays within the limits of the server.
- Running out of memory on a server without a memory limit per query, or in memory that [isn't counted](design/engine-memory.md#counting).
- What a query, project, or function that you ran does with your own rights, and what a server admin or operator can do.
- What users learn from how long a query takes. Wvlet doesn't hide differences in time.
- What `information_schema` of a SQL backend lists, which is [a known gap](design/access-control.md#not-yet).

### What the operator does

Wvlet doesn't do these for you:

- **Encrypt connections.** Put [a proxy with TLS](website/docs/usage/server-setup.md#5-add-https) in front of the server, and [turn on TLS](website/docs/engines/wvlet-engine-cluster.md#encrypt-the-connections) between cluster hosts.
- **Isolate the process.** Run the server as a user of its own that can read only what it serves, and limit the addresses that its host can reach. Wvlet has no sandbox: scripts and commands need [one of the operating system](website/docs/syntax/udf-security.md#run-scripts-in-a-sandbox).
- **Give each connection a narrow credential.** It is the most that any user can reach through the connection.
- **Set limits** for [queries and memory](design/server.md#limits), as described in [memory exhaustion](#memory-exhaustion).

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
- **A server takes no settings and no state from its work folder.** The folder may be a cloned project. Deployed projects, schedules, waiting jobs, and activities, which a start runs, are in [folders of the operator](design/server.md#state). The operator's files are in the [server's folder](design/server.md#server-files) of `WVLET_HOME`, and with that folder a server without authentication doesn't start, unless its settings say `"authentication": "none"`.
- **Shell commands need a grant of their own.** `run_task` on a machine isn't implied by any other grant. See [tasks on machines](design/jobs.md#tasks-on-machines).
- **A new way to start a process or load code gets a security review.** This includes extensions, plugins, and drivers. Leave it off in the server by default.

### Access boundary

- **A configured policy fails closed.** When the policy file is missing or invalid at startup, refuse to start. When a later edit is invalid, keep the last good policy. Never fall back to allow-all. See [access control](design/access-control.md#contracts).
- **With no policy configured, everything is allowed and the check does nothing.** Local and embedded use depend on this, so don't add work or partial checks to that path. It isn't a safe default for a shared server, which [refuses to start](design/server.md#identity) on a non-loopback address without user authentication and a policy.
- **An admin's queries compile to the same SQL with and without a policy.** A check that rewrites a plan for an admin is a bug.
- **Every new way to read or write data needs an access check.** Add the plan node to `AccessCheck` as [described here](design/access-control.md#adding-a-plan-node). The SQL that is sent must read only what was checked, so an injection is also a way around the policy.
- **The server's own access isn't the user's.** It reads remote locations only under the prefixes its operator allows, and with a policy, for a user only [the locations granted to them](design/access-control.md#contracts). A location with a role is read with credentials that S3 itself limits to the user's grants. Code that opens a remote or local file for a query must [respect that](design/server.md#remote-access).

### Data leaks

- **Hidden means absent.** An object that the user has no `usage` on must look the same as one that doesn't exist, in errors and in listings. `information_schema` of a SQL backend is [a known gap](design/access-control.md#not-yet).
- **Never commit credentials.** Refer to an environment variable as `${VAR_NAME}` in a profile, as [`AGENTS.md`](AGENTS.md#workflow) requires.
- **Keep secrets out of what Wvlet shows, logs, and sends.** Redact URLs and [the secrets of statements](design/server.md#remote-access) in messages, and name a credential instead of [carrying its value](design/connectors.md#rules) in settings or plan fragments.
- **Query text and logs are data.** Only the people who may see a query may see its text, errors, plan, and history. Metrics hold [counts only](design/server.md#monitoring).

### Unintended data flows

Rows of the user's tables must not reach another system unless the user or the operator meant them to.

- **Sending rows out takes a decision that someone can see.** It is a statement or a flow step that names the target, or a setting of the operator. An optimization, a retry, a fallback, or an error report must never be the reason that rows reach a new system.
- **Count every form of a row.** Join keys, literals in generated SQL, samples, statistics such as minimum and maximum values, error messages, and logs all carry table data. Another system may keep them in its query history.
- **A path between systems respects [the data boundary](website/docs/usage/federated-queries.md#the-data-boundary).** A feature that sends rows to another connector goes through it, and `explain` shows what may be sent, and where. See [small-side shipping](design/federation.md#small-side-shipping).
- **Never send table data or query text to Wvlet's maintainers.** [Activity logs](design/principles.md#activity-logs) hold both, so they stay in the storage of whoever runs Wvlet.
- **A new sink or connector states what it sends, where, and who may use it.** On a server, check the user's grants on the target, since the request goes out with the server's network access. Webhooks go only to the URLs that [the operator lists](website/docs/usage/remote-server.md#webhooks), none by default.

### Memory exhaustion

- **One query must not take down the server.** An operator that holds rows in proportion to the data [counts them](design/engine-memory.md#counting), then spills or fails with `RESOURCE_EXHAUSTED`.
- **Bound every input before reading it.** Request bodies, decompressed sizes, nesting depth, and results all need a limit, above all [before authentication](design/server.md#http-server).
- **A server limits each query's memory** to the size of its memory pool, 70% of the heap, [by default](design/server.md#limits). A shared server should set a lower `maxQueryMemory`, so that one user's query leaves room for the others. Each cluster worker limits a query to 70% of its own heap.
- **A server stops a query that runs too long**, after 2 days [by default](design/server.md#limits) (`maxQueryRunTime`). In a flow that the server starts itself, such as a scheduled one, the limit applies to each statement of a stage. The run as a whole, which may wait for data for days, is bounded only by its own `timeout:`.

For what users can restrict, see [UDF security](website/docs/syntax/udf-security.md) and [server setup](website/docs/usage/server-setup.md).
