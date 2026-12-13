---
description: "What user-defined functions can reach and how to restrict them: the udf.enabled switch, --allow-udf-dir, --udf-env, --udf-launcher for an OS sandbox, the script limits and audit log, and script functions in wvlet server."
---

# UDF Security

A [user-defined function](user-defined-functions.md) is code that runs with your permissions. This page explains what each kind can reach, which options restrict it, and what Wvlet doesn't isolate for you, so you can decide where to allow UDFs.

## Defaults

| Where | Host functions | Script functions |
| --- | --- | --- |
| Python SDK, C API | On: your application registers them | Not available |
| JVM, JDBC | On: your application registers them | Off until the application allows folders ([below](#set-the-policy-in-a-jvm-application)) |
| `wvlet` CLI (`run`, `repl`, `build`) | None to register | Off until `--allow-udf-dir` |
| `wvlet server` | Off, and can't be turned on | Off until the operator starts it with `--allow-udf-dir` ([below](#script-functions-in-wvlet-server)) |

- **Host functions** are code your application already runs, so they are trusted the same way. They run in your process, with its memory, files, network, and credentials.
- **Script functions** are named by `.wv` files, which may come from someone else. The CLI runs none unless you allow the folder they are in.
- **The server** runs queries other people send, so it runs no user code unless its operator allows a script folder at startup, and nothing in a session or a query loosens that.

## Allow script folders

`--allow-udf-dir <dir>` allows the script functions whose files are in that folder. Repeat it for several folders.

```bash
wvlet run -f report.wv --allow-udf-dir udf --allow-udf-dir /opt/shared/udf
```

- The check uses the script's real path, after symlinks, so a link inside an allowed folder to a file outside it is refused.
- The script must be an executable file. Wvlet runs it directly (its shebang line picks the interpreter), never through a shell, and a query can't pass it arguments, so query text can't inject a command.
- Allow only folders whose files you control. Anyone who can write a file into an allowed folder can run code as you the next time a query calls it.

- A query can't write a file into an allowed folder: `save to 'udf/out.csv'` fails with `PERMISSION_DENIED`. Allow a folder that holds scripts alone, never the working folder itself (`--allow-udf-dir .` would refuse every local `save to`).

:::warning
This covers the files that Wvlet writes. Raw SQL sent to DuckDB (`sql"COPY ... TO 'udf/x'"`) writes files Wvlet doesn't see, so on your own machine keep scripts in a folder that queries you didn't review don't touch.
:::

## Environment variables

A script starts with an empty environment except `PATH` (`/usr/local/bin:/usr/bin:/bin`) and `LANG` (`C.UTF-8`), so cloud credentials such as `AWS_SECRET_ACCESS_KEY`, tokens of your [profiles](../usage/connectors.md), and other secrets in your shell don't reach it.

`--udf-env <NAME>` passes one variable by name. Repeat it for more:

```bash
wvlet run -f report.wv --allow-udf-dir udf --udf-env MODEL_DIR --udf-env HF_HOME
```

If the script's interpreter is elsewhere, such as Homebrew's `/opt/homebrew/bin` or a virtual environment, write its absolute path in the shebang line, or pass your own with `--udf-env PATH`.

## Run scripts in a sandbox

A script runs as your user, so it can read any file you can read and open network connections. Wvlet can't prevent that by itself; to isolate scripts, run them under an OS sandbox with `--udf-launcher`. Wvlet puts the launcher's words, split at spaces, before the script's path:

```bash
# Linux: bubblewrap with a read-only file system and no network
wvlet run -f report.wv --allow-udf-dir udf \
  --udf-launcher "bwrap --ro-bind / / --dev /dev --proc /proc --unshare-net --die-with-parent"

# macOS: sandbox-exec with a profile that denies network access
wvlet run -f report.wv --allow-udf-dir udf --udf-launcher "sandbox-exec -f /etc/wvlet/udf.sb"
```

A container runtime or `nsjail` works the same way. Test your launcher with a script that tries to read a file or open a connection it shouldn't.

## Limits

| Limit | Value | When exceeded |
| --- | --- | --- |
| Time for one batch of rows | 60 seconds | The script is stopped and the query fails with `UDF_ERROR` |
| Output for one batch of rows | 64 MB | The script is stopped and the query fails with `UDF_ERROR` |
| Script processes running at once | 8 per session (in `wvlet server`, for the whole server) | A further call stops an idle script, or waits for one to finish |

- Each script runs in its own new, empty temporary folder, and is stopped when the statement ends, when the query is cancelled, or when it fails.
- On the JVM CLI, stopping a script also stops the processes it started; the native CLI stops the script only.

## Audit log

Each start of a script is logged, at info level, with the function's name, the script's real path, and its SHA-256, for example:

```text
Starting script function score: /home/me/project/udf/score.py (sha256 3f2a...)
```

In `wvlet server`, the line also names the query, so you can match it with the query list and event logs:

```text
Starting script function score for query 20261213_160943_00001_x7nmt: /opt/wvlet/udf/score.py (sha256 3f2a...)
```

Compare the hash with the file you reviewed to confirm what ran.

## Script functions in wvlet server

`wvlet server` takes the same three options. Without `--allow-udf-dir`, it runs no user-defined function, and a query calling a script function fails with `PERMISSION_DENIED`.

```bash
sudo install -d -o root -m 755 /opt/wvlet/udf
sudo install -o root -m 755 score.py /opt/wvlet/udf/
wvlet server --allow-udf-dir /opt/wvlet/udf --udf-launcher "bwrap --ro-bind / / --dev /dev --proc /proc --unshare-net --die-with-parent"
```

- The options are read once at startup. A session or a query can't add folders, variables, or remove the launcher.
- The server's user must not be able to write the script or any folder from the allowed folder down to it: own them by another user, such as root. Otherwise the call fails with `PERMISSION_DENIED`, so that no query, connector, or raw SQL can change a script before it runs.
- A query declares the function with the script's absolute path, such as `def score(text: string): double = native '/opt/wvlet/udf/score.py'`.
- A query's scripts are stopped when the query ends or is cancelled, without touching other queries' scripts.
- Scripts run as the server's user, with its network access. Use `--udf-launcher` to isolate them.

## Set the policy in a JVM application

A JVM or JDBC application sets the policy for its whole process once, before running queries. To allow script functions from a folder it controls:

```scala
import wvlet.lang.compiler.udf.UdfPolicy

UdfPolicy.configureProcess(UdfPolicy.default.withAllowedDirs(Seq("/opt/app/udf")).withEnv(Seq("MODEL_DIR")))
```

An application that runs queries it didn't write can turn off every user-defined function instead, as `wvlet server` does:

```scala
UdfPolicy.restrictProcess(UdfPolicy.server)
```

After this, registering a function, compiling a call, and running one fail with `PERMISSION_DENIED`, and the policy can only become stricter for the rest of the process.
