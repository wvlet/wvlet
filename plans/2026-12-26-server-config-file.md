# Files of `wvlet server` at fixed places

## Goals

- An operator writes the server's settings once, in files whose places they don't have to tell anyone, and starts the server with `wvlet server`. A team server repeated 5 to 15 options before.
- A lost, broken, or foreign file never opens the server, sends rows out, or runs commands.

## Background

- The user's rule (2026-12-26): the place of a settings file is predetermined. A setting such as `"apiKeys": "api-keys.json"` breaks it. Wvlet uses `~/.wvlet`, and `WVLET_HOME` moves it.
- Wvlet isn't deployed yet, so nothing has to keep old options or places working.
- The work folder may be a cloned project. A clone belongs to the user who made it, so the owner and the permissions of a file don't tell who wrote it.
- `SECURITY.md` asks for an explicit decision of the operator before code runs or rows leave, and for a policy that fails closed.

## Design

Lane: Standard. It changes a security boundary. The user gave the direction, so this note is an FYI.

User flow:

- The operator writes `server.jsonc` in `~/.wvlet/server/`, with `api-keys.json` and `access.json` beside it, and `queues.jsonc`, `machines.jsonc`, or `workers.jsonc` if needed. Then `wvlet server` needs no options, and logs the folder it read.
- A mistake in a file stops the server, with the file, the key, and what it accepts.
- Someone who tries Wvlet runs `wvlet server` with no files, and gets a local server as before.
- To go back, the operator undoes the edit, or gives an option for one start.

Decisions:

- **Places:** fixed names in `server/` of the base folder. No option or setting names a file. No settings are read from the work folder.
- **Options:** only what differs between starts stays an option, and it wins over the file. The options that a file covers are gone.
- **How the server knows that a file is missing:** the folder is the sign that this server was set up. With it, the server needs API keys, an identity provider, or a token. An operator who wants none writes `"authentication": "none"`. Keys without an access policy already stop the server.
- **Unreadable isn't missing:** a file or folder that can't be looked up or read stops the server, and so does a link to nowhere.
- **The whole folder is gone:** nothing is left to say that it was there, and a plain `wvlet server` has to start. Such a server listens on loopback only. A set `WVLET_HOME` that doesn't exist stops the server, and the systemd unit checks for the folder.
- **Other missing files narrow the server:** without `queues.jsonc` there is one queue, without `machines.jsonc` no commands run, and without `workers.jsonc` workers run on the server's host.
- **`grant` writes `access.json`:** the service's user owns the folder (700) and the files (600). From a read-only mount, such as a Kubernetes secret, `grant` fails as before.
- **Several servers of one user:** each gets its own `WVLET_HOME`.
- **Secrets:** none in `server.jsonc`. The token comes from `WVLET_SERVER_TOKEN`.
- **Folders in the file** are absolute, since the file doesn't belong to a work folder.
- **Tests** cover valid, missing, unreadable, and invalid files, precedence, deleted keys and policies, a project that brings files of these names, and a real server process.

## Alternatives and Why Not?

- **A file in the work folder that the operator trusts once** (the first version of this change). It needed hashes, a store of trusted folders, and a second command, and still read a stranger's file.
- **Paths in the file.** The user ruled them out. They also let one typo drop the policy.
- **Warn, and start without the missing keys.** Everyone who reaches the server would be its admin until someone reads the log.
- **Remember in a state file that keys were there.** One more file that can get lost, and it goes stale when an operator removes users on purpose.
- **Always need `"authentication": "none"`.** Then trying Wvlet on a laptop takes a file first.
- **`/etc/wvlet` for services.** A second place to look, with a rule for which one wins. `WVLET_HOME=/etc/wvlet` does it where it's wanted, as in the container examples.
