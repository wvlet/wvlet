# Security policy

## Supported versions

Security fixes go into the next release, so use the [latest release](https://github.com/wvlet/wvlet/releases/latest). Releases are tagged from `main`, and older versions have no maintenance branches. No longer support period is defined. See [releasing](design/releasing.md#versioning) for the version scheme.

## Reporting a vulnerability

This repository has no private reporting channel yet. Don't post the details of a vulnerability in a public issue, pull request, or discussion.

## Principles for contributors

A change that breaks one of these is a security bug, even if every test passes. The linked page owns the contract and its tests.

- **A configured policy fails closed.** When the policy file is missing or invalid at startup, refuse to start. When a later edit is invalid, keep the last good policy. Never fall back to allow-all. See [access control](design/access-control.md#contracts).
- **With no policy configured, everything is allowed and the check does nothing.** Local and embedded use depend on this, so don't add work or partial checks to that path. It isn't a safe default for a shared server, which [refuses to start](design/server.md#identity) on a non-loopback address without user authentication and a policy.
- **An admin's queries compile to the same SQL with and without a policy.** A check that rewrites a plan for an admin is a bug.
- **Hidden means absent.** An object that the user has no `usage` on must look the same as one that doesn't exist, in errors and in listings. `information_schema` is [a known gap](design/access-control.md#not-yet).
- **Every new way to read or write data needs an access check.** Add the plan node to `AccessCheck` as [described here](design/access-control.md#adding-a-plan-node).
- **The server runs no user-defined functions.** `udf.enabled` is off there, and nothing in a session or a query may turn it on. See [the UDF policy](design/udf.md#policy).
- **The server treats every query as someone else's.** It reads remote locations only under the prefixes its operator allows, and code that opens a remote or local file for a query must [respect that](design/server.md#remote-access).
- **Never commit credentials.** Refer to an environment variable as `${VAR_NAME}` in a profile, as [`AGENTS.md`](AGENTS.md#workflow) requires.
- **Keep secrets out of what Wvlet shows, logs, and sends.** Redact URLs in messages, and name a credential instead of [carrying its value](design/connectors.md#rules) in settings or plan fragments.

For what users can restrict, see [UDF security](website/docs/syntax/udf-security.md) and [server setup](website/docs/usage/server-setup.md).
