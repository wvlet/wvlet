# API tokens that expire, for people and service accounts

## Goals

- A user of a shared server makes a token for a program, sees it once, and can revoke it, without the operator.
- An org admin does the same for programs that belong to nobody, such as a nightly load.
- A token never outlives or outranks whoever it belongs to.

## Background

- Programs can use an ID token, which lasts about an hour, or a key in `api-keys.json`, which only the operator can add, and which never expires.
- An OIDC provider doesn't tell the server when a user leaves. The server learns a user's groups and org only from the claims of the requests they send.
- `Principal` is the user, groups, org, and admin flag that every check uses. Grants name users by their name alone.
- A later lane keeps the same records in a private bucket.

## Design

Lane: Standard, approved in advance by the goal's authorization (credentials, new stored format).

User flow:

- `wvlet login`, then `wvlet token create nightly --days 30` prints the token once. The program sends it as its bearer token.
- `wvlet token list` shows the name, expiry, and last use. `wvlet token revoke <id>` stops it at the next request.
- An org admin adds `--service <name>` to do this for a service account of their org.

Decisions:

- **Every token expires:** after 90 days by default, and 365 at most. The operator can lower the maximum in `server.jsonc`.
- **The text is `wvt_<id>_<secret>`.** The id finds the record and may be shown. The secret is 256 random bits, and only its SHA-256 is stored. The prefix lets secret scanners find leaked tokens.
- **A user's token acts with what the server last learned about the user,** not with a copy from the day it was made. Someone who left a group loses its rights in their tokens at their next sign-in.
- **A user's token stops 30 days after their last sign-in,** since that is the only sign that the identity provider still knows them. It works again after they sign in. So whoever leaves the company keeps no token for longer than that, and an org admin can revoke it at once. For users of `api-keys.json`, the token works while the file has a key of that user and org.
- **A token can't make tokens.** It would outlive its own expiry and revocation. It can list and revoke, so that a leaked one can be stopped from where it is used.
- **A token never carries the server admin flag of a key.** An admin named in the policy stays one, also through a token.
- **Service accounts are users named `service/<org>/<name>`,** so grants work as for people. A sign-in or key with such a name is refused, so nobody can pose as one. They exist through their tokens only, and have no groups.
- **Who sees what:** users their own tokens, org admins also those of their org, server admins all. Another's token and one that doesn't exist get the same answer.
- **The audit log** gets creation, revocation, and each refused use of an expired or revoked token, at most once a minute per token.
- **`TokenStore` is a trait** with a file implementation in the server's state folder, replaced as a whole on each change. If the file can't be read, the server doesn't start: starting without it would forget revocations.
- **API:** `POST /v1/tokens`, `/v1/tokens/list`, and `/v1/tokens/<id>/revoke`, in the OpenAPI file and with the same errors as `/v1/queries`.
- Tests: expiry, revocation at the next request, the 30 days, another org's admin, a token that tries to make one, a service name that a user claims, a restart, and a broken file, each with a control.

## Alternatives and Why Not?

- **Ask the identity provider about each user:** exact, but there is no standard call for it, and it needs a secret that the server doesn't have today.
- **Copy groups at creation:** simple, but a token would keep rights that its owner lost.
- **Signed tokens without a store:** can't be revoked at the next request.
