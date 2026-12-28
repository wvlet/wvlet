# Post webhooks from wvlet server only where the operator says

## Goals

- No rows leave a server through a flow's webhook unless its operator listed the URL.
- Flows on a user's own machine keep working as they do.

## Background

- `activate('webhook', ...)` and the `on_failure:`, `on_success:`, and `on_finish:` hooks needed no grant. Any user who could run a flow could send rows to any address the server reaches, internal ones too.

## Design

- Standard lane; the user decided the direction with the goal.
- `allowWebhooks` in `server.jsonc` lists the URLs, none by default. It holds for admins and without an access policy too, like `allowRemote`. No CLI option.
- A URL that ends with `/` allows everything under it, any other only itself.
- The check is in the webhook sink, before it reads a row, so stages, hooks, and `run flow` in a query are all covered. The error names the setting.
- An allowed URL can't lead elsewhere: redirects aren't followed, and a host name needs https, whose certificate proves the host. Plain http takes an IP address or localhost.

## Alternatives and Why Not?

- Refuse hosts that resolve to internal addresses: an internal receiver is a common, legitimate target, and the address can change between the check and the request.
- A grant per user: the request uses the server's network access, so it is the operator's to give. Grants can come on top.
