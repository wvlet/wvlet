---
description: "Connect Wvlet to Trino with a profile in ~/.wvlet/profiles.json, using password or bearer-token authentication."
---

# Trino

Run Wvlet queries on tables in a Trino cluster. Wvlet compiles each query to Trino SQL and sends it to the cluster. Define the cluster as a connector in a profile, then select it with `--profile <name>` (`-p`). Trino needs no driver or other software on your machine.

## Connecting to Trino

Create a profile in `~/.wvlet/profiles.json`:

```jsonc title='~/.wvlet/profiles.json'
{
  "profiles": [
    {
      "name": "trino",
      "connectors": [
        {
          "name": "trino",
          "type": "trino",
          "user": "(user name)",
          "password": "(password)",
          "host": "(trino host name)",
          "port": 443,
          "catalog": "(your Trino catalog name)",
          "schema": "(your database)"
        }
      ]
    }
  ]
}
```

Then open the shell with the profile, or run a query file:

```bash
wv -p trino
wvlet run -p trino -f report.wv
```

*Not released yet: newer than 2027.1.0 (`wv` in the npm package; use `wvlet repl` there).*

`from orders` now reads the table `orders` in the profile's catalog and schema. To read another one, write `from <schema>.<table>` or `from <catalog>.<schema>.<table>`. `show tables` lists the tables.

A profile can activate multiple connectors at once. Each entry in `connectors` is a named connection; the one marked `"default": true` (or the first one) is the engine your queries run on. The profile file is parsed as JSONC, so `// line comments`, `/* block comments */`, and trailing commas are allowed.

### Plain HTTP and one-time connections

Wvlet connects to Trino over HTTPS on port 443 by default. To reach a coordinator over plain HTTP, such as a local Trino on port 8080, set `"useHttps": false` on the connector, or pass `--no-https` with `--host`:

```bash
$ wvlet run -t trino --host localhost --port 8080 --no-https "show catalogs"
```

## Authentication

Two authentication methods are supported. Values support `${ENV_VAR}` interpolation, so secrets can stay out of `profiles.json`:

- **Password (basic auth)** — set `"password"` on the connector. Requires HTTPS (the default); Trino coordinators reject password credentials over insecure connections.
- **Bearer token (JWT / OAuth2)** — set a `"token"` property. Takes the place of a password (setting both is rejected).

If a proxy handles HTTPS for Trino, let the proxy pass the `Host` and `X-Forwarded-Proto` headers, and set `http-server.process-forwarded=true` in Trino. Otherwise Trino names a plain `http://` address for the rest of a result, and Wvlet stops the query rather than send credentials there.

```jsonc title='~/.wvlet/profiles.json'
{
  "profiles": [
    {
      "name": "trino-jwt",
      "connectors": [
        {
          "name": "trino",
          "type": "trino",
          "host": "trino.example.com",
          "useHttps": true,
          "catalog": "hive",
          "schema": "default",
          "properties": {
            "token": "${TRINO_ACCESS_TOKEN}"
          }
        }
      ]
    }
  ]
}
```

The `Authorization` header is sent on every request of the query lifecycle (initial submission, result pagination, and cancellation), so gateways that authenticate each request work out of the box.

## Connector properties

| Property | Meaning |
| --- | --- |
| `token` | The bearer token, in place of a password (default: none) |

Those of [federated queries](../usage/federated-queries-reference.md#connector-properties) work too.

## Connecting to Trino at Treasure Data 

```jsonc title='~/.wvlet/profiles.json'
{
  "profiles": [
    {
      "name": "td",
      "connectors": [
        {
          "name": "td",
          "type": "trino",
          "user": "${TD_API_KEY}",
          "password": "dummy",
          "host": "api-presto.treasuredata.com",
          "port": 443,
          "catalog": "td",
          "schema": "(your database name)"
        }
      ]
    }
  ]
}
```

```bash
$ wv -p td
wv> 
```

## Joining Trino with other data

With Trino and other connectors in one profile, a query can join Trino tables with local files, imported L-Store databases, or other connectors; Trino runs the part over its own tables. Local rows are sent to Trino only when the connector's `properties` set `acceptLocalRows`. A statement reads at most 1,000,000 rows from Trino into the Wvlet engine unless the connector's `properties` set `maxRemoteRows`. See [Federated Queries](../usage/federated-queries.md).

## Next steps

- [Run Wvlet Anywhere](./index.md): run the same query on another engine.
- [Generate SQL](../usage/cli.md): see the Trino SQL of a query with `wvlet compile -t trino`.
- [Catalog Import](../usage/catalog-import.md): type-check queries against your Trino tables without connecting.
