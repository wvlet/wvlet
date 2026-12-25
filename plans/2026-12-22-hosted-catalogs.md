# Hosted catalogs in profiles: Iceberg REST and Unity Catalog

Goal: name an Iceberg REST catalog or a Unity Catalog in a profile, and query its tables on the Wvlet engine. The first case is Iceberg tables behind AWS Glue's Iceberg REST endpoint, with SigV4 requests signed by a reader role and storage credentials that Lake Formation vends.

uni 2026.12.9 has both clients (`IcebergRestCatalog`, wvlet/uni#1343 and #1344 for writes; `UnityCatalog`, wvlet/uni#1345), so reading Iceberg tables needs no uni release.

## Profile syntax

A catalog is a connector of its own, beside the engines:

```json
{
  "name": "lake",
  "type": "iceberg_rest",
  "schema": "sales",
  "properties": {
    "uri": "https://glue.us-east-1.amazonaws.com/iceberg",
    "warehouse": "123456789012",
    "auth": "sigv4",
    "region": "us-east-1",
    "roleArn": "arn:aws:iam::123456789012:role/reader",
    "externalId": "${LAKE_EXTERNAL_ID}"
  }
}
```

- A catalog runs no query. The profile's in-process `wvlet` connector reads its tables; a profile without one gets one, which is the default engine only when the profile has no other engine.
- `Profile` hands the catalogs' settings to its in-process `wvlet` connectors, so an engine session stays a function of its config. That covers the JVM, npm, and Native CLIs, the server, flows, and the embedded API with one mechanism.
- An unknown property is an error, so a misspelled `role_arn` doesn't silently read with other credentials.

## Authentication

| `auth` | Properties |
| --- | --- |
| `none` (default) | |
| `token` | `token` |
| `oauth2` | `clientId`, `clientSecret`, `scope`, `oauth2ServerUri` |
| `sigv4` | `region`, `service` (`glue`), `awsProfile`, `roleArn`, `externalId` |

SigV4 signs with the AWS default chain, or `awsProfile`, and assumes `roleArn` when it is given. Secrets come from `${ENV}` references, as for the other connectors. Tokens go only over https, or http to this machine (uni checks it).

## Name resolution

- `lake.<schema>.<table>`, or `lake.<table>` with the connector's `schema`. A nested namespace is quoted: ``lake.`a.b`.t``.
- The catalog is registered like an imported L-Store database (`CatalogSite.Engine`), so its scans carry no connector name, run on the in-process engine whichever connector is active, and follow the federation rules of engine tables. `Profile.checkConnectorNames` already rejects names that collide.
- The compiler asks the catalog for a table when a query names it, and reads its columns with the reader the scan uses. Columns are kept by metadata file, which never changes. Nothing is listed or loaded at startup.
- `show catalogs`, `show schemas in lake`, and `show tables in lake.<schema>` list the catalog.

## Reading

The catalog's answer is a metadata file, `s3://…/metadata/….metadata.json`. The engine reads it as it reads `from 's3://…/….metadata.json'`: `ParquetSource` over `RemoteTable`, with its pins, row-group scans, pushdown, and delete files. No second read path.

A query asks the catalog once per table, so a self join reads one snapshot when a commit lands in between.

## Writing

`save to`, `append to`, `create table`, and `drop table` on an Iceberg REST catalog are one commit each, through uni's writer. They need vended credentials and a process without a remote-access policy, so servers don't write. Keyed appends, `delete`, `alter table`, constraints, schemas, transaction blocks, and builds are left out.

## Storage credentials

- `storageCredentials: vended` (default) asks for credentials per table and reads with those only. A catalog that vends none fails the query: falling back to the process's own AWS credentials would read with rights that the catalog didn't give. `storageCredentials: aws` reads with the credentials that sign the catalog's requests, or the AWS default chain.
- `S3Settings` holds an opaque id of the credentials' provider, never keys. The id is part of the engine's cache keys, so footers read with one catalog's credentials aren't served to another.
- Long scans: every request asks the provider, which fetches credentials again 5 minutes before they expire, or after 10 minutes when the catalog gave no expiry. A refresh that returns none fails the query.
- A catalog-sent endpoint is used only with vended keys, and only over https or on this machine.

## Remote access and policies

- `--allow-remote` applies unchanged to every file: metadata, manifests, deletes, and data. A catalog in the server's profile doesn't allow its files by itself, so the operator lists their prefixes. The error names the file and the option. Allowing them implicitly would loosen the policy and is the maintainer's decision.
- Requests to the catalog itself aren't covered by `--allow-remote`: the operator's profile names it, as it names a Trino host.
- Grants work as for an imported database: `lake`, `lake.<schema>`, and `lake.<schema>.<table>` are securable objects, and a table hidden from a user is not found, without a request that tells it apart.

## Distributed execution

`ParquetSource.descriptor` is None for vended credentials, so such scans stay on the server and no fragment holds a credential or its id. Workers could ask the catalog themselves later, from a profile of their own.

## What fails clearly

- `use lake` and `at version`, every write to a Unity Catalog, and the writes to an Iceberg REST catalog that [Writing](#writing) leaves out.
- Tables on GCS and Azure, and table features that uni's reader rejects, with uni's message.
- A missing table, a refused request (401, 403), and an unreachable catalog get their own status codes. Messages pass `UrlRedaction`.

## Unity Catalog

`type: unity`, with `uri`, `catalog`, `auth` (`none`, `token`, `oauth2` for Databricks M2M), and `icebergPath`. Iceberg tables and Delta tables with UniForm go through Unity's Iceberg REST endpoint, so they reuse everything above. Plain Delta and Parquet tables need the temporary credentials that uni keeps private: `UnityCatalog.dataset` reads through a store of its own, which would skip `--allow-remote` and the pins. They fail with what to do, until uni exposes the credentials.

## Steps

1. Iceberg REST, read-only, with docs and the skill.
2. Unity Catalog, read-only.
3. Iceberg REST writes: `save to`, `append to`, and `create`/`drop table` through uni's catalog commits.

## Tests

A fake catalog and S3 endpoint in one local HTTP server, on real Iceberg tables that uni writes: auth headers, vended keys on every S3 request, refresh during a scan, `--allow-remote`, grants, one snapshot per query, and errors free of secrets. Real Glue, Polaris, and Databricks endpoints stay unchecked until the maintainer runs them.
