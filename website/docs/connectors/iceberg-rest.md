---
sidebar_label: Iceberg REST Catalogs
description: "Query the tables of an Iceberg REST catalog, such as AWS Glue or Apache Polaris, by name on the Wvlet engine, with the storage credentials that the catalog vends."
---

# Iceberg REST Catalogs

Name an [Iceberg REST catalog](https://iceberg.apache.org/spec/#iceberg-rest-catalog) in your profile, and query its tables by name. The [Wvlet engine](../engines/wvlet-engine.md) reads the table files directly from S3, so you need no Trino or Spark cluster.

```wvlet
from lake.sales.orders
where order_date >= '2026-01-01':date
group by region
agg _.count as orders
```

You can also [write tables](#write-tables) with `save to` and `append to`.

## Add a catalog

Add a connector of type `iceberg_rest` to your profile. Its `name` is the first part of the table names:

```json title='~/.wvlet/profiles.json'
{
  "profiles": [
    {
      "name": "dev",
      "connectors": [
        { "name": "wvlet", "type": "wvlet", "default": true },
        {
          "name": "lake",
          "type": "iceberg_rest",
          "schema": "sales",
          "properties": {
            "uri": "https://catalog.example.com/api/catalog",
            "warehouse": "analytics",
            "auth": "oauth2",
            "clientId": "${LAKE_CLIENT_ID}",
            "clientSecret": "${LAKE_CLIENT_SECRET}"
          }
        }
      ]
    }
  ]
}
```

Then look around, and query:

```wvlet
show schemas in lake

show tables in lake.sales

from lake.sales.orders
limit 10
```

- `lake.orders` is short for `lake.sales.orders`, since the connector sets `"schema": "sales"` (`default` when unset).
- Quote a nested namespace: ``from lake.`sales.emea`.orders``. `show schemas` lists the top-level ones.
- Tables of a catalog join with files, L-Store tables, and [tables of other connectors](../usage/federated-queries.md).
- A catalog runs no queries, so it can't be the `default` connector or a target of `use`.

## Write tables

`save to` creates a table or replaces its columns and rows, and `append to` adds rows. Each write is one commit in the catalog, so readers see all of it or none:

```wvlet
from staging_orders
where status = 'paid'
save to lake.sales.paid_orders

from todays_orders
append to lake.sales.paid_orders

drop table lake.sales.paid_orders
```

- If another writer commits first, Wvlet retries on top of its commit.
- A table keeps its identity and bucket partitions. Tables with other partitions, such as `day(ts)`, and `append to` a table with required columns are errors.
- `create table` takes its columns from a [declaration](../syntax/table-management.md#bind-a-declaration-to-a-location) such as `table events in lake.sales = { ... }`, without constraints and defaults.
- `drop table` removes the table from the catalog without asking it to delete the files.
- Writes use the same [storage credentials](#storage-credentials) as reads. With those that the catalog vends, the S3 settings that it sends win over yours. With your own (`"storageCredentials": "aws"`), those that the AWS CLI would use must be able to write the table's files; `awsProfile` and `roleArn` don't work for writes, so set `AWS_PROFILE` instead.
- Keyed `append to`, `delete`, `create schema`, transaction blocks, and `wvlet build` can't write to a catalog.

### Write from a server {#write-from-a-server}

A [server](../usage/remote-server.md) only reads a catalog's tables, since its queries come from others. To let its users write them too, set `serverWrites` in the server's profile:

```json
{
  "name": "lake",
  "type": "iceberg_rest",
  "properties": {
    "uri": "https://catalog.example.com/api/catalog",
    "storageCredentials": "aws",
    "s3Region": "us-east-1",
    "serverWrites": true
  }
}
```

Start the server with the S3 folders that hold the tables, such as `--allow-remote s3://bucket/lake/`. Writing or dropping a table elsewhere fails with `PERMISSION_DENIED`.

:::caution
Everyone who can query the server can then replace and drop the tables of this catalog under those folders. Use an [access policy](../usage/remote-server.md#access-control) to choose who may.
:::

On a [cluster](../engines/wvlet-engine-cluster.md), the workers write the files, each with the AWS credentials of its own host. Give them write access to the tables' folders. If a worker has no access, the server writes the files itself. It also writes tables with partitions.

## AWS Glue {#aws-glue}

Sign requests with AWS credentials by setting `"auth": "sigv4"`. The `warehouse` is the AWS account ID:

```json
{
  "name": "lake",
  "type": "iceberg_rest",
  "properties": {
    "uri": "https://glue.us-east-1.amazonaws.com/iceberg",
    "warehouse": "123456789012",
    "auth": "sigv4",
    "region": "us-east-1",
    "roleArn": "arn:aws:iam::123456789012:role/lake-reader",
    "externalId": "${LAKE_EXTERNAL_ID}"
  }
}
```

The credentials are those that the AWS CLI would use, or those of the profile `awsProfile`. With `roleArn`, they assume that role first.

## Storage credentials

By default, Wvlet asks the catalog for temporary credentials of each table (_credential vending_, such as by AWS Lake Formation or Polaris), and reads the table's files with only those. It fetches new ones before they expire, so a long query keeps running.

If your catalog vends no credentials, a query fails and says so. Set `"storageCredentials": "aws"` to read and write the files with your own AWS credentials instead: the ones that sign requests with `sigv4`, or those that the AWS CLI would use.

## Properties

| Property | Meaning |
| --- | --- |
| `uri` | The address of the catalog, without `/v1`. Required |
| `warehouse` | The warehouse to open, if the catalog has several (default: none) |
| `auth` | `none` (default), `token`, `oauth2`, or `sigv4` |
| `token` | The bearer token. Required for `token` |
| `clientId`, `clientSecret` | The client credentials. Required for `oauth2` |
| `scope`, `oauth2ServerUri` | The scope and the token server, for `oauth2` (default: those of the catalog) |
| `region` | The AWS region to sign for. Required for `sigv4` |
| `service`, `awsProfile`, `roleArn`, `externalId` | How to sign, for `sigv4` (default: `glue` as the `service`, and the credentials that the AWS CLI would use) |
| `storageCredentials` | `vended` (default) or `aws` |
| `s3Region`, `s3Endpoint`, `s3PathStyle` | S3 settings that win over those the catalog sends (default: those). When you write with the catalog's credentials, an endpoint that the catalog sends wins and must be `https`; your own `s3Endpoint` may be plain `http`, for a store on your own network. *Not released yet: newer than 2026.12.3 (in 2026.12.3, such a write needs `https` unless the store is on `localhost`).* |
| `serverWrites` | `true` lets a [server's users write](#write-from-a-server) the tables (default: `false`). Needs `"storageCredentials": "aws"` |
| `s3Anonymous` | `true` reads a public bucket without credentials (default: `false`). Needs `"storageCredentials": "aws"` |

Refer to secrets as `${ENV_VAR}`. An unknown property is an error.

## Limits

- Tables must be on S3 or an S3-compatible store. See [Iceberg compatibility](../engines/wvlet-engine-tables-reference.md#iceberg-compatibility) for the supported table features.
- A query reads one snapshot of each table, the latest when it starts. `at version` isn't supported.
- In `wvlet build` and flows, cast a column of a catalog's table to call its methods: `where (region::string).upper = 'EU'`.
- A [server](../usage/remote-server.md#remote-files) reads a catalog's tables only when `--allow-remote` covers the S3 folders that hold them.
- With a Trino or Snowflake connector as the default, the npm and native `wvlet` need the Wvlet engine to read a catalog: run `use wvlet` first. Writing needs it in every `wvlet`.
