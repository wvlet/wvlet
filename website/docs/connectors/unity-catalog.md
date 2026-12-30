---
sidebar_label: Unity Catalog
description: "Query the Iceberg tables and Iceberg-readable Delta tables of a Databricks or open-source Unity Catalog by name on the Wvlet engine, with the storage credentials that the catalog vends."
---

# Unity Catalog

Name a [Unity Catalog](https://www.unitycatalog.io/) in your profile, and query its tables by name. The [Wvlet engine](../engines/wvlet-engine.md) reads the table files directly from S3, so you need no Databricks SQL warehouse.

```wvlet
from uc.sales.orders
group by region
agg _.count as orders
```

You can read Iceberg tables, and Delta tables with [Iceberg reads (UniForm)](https://docs.databricks.com/aws/en/delta/uniform) enabled. `show tables` lists the other tables too, and a query on one says why it can't be read.

## Add a catalog

Add a connector of type `unity` to your profile. Its `name` is the first part of the table names, and `catalog` is the catalog to open in Unity Catalog:

```json title='~/.wvlet/profiles.json'
{
  "profiles": [
    {
      "name": "dev",
      "connectors": [
        { "name": "wvlet", "type": "wvlet", "default": true },
        {
          "name": "uc",
          "type": "unity",
          "catalog": "main",
          "schema": "sales",
          "properties": {
            "uri": "https://dbc-example.cloud.databricks.com",
            "auth": "token",
            "token": "${DATABRICKS_TOKEN}"
          }
        }
      ]
    }
  ]
}
```

Then look around with `show schemas in uc` and `show tables in uc.sales`. To query several catalogs, add a connector for each.

For open-source Unity Catalog, set `"icebergPath": "iceberg"`.

## Properties

| Property | Meaning |
| --- | --- |
| `uri` | The address of the server or the Databricks workspace. Required |
| `auth` | `none` (default), `token`, or `oauth2` |
| `token` | The bearer token, such as a Databricks personal access token. Required for `token` |
| `clientId`, `clientSecret` | The client credentials of a service principal. Required for `oauth2` |
| `scope`, `oauth2ServerUri` | The scope and the token server, for `oauth2` (default: those of the workspace) |
| `icebergPath` | `iceberg-rest` (default, Databricks) or `iceberg` (open source) |
| `s3Region`, `s3Endpoint`, `s3PathStyle` | S3 settings that win over those the catalog sends (default: those). Set `s3Region` when the catalog sends no region |

Refer to secrets as `${ENV_VAR}`. An unknown property is an error.

The catalog gives temporary credentials for each table, and Wvlet reads the files with only those. On Databricks, enable external data access on the metastore, and grant the principal `EXTERNAL USE SCHEMA` on the schema.

## Limits

- Catalogs are read-only.
- Tables must be on S3 or an S3-compatible store.
- The [limits of Iceberg REST catalogs](./iceberg-rest.md#limits) apply here too, such as `--allow-remote` on a server.
