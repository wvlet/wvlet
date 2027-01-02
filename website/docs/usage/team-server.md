---
sidebar_label: Run Wvlet for a Team
description: "Share one wvlet server between teams or organizations: sign-in, a folder on S3 for each, databases that their members create, one shared table, and access from other engines."
---

# Run Wvlet for a Team

Several teams can share one wvlet server, each with its own files and tables, and share single tables with one another. This page sets that up for two organizations, Acme and Globex. The steps are the same for two teams of a company.

At the end:

- People sign in with your identity provider, and their org and groups come from there.
- Each org keeps files and databases in its own folders on S3, and sees nothing of the other's.
- Acme shares one table with Globex, who also reads it from DuckDB.

You need a running server with HTTPS and sign-in, such as [on a Linux host](server-setup.md), and its admin's access to the [settings folder](remote-server.md#server-settings). To keep grants, tokens, and databases when the host is replaced, [keep the state in a bucket](remote-server.md#state-store) too.

:::note[On AWS from the template]
A server [from the template](aws.md) has no files to edit. Change its settings in your copy of `wvlet.yaml` and deploy it again: `SERVER` is `server.jsonc`, `ACCESS` is `access.json`, `LOCATIONS` is `locations.jsonc`, and `QUEUES` is `queues.jsonc`, which has [a queue for each org](aws.md#queues). Use folders of the data bucket, such as `s3://${DataBucket}/acme/`, since the server has no access to other buckets of its own, and pass the roles of locations in `LocationRoleArns`. Replace `"oidcOrg": "main"` with `oidcOrgClaim`. The template doesn't set up the role of step 5, so other engines read files with their own access to the bucket.
:::

*Not released yet: newer than 2027.1.0 (the names of the server commands; see [`wvlet server`](cli-reference.md#wvlet-server) for those of 2027.1.0).*

## 1. Tell people and orgs apart

Your identity provider has to put two claims in its ID tokens: the org of a person, and the person's groups. Name the claim of the org in the server's settings. Groups are read from `groups` unless you set `oidcGroupsClaim`:

```jsonc title='~/.wvlet/server/server.jsonc'
{
  "oidcIssuer": "https://idp.example.com",
  "oidcClientId": "wvlet",
  "oidcOrgClaim": "org"
}
```

If everyone is in one org, set `"oidcOrg": "main"` instead, and use groups for the teams.

:::caution
Whoever can choose their own org or groups at your identity provider can read that org's data. Use claims that only an administrator can set.
:::

Then name the admins, and let both orgs run queries:

```jsonc title='~/.wvlet/server/access.json'
{
  "admins": ["admin@example.com"],
  "grants": [
    { "privilege": "run_job", "on": "org acme", "to": "org acme" },
    { "privilege": "run_job", "on": "org globex", "to": "org globex" }
  ]
}
```

## 2. Give each org its folders

Name a folder for the files of each org, one for its databases, and one that both share:

```jsonc title='~/.wvlet/server/locations.jsonc'
{
  "locations": {
    "acme_files": {
      "path": "s3://acme-bucket/files/",
      "role": "arn:aws:iam::123456789012:role/wvlet-acme"
    },
    "globex_files": {
      "path": "s3://globex-bucket/files/",
      "role": "arn:aws:iam::123456789012:role/wvlet-globex"
    },
    "shared_files": {
      "path": "s3://shared-bucket/files/",
      "role": "arn:aws:iam::123456789012:role/wvlet-shared"
    },
    "acme_databases": { "path": "s3://lake-bucket/acme/" },
    "globex_databases": { "path": "s3://lake-bucket/globex/" }
  }
}
```

- With a [`role`](remote-server.md#let-s3-check-each-user), S3 itself refuses what a user has no grant for, and AWS CloudTrail shows who read a file.
- The folders of databases have no role, because the server reads and writes databases itself. It needs access to that bucket.

Restart the server, sign in as the admin, and grant the folders. A group here is `acme-data`, the people of Acme who work with its data:

```bash
wvlet server login --server https://wvlet.example.com
wvlet run -t wvlet --host wvlet.example.com -f grants.wv
```

```wvlet title='grants.wv'
grant read on location acme_files to group 'acme-data'
grant write on location acme_files to group 'acme-data'
grant read on location acme_databases to group 'acme-data'
grant write on location acme_databases to group 'acme-data'
grant read on location shared_files to org acme

-- Lets the group create databases
grant create on org acme to group 'acme-data'
```

Do the same for Globex, with its own names.

## 3. Create a database

From here on, the orgs need no admin. Ann, who is in `acme-data`, signs in with `wvlet server login`, creates a database, and loads a file into it:

```wvlet
create database 's3://lake-bucket/acme/sales' as sales
```

```wvlet
from 's3://acme-bucket/files/orders.parquet'
save to sales.main.orders
```

Ann owns the database. Nobody else sees it yet, not even others in Acme, except admins. Ann lets the group read all of it:

```wvlet
grant read on database sales to group 'acme-data'
```

Someone at Globex does the same with `s3://lake-bucket/globex/support`, in the CLI, with [JDBC](../bindings/jdbc.md), or over the [HTTP API](http-api.md).

## 4. Share one table

Put what you share in a schema of its own. People who may use a schema see the names of all tables in it, also of those that they can't read:

```wvlet
create schema sales.shared
```

```wvlet
from sales.main.orders
group by product
agg _.count as orders
save to sales.shared.products
```

Then grant the table, and the way to it:

```wvlet
grant usage on database sales to org globex
grant usage on schema sales.shared to org globex
grant read on table sales.shared.products to org globex
```

Everyone at Globex can now run `from sales.shared.products`. For them, `sales.main` doesn't exist. To stop sharing, revoke the grant. It applies to the next query:

```wvlet
revoke read on table sales.shared.products from org globex
```

Globex still sees the names in the schema. If you share nothing else there, revoke `usage` on the schema and the database too.

## 5. Read the table from another engine

DuckDB, Spark, Trino, and PyIceberg read the same tables with the same grants, through the server's [Iceberg catalog](remote-server.md#read-tables-from-other-engines). So that they need no access to your bucket, give the database a role that the server uses to make credentials for one table at a time. Do this after the database exists. Add the `role` to its entry, and keep the other entries of the file. A server that [keeps its state in a bucket](remote-server.md#state-store) has no such file until you make one, with the databases that need a role:

```json title='~/.wvlet/server/databases.json'
{
  "databases": {
    "sales": {
      "path": "s3://lake-bucket/acme/sales",
      "role": "arn:aws:iam::123456789012:role/wvlet-clients"
    }
  }
}
```

Someone at Globex makes a token with `wvlet server token create duckdb --server https://wvlet.example.com`, and uses it in DuckDB:

```sql
install iceberg;
load iceberg;
attach 'sales' as sales (
  type iceberg,
  endpoint 'https://wvlet.example.com/iceberg',
  token '<token>'
);
select * from sales.shared.products;
```

The credentials open the files of this table, and last an hour. After a `revoke`, a client can still read files that it loaded until then.

## 6. Check what others see

Before you invite people, sign in as someone of the other org and try to get at your data, one statement at a time:

```wvlet
show catalogs                                    -- sales is there only because of the shared table
from sales.main.orders                           -- not found
from 's3://acme-bucket/files/orders.parquet'     -- PERMISSION_DENIED
from information_schema.tables                   -- only tables of schemas that they may use
```

The [audit log](remote-server.md#audit-log) lists who was refused and who changed a grant. To limit how much an org reads per day, see [Usage and limits](remote-server.md#usage-and-limits).

:::note
Admins of the server read everything, and so does everyone who can read the buckets directly. Queries give the same errors for hidden databases, schemas, and folders as for ones that don't exist. The names of databases are shared by the whole server, though: `create database` refuses a name that another org uses, so don't put a secret in one.
:::
