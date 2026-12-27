---
sidebar_label: Sample Data
description: "Query built-in TPC-H and TPC-DS tables on the Wvlet engine with no files, downloads, or setup."
---

# Sample Data

Every [Wvlet engine](wvlet-engine.md) session can query the TPC-H and TPC-DS tables, with no files, downloads, or setup. Use them to learn Wvlet and to try queries at a realistic size.

```bash
wvlet run "from tpch.sf1.lineitem group by l_returnflag agg _.count"
wvlet run "from tpcds.tiny.store_sales join tpcds.tiny.item on ss_item_sk = i_item_sk group by i_category agg _.count"
```

The schema picks the size: `tiny` is scale factor 0.01, and `sf<n>` is scale factor n, as in Trino.

| Catalog | Tables | Sizes | List them |
| --- | ---: | --- | --- |
| `tpch` | 8 | `tiny`, up to `sf1000` | `show tables in tpch.tiny` |
| `tpcds` | 24 | `tiny`, up to `sf10` | `show tables in tpcds.tiny` |

`show catalogs` lists `tpch` and `tpcds`, and `show schemas in tpch` lists `tiny` and the powers of ten up to the largest size (`sf1`, `sf10`, ...). Other sizes such as `sf0.1` or `sf3` work too, without being listed.

:::note
The rows are generated with the benchmarks' table structures and sizes, but not their reference values, so query answers differ from the official ones. For benchmarks, generate Parquet files with DuckDB's `dbgen` or `dsdgen` and [register them](wvlet-engine-tables.md#name-your-tables).
:::

## Unqualified table names

To write `from lineitem`, set `prepareTPCH` (or `prepareTPCDS`) in a profile:

```json title='~/.wvlet/profiles.json'
{
  "profiles": [
    {
      "name": "tpch",
      "connectors": [
        {
          "name": "wvlet",
          "type": "wvlet",
          "properties": { "prepareTPCH": true, "tpchScaleFactor": 1 }
        }
      ]
    }
  ]
}
```

```bash
wvlet run --profile tpch "from lineitem group by l_returnflag agg _.count"
```

- `tpchScaleFactor` and `tpcdsScaleFactor` default to 0.01. DuckDB connectors take the same properties.
- Use one benchmark per connector: both have a `customer` table.
- The tables are read-only, and their names can't also be in `dataDir` or `tables`.
