#!/usr/bin/env bash
# Regenerate shop/expected/day<n>/*.csv: apply the changes of each day in shop/days to raw tables,
# run `dbt build` after each, and dump every model and the results of the data tests. Needs uv (https://docs.astral.sh/uv/). CI only
# reads the CSV files.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

cp -R "$here/shop/dbt" "$work/project"
cat > "$work/profiles.yml" <<YML
shop:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: $work/shop.duckdb
      threads: 1
    full:
      type: duckdb
      path: $work/full.duckdb
      threads: 1
YML

uv venv -q --python 3.12 "$work/venv"
VIRTUAL_ENV="$work/venv" uv pip install -q dbt-core==1.12.8 dbt-duckdb==1.12.0 duckdb==2.0.1
export DBT_SEND_ANONYMOUS_USAGE_STATS=false DO_NOT_TRACK=1

cat > "$work/shop.py" <<'PY'
import json, os, sys, duckdb

MODELS = ["stg_customers", "stg_orders", "stg_payments", "stg_events", "fct_orders",
          "dim_customers", "event_sessions", "sessions", "revenue_by_country",
          "customer_history"]
TABLES = {
    "customers": "id int, email varchar, first_name varchar, last_name varchar, country varchar, "
                 "created_at timestamp, updated_at timestamp",
    "orders": "id int, customer_id int, status varchar, ordered_at timestamp, updated_at timestamp",
    "payments": "id int, order_id int, method varchar, status varchar, amount_cents int, "
                "updated_at timestamp",
    "events": "id int, customer_id int, page varchar, event_time timestamp",
}


def load(db, days, day):
    """Apply the inserts, updates, and deletes of a day to the raw tables"""
    con = duckdb.connect(db)
    con.execute("create schema if not exists raw")
    for table, columns in TABLES.items():
        con.execute(f"create table if not exists raw.{table} ({columns})")
        rows = f"{days}/{day}/{table}.csv"
        types = ", ".join(f"'{c.split()[0]}': '{c.split()[1]}'" for c in columns.split(", "))
        csv = f"read_csv('{rows}', header = true, columns = {{{types}}})"
        con.execute(f"delete from raw.{table} where id in (select id from {csv})")
        con.execute(f"insert into raw.{table} select * from {csv}")
        deleted = f"{days}/{day}/deleted_{table}.csv"
        if os.path.exists(deleted):
            con.execute(f"delete from raw.{table} where id in "
                        f"(select id from read_csv('{deleted}', header = true))")


def rows_of(model):
    # The history of a deleted customer ends at the time of the build
    if model == "customer_history":
        return ("select * replace (case when valid_to > timestamp '2026-02-04' then 'build time' "
                "else valid_to::varchar end as valid_to) from main.customer_history")
    return f"select * from main.{model}"


def dump(db, full_db, out):
    con = duckdb.connect(db, read_only=True)
    full = duckdb.connect(full_db, read_only=True)
    os.makedirs(out, exist_ok=True)
    for model in MODELS:
        query = f"{rows_of(model)} order by all"
        # The incremental models of the dbt project are written to equal their full rebuild, so a
        # difference from Wvlet is never a row that dbt missed
        if model != "customer_history" and con.sql(query).fetchall() != full.sql(query).fetchall():
            sys.exit(f"{model}: the incremental build differs from a full build")
        con.execute(f"copy ({query}) to '{out}/{model}.csv' (header)")



def tests(run_results, day, out):
    with open(run_results) as f:
        results = json.load(f)["results"]
    rows = sorted((r["unique_id"].split(".")[2], r["status"], r["failures"])
                  for r in results if r["unique_id"].startswith("test."))
    with open(out, "a") as f:
        if day == "1":
            f.write("day,test,status,failures\n")
        f.writelines(f"{day},{name},{status},{failures}\n" for name, status, failures in rows)


globals()[sys.argv[1]](*sys.argv[2:])
PY

rm -rf "$here/shop/expected"
for day in 1 2 3; do
  for target in dev full; do
    db="$work/$([ "$target" = dev ] && echo shop || echo full).duckdb"
    "$work/venv/bin/python" "$work/shop.py" load "$db" "$here/shop/days" "$day"
    refresh=$([ "$target" = full ] && echo --full-refresh || true)
    # shellcheck disable=SC2086
    (cd "$work/project" && "$work/venv/bin/dbt" build --profiles-dir "$work" --target "$target" $refresh)
    if [ "$target" = dev ]; then
      "$work/venv/bin/python" "$work/shop.py" tests "$work/project/target/run_results.json" "$day" "$work/tests.csv"
    fi
  done
  "$work/venv/bin/python" "$work/shop.py" dump "$work/shop.duckdb" "$work/full.duckdb" "$here/shop/expected/day$day"
done
cp "$work/tests.csv" "$here/shop/expected/tests.csv"
echo "Wrote $here/shop/expected"
