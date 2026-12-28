#!/usr/bin/env bash
# Regenerate jaffle_shop/expected/*.csv: build the sample project with dbt-duckdb and dump each
# model sorted by all columns. Needs uv (https://docs.astral.sh/uv/). The files are for trials of the
# migration guide (design/dbt-comparison.md); no test reads them.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

cp -R "$here/jaffle_shop" "$work/project"
rm -rf "$work/project/expected"
cat > "$work/profiles.yml" <<YML
jaffle_shop:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: $work/jaffle.duckdb
      threads: 1
YML

uv venv -q --python 3.12 "$work/venv"
VIRTUAL_ENV="$work/venv" uv pip install -q dbt-duckdb
(cd "$work/project" && DBT_SEND_ANONYMOUS_USAGE_STATS=false "$work/venv/bin/dbt" build --profiles-dir "$work")

mkdir -p "$here/jaffle_shop/expected"
"$work/venv/bin/python" - "$work/jaffle.duckdb" "$here/jaffle_shop/expected" <<'PY'
import sys, duckdb
db, out = sys.argv[1], sys.argv[2]
con = duckdb.connect(db, read_only=True)
# order_columns and payments_by_method aren't in expected/: add them here for a trial of the guide
models = ["stg_customers", "stg_orders", "stg_payments", "orders", "customers",
          "completed_order_totals"]
for m in models:
    con.execute(f"copy (select * from main.{m} order by all) to '{out}/{m}.csv' (header)")
PY
echo "Wrote $here/jaffle_shop/expected"
