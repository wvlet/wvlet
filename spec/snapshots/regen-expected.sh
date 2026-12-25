#!/usr/bin/env bash
# Regenerate expected/*.csv: run dbt-duckdb's snapshots over the three days of source/*.csv and dump
# each history after each day. A time taken from the clock is written as the day of its build, such
# as day2. Needs uv (https://docs.astral.sh/uv/). CI only reads the CSV files.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
export TZ=UTC DBT_SEND_ANONYMOUS_USAGE_STATS=false

mkdir -p "$work/project/snapshots"
cat > "$work/project/dbt_project.yml" <<'YML'
name: history
version: '1.0'
profile: history
YML
cat > "$work/profiles.yml" <<YML
history:
  target: dev
  outputs:
    dev: { type: duckdb, path: $work/history.duckdb, threads: 1 }
YML
snapshot() {
  cat > "$work/project/snapshots/$1.sql" <<SQL
{% snapshot $1 %}
{{ config(target_schema='main', unique_key='id', $2) }}
select * from main.customers
{% endsnapshot %}
SQL
}
snapshot updated_at "strategy='timestamp', updated_at='updated_at', hard_deletes='invalidate'"
snapshot updated_at_ignore "strategy='timestamp', updated_at='updated_at'"
snapshot compare_all "strategy='check', check_cols='all', hard_deletes='invalidate'"
snapshot compare_country "strategy='check', check_cols=['country'], hard_deletes='invalidate'"

uv venv -q --python 3.12 "$work/venv"
VIRTUAL_ENV="$work/venv" uv pip install -q dbt-duckdb==1.12.0
mkdir -p "$here/expected"
"$work/venv/bin/python" - "$work" "$here" <<'PY'
import csv, datetime, subprocess, sys, duckdb
work, here = sys.argv[1:]
starts = []
def now(): return datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)
def day_of(t):
    if t is None: return ""
    n = sum(1 for s in starts if s <= t)
    return f"day{n}" if n else t.isoformat(sep=" ")
for day in (1, 2, 3):
    con = duckdb.connect(f"{work}/history.duckdb")
    con.execute(f"create or replace table main.customers as select * from read_csv('{here}/source/day{day}.csv', header = true, types = {{'id': 'integer', 'updated_at': 'timestamp'}})")
    con.close()
    starts.append(now())
    for _ in range(2):  # The second run changes nothing
        subprocess.run([f"{work}/venv/bin/dbt", "snapshot", "--quiet", "--project-dir", f"{work}/project", "--profiles-dir", work], check=True)
    con = duckdb.connect(f"{work}/history.duckdb", read_only=True)
    for name in ("updated_at", "updated_at_ignore", "compare_all", "compare_country"):
        rows = con.execute(f"select id, email, name, country, updated_at, dbt_valid_from, dbt_valid_to from main.{name} order by id, dbt_valid_from").fetchall()
        with open(f"{here}/expected/{name}-day{day}.csv", "w", newline="") as f:
            w = csv.writer(f, lineterminator="\n")
            w.writerow(["id", "email", "name", "country", "updated_at", "valid_from", "valid_to"])
            for r in rows:
                w.writerow([*("" if v is None else v for v in r[:4]), r[4].isoformat(sep=" "), day_of(r[5]), day_of(r[6])])
    con.close()
PY
echo "Wrote $here/expected"
