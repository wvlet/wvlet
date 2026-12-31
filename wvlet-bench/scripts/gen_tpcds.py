#!/usr/bin/env python3
"""Generate TPC-DS Parquet in steps with the reference dsdgen, for scale factors that DuckDB's
single-step dsdgen can't build in memory. A finished step is skipped, so a stopped run continues, and
hosts can each generate a range of steps.

usage: gen_tpcds.py <tpcds-kit>/tools <out> <sf> <children> <first> <last_exclusive> <procs>

Writes <out>/<table>/part-<step>.parquet; the tables dsdgen doesn't split are only in step 1.
Needs the duckdb package with its tpcds extension (for the column types) and dsdgen built from
https://github.com/databricks/tpcds-kit with -fsigned-char, which arm64 needs, and -fcommon."""
import duckdb, glob, os, shutil, subprocess, sys, time
from multiprocessing import Pool

KIT, OUT = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
SF, CHILDREN, FIRST, LAST, PROCS = map(int, sys.argv[3:8])


def schema():
    c = duckdb.connect()
    c.execute("load tpcds")
    c.execute("call dsdgen(sf=0)")
    s = {}
    for t, col, ty in c.execute(
        "select table_name, column_name, data_type from information_schema.columns order by table_name, ordinal_position"
    ).fetchall():
        s.setdefault(t, {})[col] = ty
    return s


SCHEMA = schema()


def gen(step):
    marker = f"{OUT}-steps/{step:04d}.done"
    if os.path.exists(marker):
        return step, 0.0
    start = time.time()
    tmp = f"{OUT}-tmp/{step:04d}"
    shutil.rmtree(tmp, ignore_errors=True)
    os.makedirs(tmp)
    subprocess.run(
        ["./dsdgen", "-SCALE", str(SF), "-PARALLEL", str(CHILDREN), "-CHILD", str(step), "-DIR", tmp,
         "-TERMINATE", "N", "-FORCE", "Y", "-QUIET", "Y"],
        cwd=KIT, check=True, stdout=subprocess.DEVNULL)
    c = duckdb.connect()
    c.execute("set threads=1")
    c.execute("set enable_progress_bar=false")
    files = sorted(glob.glob(f"{tmp}/*.dat"))
    if not files:
        raise Exception(f"dsdgen wrote no files for step {step}")
    for f in files:
        t = os.path.basename(f)[: -len(f"_{step}_{CHILDREN}.dat")]
        if t not in SCHEMA:
            if t == "dbgen_version":
                continue
            raise Exception(f"unknown table {t} in {f}")
        d = f"{OUT}/{t}"
        os.makedirs(d, exist_ok=True)
        enc = ", encoding='latin-1'" if t == "customer" else ""
        c.execute(
            f"copy (select * from read_csv('{f}', delim='|', header=false, quote='', escape='', nullstr='', "
            f"auto_detect=false, columns={SCHEMA[t]!r}{enc})) to '{d}/.part-{step:04d}.tmp' "
            "(format parquet, compression snappy, row_group_size 122880)")
        os.rename(f"{d}/.part-{step:04d}.tmp", f"{d}/part-{step:04d}.parquet")
        os.remove(f)
    c.close()
    shutil.rmtree(tmp)
    open(marker, "w").close()
    return step, time.time() - start


if __name__ == "__main__":
    os.makedirs(f"{OUT}-steps", exist_ok=True)
    params = f"sf {SF} children {CHILDREN}"
    with open(f"{OUT}-steps/params", "a+") as f:
        f.seek(0)
        if (f.read() or params) != params:
            sys.exit(f"{OUT} was generated with another scale factor or number of children")
        f.truncate(0)
        f.write(params)
    start = time.time()
    with Pool(PROCS) as p:
        for step, sec in p.imap_unordered(gen, range(FIRST, LAST)):
            print(f"step {step} {sec:.0f}s elapsed {time.time() - start:.0f}s", flush=True)
    print("ALL STEPS DONE", flush=True)
