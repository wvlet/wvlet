#!/usr/bin/env python3
"""Measures how a flow of independent stages gets faster with more queriers of a pool, which share
only an L-Store database behind an S3 API. Results: design/jobs.md, "Throughput of a pool".

Runs on Linux with taskset and flock. Needs versitygw, a JDK 25, and from one commit `./sbt cli/pack
server/Test/compile` with FlowPoolBench*.class in a jar. Run it alone on the machine
(`wvlet server job submit --exclusive`); 5 rounds take about 25 minutes.
Every querier has its own cores; the server and the S3 server share others.
"""
import argparse, collections, csv, glob, json, os, re, shutil, statistics, subprocess, sys, time

p = argparse.ArgumentParser(description=__doc__)
p.add_argument("--dir", required=True, help="folder of this benchmark; its s3root is deleted")
p.add_argument("--pack", required=True, help="wvlet-cli/target/pack")
p.add_argument("--bench-jar", required=True, help="jar with FlowPoolBench")
p.add_argument("--runner", required=True, help="scripts/runner/runner.py")
p.add_argument("--versitygw", required=True)
p.add_argument("--jdk", required=True)
p.add_argument("--data", required=True, help="folder with lineitem.parquet of TPC-H")
p.add_argument("--queriers", default="1,2,4")
p.add_argument("--rounds", type=int, default=5)
p.add_argument("--stages", type=int, default=16)
p.add_argument("--slots", default="5,6;7,8;15,16;17,18", help="cores of each querier, as taskset prints them")
p.add_argument("--server-cpus", default="0-4,10-14")
p.add_argument("--heap", default="4g")
p.add_argument("--port", type=int, default=7480)
o = p.parse_args()
SLOTS = o.slots.split(";")
if max(int(n) for n in o.queriers.split(",")) > len(SLOTS):
    sys.exit("Every querier needs cores of its own: give more --slots")
for s in SLOTS:
    out = subprocess.check_output(["taskset", "-c", s, "bash", "-c", "taskset -cp $$"], text=True)
    if out.split(": ")[-1].strip() != s:
        sys.exit(f"Write the cores {s} as taskset does: {out.split(': ')[-1].strip()}")

D, S3PORT = os.path.abspath(o.dir), o.port + 1
ENDPOINT, DB = f"http://127.0.0.1:{S3PORT}", "s3://bench/db"
JAVA = f"{o.jdk}/bin/java"
CP = ":".join(sorted(glob.glob(f"{os.path.abspath(o.pack)}/lib/*.jar")))
KEYS = {"AWS_ACCESS_KEY_ID": "flowbench", "AWS_SECRET_ACCESS_KEY": "flowbenchlocal", "AWS_REGION": "us-east-1"}
ENV = {**os.environ, **KEYS, "JAVA_HOME": o.jdk, "WVLET_HOME": f"{D}/home/.wvlet"}
AOT = f"{D}/wvlet.aot"


def write(name, text, mode=0o644):
    os.makedirs(os.path.dirname(f"{D}/{name}"), exist_ok=True)
    with open(f"{D}/{name}", "w") as f:
        f.write(text)
    os.chmod(f"{D}/{name}", mode)


def wvlet(*args, aot="", cpus=o.server_cpus):
    cmd = ["taskset", "-c", cpus, JAVA, "-Xmx24g", f"-Duser.home={D}/home", *([aot] if aot else []),
           "-cp", CP, "wvlet.lang.cli.WvletMain", *args]
    r = subprocess.run(cmd, env=ENV, cwd=f"{D}/query", capture_output=True, text=True)
    if r.returncode:
        sys.exit("\n".join([f"wvlet {args} failed:", *(r.stdout + r.stderr).splitlines()[:40]]))
    return r.stdout


def query(text, target=None):
    name = "q.sql" if target else "q.wv"
    write(f"query/{name}", text)
    out = wvlet("run", *(["-t", target] if target else ["--profile", "bench"]), "-f", name, "--format", "csv")
    os.remove(f"{D}/query/{name}")
    return list(csv.DictReader(l for l in out.splitlines() if l.strip()))


def setup():
    write("home/.wvlet/profiles.json", json.dumps({"profiles": [{"name": "bench", "connectors": [
        {"name": "db", "type": "wvlet", "default": True, "properties": {
            "lstore": DB, "s3Endpoint": ENDPOINT, "s3PathStyle": True, "s3Region": "us-east-1"}}]}]}))
    write("work/wvlet.json", "{}")
    write("queues.jsonc", '{"queues": {"default": {"target": "pool"}}}')
    # The process before may still be ending, so this one waits for its cores
    write("launch.sh", f"""at=$(date +%s%3N)
export PATH={D}/bin:$PATH
while true; do
  n=0
  for cpus in {o.slots.replace(';', ' ')}; do
    exec 9> {D}/slot-$n
    if flock -n 9; then break 2; fi
    n=$((n + 1))
  done
  sleep 0.02
done
echo "$n launch $at" >> {D}/events
exec taskset -c $cpus python3 {os.path.abspath(o.runner)} "$@"
""")
    keys = " ".join(f"{k}={v}" for k, v in KEYS.items())
    slots = " ".join(f'"{s}") n={i};;' for i, s in enumerate(o.slots.split(";")))
    write("bin/wvlet", f"""#!/bin/bash
cpus=$(taskset -cp $$ | sed 's/.*: //')
case "$cpus" in {slots} *) exit 9;; esac
echo "$n start $(date +%s%3N)" >> {D}/events
{keys} {JAVA} -Xmx{o.heap} -XX:AOTCache={AOT} -cp {CP} wvlet.lang.cli.WvletMain "$@"
rc=$?
echo "$n end $(date +%s%3N)" >> {D}/events
exit $rc
""", 0o755)
    print("loading", flush=True)
    query(f"from '{o.data}/lineitem.parquet' save to lineitem")
    # As a release package has one
    write("query/train.wv", "from lineitem where l_orderkey < 1000 group by l_orderkey agg l_quantity.sum as q")
    wvlet("run", "--profile", "bench", "-f", "train.wv", aot=f"-XX:AOTCacheOutput={AOT}")


def flows(tag):
    def stages(source, prefix):
        return "\n".join(f"  stage p{i} = {source(i)} | save to {prefix}_{tag}_{i}" for i in range(o.stages))
    work = stages(lambda i: f"from lineitem | where l_orderkey % {o.stages} = {i} | group by l_orderkey "
                  "| agg l_quantity.sum as qty, l_extendedprice.sum as price, l_shipdate.max as shipped, "
                  "_.count as lines", "r")
    tiny = stages(lambda i: f"from [[{i}]] as t(id)", "t")
    write("work/flow.wv", f"flow work = {{\n{work}\n}}\n\nflow tiny = {{\n{tiny}\n}}\n")


def requests(offset):
    ops = collections.Counter()
    with open(f"{D}/access.log") as f:
        f.seek(offset)
        for line in f:
            m = re.search(r" s3_(\w+) \S+ \S+ (\d{3}) ", line)
            ops[(m[1], m[2]) if m else ("?", "?")] += 1
    return ops


def run(n, tag, flow):
    flows(tag)
    write("machines.jsonc", json.dumps({"pools": {"pool": {
        "launcher": "local", "cpus": 2, "memory": "6GB", "maxRunning": n, "command": ["bash", f"{D}/launch.sh"],
        "account": os.environ["USER"], "folder": D}}, "leaseSeconds": 20}))
    shutil.rmtree(f"{D}/jobs", ignore_errors=True)
    write("events", "")
    offset = os.path.getsize(f"{D}/access.log")
    r = subprocess.run(["taskset", "-c", o.server_cpus, JAVA, "-Xmx4g", f"-Duser.home={D}/home", "-cp",
                        f"{CP}:{os.path.abspath(o.bench_jar)}", "wvlet.lang.server.FlowPoolBench",
                        D, str(o.port), DB, ENDPOINT, flow], env=ENV, capture_output=True, text=True)
    write(f"logs/{tag}-{flow}.log", r.stdout + r.stderr)
    rows = [l.split("\t") for l in r.stdout.splitlines() if l.startswith(("RUN\t", "STAGE\t"))]
    ok = [x for x in rows if x[0] == "RUN" and x[2] == "success"]
    if not ok or any(x[5] for x in rows if x[0] == "STAGE"):
        sys.exit(f"{tag} {flow} failed, see logs: {rows}")
    wall = (int(ok[0][4]) - int(ok[0][3])) / 1000
    slots = collections.defaultdict(list)
    for l in open(f"{D}/events"):
        slot, kind, at = l.split()
        slots[slot].append((kind, int(at)))
    def gaps(a, b):
        return [(y[1] - x[1]) / 1000 for e in slots.values() for x, y in zip(e, e[1:]) if (x[0], y[0]) == (a, b)]
    # One that ran on the server, or twice, would change the time
    if len(gaps("start", "end")) != o.stages:
        sys.exit(f"{tag} {flow}: {len(gaps('start', 'end'))} processes ran {o.stages} stages")
    ops = requests(offset)
    return dict(n=n, tag=tag, flow=flow, wall=wall, slots=len(slots),
                starts=len(gaps("start", "end")), launch=statistics.median(gaps("launch", "start")),
                process=statistics.median(gaps("start", "end")),
                between=statistics.median(gaps("end", "launch") or [0]),
                requests=sum(ops.values()) / o.stages,
                refused_puts=sum(c for (op, s), c in ops.items() if op.startswith("Put") and s in ("409", "412")),
                ops={f"{op} {s}": c for (op, s), c in ops.most_common(12)})


def check(tag):
    out = f"{D}/query/{tag}.parquet"
    union = "\n  union all ".join(f"select * from r_{tag}_{i}" for i in range(o.stages))
    query(f"from sql\"\"\"{union}\"\"\" save to '{out}'")
    want = (f"select l_orderkey, sum(l_quantity) as qty, sum(l_extendedprice) as price, max(l_shipdate) as shipped, "
            f"count(*) as lines from '{o.data}/lineitem.parquet' group by l_orderkey")
    got = f"select * from '{out}'"
    r = query(f"select (select count(*) from ({got})) as n, (select count(*) from ({want})) as expected, "
              f"(select count(*) from (({got}) except all ({want}))) as extra, "
              f"(select count(*) from (({want}) except all ({got}))) as missing", "duckdb")[0]
    os.remove(out)
    return "match" if (r["extra"], r["missing"]) == ("0", "0") and r["n"] == r["expected"] != "0" else f"MISMATCH {r}"


shutil.rmtree(f"{D}/s3root", ignore_errors=True)
os.makedirs(f"{D}/s3root/bench")
os.makedirs(f"{D}/query", exist_ok=True)
open(f"{D}/access.log", "w").close()
gw = subprocess.Popen(["taskset", "-c", o.server_cpus, o.versitygw, "--port", f"127.0.0.1:{S3PORT}",
                       "--access-log", f"{D}/access.log", "posix", f"{D}/s3root"],
                      env={**os.environ, "ROOT_ACCESS_KEY": KEYS["AWS_ACCESS_KEY_ID"],
                           "ROOT_SECRET_KEY": KEYS["AWS_SECRET_ACCESS_KEY"]},
                      stdout=open(f"{D}/gw.log", "w"), stderr=subprocess.STDOUT)
try:
    time.sleep(2)
    if gw.poll() is not None:
        sys.exit(f"The S3 server ended, see {D}/gw.log")
    setup()
    counts, results = [int(x) for x in o.queriers.split(",")], []
    for i in range(o.rounds + 1):  # The first round isn't measured
        for n in counts[i % len(counts):] + counts[:i % len(counts)]:
            for flow in ["tiny", "work"] if i <= 2 else ["work"]:
                r = run(n, f"n{n}x{i}", flow)
                r["round"] = i
                if flow == "work":
                    r["rows"] = check(r["tag"])
                results.append(r)
                print(json.dumps(r), flush=True)
    write("results.json", json.dumps(results, indent=1))
    for flow in ["tiny", "work"]:
        med = {}
        for n in counts:
            x = [r["wall"] for r in results if (r["n"], r["flow"]) == (n, flow) and r["round"] > 0] or [0]
            med[n] = statistics.median(x)
            print(f"{flow} with {n}: median {med[n]:.1f} s, {min(x):.1f}-{max(x):.1f}, "
                  f"{med[counts[0]] / med[n] if med[n] else 0:.2f}x")
    sys.exit(0 if all(r.get("rows", "match") == "match" for r in results) else 1)
finally:
    gw.terminate()
    gw.wait()
