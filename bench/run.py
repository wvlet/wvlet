#!/usr/bin/env python3
"""A/B benchmark cells of engine toggles on the bench hosts. See design/testing.md."""

import argparse
import ctypes
import difflib
import fcntl
import hashlib
import json
import os
import queue
import re
import select
import shlex
import shutil
import signal
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
HOSTS = Path(os.environ.get("WVLET_BENCH_HOSTS", Path.home() / ".wvlet-bench" / "hosts.json"))
MAIN = "wvlet.lang.engine.bench.EngineCellBench"
ARMS = ("off", "off2", "on", "on2")
MIN_EFFECT = 0.05
HIGH_LOAD = 12
NO_PLANS = "no plans to compare"
# Times a JVM is run again because a foreign JVM ran next to it
FOREIGN_RETRIES = 2
BUSY = 75  # the agent's exit code when a foreign JVM is on the host
# The driver writes a line to its agents every HEARTBEAT seconds; an agent ends after SILENCE seconds without one
HEARTBEAT, SILENCE = 10, 120


# ---- cells ----

class Cell:
    """One line of a cell file: `suite queries sf heap toggles [key=value ...]`"""

    KEYS = {"jvms": "2", "runs": "3", "warm": "1", "spill": "", "need": "", "timeout": "5400"}

    def __init__(self, line, screen=False):
        words = line.split()
        if len(words) < 5:
            sys.exit(f"a cell needs `suite queries sf heap toggles`: {line}")
        self.suite, self.queries, self.sf, self.heap, self.toggles = words[:5]
        if self.suite not in ("tpch", "tpcds"):
            sys.exit(f"unknown suite in: {line}")
        if not re.fullmatch(r"[0-9]+[gm]|default", self.heap):
            sys.exit(f"the heap must be like 8g, or default: {line}")
        self.opts = dict(self.KEYS)
        for w in words[5:]:
            k, eq, v = w.partition("=")
            if not eq or k not in self.KEYS:
                sys.exit(f"unknown option {w} in: {line}")
            # The engine ignores a spill threshold that isn't a number
            if k not in ("need",) and not re.fullmatch(r"[0-9]+" if k != "spill" else r"[0-9]*", v):
                sys.exit(f"{k} must be a number: {line}")
            self.opts[k] = v
        if screen:
            self.opts.update(jvms="1", runs="1", warm="0")
        self.jvms, self.runs, self.warm = (int(self.opts[k]) for k in ("jvms", "runs", "warm"))
        if min(self.jvms, self.runs) < 1 or self.warm < 0:
            sys.exit(f"jvms and runs must be at least 1: {line}")
        # Everything but jvms, so that jvms=4 adds JVMs to the same cell
        key = " ".join(words[:5] + [f"{k}={self.opts[k]}" for k in sorted(self.KEYS) if k not in ("jvms", "need")])
        name = re.sub(r"[^A-Za-z0-9_.]+", "-", "-".join(words[:5]))[:80]
        self.id = f"{name}-{hashlib.sha256(key.encode()).hexdigest()[:8]}"

    def args(self):
        return [f"suite={self.suite}", f"queries={self.queries}", f"sf={self.sf}", f"toggles={self.toggles}",
                f"warm={self.warm}", f"runs={self.runs}"]


def read_cells(path, screen=False):
    lines = [l.split("#")[0].strip() for l in Path(path).read_text().splitlines()]
    cells = [Cell(l, screen) for l in lines if l]
    ids = [c.id for c in cells]
    if not cells or len(set(ids)) != len(ids):
        sys.exit(f"{path}: no cells, or the same cell twice")
    return cells


# ---- results ----

def read_tsv(path):
    lines = path.read_text().removesuffix("\n").split("\n")
    head = lines[0].split("\t")
    if any(l.count("\t") != lines[0].count("\t") for l in lines):
        raise ValueError(f"{path} has a cut line")
    return [dict(zip(head, l.split("\t"))) for l in lines[1:]]


def read_json(path):
    """None when the file is missing or cut"""
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return None


def write_json(path, value):
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(value))
    tmp.replace(path)


def counters_of(run):
    return {k: int(v) for k, v in (kv.split("=") for kv in run["counters"].split())}


def moved_counters(runs):
    """Counters whose values in the on arms and in the off arms don't overlap: {name: (off, on)}"""
    by_arm = {side: [counters_of(r) for r in runs if r["arm"].startswith(side)] for side in ("off", "on")}
    names = sorted({n for rs in by_arm.values() for r in rs for n in r})
    moved = {}
    for n in names:
        off, on = ([r.get(n, 0) for r in by_arm[s]] for s in ("off", "on"))
        if off and on and (max(off) < min(on) or max(on) < min(off)):
            moved[n] = (statistics.median(off), statistics.median(on))
    return moved


def judge(runs, jvms):
    """The rule, over the timed runs of one query: (verdict, ratio, gap, ratio per JVM)"""
    def wall(arms, jvm=None):
        return statistics.median(float(r["wall_ms"]) for r in runs if r["arm"] in arms and jvm in (None, int(r["jvm"])))

    ratio = wall(("on", "on2")) / wall(("off", "off2"))
    gap, per_jvm, below, above = 0.0, [], True, True
    for j in range(jvms):
        m = {a: wall((a,), j) for a in ARMS}
        gap = max(gap, *(abs(m[a] - m[b]) / ((m[a] + m[b]) / 2) for a, b in (("off", "off2"), ("on", "on2"))))
        on = wall(("on", "on2"), j)
        per_jvm.append(on / wall(("off", "off2"), j))
        below &= on < min(m["off"], m["off2"])
        above &= on > max(m["off"], m["off2"])
    # One JVM never decides; under 5% is never claimed, however small the gap is
    if jvms >= 2 and below and ratio <= 1 - MIN_EFFECT and ratio < 1 - gap:
        verdict = "faster"
    elif jvms >= 2 and above and ratio >= 1 + MIN_EFFECT and ratio > 1 + gap:
        verdict = "slower"
    else:
        split = min(per_jvm) < 1 < max(per_jvm) and max(abs(r - 1) for r in per_jvm) >= MIN_EFFECT
        unclear = jvms < 4 and (split or abs(ratio - 1) >= MIN_EFFECT)
        verdict = "unclear: rerun with jvms=4" if unclear else "not distinguishable"
    return verdict, ratio, gap, per_jvm


def plan_diff(jdir, query):
    """The lines that differ between the off and on plans; None when there is nothing to compare"""
    texts = [(jdir / "plans" / f"{query}.{a}.plan") for a in ("off", "on")]
    if not all(t.exists() for t in texts):
        return None
    off, on = (t.read_text().splitlines() for t in texts)
    # EXPLAIN can fail at a heap that the runs fit in
    if any(not x or x[0].startswith("ERROR ") for x in (off, on)):
        return None
    return list(difflib.unified_diff(off, on, "off", "on", lineterm="", n=1))


def path_ran(need, on_runs, moved, diff):
    """Whether the toggle's path ran: True, False, or None when nothing could tell"""
    if need == "none":
        return True
    if need:
        return any(counters_of(r).get(need, 0) != 0 for r in on_runs)
    if moved or diff:
        return True
    return None if diff is None else False


def decide(fired, timing, screen):
    """The verdict of a cell without problems"""
    if fired is None:
        # A counter or a plan may be missing: a slower cell stays slower
        return "slower" if timing == "slower" and not screen else NO_PLANS
    if screen:
        return "time it" if fired else "skip: path never ran"
    if not fired:
        return "slower" if timing == "slower" else "path never ran"
    return timing


def cell_result(cell, cdir, screen=False):
    """The verdict rows of one cell (one per query) and its runs"""
    problems, runs, contents, kits = [], [], [], set()
    for j in range(cell.jvms):
        jdir = cdir / f"jvm-{j}"
        status = read_json(jdir / "status.json")
        if status is None:
            problems.append(f"jvm {j} has not finished")
            continue
        kits.add((status["kit"], status["setup"]))
        if status["rc"] != 0:
            problems.append(f"jvm {j} exit code {status['rc']}")
        if status["check_rc"] != 0:
            problems.append(f"jvm {j} contents check exit code {status['check_rc']}")
        if status["foreign"]:
            problems.append(f"jvm {j} ran next to {status['foreign']}")
        try:
            if (jdir / "runs.tsv").exists():
                runs += [dict(r, cell=cell.id, host=status["host"], heap=cell.heap) for r in read_tsv(jdir / "runs.tsv")]
            if (jdir / "contents.tsv").exists():
                contents += read_tsv(jdir / "contents.tsv")
        except ValueError as e:
            problems.append(str(e))
    if len(kits) > 1 or len({r["host"] for r in runs}) > 1:
        problems.append("JVMs of different kits, hosts, or host settings")
    queries = sorted({r["query"] for r in runs} | {c["query"] for c in contents}) or [cell.queries]
    if cell.queries != "all":
        queries = cell.queries.split(",")
    rows = []
    for q in queries:
        bad = list(problems)
        mine = [r for r in runs if r["query"] == q]
        timed = [r for r in mine if int(r["round"]) >= 0]
        want = sorted((str(j), str(k), a) for j in range(cell.jvms) for k in range(-cell.warm, cell.runs) for a in ARMS)
        if sorted((r["jvm"], r["round"], r["arm"]) for r in mine) != want:
            bad.append(f"{len(mine)} of {len(want)} runs")
        bad += sorted({f"{r['arm']}: {r['error']}" for r in mine if r["error"]})
        checks = [c for c in contents if c["query"] == q]
        n = {k: sum(int(c[k]) for c in checks) for k in ("runs", "written", "found", "compared")}
        hashed = sum(1 for r in mine if r["hash"])
        if not (hashed == n["written"] == n["found"] == n["compared"] > 0 and len(checks) == cell.jvms):
            bad.append(f"contents: {hashed} runs written, {n['found']} dumps found, {n['compared']} compared")
        bad += sorted({f"contents: {c['statuses']} {c['detail']}" for c in checks if c["ok"] != "true"})
        statuses = {}
        for c in checks:
            for s, k in (x.split(":") for x in c["statuses"].split()):
                statuses[s] = statuses.get(s, 0) + int(k)
        row = {"cell": cell.id, "query": q, "heap": cell.heap, "host": ",".join(sorted({r["host"] for r in mine})),
               "verdict": "FAILED", "ratio": "", "gap": "", "per_jvm": "", "on_ms": "", "off_ms": "", "cpu_ratio": "",
               "contents": " ".join(f"{s}:{k}" for s, k in sorted(statuses.items())), "compared": n["compared"],
               "counters": "", "notes": ""}
        notes = []
        if timed and not any(r["error"] for r in mine) and len(mine) == len(want):
            on, off = ([r for r in timed if r["arm"].startswith(s)] for s in ("on", "off"))

            def med(rs, k):
                return statistics.median(float(r[k]) for r in rs)

            moved = moved_counters(timed)
            row["counters"] = " ".join(f"{k}:{a:g}->{b:g}" for k, (a, b) in moved.items())
            diff = plan_diff(cdir / "jvm-0", q)
            fired = path_ran(cell.opts["need"], on, moved, diff)
            verdict, ratio, gap, per_jvm = judge(timed, cell.jvms)
            row.update(ratio=f"{ratio:.3f}", gap=f"{gap:.3f}", per_jvm=" ".join(f"{x:.3f}" for x in per_jvm),
                       on_ms=f"{med(on, 'wall_ms'):.0f}", off_ms=f"{med(off, 'wall_ms'):.0f}",
                       cpu_ratio=f"{med(on, 'cpu_ms') / max(med(off, 'cpu_ms'), 1):.3f}")
            if diff:
                notes.append(f"plans differ ({len(diff)} lines)")
            if diff is None:
                notes.append("no plans to compare")
            if not bad:
                row["verdict"] = decide(fired, verdict, screen)
                if not fired and not screen:
                    notes.append(f"timing {verdict}")
            high = sum(1 for r in timed if float(r["load"] or 0) > HIGH_LOAD)
            if high:
                notes.append(f"{high} runs started at load over {HIGH_LOAD}")
        if any(int(r["foreign"]) for r in mine):
            bad.append("a run started next to a foreign JVM")
        if bad:
            row["verdict"] = "FAILED"
        # Not evidence that the rows, or their order, match
        unsure = [s for s in statuses if s != "match"]
        if unsure and not bad:
            notes.append(f"contents not a plain match: {' '.join(unsure)}")
        if set(statuses) == {"empty"} and not bad:
            row["verdict"] = "FAILED"
            bad.append("every result is empty")
        row["notes"] = "; ".join(dict.fromkeys(bad + notes))
        rows.append(row)
    return rows, runs


def write_tsv(path, columns, rows):
    path.write_text("".join("\t".join(str(r.get(c, "")).replace("\t", " ") for c in columns) + "\n"
                            for r in [dict(zip(columns, columns))] + rows))


def verdict(out):
    """Write runs.tsv and verdict.tsv of a result folder and print the verdicts. Returns the exit code"""
    screen = (out / "screen").exists()
    rows, runs = [], []
    for cell in read_cells(out / "cells.txt", screen):
        r, x = cell_result(cell, out / "cells" / cell.id, screen)
        rows += r
        runs += x
    head = ["cell", "host", "heap"]
    write_tsv(out / "runs.tsv", head + [k for k in (runs[0] if runs else {}) if k not in head], runs)
    write_tsv(out / "verdict.tsv", list(rows[0]), rows)
    for r in rows:
        print(f"{r['query']:5} {r['heap']:5} {r['cell'].rsplit('-', 1)[0]}")
        print(f"  => {r['verdict']}: on/off {r['ratio']} ({r['on_ms']} / {r['off_ms']} ms), A/A gap {r['gap']}, "
              f"per JVM {r['per_jvm']}, CPU {r['cpu_ratio']}, contents {r['contents'] or 'none'}, "
              f"{r['compared']} runs compared")
        for k in ("counters", "notes"):
            if r[k]:
                print(f"     {k}: {r[k]}")
        if screen:
            diff = plan_diff(out / "cells" / r["cell"] / "jvm-0", r["query"]) or []
            print("\n".join(f"     {l}" for l in diff[:40]))
    # A cell that nothing was read from isn't a pass
    if any(r["verdict"] in ("FAILED", NO_PLANS) for r in rows):
        return 2
    return 1 if any(r["verdict"] == "slower" for r in rows) else 0


def self_test():
    """The rule on made-up runs, so that a change of `judge` can't turn every cell into one verdict"""
    def runs(jvms):
        # Per JVM the wall time of each arm, with a spread far below the differences between arms
        return [{"arm": a, "jvm": str(j), "wall_ms": str(m + d)}
                for j, ms in enumerate(jvms) for a, m in zip(ARMS, ms) for d in (-1, 0, 1)]

    cases = [
        ("faster", [(1000, 1010, 890, 880), (1005, 1000, 885, 890)]),
        ("slower", [(1000, 1010, 1120, 1130), (1005, 1000, 1110, 1120)]),
        ("not distinguishable", [(1000, 1010, 1005, 1000), (1005, 1000, 1003, 1010)]),
        ("not distinguishable", [(1000, 1001, 960, 961), (1000, 1001, 960, 961)]),  # 4%
        ("unclear: rerun with jvms=4", [(1000, 1300, 1000, 1050), (1000, 1300, 1000, 1050)]),  # within the gap
        ("unclear: rerun with jvms=4", [(1000, 1010, 880, 890), (1000, 1010, 1100, 1110)]),  # JVMs disagree
        ("not distinguishable", [(1000, 1010, 880, 890), (1000, 1010, 1100, 1110)] * 2),  # still, with 4
        ("unclear: rerun with jvms=4", [(1000, 1010, 800, 810)]),  # one JVM
    ]
    for want, jvms in cases:
        got = judge(runs(jvms), len(jvms))[0]
        if got != want:
            sys.exit(f"rule self-test failed: {jvms} gave {got}, not {want}")
    ran = [{"arm": "on", "counters": "A.x=1"}]
    for want, args in [
        ("time it", ("", ran, {"A.x": (0, 1)}, None)),  # a counter is enough without plans
        ("time it", ("", ran, {}, ["-a", "+b"])),
        ("skip: path never ran", ("", ran, {}, [])),  # the same plans
        (NO_PLANS, ("", ran, {}, None)),  # EXPLAIN failed: not the same plans
        ("time it", ("A.x", ran, {}, None)),
        ("skip: path never ran", ("A.y", ran, {}, None)),
    ]:
        got = decide(path_ran(*args), "not distinguishable", screen=True)
        if got != want:
            sys.exit(f"path self-test failed: {args} gave {got}, not {want}")
    for want, fired, timing in [
        (NO_PLANS, None, "not distinguishable"), (NO_PLANS, None, "faster"), ("slower", None, "slower"),
        ("path never ran", False, "faster"), ("slower", False, "slower"), ("faster", True, "faster"),
    ]:
        got = decide(fired, timing, screen=False)
        if got != want:
            sys.exit(f"verdict self-test failed: {fired}, {timing} gave {got}, not {want}")
    moved = moved_counters([{"arm": a, "counters": c} for a, c in
                            zip(ARMS, ("A.x=10 A.same=1", "A.x=9 A.same=2", "A.x=7 A.same=2", "A.x=8 A.new=1 A.same=1"))])
    if list(moved) != ["A.x"]:
        sys.exit(f"counter self-test failed: {moved}")


# ---- kit (on the build machine) ----

def sha_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def git(*args):
    return subprocess.run(["git", *args], cwd=REPO, check=True, capture_output=True, text=True).stdout.strip()


def class_path(exported):
    """The jars of an exported sbt class path, which names sbt's folders by variables"""
    caches = [Path.home() / "Library/Caches/Coursier/v1", Path.home() / ".cache/coursier/v1"]
    roots = {"${OUT}": REPO / "target" / "out", "${SBT_BOOT}": Path.home() / ".sbt" / "boot",
             "${CSR_CACHE}": Path(os.environ.get("COURSIER_CACHE") or next((c for c in caches if c.exists()), caches[1]))}
    jars = []
    for entry in exported.removeprefix("List(").removesuffix(")").split(", "):
        path, _, digest = entry.partition(">sha256-")
        var = path.split("/")[0]
        jar = roots[var] / path[len(var) + 1:] if var in roots else Path(path)
        if not jar.is_file() or (digest and sha_file(jar) != digest.split("/")[0]):
            sys.exit(f"{jar} is missing, or not what sbt built")
        jars.append(jar)
    if len({j.name for j in jars}) != len(jars):
        sys.exit("two jars with the same name")
    return jars


def build(_):
    """Pack the jars, the specs and this script of a clean commit into target/bench-kit/<commit>"""
    if git("status", "--porcelain", "--untracked-files=normal"):
        sys.exit("commit first: a kit is named after its commit")
    commit = git("rev-parse", "--short=12", "HEAD")
    kit = REPO / "target" / "bench-kit" / commit
    shutil.rmtree(kit, ignore_errors=True)
    (kit / "jars").mkdir(parents=True)
    sbt = subprocess.run(["./sbt", "-batch", "export bench/Compile/fullClasspathAsJars"], cwd=REPO,
                         capture_output=True, text=True, stdin=subprocess.DEVNULL)
    paths = [l for l in sbt.stdout.splitlines() if "wvlet-bench_3" in l]
    if sbt.returncode != 0 or len(paths) != 1:
        sys.exit(f"sbt failed:\n{sbt.stdout[-3000:]}{sbt.stderr[-1000:]}")
    for j in class_path(paths[0]):
        shutil.copy(j, kit / "jars")
    for suite in ("tpch", "tpcds"):
        shutil.copytree(REPO / "spec" / suite, kit / "spec" / suite, ignore=shutil.ignore_patterns("*.parquet", "data"))
    shutil.copy(__file__, kit / "run.py")
    (kit / "COMMIT").write_text(commit + "\n")
    (kit / "SHA256SUMS").write_text("".join(f"{sha_file(p)}  {p.relative_to(kit)}\n"
                                            for p in sorted(kit.rglob("*")) if p.is_file()))
    print(f"{kit}\n{len(list((kit / 'jars').iterdir()))} jars, kit {kit_hash(kit)}")


def kit_hash(kit):
    """The hash of a kit, after checking every file against it. A file that isn't listed is an error"""
    sums = kit / "SHA256SUMS"
    listed = dict(reversed(l.split("  ", 1)) for l in sums.read_text().splitlines())
    found = {str(p.relative_to(kit)) for p in kit.rglob("*") if p.is_file() and "__pycache__" not in p.parts}
    if found - {"SHA256SUMS"} != set(listed):
        sys.exit(f"{kit}: files differ from SHA256SUMS: {sorted(found ^ set(listed))[:5]}")
    for name, want in listed.items():
        if sha_file(kit / name) != want:
            sys.exit(f"{kit}: {name} differs from SHA256SUMS")
    return sha_file(sums)[:16]


# ---- one JVM on a host ----

def foreign_jvms(own=()):
    found = []
    for p in Path("/proc").iterdir():
        try:
            if p.name.isdigit() and int(p.name) not in own and (p / "comm").read_text().strip() == "java":
                found.append(p.name)
        except OSError:
            pass
    return found


def setup_of(host):
    """What else a host's numbers depend on, so that JVMs before and after a change don't mix"""
    return hashlib.sha256(json.dumps([host["java"], host["root"], host.get("data")]).encode()).hexdigest()[:16]


def agent(a):
    """Take the host's lock, say READY, read one job from stdin, and run it. Ends with its driver, also while it
    waits for the lock: stdin closes, or the driver's heartbeat (an empty line) stops coming"""
    kit, jdk = Path(a.kit), json.loads(a.host)
    lines, children = queue.Queue(), []

    def follow_driver():
        pending = b""
        while select.select([0], [], [], SILENCE)[0]:
            data = os.read(0, 4096)
            if not data:
                break
            *done, pending = (pending + data).split(b"\n")
            for l in done:
                if l.strip():
                    lines.put(l.decode())
        for p in children:
            p.kill()
            p.wait()
        # Nothing was recorded, so the job runs again; the lock goes with this process
        os._exit(1)

    threading.Thread(target=follow_driver, daemon=True).start()
    lock = os.open(jdk["lock"], os.O_RDWR | os.O_CREAT, 0o666)
    fcntl.flock(lock, fcntl.LOCK_EX)
    others = foreign_jvms()
    if others:
        print(f"FOREIGN {' '.join(others)}", flush=True)
        os._exit(BUSY)
    # Not before the lock: another agent may be measuring on this host
    digest = kit_hash(kit)
    print(f"READY {digest}", flush=True)
    job = json.loads(lines.get())
    cell = Cell(job["line"], job["screen"])
    jdir = Path(job["out"]) / "cells" / cell.id / f"jvm-{job['jvm']}"
    shutil.rmtree(jdir, ignore_errors=True)
    jdir.mkdir(parents=True)
    root = Path(jdk["root"])
    data = root / jdk.get("data", {}).get(f"{cell.suite}-sf{cell.sf}", f"{cell.suite}-sf{cell.sf}")
    (root / "spill-tmp").mkdir(exist_ok=True)
    cp = ":".join(str(j) for j in sorted((kit / "jars").glob("*.jar")))

    def die_with_parent():
        ctypes.CDLL(None).prctl(1, signal.SIGKILL)

    def java(mode, flags, timeout):
        env = {k: v for k, v in os.environ.items() if not k.startswith(("WVLET_", "JAVA_TOOL", "JDK_JAVA", "_JAVA_OPTIONS"))}
        seen, t0 = set(), time.time()
        with open(jdir / f"{mode}.log", "w") as log:
            p = subprocess.Popen([jdk["java"], *flags, "-Dwvlet.sbt.testing=true", f"-XX:ErrorFile={jdir}/hs_err.log", f"-Djava.io.tmpdir={root}/spill-tmp",
                                  "--enable-native-access=ALL-UNNAMED", "-cp", cp, MAIN, f"mode={mode}", *cell.args(),
                                  f"jvm={job['jvm']}", f"data={data}", f"out={jdir}", f"refs={root}/cell-refs"],
                                 cwd=kit, env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                                 preexec_fn=die_with_parent)

            children[:] = [p]
            while p.poll() is None:
                seen.update(foreign_jvms((p.pid,)))
                if time.time() - t0 > timeout:
                    p.kill()
                time.sleep(1)
        rc = p.returncode
        if rc == 0 and "CELL-DONE" not in (jdir / f"{mode}.log").read_text():
            rc = -1
        return rc, sorted(seen)

    start = time.time()
    flags = [] if cell.heap == "default" else [f"-Xmx{cell.heap}"]
    if cell.opts["spill"]:
        flags.append(f"-Dwvlet.engine.spillThreshold={cell.opts['spill']}")
    rc, seen = java("time", flags, int(cell.opts["timeout"]))
    # Its own JVM, without the cell's heap limit. A foreign JVM can't change its outcome
    check_rc = java("check", [], 3600)[0] if rc == 0 else -1
    if check_rc == 0 and all(c["ok"] == "true" for c in read_tsv(jdir / "contents.tsv")):
        shutil.rmtree(jdir / "dumps")
    write_json(jdir / "status.json", {"rc": rc, "check_rc": check_rc, "foreign": " ".join(seen), "kit": digest,
                                      "host": jdk["name"], "setup": setup_of(jdk), "line": job["line"],
                                      "seconds": time.time() - start})
    print("DONE", flush=True)
    # The thread still reads stdin
    os._exit(0)


# ---- the two-host driver (on the first host, so that it survives the build machine's connection) ----

def hang_up(p, writing):
    with writing:
        try:
            p.stdin.close()
        except OSError:
            pass
    p.wait()


class Driver:
    def __init__(self, a):
        self.kit, self.out, self.screen = Path(a.kit), Path(a.out), a.screen
        self.hosts = json.loads(a.hosts)
        self.budget = a.lock_minutes * 60
        self.digest = kit_hash(self.kit)
        self.cells = read_cells(self.out / "cells.txt", self.screen)
        self.lines = {Cell(l.strip(), self.screen).id: l.strip()
                      for l in (x.split("#")[0] for x in (self.out / "cells.txt").read_text().splitlines()) if l.strip()}
        self.mutex = threading.Lock()
        self.running = set()
        self.retries = {}
        self.spent = 0.0
        self.failed = False

    def log(self, msg):
        with self.mutex:
            print(f"{time.strftime('%H:%M:%S')} {msg}", flush=True)

    def cdir(self, cell):
        return self.out / "cells" / cell.id

    def jobs(self, cell):
        return [j for j in range(cell.jvms) if not (self.cdir(cell) / f"jvm-{j}" / "status.json").exists()]

    def take(self, host, claim):
        """The next job of this host: its own cells first, then a cell that no host has started"""
        with self.mutex:
            if self.spent > self.budget:
                return None
            pins = {c.id: read_json(self.cdir(c) / "host.json") for c in self.cells}
            order = [c for c in self.cells if pins[c.id] == host["name"]] + [c for c in self.cells if pins[c.id] is None]
            for c in order:
                jobs = [j for j in self.jobs(c) if (c.id, j) not in self.running]
                if jobs:
                    if claim:
                        self.cdir(c).mkdir(parents=True, exist_ok=True)
                        write_json(self.cdir(c) / "host.json", host["name"])
                        self.running.add((c.id, jobs[0]))
                    return c, jobs[0]
        return None

    def remote(self, host, args, **kw):
        if not host.get("ssh"):
            return subprocess.Popen(args, **kw)
        return subprocess.Popen(["ssh", "-o", "ServerAliveInterval=30", host["ssh"], shlex.join(args)], **kw)

    def pull(self, host):
        if host.get("ssh"):
            for i in range(5):
                r = subprocess.run(["rsync", "-a", "--exclude", "dumps", "--exclude", "host.json",
                                    f"{host['ssh']}:{self.out}/cells/", f"{self.out}/cells/"])
                if r.returncode == 0:
                    return
                time.sleep(30)
            raise OSError(f"{host['name']}: can't fetch its results")

    def prepare(self, host):
        if host.get("ssh"):
            subprocess.run(["ssh", host["ssh"], shlex.join(["mkdir", "-p", str(self.kit), f"{self.out}/cells"])], check=True)
            subprocess.run(["rsync", "-a", "--delete", f"{self.kit}/", f"{host['ssh']}:{self.kit}/"], check=True)
            self.pull(host)
        # JVMs of another build must not join a cell
        for c in self.cells:
            for s in self.cdir(c).glob("jvm-*/status.json"):
                status = read_json(s)
                if status["kit"] != self.digest:
                    sys.exit(f"{s.parent} ran with another kit: use a new name")
                # Left by a driver that gave up, or died before setting it aside
                if status["foreign"] and status["host"] == host["name"]:
                    self.set_aside(host, s.parent)

    def set_aside(self, host, jdir):
        """Moved on both hosts, not deleted. Decided without looking at the times"""
        move = ["mv", str(jdir), f"{jdir.parent}/set-aside-{jdir.name}-{int(time.time())}"]
        for h in {None, host.get("ssh") or None}:
            self.remote({"ssh": h}, move, stderr=subprocess.DEVNULL).wait()

    def worker(self, host):
        try:
            self.work(host)
        except Exception as e:
            self.failed = True
            self.log(f"{host['name']}: stopped: {e!r}")

    def work(self, host):
        silent, foreign = 0, 0
        while self.take(host, claim=False):
            err = open(self.out / f"agent-{host['name']}.log", "a")
            p = self.remote(host, ["python3", "-B", f"{self.kit}/run.py", "agent",
                                   "--kit", str(self.kit), "--host", json.dumps(host)],
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=err, text=True)
            self.log(f"{host['name']}: waiting for the lock")
            writing = threading.Lock()

            answered = threading.Event()

            def heartbeat(p=p, writing=writing, answered=answered):
                while p.poll() is None:
                    time.sleep(HEARTBEAT)
                    idle = not answered.is_set() and not self.take(host, claim=False)
                    try:
                        with writing:
                            if idle:
                                # The other host took the last job: leave the lock's queue
                                p.stdin.close()
                                return
                            p.stdin.write("\n")
                            p.stdin.flush()
                    except (OSError, ValueError):
                        return

            threading.Thread(target=heartbeat, daemon=True).start()
            first = p.stdout.readline().split()
            answered.set()
            if first[:1] == ["READY"] and first[1] != self.digest:
                self.log(f"{host['name']}: kit {first[1]} is not {self.digest}")
                hang_up(p, writing)
                raise RuntimeError("another kit")
            job = self.take(host, claim=True) if first[:1] == ["READY"] else None
            if job is None:
                hang_up(p, writing)
                if first[:1] == ["READY"] or not self.take(host, claim=False):
                    continue
                silent = 0 if first else silent + 1
                foreign += first[:1] == ["FOREIGN"]
                if silent >= 5 or foreign >= 240:
                    raise RuntimeError("the agent doesn't answer (agent log)" if silent >= 5 else "foreign JVMs for hours")
                self.log(f"{host['name']}: {' '.join(first) or 'no answer'}, trying again in a minute")
                time.sleep(60)
                continue
            cell, jvm = job
            self.log(f"{host['name']}: {cell.id} jvm {jvm} started")
            t0 = time.time()
            try:
                with writing:
                    p.stdin.write(json.dumps({"line": self.lines[cell.id], "screen": self.screen, "out": str(self.out),
                                              "jvm": jvm}) + "\n")
                    p.stdin.flush()
                p.stdout.read()
            except (OSError, ValueError) as e:  # ValueError: the heartbeat closed the pipe just before
                self.log(f"{host['name']}: {e}")
            hang_up(p, writing)
            self.pull(host)
            jdir = self.cdir(cell) / f"jvm-{jvm}"
            status = read_json(jdir / "status.json")
            with self.mutex:
                self.spent += time.time() - t0
                tries = self.retries[(cell.id, jvm)] = self.retries.get((cell.id, jvm), 0) + 1
            self.log(f"{host['name']}: {cell.id} jvm {jvm} {status or 'left no status'}, "
                     f"{time.time() - t0:.0f} s, lock total {self.spent / 60:.0f} min")
            again = status is None or status["foreign"]
            if again and tries > FOREIGN_RETRIES:
                self.log(f"{host['name']}: giving up on {cell.id} jvm {jvm}")
                if status is None:
                    # Stays in `running`, so that no one takes it; the verdict reports it as missing
                    continue
            elif again:
                self.set_aside(host, jdir)
            with self.mutex:
                self.running.discard((cell.id, jvm))

    def run(self):
        self_test()
        threads = []
        # Every host before any thread: nothing may run on when this fails
        for h in self.hosts:
            self.prepare(h)
        # Every JVM of this name so far, set aside or not: a resume doesn't get a new budget. A JVM killed with its
        # driver has no status and is not counted
        done = [read_json(p) for p in (self.out / "cells").glob("*/*jvm*/status.json")]
        self.spent = sum(d["seconds"] for d in done if d)
        if self.spent:
            self.log(f"lock used by earlier runs of this name: {self.spent / 60:.1f} min")
        for i, h in enumerate(self.hosts):
            t = threading.Thread(target=self.worker, args=(h,))
            threads.append(t)
            t.start()
            # The first host gets the first cell unless it is busy
            if i + 1 < len(self.hosts):
                t.join(20)
        for t in threads:
            t.join()
        if self.spent > self.budget:
            print(f"STOPPED: over {self.budget / 60:.0f} minutes of bench lock")
        rc = verdict(self.out)
        return 3 if self.failed and rc == 2 else rc


def drive(a):
    out = Path(a.out)
    with open(out / "drive.lock", "w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            sys.exit(f"another driver runs {out}")
        rc = 3
        try:
            rc = Driver(a).run()
        finally:
            print(f"DRIVE-EXIT {rc}", flush=True)
    sys.exit(rc)


# ---- on the build machine ----

def hosts_file():
    """{"gateway": <ssh name of the first host>, "hosts": [{name, ssh, root, java, lock, data}, ...]}"""
    if not HOSTS.exists():
        sys.exit(f"{HOSTS} is missing: see design/testing.md")
    return json.loads(HOSTS.read_text())


def ssh(conf, args, **kw):
    return subprocess.run(["ssh", conf["gateway"], shlex.join(args)], text=True, **kw)


def submit(a):
    self_test()
    conf = hosts_file()
    hosts = [h for h in conf["hosts"] if not a.hosts or h["name"] in a.hosts.split(",")]
    # The driver runs on the first host, and every cell may run on any of those listed
    unknown = set(a.hosts.split(",") if a.hosts else []) - {h["name"] for h in hosts}
    if unknown or not hosts:
        sys.exit(f"no such host: {', '.join(sorted(unknown))}")
    cells = Path(a.cells)
    read_cells(cells, a.screen)
    kit = Path(a.kit).resolve()
    digest = kit_hash(kit)
    root = conf["hosts"][0]["root"]
    rkit, out = f"{root}/bench-kit/{kit.name}-{digest}", f"{root}/results/cells/{a.name}"
    ssh(conf, ["mkdir", "-p", rkit, out], check=True)
    if ssh(conf, ["flock", "-n", f"{out}/drive.lock", "true"]).returncode != 0:
        sys.exit(f"{out}: a driver is running")
    subprocess.run(["rsync", "-a", "--delete", f"{kit}/", f"{conf['gateway']}:{rkit}/"], check=True)
    subprocess.run(["rsync", "-a", str(cells), f"{conf['gateway']}:{out}/cells.txt"], check=True)
    ssh(conf, ["touch", f"{out}/screen"] if a.screen else ["rm", "-f", f"{out}/screen"], check=True)
    args = ["python3", "-B", f"{rkit}/run.py", "drive", "--kit", rkit, "--out", out, "--hosts", json.dumps(hosts),
            "--lock-minutes", str(a.lock_minutes)] + (["--screen"] if a.screen else [])
    ssh(conf, ["bash", "-c", f": > {shlex.quote(out)}/drive.log; "
               f"setsid nohup {shlex.join(args)} >> {shlex.quote(out)}/drive.log 2>&1 < /dev/null &"],
        check=True)
    print(f"started {a.name}: bench/run.py wait {a.name}")


def wait(a):
    """Follow a driver to its end, fetch the results, and exit with its code"""
    conf = hosts_file()
    out = f"{conf['hosts'][0]['root']}/results/cells/{a.name}"
    dest = REPO / "target" / "bench-cells" / a.name
    dest.mkdir(parents=True, exist_ok=True)
    (dest / "screen").unlink(missing_ok=True)
    idle = 0
    while True:
        # 0: no driver holds the lock, 1: one does, 255: no connection
        free = ssh(conf, ["flock", "-n", f"{out}/drive.lock", "true"]).returncode
        r = ssh(conf, ["cat", f"{out}/drive.log"], capture_output=True)
        done = re.search(r"DRIVE-EXIT (\d+)", r.stdout)
        if r.returncode == 0 and (done or a.once):
            subprocess.run(["rsync", "-a", "--exclude", "dumps", "--exclude", "set-aside-*",
                            f"{conf['gateway']}:{out}/", f"{dest}/"], check=True)
            print(r.stdout)
            print(f"results: {dest}")
            sys.exit(int(done.group(1)) if done else 0)
        idle = idle + 1 if free == 0 or r.returncode not in (0, 255) else 0
        if idle >= 3:
            print(r.stdout)
            sys.exit("the driver is gone without an exit code: submit again to resume")
        time.sleep(20)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("build", help=build.__doc__).set_defaults(f=build)
    s = sub.add_parser("submit", help="start, or resume, the cells of a file on the bench hosts")
    s.add_argument("name")
    s.add_argument("cells")
    s.add_argument("--kit", required=True)
    s.add_argument("--screen", action="store_true", help="one run per arm: which cells are worth timing")
    s.add_argument("--hosts", help="names of the hosts to use (default: all)")
    s.add_argument("--lock-minutes", type=float, default=60, help="stop starting JVMs after this much bench lock, all submits of the name together")
    s.set_defaults(f=submit)
    w = sub.add_parser("wait", help=wait.__doc__)
    w.add_argument("name")
    w.add_argument("--once", action="store_true", help="fetch what there is")
    w.set_defaults(f=wait)
    v = sub.add_parser("verdict", help="recompute the verdicts of a fetched result folder")
    v.add_argument("out", type=Path)
    v.set_defaults(f=lambda a: sys.exit(verdict(a.out)))
    sub.add_parser("selftest", help=self_test.__doc__).set_defaults(f=lambda a: self_test() or print("ok"))
    g = sub.add_parser("agent")
    g.add_argument("--kit", required=True)
    g.add_argument("--host", required=True)
    g.set_defaults(f=agent)
    d = sub.add_parser("drive")
    for n in ("--kit", "--out", "--hosts"):
        d.add_argument(n, required=True)
    d.add_argument("--lock-minutes", type=float, default=60)
    d.add_argument("--screen", action="store_true")
    d.set_defaults(f=drive)
    a = ap.parse_args()
    a.f(a)


if __name__ == "__main__":
    main()
