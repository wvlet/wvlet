#!/usr/bin/env python3
"""Put known bugs and mutants back one at a time, and report which tests notice. See README.md."""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import time
import xml.etree.ElementTree as ET
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
HERE = REPO / "replay"
WORK = REPO / "target" / "replay"
TREE = WORK / "worktree"
RESULTS = WORK / "results"
GATES = {"lang": "wvlet-lang", "engine": "wvlet-engine", "runner": "wvlet-runner"}
KINDS = ("bugs", "mutants", "open")


def git(*args, cwd=TREE, check=True):
    return subprocess.run(["git", *args], cwd=cwd, check=check, capture_output=True, text=True)


def sbt(args, log, timeout):
    """Run one sbt batch; returns its exit code, or None when it timed out"""
    env = dict(os.environ)
    # The cores and heap of a CI runner, so that a busy machine stays usable
    env["JAVA_TOOL_OPTIONS"] = "-XX:ActiveProcessorCount=4"
    env["JVM_OPTS"] = "-Xmx4g"
    with open(log, "a") as out:
        out.write(f"$ sbt {args}\n")
        out.flush()
        p = subprocess.Popen(
            ["./sbt", "-batch", *args],
            cwd=TREE, env=env, stdin=subprocess.DEVNULL, stdout=out, stderr=out,
            start_new_session=True,
        )
        try:
            return p.wait(timeout)
        except subprocess.TimeoutExpired:
            os.killpg(p.pid, 9)
            p.wait()
            return None


def prepare(base):
    # The scratch worktree under target/ must hold one commit and no leftover edits
    if not TREE.exists():
        WORK.mkdir(parents=True, exist_ok=True)
        git("worktree", "prune", cwd=REPO)
        git("worktree", "add", "--detach", str(TREE), base, cwd=REPO)
    reset()
    git("checkout", "-q", "--detach", base)


def reset():
    git("checkout", "-q", "--", ".")
    git("clean", "-fdq", "-e", "target")


def patches():
    return {f"{p.parent.name}/{p.stem}": p for k in KINDS for p in sorted((HERE / k).glob("*.patch"))}


def gates_of(patch):
    """The gates that a patched file can change: wvlet-engine's tests don't see wvlet-runner, and
    wvlet-lang's see only wvlet-lang"""
    files = [l[6:] for l in patch.read_text().splitlines() if l.startswith("+++ b/")]
    # A patch whose paths can't be read runs every gate
    if files and all(f.startswith("wvlet-engine/") for f in files):
        return ["engine", "runner"]
    return ["lang", "engine", "runner"]


def reports(gate):
    return (TREE / "target" / "out" / "jvm").glob(f"*/{GATES[gate]}/test-reports")


def collect(gate):
    """{class: {test: ok}} of the XML reports of one gate"""
    seen = {}
    for d in reports(gate):
        for f in d.glob("*.xml"):
            try:
                root = ET.parse(f).getroot()
            except ET.ParseError:
                continue
            for t in root.iter("testcase"):
                tests = seen.setdefault(t.get("classname"), {})
                ok = t.find("failure") is None and t.find("error") is None
                tests[t.get("name")] = tests.get(t.get("name"), True) and ok
    return seen


def errored(text):
    """{class: {test: ok}} of the classes with an erroring test (`x`), read from the log: sbt writes
    no report for them and ends the run"""
    seen, current = {}, None
    for line in text.splitlines():
        line = re.sub(r"\x1b\[[0-9;]*m", "", line)
        m = re.match(r"\[(?:info|error)\] (wvlet\.[\w.$]+):$", line)
        t = re.match(r"\[(?:info|error)\]   ([-+x]) (.*)", line)
        if m:
            current = m.group(1)
        elif t and current:
            mark, name = t.groups()
            name = re.sub(r" \([\d.]+m?s\)$", "", name) if mark == "+" else name.split(": ")[0]
            seen.setdefault(current, {})[name] = mark
    return {
        c: {n: k == "+" for n, k in ts.items()} for c, ts in seen.items() if "x" in ts.values()
    }


def run_gate(gate, log, timeout, only=None):
    for d in reports(gate):
        shutil.rmtree(d)
    start = log.stat().st_size if log.exists() else 0
    code = sbt([f"{gate}JVM/testOnly {' '.join(only or ['*'])}"], log, timeout)
    with open(log, errors="replace") as f:
        f.seek(start)
        logged = errored(f.read())
    return code, {**logged, **collect(gate)}


def baseline(sha, gate, timeout):
    """The classes and tests of the unpatched commit, run once per commit"""
    f = WORK / f"baseline-{sha[:9]}-{gate}.json"
    if f.exists():
        return json.loads(f.read_text())
    reset()
    code, seen = run_gate(gate, WORK / f"baseline-{gate}.log", timeout)
    if not seen:
        sys.exit(f"{gate}: no test ran on the unpatched commit; see {WORK}/baseline-{gate}.log")
    f.write_text(json.dumps(seen, indent=1))
    bad = [f"{c}: {t}" for c, ts in seen.items() for t, ok in ts.items() if not ok]
    if bad:
        print(f"{gate}: failing without a patch, so not counted below: {bad}")
    return seen


def failing(seen, base):
    return sorted(
        (c, t) for c, ts in seen.items() for t, ok in ts.items()
        if not ok and base.get(c, {}).get(t, True)
    )


def run_all(gate, log, timeout, classes):
    """Run every given class. A class that errors ends the others of its run, so the rest run again;
    a class that still has no result is left out of the returned map, never taken as passed"""
    code, seen, left = 0, {}, classes
    while left and code is not None:
        code, ran = run_gate(gate, log, timeout, left)
        seen.update(ran)
        rest = [c for c in left if c not in ran]
        if rest == left:
            break
        left = rest
    return code, seen


def check_gate(gate, log, base, timeout):
    """One gate on the patched tree: failing tests, the classes that gave no report, and whether
    it timed out"""
    code, seen = run_all(gate, log, timeout, sorted(base))
    missing = sorted(set(base) - set(seen))
    fails = failing(seen, base)
    # Few failures of a class may be flaky tests: they count only when they fail again
    few = sorted({c for c, _ in fails if sum(f[0] == c for f in fails) <= 3})
    for c in few:
        _, again = run_gate(gate, log, timeout, [c])
        repeated = set(failing(again, base))
        # A class without a result the second time is kept
        dropped = [f for f in fails if f[0] == c and c in again and f not in repeated]
        if dropped:
            print(f"    failed once and passed again, not counted: {dropped}")
        fails = [f for f in fails if f not in dropped]
    return fails, missing, code is None


def without_own_specs(name, patch, gate, fails, log, base, timeout):
    """The failures that stay when the specs the bug's fix added are removed. Suites that read a whole
    spec folder fail on them too, so a test name alone doesn't tell. None when they can't be removed"""
    specs = HERE / "own-specs" / f"{patch.stem}.patch"
    if not name.startswith("bugs/") or not specs.exists() or not fails:
        return fails
    if git("apply", "--check", str(specs), check=False).returncode != 0:
        return None
    git("apply", str(specs))
    classes = sorted({c for c, _ in fails})
    _, seen = run_all(gate, log, timeout, classes)
    kept = [f for f in fails if f in failing(seen, base) or f[0] not in seen]
    if kept:
        # The tests that fail without the bug too fail for the missing specs
        git("apply", "-R", str(patch))
        _, clean = run_all(gate, log, timeout, sorted({c for c, _ in kept}))
        kept = [f for f in kept if f not in failing(clean, base)]
        git("apply", str(patch))
    git("apply", "-R", str(specs))
    return kept


def is_own(test, own):
    """Whether `class: test` matches one of the bug's own tests (a prefix, with an optional class)"""
    return any(re.search(o, test) for o in own)


def replay(name, patch, catalog, sha, args):
    log = WORK / "logs" / (name.replace("/", "-") + ".log")
    log.parent.mkdir(parents=True, exist_ok=True)
    log.write_text("")
    r = {"id": name, "base": sha, "gates": {}, "detected_by": [], "own": [], "missing": []}
    reset()
    a = git("apply", "--check", str(patch), check=False)
    if a.returncode != 0:
        r["verdict"] = "doesn't apply"
        return r
    git("apply", str(patch))
    entry = catalog.get(name, {})
    gates = args.gates.split(",") if args.gates else entry.get("gates") or gates_of(patch)
    # Main and test code must both build: an unbuildable mutant isn't a kill
    code = sbt([f"{g}JVM/Test/compile" for g in gates], log, args.timeout)
    if code != 0:
        r["verdict"] = "doesn't build" if code is not None else "timed out"
        return r
    if name.startswith("open/"):
        for g in gates:
            code, seen = run_gate(g, log, args.timeout, entry["tests"])
            ran = {c for c in seen if any(c.endswith(t.strip("*")) for t in entry["tests"])}
            fails = failing({c: seen[c] for c in ran}, {})
            r["own"] += [f"{c}: {t}" for c, t in fails]
            if not ran:
                r["missing"] += entry["tests"]
        r["verdict"] = (
            "reproduces" if r["own"] else "incomplete" if r["missing"] else "no longer reproduces"
        )
        return r
    timed_out = False
    for g in gates:
        base_of_gate = baseline_of(sha, g, args, patch)
        fails, missing, slow = check_gate(g, log, base_of_gate, args.timeout)
        mine = [f for f in fails if is_own(": ".join(f), entry.get("own", []))]
        rest = [f for f in fails if f not in mine]
        kept = without_own_specs(name, patch, g, rest, log, base_of_gate, args.timeout)
        if kept is None:
            r["verdict"] = "own specs don't apply"
            return r
        own = [f"{c}: {t}" for c, t in fails if (c, t) not in kept]
        other = [f"{c}: {t}" for c, t in kept]
        r["gates"][g] = {"detected": len(other), "own": len(own), "missing": missing, "timed_out": slow}
        r["detected_by"] += other
        r["own"] += own
        r["missing"] += missing
        timed_out |= slow
        if args.first and other:
            break
    if r["detected_by"]:
        r["verdict"] = "detected"
    elif timed_out:
        r["verdict"] = "timed out"
    elif r["missing"]:
        r["verdict"] = "incomplete"
    elif r["own"]:
        r["verdict"] = "own tests only"
    else:
        r["verdict"] = "not detected"
    return r


def baseline_of(sha, gate, args, patch):
    f = WORK / f"baseline-{sha[:9]}-{gate}.json"
    if f.exists():
        return json.loads(f.read_text())
    seen = baseline(sha, gate, args.timeout)
    git("apply", str(patch))
    return seen


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("ids", nargs="*", help="e.g. bugs/2408-nanos-row-groups; or bugs, mutants, open")
    ap.add_argument("--list", action="store_true", help="list the patches")
    ap.add_argument("--base", default="HEAD", help="the commit to patch (default: HEAD)")
    ap.add_argument("--gates", help="comma-separated: lang,engine,runner (default: by patched files)")
    ap.add_argument("--first", action="store_true", help="stop at the first gate that detects it")
    ap.add_argument("--skip-done", action="store_true", help="keep results of the same commit")
    ap.add_argument("--timeout", type=int, default=2400, help="seconds per sbt run")
    ap.add_argument("--clean", action="store_true", help="remove the scratch worktree and exit")
    args = ap.parse_args()
    if args.clean:
        git("worktree", "remove", "--force", str(TREE), cwd=REPO, check=False)
        return
    known = patches()
    if args.list:
        print("\n".join(known))
        return
    chosen = [n for n in known if not args.ids or n in args.ids or n.split("/")[0] in args.ids]
    unknown = [i for i in args.ids if i not in known and i not in KINDS]
    if unknown:
        sys.exit(f"Unknown: {unknown}. See --list")
    catalog = json.loads((HERE / "catalog.json").read_text())
    sha = git("rev-parse", args.base, cwd=REPO).stdout.strip()
    prepare(sha)
    RESULTS.mkdir(parents=True, exist_ok=True)
    for name in chosen:
        out = RESULTS / (name.replace("/", "-") + ".json")
        if args.skip_done and out.exists() and json.loads(out.read_text())["base"] == sha:
            continue
        start = time.time()
        r = replay(name, known[name], catalog, sha, args)
        r["seconds"] = round(time.time() - start)
        out.write_text(json.dumps(r, indent=1))
        print(f"{name}: {r['verdict']} ({r['seconds']}s)", flush=True)
        for t in r["detected_by"][:5]:
            print(f"    {t}")
        if len(r["detected_by"]) > 5:
            print(f"    ... {len(r['detected_by']) - 5} more")
    reset()


if __name__ == "__main__":
    main()
