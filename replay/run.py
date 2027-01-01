#!/usr/bin/env python3
"""Put known bugs and mutants back one at a time, and report which tests notice. See README.md."""

import argparse
import fcntl
import functools
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Callable, NamedTuple

REPO = Path(__file__).resolve().parent.parent
HERE = REPO / "replay"
WORK = REPO / "target" / "replay"
TREE = WORK / "worktree"
RESULTS = WORK / "results"
GATES = {"lang": "wvlet-lang", "engine": "wvlet-engine", "runner": "wvlet-runner"}
KINDS = ("bugs", "mutants", "open")
# The test classes of --logic-tests, by the name of their report
CORPORA = {"sqlite": "SqliteLogicTest", "sqlite-flow": "SqliteFlowLogicTest", "duckdb": "DuckDBLogicTest"}
# The verdicts --skip-done keeps
FINAL = ("detected", "own tests only", "not detected", "reproduces", "no longer reproduces")


def git(*args, cwd=TREE, check=True):
    return subprocess.run(["git", *args], cwd=cwd, check=check, capture_output=True, text=True)


def sbt(args, log, timeout, extra_env=None):
    """Run one sbt batch; returns its exit code, or None when it timed out"""
    env = dict(os.environ)
    # The cores and heap of a CI runner, so that a busy machine stays usable
    env["JAVA_TOOL_OPTIONS"] = "-XX:ActiveProcessorCount=4"
    env["JVM_OPTS"] = "-Xmx4g"
    # A caller's seeds would judge each patch on other queries
    for k in ("WVLET_DIFF_SEED", "WVLET_DIFF_CASES", "WVLET_DIFF_FULL", "WVLET_SLT_FULL", "WVLET_SLT_REPLAY", "WVLET_SLT_WORKERS"):
        env.pop(k, None)
    env.update(extra_env or {})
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
        except BaseException as e:
            # Ctrl-C doesn't reach sbt's own session, and an orphan would go on writing reports
            os.killpg(p.pid, 9)
            p.wait()
            if isinstance(e, subprocess.TimeoutExpired):
                return None
            raise


def prepare(base):
    # The scratch worktree under target/ must hold one commit and no leftover edits
    if not TREE.exists():
        WORK.mkdir(parents=True, exist_ok=True)
        git("worktree", "prune", cwd=REPO)
        git("worktree", "add", "--detach", str(TREE), base, cwd=REPO)
    reset()
    git("checkout", "-q", "--detach", base)


def lock():
    """Hold target/replay until this process ends: two runs would patch the same worktree"""
    WORK.mkdir(parents=True, exist_ok=True)
    f = open(WORK / "lock", "w")
    try:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.exit(f"Another run uses {WORK}")
    return f


def reset():
    git("checkout", "-q", "--", ".")
    git("clean", "-fdq", "-e", "target")


def patches():
    return {f"{p.parent.name}/{p.stem}": p for k in KINDS for p in sorted((HERE / k).glob("*.patch"))}


def gates_of(patch):
    """The gates that a patched file can change: wvlet-engine's tests don't see wvlet-runner, and
    wvlet-lang's see only wvlet-lang"""
    files = [l[6:] for l in patch.read_text().splitlines() if l.startswith(("--- a/", "+++ b/"))]
    # A patch whose paths can't be read runs every gate
    if files and all(f.startswith("wvlet-engine/") for f in files):
        return ["engine", "runner"]
    return ["lang", "engine", "runner"]


def reports(gate):
    return (TREE / "target" / "out" / "jvm").glob(f"*/{GATES[gate]}/test-reports")


def stable(name):
    """A test name without the port a test server got, which differs in every run"""
    return re.sub(r"localhost:\d+", "localhost:<port>", name)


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
                name = stable(t.get("name"))
                tests[name] = tests.get(name, True) and ok
    return seen


def errored(text, known):
    """{class: {test: ok}} of the classes with an erroring test (`x`), read from the log: sbt writes
    no report for them and ends the run. `known` gives the baseline's names of their tests, since a
    failure's name and message are only separated by ": ", which names contain too"""
    seen, current = {}, None
    for line in text.splitlines():
        line = re.sub(r"\x1b\[[0-9;]*m", "", line)
        m = re.match(r"\[(?:info|error)\] (wvlet\.[\w.$]+):$", line)
        t = re.match(r"\[(?:info|error)\]   ([-+x]) (.*)", line)
        if m:
            current = m.group(1)
        elif t and current:
            mark, name = t.group(1), stable(t.group(2))
            if mark == "+":
                name = re.sub(r" \([\d.]+m?s\)$", "", name)
            else:
                # An ignored test is marked as a failure
                if re.search(r": ignored( - |$)", name):
                    mark = "+"
                named = [n for n in known.get(current, {}) if name == n or name.startswith(n + ": ")]
                name = max(named, key=len, default=name.split(": ")[0])
            seen.setdefault(current, {})[name] = mark
    return {
        c: {n: k == "+" for n, k in ts.items()} for c, ts in seen.items() if "x" in ts.values()
    }


def run_gate(gate, log, timeout, only, known):
    for d in reports(gate):
        shutil.rmtree(d)
    start = log.stat().st_size if log.exists() else 0
    code = sbt([f"{gate}JVM/testOnly {' '.join(only)}"], log, timeout)
    with open(log, errors="replace") as f:
        f.seek(start)
        logged = errored(f.read(), known)
    return code, {**logged, **collect(gate)}


def baseline(sha, gate, timeout):
    """The classes and tests of the unpatched commit, run once per commit. A class that errors ends
    the others of its run, so the rest run again until sbt finds no test that hasn't run"""
    f = WORK / f"baseline-{sha[:9]}-{gate}.json"
    if f.exists():
        seen = json.loads(f.read_text())
        return {c: {stable(t): ok for t, ok in ts.items()} for c, ts in seen.items()}
    log = WORK / f"baseline-{gate}.log"
    reset()
    code, seen = run_gate(gate, log, timeout, ["*"], {})
    while code:
        code, ran = run_gate(gate, log, timeout, ["*", *(f"-{c}" for c in sorted(seen))], {})
        if not ran:
            break
        seen.update(ran)
    # Cached results must be of a complete run: a missing class would never be run again
    if code != 0 or not seen:
        sys.exit(f"{gate}: the run on the unpatched commit isn't complete; see {log}")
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


def run_all(gate, log, timeout, classes, known):
    """Run every given class. A class that errors ends the others of its run, so the rest run again;
    a class that still has no result is left out of the returned map, never taken as passed. The
    tests an erroring test kept from running are run one by one, for the same reason"""
    code, seen, left = 0, {}, classes
    while left and code is not None:
        code, ran = run_gate(gate, log, timeout, left, known)
        seen.update(ran)
        rest = [c for c in left if c not in ran]
        if rest == left:
            break
        left = rest
    for c, tests in seen.items():
        for t in [t for t in known.get(c, {}) if t not in tests and code is not None]:
            # uni-test runs the tests whose name contains the text; quotes can't be passed on
            part = max(re.split(r'["\\\\]|<port>', t), key=len)
            code, ran = run_gate(gate, log, timeout, [c, "--", f'"-t:{part}"'], known)
            tests.update({n: ok for n, ok in ran.get(c, {}).items() if n not in tests})
    return code, seen


def without_result(fails, seen):
    """The failed tests of classes that ran again but gave no result for the test itself"""
    return {(c, t) for c, t in fails if c in seen and t not in seen[c]}


def check_gate(gate, log, base, timeout):
    """One gate on the patched tree: failing tests, the classes that gave no report, and whether
    it timed out"""
    code, seen = run_all(gate, log, timeout, sorted(base), base)
    missing = set(base) - set(seen)
    missing |= {f"{c}: {t}" for c, ts in seen.items() for t in base[c] if t not in ts}
    fails = failing(seen, base)
    # Few failures of a class may be flaky tests: they count only when they fail again
    few = sorted({c for c, _ in fails if sum(f[0] == c for f in fails) <= 3})
    for c in few:
        _, again = run_all(gate, log, timeout, [c], base)
        if c not in again:
            missing.add(c)
        lost = without_result([f for f in fails if f[0] == c], again)
        missing |= {": ".join(f) for f in lost}
        dropped = [f for f in fails if f[0] == c and f not in failing(again, base)]
        passed = [f for f in dropped if f not in lost]
        if passed and c in again:
            print(f"    failed once and passed again, not counted: {passed}")
        fails = [f for f in fails if f not in dropped]
    return fails, missing, code is None


def without_own_specs(name, patch, gate, fails, log, base, timeout):
    """The failures that stay when the specs the bug's fix added are removed. Suites that read a whole
    spec folder fail on them too, so a test name alone doesn't tell. Also the classes and tests that gave no result, whose
    failures are dropped. None when the specs can't be removed"""
    specs = HERE / "own-specs" / f"{patch.stem}.patch"
    if not name.startswith("bugs/") or not specs.exists() or not fails:
        return fails, set()
    if git("apply", "--check", str(specs), check=False).returncode != 0:
        return None
    git("apply", str(specs))
    classes = sorted({c for c, _ in fails})
    _, seen = run_all(gate, log, timeout, classes, base)
    missing = set(classes) - set(seen)
    lost = without_result(fails, seen)
    kept = [f for f in fails if f in failing(seen, base)]
    if kept:
        # The tests that fail without the bug too fail for the missing specs
        git("apply", "-R", str(patch))
        again = {c for c, _ in kept}
        _, clean = run_all(gate, log, timeout, sorted(again), base)
        missing |= again - set(clean)
        lost |= without_result(kept, clean)
        kept = [f for f in kept if f[0] in clean and f not in lost and f not in failing(clean, base)]
        git("apply", str(patch))
    git("apply", "-R", str(specs))
    return kept, missing | {": ".join(f) for f in lost}


def is_own(test, own):
    """Whether `class: test` matches one of the bug's own tests: a regular
    expression found anywhere in it"""
    return any(re.search(o, test) for o in own)


def replay(name, patch, catalog, sha, args):
    log = WORK / "logs" / (name.replace("/", "-") + ".log")
    log.parent.mkdir(parents=True, exist_ok=True)
    log.write_text("")
    r = {"id": name, "base": sha, "gates": {}, "detected_by": [], "own": [], "missing": []}
    reset()
    entry = catalog.get(name, {})
    gates = args.gates.split(",") if args.gates else entry.get("gates") or gates_of(patch)
    a = git("apply", "--check", str(patch), check=False)
    if a.returncode != 0:
        r["verdict"] = "doesn't apply"
        return r
    # Open tests have no baseline
    bases = {} if name.startswith("open/") else {g: baseline(sha, g, args.timeout) for g in gates}
    git("apply", str(patch))
    # Main and test code must both build: an unbuildable mutant isn't a kill
    code = sbt([f"{g}JVM/Test/compile" for g in gates], log, args.timeout)
    if code != 0:
        r["verdict"] = "doesn't build" if code is not None else "timed out"
        return r
    if name.startswith("open/"):
        for g in gates:
            code, seen = run_gate(g, log, args.timeout, entry["tests"], {})
            ran = {c for c in seen if any(c.endswith(t.strip("*")) for t in entry["tests"])}
            fails = failing({c: seen[c] for c in ran}, {})
            r["own"] += [f"{c}: {t}" for c, t in fails]
            r["missing"] += [
                t for t in entry["tests"] if code is None or not any(c.endswith(t.strip("*")) for c in ran)
            ]
        r["verdict"] = (
            "reproduces" if r["own"] else "incomplete" if r["missing"] else "no longer reproduces"
        )
        return r
    timed_out = False
    for g in gates:
        base_of_gate = bases[g]
        fails, missing, slow = check_gate(g, log, base_of_gate, args.timeout)
        mine = [f for f in fails if is_own(": ".join(f), entry.get("own", []))]
        rest = [f for f in fails if f not in mine]
        result = without_own_specs(name, patch, g, rest, log, base_of_gate, args.timeout)
        if result is None:
            r["verdict"] = "own specs don't apply"
            return r
        kept, unknown = result
        missing = sorted(missing | unknown)
        own = [f"{c}: {t}" for c, t in fails if (c, t) not in kept and not {c, f"{c}: {t}"} & unknown]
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


def run_generated(log, timeout):
    """The counts of the suite's report on the tree as it is, its exit code, whether the report is
    complete, and an example"""
    out = TREE / "target" / "generated-queries"
    reports = ["report.txt", "damaged.txt"]
    # A base commit may be older than this test
    if any(TREE.glob("wvlet-engine/.jvm/src/test/**/GeneratedFlowTest.scala")):
        reports.append("flow-report.txt")
    for f in reports:
        (out / f).unlink(missing_ok=True)
    code = sbt(
        ["engineJVM/testOnly *GeneratedQueryTest *GeneratedFlowTest"],
        log,
        timeout,
        {"WVLET_DIFF_FULL": "1"},
    )
    texts = [(out / f).read_text() if (out / f).exists() else None for f in reports]
    flows = "\n".join(t or "" for t in (texts[0], *texts[2:]))
    found = {}
    for label in ("rows differ", "one side fails", "timed out"):
        n = re.findall(rf"^  \w+/\w+: (\d+) {label}$", flows, re.M)
        found[label] = sum(map(int, n))
    for label in ("only DuckDB rejects", "other rows"):
        n = re.findall(rf"^  [\w ]+: (\d+) {label}$", texts[1] or "", re.M)
        found[f"damaged: {label}"] = sum(map(int, n))
    example = re.search(r"^seed [\s\S]*?(?=\n\n|\Z)", flows, re.M)
    example = example.group(0)[:3000] if example else (texts[1] or "")[:2000]
    return found, code, all(t is not None for t in texts), example


def generated_verdict(found, code):
    if any(n for k, n in found.items() if k != "timed out"):
        return "found"
    return "undecided (queries timed out)" if found["timed out"] else None


def run_logic_tests(corpus, full, workers, log, timeout):
    """The findings the test class wrote (SltVerdict): a run without them, or cut off, is incomplete"""
    out = TREE / "target" / "logic-tests" / f"{corpus}-verdict.tsv"
    out.unlink(missing_ok=True)
    env = {"WVLET_SLT_FULL": "1"} if full else {}
    if workers:
        env["WVLET_SLT_WORKERS"] = str(workers)
    code = sbt([f"engineJVM/testOnly *.{CORPORA[corpus]}"], log, timeout, env)
    lines = out.read_text(errors="replace").split("\n") if out.exists() else []
    # A file that was cut off may end within a line
    rows = [r for r in (l.split("\t", 2) for l in lines) if len(r) == 3]
    found = {kind: int(n) for kind, n, _ in rows}
    example = "\n".join(f"{kind}: {text}" for kind, _, text in rows)
    return found, code, lines[-2:] == ["end", ""] and "unfinished" not in found, example


def logic_tests_verdict(found, code):
    """Found only by a wrong result or an internal error that is new, or more often than listed.
    Undecided are findings that can come without one: a known difference is also gone when its query
    is skipped or rejected now, "unknown" is without DuckDB's answer, and the engine agrees with
    DuckDB when only the file differs, which is also what most ceilings count"""
    evidence = (
        "rows differ",
        "same values, other class",
        "the engine accepts what must fail",
        "internal error",
    )
    if any(re.match("(new|more): ", k) and k.split(": ", 1)[1] in evidence for k in found):
        return "found"
    if any(k.endswith(": timed out") for k in found):
        return "timed out"
    fewer = ("below the floor", "more rejected")
    other = [k for k in found if k not in (*fewer, "unfinished")]
    if other:
        return f"undecided ({', '.join(other)})"
    if any(k in found for k in fewer):
        return "not found (fewer queries compared)"
    return None


class Suite(NamedTuple):
    """A test class that is replayed alone, judged by its report and not by its exit code.
    `run(log, timeout)` gives what run_generated gives, and `judge(found, code)` a verdict or None"""

    tag: str
    run: Callable
    judge: Callable


def suites_of(args):
    suites = [Suite("generated", run_generated, generated_verdict)] if args.generated else []
    for c in args.logic_tests.split(",") if args.logic_tests is not None else []:
        if c not in CORPORA:
            sys.exit(f"Not a corpus: {c}")
        run = functools.partial(run_logic_tests, c, args.full, args.workers)
        suites.append(Suite(f"{c}-{'full' if args.full else 'sample'}", run, logic_tests_verdict))
    if (args.full or args.workers is not None) and args.logic_tests is None:
        sys.exit("--full and --workers are options of --logic-tests")
    return suites


def replay_suite(name, patch, sha, args, suite):
    """Run only one suite on the patched tree. The unpatched tree must have no findings"""
    log = WORK / "logs" / f"{name.replace('/', '-')}-{suite.tag}.log"
    log.parent.mkdir(parents=True, exist_ok=True)
    log.write_text("")
    r = {"id": name, "base": sha}
    where = hashlib.sha256(json.dumps(corpora_env()).encode()).hexdigest()[:8]
    base = WORK / f"baseline-{sha[:9]}-{suite.tag}-{where}.json"
    if not base.exists():
        reset()
        found, code, complete, _ = suite.run(log, args.timeout)
        if code != 0 or not complete or any(found.values()):
            sys.exit(f"{suite.tag} doesn't pass on the unpatched commit: {found}; see {log}")
        base.write_text(json.dumps(found))
    reset()
    if git("apply", "--check", str(patch), check=False).returncode != 0:
        r["verdict"] = "doesn't apply"
        return r
    git("apply", str(patch))
    code = sbt(["engineJVM/Test/compile"], log, args.timeout)
    if code != 0:
        r["verdict"] = "doesn't build" if code is not None else "timed out"
        return r
    start = time.time()
    r["found"], code, complete, r["example"] = suite.run(log, args.timeout)
    r["seconds"] = round(time.time() - start)
    verdict = suite.judge(r["found"], code)
    if verdict and (complete or verdict == "found"):
        r["verdict"] = verdict
    elif code is None:
        r["verdict"] = "timed out"
    elif not complete:
        r["verdict"] = "incomplete"
    else:
        r["verdict"] = "not found" if code == 0 else "not found (another check of the class fails)"
    return r


def corpora_env():
    """The corpora a caller chose instead of the pinned ones"""
    return [os.environ.get(f"WVLET_SLT_{c.upper()}") for c in ("sqlite", "duckdb")]


def inputs_of(name, patch, catalog, sha, args, tag=None):
    """What a result depends on, for --skip-done"""
    specs = HERE / "own-specs" / f"{patch.stem}.patch"
    texts = [patch.read_text(), specs.read_text() if specs.exists() else "", catalog.get(name, {})]
    texts += [sha, args.gates, args.first, tag, Path(__file__).read_text()]
    texts += corpora_env()
    return hashlib.sha256(json.dumps(texts).encode()).hexdigest()


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("ids", nargs="*", help="e.g. bugs/2408-nanos-row-groups; or bugs, mutants, open")
    ap.add_argument("--list", action="store_true", help="list the patches")
    ap.add_argument("--base", default="HEAD", help="the commit to patch (default: HEAD)")
    ap.add_argument("--gates", help="comma-separated: lang,engine,runner (default: by patched files)")
    ap.add_argument("--first", action="store_true", help="stop at the first gate that detects it")
    ap.add_argument("--generated", action="store_true", help="run only the generated queries")
    ap.add_argument("--logic-tests", metavar="CORPORA", help=f"run only these corpora, comma-separated: {', '.join(CORPORA)}")
    ap.add_argument("--full", action="store_true", help="run the whole corpora instead of the PR samples")
    ap.add_argument("--workers", type=int, help="JVMs of a whole corpus (default: 4)")
    ap.add_argument("--skip-done", action="store_true", help="keep final verdicts of the same commit, patch, and options")
    ap.add_argument("--timeout", type=int, default=2400, help="seconds per sbt run")
    ap.add_argument("--clean", action="store_true", help="remove the scratch worktree and exit")
    args = ap.parse_args()
    if args.list:
        print("\n".join(patches()))
        return
    held = lock()
    if args.clean:
        git("worktree", "remove", "--force", str(TREE), cwd=REPO, check=False)
        return
    known = patches()
    chosen = [n for n in known if not args.ids or n in args.ids or n.split("/")[0] in args.ids]
    unknown = [i for i in args.ids if i not in known and i not in KINDS]
    if unknown:
        sys.exit(f"Unknown: {unknown}. See --list")
    catalog = json.loads((HERE / "catalog.json").read_text())
    sha = git("rev-parse", args.base, cwd=REPO).stdout.strip()
    prepare(sha)
    RESULTS.mkdir(parents=True, exist_ok=True)
    suites = suites_of(args)
    for name in chosen:
        for suite in suites:
            out = RESULTS / f"{name.replace('/', '-')}-{suite.tag}.json"
            inputs = inputs_of(name, known[name], catalog, sha, args, suite.tag)
            if args.skip_done and out.exists():
                done = json.loads(out.read_text())
                if done.get("inputs") == inputs and re.match("(not )?found", done["verdict"]):
                    continue
            r = replay_suite(name, known[name], sha, args, suite)
            r["inputs"] = inputs
            out.write_text(json.dumps(r, indent=1))
            print(f"{suite.tag} {name}: {r['verdict']} {r.get('found', '')}", flush=True)
        if suites:
            continue
        out = RESULTS / (name.replace("/", "-") + ".json")
        inputs = inputs_of(name, known[name], catalog, sha, args)
        if args.skip_done and out.exists():
            done = json.loads(out.read_text())
            if done.get("inputs") == inputs and done["verdict"] in FINAL:
                print(f"{name}: {done['verdict']} (kept)", flush=True)
                continue
        start = time.time()
        r = replay(name, known[name], catalog, sha, args)
        r["inputs"] = inputs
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
