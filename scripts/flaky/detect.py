"""Finds tests that may be flaky in the recent CI runs of develop and main. Only reads, with `gh`.

  python3 scripts/flaky/detect.py --days 7 --out target/flaky
  python3 scripts/flaky/detect.py --run 51778889403 --out target/flaky   # what one run says

A verdict of the history alone never says that a test is flaky unless it passed and failed on one
commit. See design/testing.md"""
import argparse
import collections
import concurrent.futures
import datetime
import hashlib
import json
import re
import subprocess
import sys
import threading
import time
from pathlib import Path

import ci_logs

REPO = "wvlet/wvlet"
TRUSTED = ("develop", "main")
WORKFLOWS = ("test.yml", "daily-tests.yml")
EVENTS = ("push", "schedule", "workflow_dispatch")
BRANCH = "fix/flaky-"  # of the pull requests of this automation
# A job that only sums up others
SUMMARY_JOBS = re.compile(r"CI passed$|Report a failure$")
CANDIDATES = ("suspect", "same-commit")
CROWD = 3  # more tests that fail in one job hint at a broken commit


def gh(path, *options, text=False):
    for wait in (2, 10, None):
        try:
            done = subprocess.run(["gh", "api", "--method", "GET", *options, f"repos/{REPO}/{path}"], capture_output=True, timeout=120)
            if done.returncode == 0:
                body = done.stdout.decode(errors="replace")
                return body if text else json.loads(body)
            error = done.stderr.decode(errors="replace").strip()
        except subprocess.TimeoutExpired:
            error = "no answer in time"
        if wait is None or "HTTP 404" in error or "HTTP 410" in error:
            raise RuntimeError(f"{path}: {error[-300:]}")
        time.sleep(wait)


def pages(path, key, limit=1000, **query):
    found = []
    for page in range(1, limit // 100 + 1):
        options = [o for k, v in {**query, "per_page": 100, "page": page}.items() for o in ("-f", f"{k}={v}")]
        rows = gh(path, *options)
        rows = rows[key] if key else rows
        found += rows
        if len(rows) < 100:
            break
    return found


def key_of(suite, test):
    return hashlib.sha256(f"{suite}\n{test}".encode()).hexdigest()[:10]


def is_trusted(run):
    """Whether a run tested what a maintainer merged. The branch of a fork can be named develop too"""
    return (run["head_branch"] in TRUSTED and run["event"] in EVENTS
            and (run.get("head_repository") or {}).get("full_name") == REPO)


class Logs:
    """Job logs, kept in a folder: they don't change once a job has ended"""

    def __init__(self, folder):
        self.folder = Path(folder)
        self.folder.mkdir(parents=True, exist_ok=True)

    def read(self, job_id):
        file = self.folder / f"{int(job_id)}.log"
        if not file.exists():
            # gh refuses a body with terminal colors without this option
            text = gh(f"actions/jobs/{int(job_id)}/logs", "--allow-escape-sequences", text=True)
            part = file.with_suffix(f".{threading.get_ident()}")
            part.write_text(text)
            part.rename(file)  # a stopped run leaves no half log
        return file.read_text(errors="replace")

    def parse(self, job_id):
        try:
            return ci_logs.parse(self.read(job_id))
        except RuntimeError as e:
            return {"failures": [], "passed": set(), "reason": "no log", "evidence": str(e)}


def failed_step(job):
    return next((s["name"] for s in job.get("steps") or [] if s["conclusion"] in ("failure", "cancelled")), "")


def job_verdict(job, parsed):
    """(verdict, reason) of a failed job in which no test failed"""
    if job["conclusion"] in ("cancelled", "timed_out"):
        return "infrastructure", "the job was cancelled or ran out of time"
    if parsed["reason"] == "build":
        return "build", parsed["evidence"]
    if parsed["reason"] == "infrastructure":
        return "infrastructure", parsed["evidence"]
    return "unexplained", parsed["evidence"] or f"step \"{failed_step(job)}\" failed, but no test did"


def judge(history):
    """(verdict, reason) of one test, from the jobs in which it failed. Each job is judged alone: a test may
    fail on one platform and pass on another"""
    jobs = collections.defaultdict(list)
    for h in history:
        jobs[h["workflow"], h["job"]].append(h)
    order = ("regression", "same-commit", "suspect", "insufficient")
    return min((judge_job(h) for h in jobs.values()), key=lambda v: order.index(v[0]))


def judge_job(history):
    """(verdict, reason) of one test in one job.

    `history` has the results of the job on the trusted branches, oldest first: {"sha", "result":
    "failed" | "passed" | "unknown", "at"}. "unknown" is a run that failed before the test, or of
    which the log is gone."""
    known = [h for h in history if h["result"] != "unknown"]
    results = collections.defaultdict(set)
    for h in known:
        results[h["sha"]].add(h["result"])
    both = [sha for sha, r in results.items() if len(r) == 2]
    if both:
        return "same-commit", f"passed and failed on commit {both[0][:9]}"
    streaks, before = [], None  # lengths of the runs of failures
    for h in known:
        if h["result"] == "failed":
            if before == "failed":
                streaks[-1] += 1
            else:
                streaks.append(1)
        before = h["result"]
    if not streaks:
        return "insufficient", "no failure on develop or main"
    if known[-1]["result"] == "failed":
        if streaks[-1] > 1:
            return "regression", f"failed in each of the last {streaks[-1]} runs"
        return "insufficient", "failed in the latest run: the next one tells more"
    if max(streaks) > 1:
        return "regression", f"failed in {max(streaks)} runs in a row, until a commit fixed it"
    if known[0]["result"] == "failed" and len(streaks) == 1:
        return "suspect", "failed in the first run that has it, and passed later"
    times = "once" if len(streaks) == 1 else f"{len(streaks)} times"
    return "suspect", f"failed {times}, and passed in the runs before and after"


def collect(days, workers=16):
    """(runs, jobs by run id) of the trusted branches, oldest first"""
    since = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=days)).strftime("%Y-%m-%d")
    searches = [(w, b) for w in WORKFLOWS for b in TRUSTED]
    with concurrent.futures.ThreadPoolExecutor(workers) as pool:
        found = pool.map(lambda s: pages(f"actions/workflows/{s[0]}/runs", "workflow_runs", branch=s[1],
                                         status="completed", created=f">={since}"), searches)
        # A cancelled run made room for a newer one. That says nothing about a test
        runs = [r for rs in found for r in rs if is_trusted(r) and r["conclusion"] in ("success", "failure", "timed_out")]
        runs.sort(key=lambda r: r["created_at"])
        # All attempts: a rerun that passed is the best evidence
        jobs = pool.map(lambda r: pages(f"actions/runs/{r['id']}/jobs", "jobs", filter="all"), runs)
        return runs, dict(zip([r["id"] for r in runs], jobs))


def analyze(runs, jobs, logs, workers=16):
    """What failed in the runs: ({key: test}, [failed jobs without a failed test])"""
    rows = [(r, j) for r in runs for j in jobs[r["id"]] if not SUMMARY_JOBS.search(j["name"])]
    broken = [(r, j) for r, j in rows if j["conclusion"] in ("failure", "timed_out", "cancelled")]
    with concurrent.futures.ThreadPoolExecutor(workers) as pool:
        parsed = dict(zip([j["id"] for _, j in broken], pool.map(lambda x: logs.parse(x[1]["id"]), broken)))
    name_suites([f for p in parsed.values() for f in p["failures"]])
    tests, others = {}, []
    for run, job in broken:
        about = {"run": run["id"], "attempt": job["run_attempt"], "workflow": run["name"], "job": job["name"], "job_id": job["id"], "sha": run["head_sha"],
                 "at": job["completed_at"] or run["created_at"], "url": job["html_url"], "crowd": len(parsed[job["id"]]["failures"])}
        for f in parsed[job["id"]]["failures"]:
            key = key_of(f["suite"], f["test"])
            test = tests.setdefault(key, {"key": key, "suite": f["suite"], "test": f["test"], "failures": []})
            test["failures"].append({**about, **{k: f[k] for k in ("message", "place", "module", "excerpt", "suite_seconds")}})
        if not parsed[job["id"]]["failures"]:
            verdict, reason = job_verdict(job, parsed[job["id"]])
            others.append({**about, "verdict": verdict, "reason": reason})
    for test in tests.values():
        places = {(f["workflow"], f["job"]) for f in test["failures"]}
        test["history"] = [
            {"sha": r["head_sha"], "run": r["id"], "workflow": r["name"], "job": j["name"], "job_id": j["id"], "at": j["completed_at"],
             "result": result_of(test, j, parsed)}
            for r, j in rows if (r["name"], j["name"]) in places and j["conclusion"] != "skipped"]
        test["history"].sort(key=lambda h: h["at"] or "")
    return tests, others


def name_suites(failures):
    """Takes the suite of a failure whose log doesn't tell it from another failure of a test of that name"""
    known = collections.defaultdict(set)
    for f in failures:
        known[f["test"]].add((f["suite"], f["module"]) if f["suite"] else None)
    for f in failures:
        found = known[f["test"]] - {None}
        if not f["suite"] and len(found) == 1:
            f["suite"], f["module"] = next(iter(found))


def result_of(test, job, parsed):
    if job["conclusion"] == "success":
        return "passed"  # `confirm` checks that it ran
    of_job = parsed.get(job["id"])
    if of_job and any((f["suite"], f["test"]) == (test["suite"], test["test"]) for f in of_job["failures"]):
        return "failed"
    return "passed" if of_job and test["test"] in of_job["passed"] else "unknown"


def sides(test):
    """The passing runs before and after each failure, nearest first"""
    history = test["history"]
    for i, h in enumerate(history):
        if h["result"] == "failed":
            for side in (history[:i][::-1], history[i + 1:]):
                yield [n for n in side if n["result"] == "passed" and (n["workflow"], n["job"]) == (h["workflow"], h["job"])]


def confirm(tests, logs, workers=16):
    """Reads the logs of the runs next to the failures: a test may not have existed yet, or been skipped"""
    near = [(t, side) for t in tests for side in sides(t) if side]
    with concurrent.futures.ThreadPoolExecutor(workers) as pool:
        ids = list({side[0]["job_id"] for _, side in near})
        passed = dict(zip(ids, pool.map(lambda i: logs.parse(i)["passed"], ids)))
    for t, side in near:
        if t["test"] not in passed[side[0]["job_id"]]:
            for h in side:  # those further away weren't read, so they are no evidence either
                h["result"] = "unknown"


def changed_since(test, repo):
    """Commits on develop after the first failure that touch the test's file"""
    test["file"] = source_of(test["suite"], repo)
    if not test["file"]:
        return []
    first = min(test["failures"], key=lambda f: f["at"])
    done = subprocess.run(["git", "-C", repo, "log", "--format=%h %s", f"{first['sha']}..HEAD", "--", test["file"]],
                          capture_output=True, text=True)
    return done.stdout.splitlines() if done.returncode == 0 else []


def source_of(suite, repo):
    """The file of a test class that git tracks, or "" """
    if not ci_logs.safe_class(suite):
        return ""
    path = suite.replace(".", "/") + ".scala"
    files = subprocess.run(["git", "-C", repo, "ls-files", "--", f"*/src/test/scala*/{path}"], capture_output=True, text=True).stdout.split()
    return files[0] if len(files) == 1 else ""


def in_the_way(test, pulls, attempts, repair):
    """Why no reproduction or repair of the test may start now, or "" """
    last = max(f["at"] for f in test["failures"])
    for p in pulls:
        ours = p["head"]["ref"] == BRANCH + test["key"] and (p["head"].get("repo") or {}).get("full_name") == REPO
        if p["state"] == "open" and (ours or test.get("file") in p.get("files", ())):
            return f"#{p['number']} is open"
        if ours and p["state"] == "closed" and last <= (p["merged_at"] or p["closed_at"]):
            return f"#{p['number']} was {'merged' if p['merged_at'] else 'closed'} after its last failure"
    tried = {what for what, at in attempts.get(test["key"], {}).items() if at > last}
    if "repair" in tried:
        return "a repair was tried after its last failure"
    test["known"] = "flaky" in tried
    test["unrun"] = "not-run" in tried  # again, but after the others
    tried -= {"not-run"}
    # What was shown to be flaky waits for its repair
    if tried and not (repair and test["known"]):
        return f"it was run again after its last failure: {', '.join(sorted(tried))}"
    return ""


def rank(tests, limit):
    """The tests to reproduce, best evidence first. A test whose file changed since comes last, as it may be
    fixed, and before it one that failed only among many others, as a broken commit does"""
    ready = [t for t in tests if t["verdict"] in CANDIDATES and not t["blocked"]]
    ready.sort(key=lambda t: max(f["at"] for f in t["failures"]), reverse=True)
    ready.sort(key=lambda t: (bool(t.get("unrun")), not t.get("known"), bool(t["changes"]), min(f["crowd"] for f in t["failures"]) > CROWD,
                              t["verdict"] != "same-commit", -len(t["failures"])))
    return ready[:limit]


def platform_of(module):
    return "native" if module.endswith("Native") else "js" if module.endswith("JS") else "jvm"


def can_run(test):
    """Why the reproduction job can't run the test, or "" """
    failure = test["failures"][-1]
    if not ci_logs.safe_module(failure["module"]):
        return "the log doesn't name its sbt module"
    if not test["file"]:
        return "develop has no single file for its class"
    if failure["job"].startswith("L-Store on S3"):
        return "it needs an S3 server"
    return ""


def fetch_pulls():
    """The open pull requests with their files, and the closed ones of this automation"""
    pulls = pages("pulls", None, limit=200, state="open")
    with concurrent.futures.ThreadPoolExecutor(8) as pool:
        files = pool.map(lambda p: pages(f"pulls/{p['number']}/files", None, limit=300), pulls)
        for p, changed in zip(pulls, files):
            p["files"] = [f["filename"] for f in changed]
    closed = pages("pulls", None, limit=300, state="closed", sort="updated", direction="desc")
    return pulls + [p for p in closed if p["head"]["ref"].startswith(BRANCH)]


def fetch_attempts(days):
    """key -> {"flaky" | "regression" | "not-reproduced" | "gone" | "not-run" | "repair": when}, from the names of the artifacts of
    this workflow."""
    since = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=days)).strftime("%Y-%m-%d")
    try:
        runs = pages("actions/workflows/flaky-tests.yml/runs", "workflow_runs", limit=100, created=f">={since}")
    except RuntimeError as e:
        if "HTTP 404" in str(e):  # until the workflow is on main
            return {}
        raise
    found = collections.defaultdict(dict)
    with concurrent.futures.ThreadPoolExecutor(8) as pool:
        for artifacts in pool.map(lambda r: pages(f"actions/runs/{r['id']}/artifacts", "artifacts"), runs):
            for a in artifacts:
                if match := re.fullmatch(r"flaky-(?:reproduction-)?(repair|flaky|regression|not-reproduced|gone|not-run)-([0-9a-f]{10})", a["name"]):
                    tries = found[match[2]]
                    tries[match[1]] = max(tries.get(match[1], ""), a["created_at"])
    return dict(found)


def report(tests, others, chosen, runs):
    """Markdown for a person. Text of logs goes into code spans, without backticks"""
    code = lambda s: "`" + re.sub(r"[`|\n\r]", " ", str(s))[:200] + "`"
    out = [f"{len(runs)} finished runs of develop and main, {len(tests)} tests failed.", ""]
    if tests:
        out += ["| Verdict | Test | Why | Failures |", "| --- | --- | --- | --- |"]
    order = {"same-commit": 0, "suspect": 1, "insufficient": 2, "regression": 3}
    for t in sorted(tests, key=lambda t: (order.get(t["verdict"], 4), t["suite"], t["test"])):
        why = t["reason"] + (f"; not tried now: {t['blocked']}" if t["blocked"] and t["verdict"] in CANDIDATES else "")
        links = " ".join(f"[{f['run']}]({f['url']})" for f in t["failures"][:5])
        out.append(f"| {t['verdict']} | {code(t['suite'].rsplit('.', 1)[-1] + ': ' + t['test'])} | {why} | {links} |")
    if others:
        out += ["", "Failed jobs in which no test failed:", "", "| Verdict | Job | Why |", "| --- | --- | --- |"]
        out += [f"| {o['verdict']} | [{o['job']}]({o['url']}) | {code(o['reason'])} |" for o in others]
    out += ["", "To reproduce now: " + (", ".join(code(t["key"] + " " + t["suite"]) for t in chosen) or "nothing")]
    return "\n".join(out) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--run", type=int, action="append", help="say only what failed in this run; also a run that isn't trusted")
    parser.add_argument("--candidates", type=int, default=2, help="how many tests to reproduce at most")
    parser.add_argument("--repair", action="store_true", help="a repair follows: take tests again that were shown to be flaky")
    parser.add_argument("--key", help="reproduce this test, also when it was tried before")
    parser.add_argument("--out", type=Path, default=Path("target/flaky"))
    options = parser.parse_args()
    options.out.mkdir(parents=True, exist_ok=True)
    repo = Path(__file__).resolve().parents[2]
    logs = Logs(options.out / "logs")
    runs, jobs = collect(options.days)
    asked = []
    for run_id in options.run or ():
        if run_id not in jobs:
            asked.append(gh(f"actions/runs/{run_id}"))
            jobs[run_id] = pages(f"actions/runs/{run_id}/jobs", "jobs", filter="all")
    untrusted = {r["id"] for r in asked if not is_trusted(r)}
    runs += [r for r in asked if r["id"] not in untrusted]
    runs.sort(key=lambda r: r["created_at"])
    tests, others = analyze(runs, jobs, logs)
    # What failed on a branch that isn't trusted is only shown, never reproduced or repaired
    foreign, foreign_others = analyze([r for r in asked if r["id"] in untrusted], jobs, logs)
    pulls, attempts = fetch_pulls(), fetch_attempts(options.days)
    # Only for tests that would be tried: each log is a download of about 2 MB
    confirm([t for t in tests.values() if judge(t["history"])[0] in CANDIDATES], logs)
    for t in tests.values():
        t["verdict"], t["reason"] = judge(t["history"])
        t["changes"] = changed_since(t, repo)
        t["blocked"] = can_run(t) or ("" if t["key"] == options.key else in_the_way(t, pulls, attempts, options.repair))
        if t["changes"]:
            t["reason"] += f"; its file changed since ({len(t['changes'])} commits)"
    for key, t in foreign.items():
        known = key in tests
        t.update(verdict="untrusted", changes=[], file="", blocked="not a run of develop or main",
                 reason="failed on a branch that isn't trusted" + ("" if known else ", and never on develop or main: likely its own change"))
        tests[f"{key}-untrusted"] = t
    shown = [t for t in tests.values() if not options.run or any(f["run"] in options.run for f in t["failures"])]
    others = [o for o in others + foreign_others if not options.run or o["run"] in options.run]
    if options.key:
        chosen = [t for t in tests.values() if t["key"] == options.key and t["verdict"] != "untrusted" and not t["blocked"]]
    else:
        chosen = rank(shown, options.candidates)
    for t in chosen:
        last = t["failures"][-1]
        t["module"], t["platform"] = last["module"], platform_of(last["module"])
        (options.out / f"candidate-{t['key']}.json").write_text(json.dumps(t, indent=1))
    open_repairs = sum(p["state"] == "open" and p["head"]["ref"].startswith(BRANCH) for p in pulls)
    text = report(shown, others, chosen, runs)
    (options.out / "report.md").write_text(text)
    (options.out / "report.json").write_text(json.dumps({"tests": shown, "others": others}, indent=1))
    matrix = [{"key": t["key"], "platform": t["platform"]} for t in chosen]
    (options.out / "matrix.json").write_text(json.dumps({"candidates": matrix, "open_repairs": open_repairs}))
    print(text)


if __name__ == "__main__":
    sys.exit(main())
