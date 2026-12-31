"""Runs one test many times on one commit, and says whether it both passes and fails. Without a login
or a secret, as it runs the code of the repository.

  python3 scripts/flaky/reproduce.py target/flaky/candidate-<key>.json --minutes 15 --out target/flaky

With --must-pass <result.json>, checks a fix: enough runs in a row that the old rate of failures
would show with a probability of 95%. See design/testing.md"""
import argparse
import json
import math
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import ci_logs

MAX_RUNS = 200
LONG_SUITE = 20  # seconds. Of a longer suite, only the test runs
GONE = "the suite passes, and has no test of this name any more"
GIVE_UP = 5  # failures from the start, without a run that passed


def test_command(candidate):
    """The sbt command that runs the test, or its whole suite when that is short"""
    if not (ci_logs.safe_module(candidate["module"]) and ci_logs.safe_class(candidate["suite"])):
        raise SystemExit("The name of the module or the suite can't go into a command")
    command = f"{candidate['module']}/testOnly {candidate['suite']}"
    seconds = candidate["failures"][-1].get("suite_seconds")
    part = ci_logs.safe_filter(candidate["test"])
    return f'{command} -- "{part}"' if part and (seconds is None or seconds > LONG_SUITE) else command


def count(text, test):
    """The results of the test in the order of the runs"""
    results = []
    for line in ci_logs.clean(text):
        if (found := ci_logs.PASSED.match(line)) and found[1] == test:
            results.append(True)
        elif (found := ci_logs.FAILED.match(line)) and ci_logs.strip_name(found[2])[0] == test:
            results.append(False)
    return results


def runs_needed(failed, runs):
    """How many runs in a row must pass so that chance explains it in at most 1 of 20 cases"""
    rate = failed / runs
    return 1 if rate >= 1 else math.ceil(math.log(0.05) / math.log(1 - rate))


def verdict(results):
    if not results:
        return "not run"
    if all(results):
        return "not reproduced"
    return "flaky" if any(results) else "regression"


def busy(cores):
    """Keeps cores busy, as the other suites of a CI job do"""
    return [subprocess.Popen([sys.executable, "-c", "while True: pass"]) for _ in range(cores)]


def run_sbt(commands, limit, log):
    """Ends the whole process group at the limit: sbt starts JVMs of its own"""
    with open(log, "wb") as out:
        process = subprocess.Popen(["./sbt", *commands], stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
        try:
            process.wait(limit)
        except subprocess.TimeoutExpired:
            pass
        finally:
            # Also after Ctrl-C, which doesn't reach another session
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()
    return process.returncode, log.read_text(errors="replace")


def repeat(candidate, minutes, out, most=MAX_RUNS, stop_at_failure=False):
    command, end = test_command(candidate), time.time() + minutes * 60
    code, _ = run_sbt([f"{candidate['module']}/Test/compile"], minutes * 60, out / "compile.log")
    results, calls, seconds = [], 0, None
    if code != 0:
        return results, "it doesn't compile"
    while len(results) < most and end - time.time() > 60:
        if stop_at_failure and False in results or len(results) >= GIVE_UP and not any(results):
            break
        # sbt stops at a failure, so it starts again after one. Every second call has busy cores
        calls += 1
        batch = 2 if seconds is None else max(1, min(25, int((end - time.time()) / 2 / seconds)))
        load = busy((os.cpu_count() or 2) // 2 + 1) if calls % 2 == 0 else []
        begin = time.time()
        try:
            code, text = run_sbt([command] * min(batch, most - len(results)), end - time.time(), out / f"run-{calls:03}.log")
        finally:
            for p in load:
                p.kill()
                p.wait()
        found = count(text, candidate["test"])
        if not found and not results and code == 0:
            return results, GONE
        if not found:
            return results, "sbt ran without this test; see its log" if not results else "stopped at the time limit"
        results += found
        if stop_at_failure and code != 0 and False not in found:
            return results, "another test of the suite failed, or the time ran out"
        seconds = max(1, (time.time() - begin) / len(found))
        print(f"call {calls}{' with busy cores' if load else ''}: {len(found)} runs, {found.count(False)} failed", flush=True)
    return results, ""


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--minutes", type=float, default=15)
    parser.add_argument("--out", type=Path, default=Path("target/flaky"))
    parser.add_argument("--must-pass", type=Path, metavar="RESULT")
    options = parser.parse_args()
    candidate = json.loads(options.candidate.read_text())
    out = (options.out / ("check" if options.must_pass else "reproduce")).resolve()
    out.mkdir(parents=True, exist_ok=True)
    needed = None
    if options.must_pass:
        before = json.loads(options.must_pass.read_text())
        needed = runs_needed(before["failed"], before["runs"])
        if needed > MAX_RUNS:
            raise SystemExit(f"It fails too rarely to check a fix: that takes {needed} runs")
    results, note = repeat(candidate, options.minutes, out, needed or MAX_RUNS, bool(needed))
    commit = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
    result = {"key": candidate["key"], "commit": commit, "command": f"./sbt '{test_command(candidate)}'", "runs": len(results),
              "failed": results.count(False), "verdict": "gone" if note == GONE else verdict(results), "note": note, "needed": needed}
    (out / "result.json").write_text(json.dumps(result, indent=1))
    print(json.dumps(result, indent=1))
    if needed:
        return 0 if len(results) >= needed and all(results) and not note else 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
