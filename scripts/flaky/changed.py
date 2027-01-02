"""Runs the JVM test classes that a pull request adds or changes, again and again in one sbt session,
so that a broken or flaky test is found before the merge. Running out of time is no failure: full CI
runs every test after the merge.

  python3 scripts/flaky/changed.py --base HEAD^1 --runs 10 --minutes 5

See design/testing.md"""
import argparse
import re
import subprocess
import sys
import time
from pathlib import Path

import ci_logs
import reproduce

# The folders of tests that projectJVM runs, so not those of the UI and the GPU module. Shared sources are in src/, those of other platforms in
# .js/ and .native/. Any file name: RunnerSpecOltp.scala and TyperCoverageCheck.scala hold suites too
TEST_FILE = re.compile(r"wvlet-(?!ui|engine-gpu)[\w-]+/(?:\.jvm(?:-native)?/)?src/test/scala[\w.-]*/.*\.scala")
# Without modifiers such as abstract: those classes are no suites
CLASS = re.compile(r"^(?:final )?class (\w+)", re.MULTILINE)
PACKAGE = re.compile(r"^package ([\w.]+)\s*$", re.MULTILINE)


def changed_files(base, repo="."):
    """The files that were added, changed, or renamed since base"""
    out = subprocess.run(["git", "-C", str(repo), "diff", "--name-only", "-z", "--no-renames", "--diff-filter=AM", base, "HEAD"],
                         capture_output=True, text=True, check=True).stdout
    return [path for path in out.split("\0") if path]


def suites(path, text):
    """The full names of the classes in a test file, or none when projectJVM doesn't run it. Helper
    classes are among them: testOnly passes over what is no suite"""
    if not TEST_FILE.fullmatch(path):
        return []
    package = ".".join(PACKAGE.findall(text))
    return [name for c in CLASS.findall(text) if ci_logs.safe_class(name := f"{package}.{c}")]


def report(names, code, text, runs):
    """(whether the check passes, what to say). The code is negative when sbt was ended at the limit"""
    lines = ci_logs.clean(text)
    rounds = sum(1 for line in lines if line.startswith("[success] "))  # one for each testOnly
    if failures := ci_logs.parse(text)["failures"]:
        failed = [f"- `{f['suite'] or 'unknown suite'}`: {f['test']}: {f['message']}" for f in failures]
        return False, "\n".join([f"A changed test failed in round {rounds + 1} of up to {runs}:", "", *failed])
    if code > 0:
        return False, "sbt failed without a failed test. See its log"
    started = {found[1] for line in lines if (found := ci_logs.SUITE.match(line))} & set(names)
    message = f"{len(started)} changed test classes ran, and passed {rounds} full rounds"
    if code < 0:
        message += " before the time ran out"
        if not rounds:
            message += f". Not started, or no suite: {', '.join(n for n in names if n not in started) or 'none'}"
    return True, message


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base", default="HEAD^1", help="the commit to compare with. HEAD^1 is the base in a pull request's merge commit")
    parser.add_argument("--runs", type=int, default=10)
    parser.add_argument("--minutes", type=float, default=5, help="the limit of all runs, with the start of sbt")
    parser.add_argument("--summary", type=Path, help="a file to append the result to")
    options = parser.parse_args()
    names = sorted({n for path in changed_files(options.base) for n in suites(path, Path(path).read_text())})
    if not names:
        print("No JVM test class changed")
        return 0
    print(f"Running up to {options.runs} times: {' '.join(names)}", flush=True)
    log = Path("target/flaky/changed.log").resolve()
    log.parent.mkdir(parents=True, exist_ok=True)
    begin = time.time()
    # testOnly, unlike test, is never answered from sbt's cache
    command = f"projectJVM/testOnly {' '.join(names)} -- --exclude-tags integration"
    code, text = reproduce.run_sbt([command] * options.runs, options.minutes * 60, log)
    passed, message = report(names, code, text, options.runs)
    print(text)
    print(f"{message} ({time.time() - begin:.0f} s)")
    if options.summary:
        with options.summary.open("a") as out:
            out.write(f"### Changed tests\n\n{message}\n")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
