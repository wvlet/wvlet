"""Reads what failed from the log of a CI job. Text of a log is data: names that go into a command
pass `safe_class` and `safe_filter` first. See design/testing.md"""
import re

ANSI = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")
STAMP = re.compile(r"^\ufeff?\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d+Z ")
FAILED = re.compile(r"^\[error\]   ([-x]) (?!\()(.+)$")
PASSED = re.compile(r"^\[info\]   \+ (.+?)(?: \((?:\d+(?:\.\d+)?)(?:ns|us|µs|ms|s|m|min)\))?$")
SOURCE = re.compile(r"\((\w+)\.scala:(\d+)\)")
FRAME = re.compile(r"^\[error\]\s+at [\w.]*?\.([A-Z]\w*)[.$]")  # Scala Native's have no file
SUITE = re.compile(r"^\[info\] ([\w.$]+\.(\w+)):$")
TASK = re.compile(r"^\[error\]\s+(\w+) / (?:Test / )?test\w*$")
SUMMARY = re.compile(r"^\[error\]\s+([\w.$]+)\s+(FAIL|ERROR)$")
TOOK = re.compile(r"^\[info\]   \d+ tests, .*\((\d+(?:\.\d+)?)(ms|s)\)$")

INFRASTRUCTURE = [re.compile(p) for p in (
    r"The hosted runner (?:lost communication|encountered an error)",
    r"The runner has received a shutdown signal",
    r"exceeded the maximum execution time",
    r"No space left on device",
    r"\bUnable to (?:download|resolve) action|Failed to download action",
    r"curl: \(\d+\)",
    r"\bResolveException\b|\bFetchError\b|error downloading ",
    r"^E: (?:Failed to fetch|Unable to)",
    r"Could not resolve host",
    r"ERR_PNPM_(?:FETCH|META_FETCH)",
    r"^\[error\].*(?:Scala Native heap space|java\.lang\.OutOfMemoryError)",
    r"^##\[error\].*exit code (?:137|143)",
)]
BUILD = [re.compile(p) for p in (
    r"^\[error\] Found \d+ unreachable symbols",
    r"^\[error\] \(.*\) Compilation failed",
    r"^\[error\] .*\b\d+ errors? found",
    r"^\[error\] -- (?:\[E\d+\] )?.*Error: ",
    r"^\[error\] .*(?:must be formatted|isn't formatted|not formatted)",
    r"^\[error\] .*LinkingException",
)]


def clean(text):
    """The lines of a log without time stamps and colors"""
    return [STAMP.sub("", ANSI.sub("", line)).rstrip() for line in text.splitlines()]


def strip_name(text):
    """(test name, message) of a failed line. A name may contain ": ", so prefers the known starts of messages"""
    text = re.sub(r" \(\d+(?:\.\d+)?(?:ms|s)\)$", "", text)
    known = re.search(r": (?=Expected |null$|[\w.$]*(?:Exception|Error)\b|\[\w+\] )", text)
    cut = known.start() if known else text.find(": ")
    return (text, "") if cut < 0 else (text[:cut], text[cut + 2:])


def parse(text):
    """The failed and passed tests of a job's log, and why it failed when no test did"""
    lines = clean(text)
    modules, task = {}, None  # suite -> sbt module, of the summary at the end
    for line in lines:
        if found := TASK.match(line):
            task = found[1]
        elif (found := SUMMARY.match(line)) and task:
            modules[found[1]] = task
    by_simple = {name.rsplit(".", 1)[-1]: name for name in modules}
    failures, passed, suite, seconds = [], set(), None, {}
    for i, line in enumerate(lines):
        if found := SUITE.match(line):
            suite = found[1]
        elif found := PASSED.match(line):
            passed.add(found[1])
        elif (found := TOOK.match(line)) and suite:
            seconds[suite] = float(found[1]) / (1000 if found[2] == "ms" else 1)
        elif found := FAILED.match(line):
            name, message = strip_name(found[2])
            # Suites run side by side, so the last header may be of another one. The place of the
            # failure and the summary tell whose test it is
            places, near = SOURCE.findall(line), []
            for later in lines[i + 1:i + 40]:
                if not later.startswith("[error]") or FAILED.match(later):
                    break
                near += [p[0] for p in SOURCE.findall(later)] + FRAME.findall(later)
            named = [by_simple[n] for n in [p[0] for p in places] + near if n in by_simple]
            if named:
                owner = named[0]
            elif len(modules) == 1:
                owner = next(iter(modules))
            elif modules:
                owner = suite if suite in modules else ""  # rather none than a wrong one
            else:
                owner = suite or ""
            place = next((f"{f}.scala:{n}" for f, n in places if owner.endswith("." + f)), "")
            failures.append({"suite": owner, "test": name, "message": message[:500], "place": place,
                             "module": modules.get(owner, ""), "excerpt": lines[max(0, i - 15):i + 25]})
    for failure in failures:
        failure["suite_seconds"] = seconds.get(failure["suite"])
    reason, evidence = other_reason(lines)
    return {"failures": failures, "passed": passed, "reason": reason, "evidence": evidence}


def other_reason(lines):
    """("infrastructure" | "build" | "", its line). Matters only when no test failed"""
    # The workflow's own script is echoed at the start of a step, before its output
    for kind, patterns in (("build", BUILD), ("infrastructure", INFRASTRUCTURE)):
        for line in lines:
            if any(p.search(line) for p in patterns):
                return kind, line[:300]
    return "", ""


def safe_class(name):
    """A suite name may go into an sbt command only in this form"""
    return bool(re.fullmatch(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)+", name or ""))


def safe_module(name):
    return bool(re.fullmatch(r"[A-Za-z]\w*", name or ""))


def safe_filter(name):
    """The longest part of a test's name that can be quoted in an sbt command, or "" """
    part = max(re.findall(r"[A-Za-z0-9][A-Za-z0-9 ,_.]*[A-Za-z0-9]", name), key=len, default="")
    return part if len(part) >= 12 else ""
