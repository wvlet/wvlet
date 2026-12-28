"""The rules that a repair of a flaky test must keep, and the text of its pull request.

  python3 scripts/flaky/repair.py check repair.patch
  python3 scripts/flaky/repair.py scan <file>...
  python3 scripts/flaky/repair.py body <folder>

It judges a patch as text and runs none of it, so it can't see every way to weaken a test. That is why
a person reviews each pull request. See design/testing.md"""
import collections
import json
import re
import sys
from pathlib import Path

MAX_FILES, MAX_LINES = 5, 200
ALLOWED = re.compile(r"wvlet-[\w-]+/(?:[\w.$-]+/)*[\w$-]+\.scala")
# Ratchets, floors, known differences, and lists of what tests leave out
LISTS = re.compile(r"Floors|Known|Accepted|Coverage|Threshold|Tolerated|Exclu|Skip", re.I)
ASSERTION = re.compile(r"\bshould[A-Z]\w*|\bintercept\s*\[|\bassert\w*\s*\(|\bfail\s*\(|\btest\s*\(")
OPERAND_NEXT = re.compile(r"\bshould[A-Z]\w*\s*$")  # what is expected is on the next line
EXCEPTIONS = re.compile(r"\bfloors?\b|\bknown[A-Z]\w*|\btolerat\w*|\bratchet\w*|\baccepted\b", re.I)
CONTROL = re.compile(r"[\x00-\x08\x0b-\x1f\x7f\x85\u2028\u2029\u202a-\u202e\u2066-\u2069]")
# What makes a failure disappear without its cause
HIDES = re.compile(
    r"\b(?:Flaky|Integration)\b|\b(?:ignore|pending|pendingUntil|cancel|skip)\s*\(|\bpending\b|\bretr(?:y|ies)\w*|\bRetry\w*"
    r"|\bexclude\w*|\bassume\s*\(|sys\.env|System\.getenv|\bcase _\s*(?::\s*\w+)?\s*=>\s*(?:\(\))?$|NonFatal|Thread\.sleep"
    r"|/\*|\*/|\bif\s*\(?\s*(?:false|true)\b|\breturn\b|\bcatch\b|\bThrowable\b|\bAssertion\w*|\bTry\s*[({]", re.I)
SECRET = re.compile(r"sk-ant-|gh[a-z]_\w{20}|github_pat_|BEGIN [A-Z ]*PRIVATE KEY")
LOOK = re.compile(r"\b\d+(?:\.\d+)?\s*[,.)]|\b(?:seconds|millis|timeout|deadline)\b", re.I)


def squeeze(line):
    return re.sub(r"\s+", " ", line.strip())


def check(patch):
    """(what forbids the patch, what a reviewer should look at)"""
    bad, look, files = [], [], []
    if SECRET.search(patch):
        return ["it has something that looks like a credential"], []
    if CONTROL.search(patch):
        return ["it has a control character"], []
    removed, added = [], []
    in_hunk, before_it = False, ""  # the previous line of the old file
    for line in patch.split("\n"):
        if in_hunk and line[:1] in ("-", " ", "+") and EXCEPTIONS.search(line) or line.startswith("@@") and EXCEPTIONS.search(line):
            bad.append(f"it changes something near limits or exceptions of tests: {line[:120]}")
        if line.startswith("diff --git "):
            in_hunk = False
            found = re.fullmatch(r"diff --git a/(\S+) b/(\S+)", line)
            if not found or found[1] != found[2]:
                bad.append(f"it renames a file, or its name is unusual: {line[:120]}")
                continue
            files.append(found[1])
            if not ALLOWED.fullmatch(found[1]) or ".." in found[1]:
                bad.append(f"it changes {found[1]}: only Scala files of the wvlet-* modules may change")
            elif LISTS.search(found[1].rsplit("/", 1)[-1]):
                bad.append(f"it changes {found[1]}, which holds limits or exceptions of tests")
        elif line.startswith("@@"):
            in_hunk, before_it = True, ""
        elif not in_hunk:
            if re.match(r"(?:deleted file|new file|old mode|new mode|rename|copy|similarity|GIT binary|Binary)", line):
                bad.append(f"it does more than edit files: {line[:80]}")
        elif line.startswith("-"):
            if OPERAND_NEXT.search(before_it) and not ASSERTION.search(line):
                bad.append(f"it changes what a check expects: {squeeze(line[1:])[:160]}")
            removed.append(line[1:])
            before_it = line
        elif line.startswith("+"):
            added.append(line[1:])
        elif line.startswith(" "):
            before_it = line
    if not files or not (removed or added):
        return ["it changes nothing"], []
    if len(set(files)) > MAX_FILES or len(removed) + len(added) > MAX_LINES:
        bad.append(f"it is too large: {len(set(files))} files and {len(removed) + len(added)} lines")
    left = collections.Counter(map(squeeze, added))
    for line in removed:
        if ASSERTION.search(line):
            if left[squeeze(line)]:
                left[squeeze(line)] -= 1
            else:
                bad.append(f"it changes or removes a check: {squeeze(line)[:160]}")
    before = collections.Counter(map(squeeze, removed))
    for line in added:
        if before[squeeze(line)]:
            before[squeeze(line)] -= 1
        elif found := HIDES.search(line if '"' in line else line.split("//")[0]):
            bad.append(f"it may hide a failure ({found[0].strip()}): {squeeze(line)[:160]}")
        elif LOOK.search(line):
            look.append(squeeze(line)[:160])
    look += [f"no longer there: {squeeze(line)[:140]}" for line in removed if re.search("expect", line, re.I)]
    if any("/src/main/" in f for f in files):
        look.insert(0, "it changes product code, not only a test")
    return bad, look


def read_patch(path):
    """Without turning a carriage return into a line of its own"""
    return path.read_bytes().decode()


def fenced(text, limit=6000):
    """Text of a log or an agent as a code block that it can't leave"""
    text = re.sub(r"[^\S\n\t]|[\x00-\x08\x0b-\x1f\x7f]", " ", str(text))[:limit]
    return "~~~text\n" + text.replace("~~~", "~ ~ ~") + "\n~~~"


def body(folder):
    """The title and the text of the pull request"""
    read = lambda name: json.loads((folder / name).read_text())
    candidate, before, after = read("candidate.json"), read("before.json"), read("after.json")
    diagnosis = (folder / "diagnosis.md").read_text()
    if SECRET.search(diagnosis + json.dumps(candidate)):
        raise SystemExit("The diagnosis has something that looks like a credential")
    look = check(read_patch(folder / "repair.patch"))[1]
    name = candidate["suite"].rsplit(".", 1)[-1]
    failure = candidate["failures"][-1]
    links = "\n".join(f"- {f['url']} ({f['job']}, {f['sha'][:9]})" for f in candidate["failures"][:10])
    chance = (1 - before["failed"] / before["runs"]) ** after["runs"]
    text = f"""A draft by the flaky-test automation (`.github/workflows/flaky-tests.yml`). It is ready only after full CI has passed on this branch and a maintainer has reviewed the cause. The automation never merges it.

## The test

{fenced(candidate['suite'] + ': ' + candidate['test'], 500)}

Failures on CI:

{links}

{fenced(chr(10).join(failure['excerpt']), 4000)}

## Reproduction

| Commit | Runs | Failed |
| --- | --- | --- |
| {before['commit'][:9]} (develop) | {before['runs']} | {before['failed']} |
| with this fix | {after['runs']} | {after['failed']} |

Without a fix, {after['runs']} runs would all pass with a probability of {chance:.1%}. Half of the calls had busy cores. To run it: `{before['command'].replace('`', ' ')}`

## Cause, as the agent explains it

Written by a coding agent that read the log above. Check it before you trust it.

{fenced(diagnosis)}
"""
    if look:
        text += "\n## Look at these lines\n\n" + fenced("\n".join(look), 3000) + "\n"
    return f"fix: Repair the flaky {name}, so that CI fails only for real reasons", text


def main():
    if len(sys.argv) < 3 or sys.argv[1] not in ("check", "scan", "body"):
        raise SystemExit(__doc__)
    if sys.argv[1] == "scan":
        # Artifacts of a public repository are public
        found = [f for f in sys.argv[2:] if Path(f).exists() and SECRET.search(Path(f).read_text(errors="replace"))]
        print("\n".join(f"{f} has something that looks like a credential" for f in found))
        return 1 if found else 0
    path = Path(sys.argv[2])
    if sys.argv[1] == "check":
        bad, look = check(read_patch(path))
        for line in bad:
            print("Refused:", line)
        for line in look:
            print("Look at:", line)
        return 1 if bad else 0
    title, text = body(path)
    (path / "title.txt").write_text(title)
    (path / "body.md").write_text(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
