"""Runs one remote test run on this machine: containers, the machine lock, and results.
Started over ssh by ../remote-test. See design/testing.md"""
import fcntl
import hashlib
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import traceback
import xml.etree.ElementTree as ET
from pathlib import Path

BIN = Path(__file__).resolve().parent
ROOT = BIN.parent.parent
SHARDS = ["engine-io", "engine", "others"]
COMPILE_LIMIT, TEST_LIMIT = 10 * 60, 18 * 60  # seconds
KEEP_DAYS = 14
MAX_HOME_GB = 8

config = {"lock": str(ROOT / "machine.lock"), "slots": 3}
if (ROOT / "config.json").exists():
    config.update(json.loads((ROOT / "config.json").read_text()))

run_id = f"{os.getpid()}-{int(time.time())}"
work = ROOT / "work" / run_id
logs = ROOT / "logs" / run_id
containers = set()
status = {}


def say(*words):
    print(time.strftime("%H:%M:%S"), *words, flush=True)


def record(**changes):
    """Tells the monitor (scripts/monitor) what this run does. Losing it must not end the run"""
    if "WVLET_TASK_LOCK" in os.environ:
        return  # a task of the job queue, which tells more about it
    status.update(changes)
    try:
        part = logs / "status.json.part"
        part.write_text(json.dumps(status))
        part.rename(logs / "status.json")
    except OSError:
        pass


def now():
    return int(time.time() * 1000)


def leave(code):
    """Ends the run. os._exit, as a thread may be blocked on the machine lock"""
    try:
        sys.stdout.flush()
    except BrokenPipeError:
        pass  # the ssh client is gone
    if status:
        record(state="ended", waits_for="", ended_at=now(),
               result={0: "passed", 130: "canceled"}.get(code, "failed"))
    for name in list(containers):
        subprocess.run(["docker", "kill", name], capture_output=True)
    shutil.rmtree(work, ignore_errors=True)
    subprocess.run(["git", "-C", ROOT / "repo.git", "update-ref", "-d", ref], capture_output=True)
    os._exit(code)


def sh(*command):
    return subprocess.run([str(c) for c in command], check=True, capture_output=True, text=True).stdout.strip()


def lock_users(path):
    """(shared, waiting): whether tests hold the machine lock, and whether a benchmark waits for it"""
    inode, shared, waiting = str(os.stat(path).st_ino), False, False
    for line in Path("/proc/locks").read_text().splitlines():
        fields = line.split()
        blocked = fields[1] == "->"
        kind, _, mode, _, where = fields[2:7] if blocked else fields[1:6]
        if kind == "FLOCK" and where.split(":")[-1] == inode:
            waiting |= blocked and mode == "WRITE"
            shared |= not blocked and mode == "READ"
    return shared, waiting


def wait_for(acquire, what):
    """Runs a blocking lock call, reporting now and then so that a closed ssh connection ends the run"""
    done, start, errors = threading.Event(), time.time(), []

    def run():
        try:
            acquire()
        except Exception as e:
            errors.append(e)
        done.set()

    threading.Thread(target=run, daemon=True).start()
    if not done.wait(2):
        say("waiting for", what)
        while not done.wait(60):
            say(f"still waiting for {what} ({(time.time() - start) / 60:.0f} min)")
    if errors:
        raise errors[0]


def take_slot(held):
    files = [open(ROOT / f"slot-{i}.lock", "w") for i in range(config["slots"])]
    while True:
        for f in files:
            try:
                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
                held.append(f)
                return
            except BlockingIOError:
                pass
        time.sleep(1)


def share_machine(held):
    f = open(config["lock"], "a")
    # Tests join tests that already run, but not past a waiting benchmark: it would never get its turn
    while lock_users(config["lock"]) == (True, True):
        time.sleep(1)
    fcntl.flock(f, fcntl.LOCK_SH)
    held.append(f)


def start(step, source, home, cpus, memory, args=()):
    name = f"wvlet-test-{run_id}-{step}"
    containers.add(name)
    # A container doesn't inherit them. The job queue's runner takes cores away while a benchmark uses them
    cores = ",".join(map(str, sorted(os.sched_getaffinity(0))))
    log = open(logs / f"{step}.log", "w")
    process = subprocess.Popen(
        ["docker", "run", "--rm", "--init", "--name", name, "--cpus", str(cpus), "--cpuset-cpus", cores,
         "--memory", memory, "--memory-swap", memory, "--pids-limit", "8192", "--cap-drop", "ALL",
         "--security-opt", "no-new-privileges",
         "-e", "CI=true", "-e", "HOME=/home/ci", "-e", "USER=ci", "-e", "LOGNAME=ci",
         "-v", f"{source}:/work", "-v", f"{home}:/home/ci", "-v", f"{BIN}/in-container.sh:/run.sh:ro",
         image, "bash", "/run.sh", step, *args],
        stdout=log, stderr=subprocess.STDOUT)
    return name, process


def finish(steps, limit):
    """Waits for the containers: step -> whether it succeeded"""
    begin = said = time.time()
    result = {}
    record(step=", ".join(steps))
    while len(result) < len(steps):
        for step, (name, process) in steps.items():
            if step in result:
                continue
            timed_out = process.poll() is None and time.time() - begin > limit
            if timed_out:
                subprocess.run(["docker", "kill", name], capture_output=True)
                process.wait()
            if process.returncode is not None:
                containers.discard(name)
                result[step] = process.returncode == 0 and not timed_out
                state = "timed out" if timed_out else "ok" if result[step] else "FAILED"
                say(f"{step}: {state} ({(time.time() - begin) / 60:.1f} min)")
                said = time.time()
        if time.time() - said > 60:
            say("running:", ", ".join(s for s in steps if s not in result))
            said = time.time()
        time.sleep(0.5)
    return result


def reports(source, since):
    """The number of tests in the JUnit reports written since then, of skipped ones, the failures, and the classes"""
    tests, skipped, failures, classes = 0, 0, [], set()
    for folder, _, files in os.walk(source):
        if not folder.endswith("test-reports"):
            continue
        for file in (Path(folder, f) for f in files if f.startswith("TEST-") and f.endswith(".xml")):
            if file.stat().st_mtime < since:
                continue
            try:
                root = ET.parse(file).getroot()
            except ET.ParseError:  # its writer was killed
                failures.append(f"unreadable report {file.name}")
                continue
            for case in root.iter("testcase"):
                classes.add(root.get("name"))
                tests += 1
                skipped += case.find("skipped") is not None
                if case.find("failure") is not None or case.find("error") is not None:
                    failures.append(f"{case.get('classname')}: {case.get('name')}")
    return tests, skipped, sorted(failures), classes


def unmatched(commands, classes):
    """The patterns of testOnly commands that no class with a test matches: sbt succeeds without running any"""
    missing = []
    for command in ";".join(commands).split(";"):
        test_only = re.match(r"(?:.*[\s/])?testOnly(?:\s+(.*))?$", re.split(r"\s--(?:\s|$)", command)[0].strip(), re.DOTALL)
        if test_only:
            patterns = [p for p in (test_only[1] or "").split() if not p.startswith("-")] or ["*"]
            missing += [p for p in patterns
                        if not any(re.fullmatch(".*".join(map(re.escape, p.split("*"))), c) for c in classes)]
    return missing


def show_errors(step):
    lines = [(re.sub(r"\x1b\[[0-9;]*m", "", line), line)
             for line in (logs / f"{step}.log").read_text(errors="replace").splitlines()]
    # The job queue shows colors, or removes them where they aren't wanted
    colored = "WVLET_TASK_LOCK" in os.environ
    for plain, line in ([x for x in lines if x[0].startswith("[error]")] or lines)[-25:]:
        print("   ", f"{line}\x1b[0m" if colored and len(plain) <= 300 else plain[:300])


def clean_up():
    """Removes what killed runs left, and old logs"""
    for folder in (ROOT / "work").iterdir():
        if not Path("/proc", folder.name.split("-")[0]).exists():
            names = sh("docker", "ps", "-q", "--filter", f"name=wvlet-test-{folder.name}-").split()
            if names:
                subprocess.run(["docker", "kill", *names], capture_output=True)
            shutil.rmtree(folder, ignore_errors=True)
    old = time.time() - KEEP_DAYS * 86400
    for folder in (ROOT / "logs").iterdir():
        try:
            if folder.stat().st_mtime < old:
                shutil.rmtree(folder, ignore_errors=True)
        except FileNotFoundError:
            pass  # another run removed it
    for line in sh("git", "-C", ROOT / "repo.git", "for-each-ref", "--format=%(committerdate:unix) %(refname)", "refs/runs").splitlines():
        created, name = line.split()
        if int(created) < old:
            subprocess.run(["git", "-C", ROOT / "repo.git", "update-ref", "-d", name], capture_output=True)


def keep_home(home):
    """Makes this run's downloads and compile cache the start of the next runs"""
    if int(sh("du", "-s", "--block-size=1G", home).split()[0]) > MAX_HOME_GB:
        shutil.rmtree(home / ".cache" / "sbt", ignore_errors=True)
    with open(ROOT / "home.lock", "w") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        old = work / "old-home"
        if (ROOT / "home").exists():
            (ROOT / "home").rename(old)
        home.rename(ROOT / "home")


def main(args):
    full = args[0] == "--full"
    if full and set(args[1:]) - {"--force"} or not full and any(a.startswith("--") for a in args):
        say("Unknown option in:", *args)
        return 2
    for folder in ("work", "logs", "passed"):
        (ROOT / folder).mkdir(exist_ok=True)
    clean_up()
    tree = sh("git", "-C", ROOT / "repo.git", "rev-parse", f"{commit}^{{tree}}")
    passed = ROOT / "passed" / f"{tree}-{BIN.name}"
    if full and passed.exists() and "--force" not in args:
        say("These sources already passed:", passed.read_text())
        return 0
    work.mkdir()
    logs.mkdir()
    say("logs:", logs)
    record(state="waiting", waits_for="a test slot", command=args, queued_at=now())
    # Before the machine lock: cached after the first build, and slow only when the Dockerfile changes
    with open(ROOT / "image.lock", "w") as f:
        # Two builds of the same new image at once fail
        wait_for(lambda: fcntl.flock(f, fcntl.LOCK_EX), "the image build of another run")
        sh("docker", "build", "-q", "-t", image, "--build-arg", f"CI_UID={os.getuid()}", "--build-arg",
           f"CI_GID={os.getgid()}", BIN)
    held = []
    # In a task of the job queue its runner has the lock, and the queue limits how many tests run
    if not os.environ.get("WVLET_TASK_LOCK"):
        wait_for(lambda: take_slot(held), "a free test slot")
        record(waits_for="the machine")
        wait_for(lambda: share_machine(held), "the machine")
    record(state="running", waits_for="", started_at=now())

    source, home = work / "source", work / "home"
    sh("git", "clone", "-q", "--no-checkout", ROOT / "repo.git", source)
    sh("git", "-C", source, "fetch", "-q", "origin", ref)
    sh("git", "-C", source, "checkout", "-q", "--detach", commit)
    with open(ROOT / "home.lock", "w") as f:
        fcntl.flock(f, fcntl.LOCK_SH)
        if (ROOT / "home").exists():
            sh("cp", "-a", ROOT / "home", home)
        else:
            home.mkdir()

    begin = time.time()
    if full:
        if not finish({"compile": start("compile", source, home, 8, "24g")}, COMPILE_LIMIT)["compile"]:
            show_errors("compile")
            return 1
        folders, steps = {}, {}
        for shard in SHARDS:
            folders[shard] = work / shard
            sh("cp", "-a", source, folders[shard])
            sh("cp", "-a", home, work / f"{shard}-home")
        keep_home(home)
        since = time.time() - 1
        for shard in SHARDS:
            steps[shard] = start(shard, folders[shard], work / f"{shard}-home", 6, "16g")
    else:
        since = time.time() - 1
        folders = {"sbt": source}
        steps = {"sbt": start("sbt", source, home, 6, "16g", args)}

    ok, tests, skipped = True, 0, 0
    for step, succeeded in finish(steps, TEST_LIMIT + (0 if full else COMPILE_LIMIT)).items():
        count, skips, failures, classes = reports(folders[step], since)
        # A plain test runs nothing when all its classes are cached, which is fine
        missing = [] if full else unmatched(args, classes)
        tests, skipped = tests + count, skipped + skips
        for failure in failures:
            say("FAILED", failure)
        if not succeeded:
            say(f"{step}'s errors, from {logs / step}.log:")
            show_errors(step)
        elif failures or missing or full and count == 0:
            say(f"{step}: " + ("failures in the reports" if failures else
                               " ".join(["no test ran", *(["for", *missing] if missing else [])])))
            succeeded = False
        ok &= succeeded
    if not full and home.exists():
        keep_home(home)
    summary = f"{tests} tests, {skipped} skipped, {(time.time() - begin) / 60:.1f} min"
    say("PASSED" if ok else "FAILED", summary)
    if full and ok:
        passed.write_text(f"{time.strftime('%Y-%m-%d %H:%M')}, {summary}")
    return 0 if ok else 1


if __name__ == "__main__":
    commit, ref = sys.argv[1:3]
    image = "wvlet-test:" + hashlib.sha256((BIN / "Dockerfile").read_bytes()).hexdigest()[:12]
    for s in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(s, lambda *_: leave(130))
    code = 1
    try:
        code = main(sys.argv[3:])
    except subprocess.CalledProcessError as e:
        say("ERROR", " ".join(map(str, e.cmd)), e.stderr[-1500:])
    except BrokenPipeError:
        code = 130  # the ssh client is gone
    except Exception:
        say("ERROR", traceback.format_exc())
    finally:
        leave(code)
