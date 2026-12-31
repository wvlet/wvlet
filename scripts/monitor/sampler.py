"""Prints what this machine does, one JSON line per sample. Runs on Linux with Python 3 alone.
collect.py sends it over ssh, and then it ends when its output closes. install.py keeps it running, and then
it writes to files. It only reads the machine. See design/monitoring.md"""
import http.client
import json
import os
import re
import shlex
import socket
import subprocess
import sys
import time
from pathlib import Path

MAX_COMMAND = 500  # characters
MAX_FOLDER = 200
MAX_TASKS = 25  # per sample: a statement must stay under the server's limit of 64 KB
MAX_FINISHED = 10  # per sample; the next ones report the rest
FINISHED_DAYS = 14
SPOOL_DAYS = 60
MAX_LOG = 512 * 1024  # bytes, from the end

SECRET_NAME = (r"(?<![\w.-])[\w.-]*(?:token|secret|passw|pwd|credential|api[-_]?key|access[-_]?key|private[-_]?key|auth)"
               r"[\w.-]*")
# In quotes, in the escaped quotes of JSON within a string, in quotes that don't close on this line, or a word
VALUE = r"""(?:'[^']*'|"[^"]*"|\\"[^"\\]*|['"].*|[^\s'"&;|]+)"""
SECRETS = [
    (re.compile(r"(?i)(authorization['\"]?\s*[=:]\s*['\"]?)[^'\"]+"), r"\1***"),
    (re.compile(rf"(?i)({SECRET_NAME}\\?['\"]?\s*[=:]\s*)(?:(?:bearer|basic)\s+)?{VALUE}"), r"\1***"),
    (re.compile(rf"(?i)({SECRET_NAME}\s+){VALUE}"), lambda m: m[1] + "***" if m[1].startswith("-") else m[0]),
    (re.compile(rf"(?i)(\b(?:sshpass|mysql\w*|mariadb\w*|login)\b[^|;&]*?\s-p\s*){VALUE}"), r"\1***"),
    (re.compile(r"(?<!\S)((?:-u|--user|--proxy-user)[\s=]*['\"]?[^\s:'\"/]+:)[^\s'\"]+"), r"\1***"),
    (re.compile(r"(?i)\b(bearer|basic)\s+[\w.~+/=-]{8,}"), r"\1 ***"),
    (re.compile(r"(://)[^/\s@]+@"), r"\1***@"),
    (re.compile(r"\b(?:gh[a-z]_|github_pat_|sk-|xox[a-z]-|glpat-|AKIA|AIza|eyJ)[\w.-]{8,}"), "***"),
    # A long word that mixes cases and digits, unlike a path, a branch, or a commit
    (re.compile(r"(?<![\w/.+=-])(?=[\w+=-]*\d)(?=[\w+=-]*[a-z])(?=[\w+=-]*[A-Z])[\w+=-]{32,}(?![\w/.])"), "***"),
]


# The key may have lost its first or last line
PRIVATE_KEY = re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----[^-]*(?:-----END [A-Z ]*PRIVATE KEY-----)?|"
                         r"\A[\w+/=\s]*-----END [A-Z ]*PRIVATE KEY-----")


RESET = "\x1b[0m"
COLOR = re.compile(r"\x1b\[[0-9;:]{0,60}m")
# A color, or something else that a terminal would act on: other sequences, strings such as links, control characters
TERMINAL = re.compile(rf"({COLOR.pattern})|\x1b\[[0-?]*[ -/]*[@-~]?|\x1b[\]PX^_][^\x07\x1b\x9c\n]*(?:\x07|\x1b\\|\x9c)?|"
                      r"\x1b[ -/]*[0-~]?|[\x00-\x08\x0b-\x1f\x7f-\x9f]")


def only_colors(text):
    """The output of a command, with no other escape sequences or control characters than colors. Leaves out the
    codes that another one undoes before any text, as CI logs are full of them"""
    # The codes since the last text, and whether that text had a style
    parts, end, codes, styled = [], 0, "", False
    for m in TERMINAL.finditer(text):
        if m.start() > end:
            styled = codes != RESET if codes else styled
            parts += [codes, text[end:m.start()]]
            codes = ""
        end = m.end()
        if m[1] in ("\x1b[m", RESET):
            codes = RESET if styled else ""
        elif m[1]:
            codes += m[1]
    return "".join([*parts, codes, text[end:]])


def redact_colored(line):
    """The line without secrets. What a terminal acts on can be within a secret, and it can be all that separates one
    from the word before it, so this looks at the text in several ways. A line with a secret has its colors at its end"""
    joined = TERMINAL.sub("", line)
    if joined == line:
        return redact(line)
    views = [joined, TERMINAL.sub(" ", line), re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", line)]
    found = [clean for clean, view in ((redact(v), v) for v in views) if clean != view]
    if not found:
        return line
    same = len({re.sub(r"\s", "", TERMINAL.sub("", clean)) for clean in found}) == 1
    return (found[0] if same else "***") + "".join(COLOR.findall(line))


def redact_log(text):
    """The output of a command with its colors, and without secrets"""
    lines, plain = text.split("\n"), TERMINAL.sub("", text)
    keys = {}
    for m in PRIVATE_KEY.finditer(plain):
        first = plain.count("\n", 0, m.start())
        keys.update(dict.fromkeys(range(first, first + m[0].count("\n") + 1), ""))
        keys[first] = "***\n"
    return only_colors("".join(keys[i] if i in keys else redact_colored(line) + "\n" for i, line in enumerate(lines))[:-1])


def redact(text):
    for pattern, replacement in SECRETS:
        text = pattern.sub(replacement, text)
    return text


def command_text(argv):
    """The command line without secrets, on one line"""
    words, size = [], 0
    for word in argv:
        if len(word) > 4 * MAX_COMMAND:
            # Cut before the patterns run, and not within a word, which could leave half a secret
            word = re.sub(r"\S*$", "", word[:4 * MAX_COMMAND]) + "…"
        name = re.match(r"([\w.-]+)=", word)
        if words and words[-1].startswith("-") and re.fullmatch(rf"(?i){SECRET_NAME}", words[-1]):
            word = "***"
        elif name and re.fullmatch(rf"(?i){SECRET_NAME}", name[1]):
            word = name[0] + "***"
        words.append(word if word.endswith("***") else redact(word))
        size += len(word)
        if size > 4 * MAX_COMMAND:
            break
    # Redacted as one text too, for a secret that spans words
    text = redact(" ".join(w if re.fullmatch(r"[\w@%+=:,./*$~-]+", w) else shlex.quote(w) for w in words))
    text = re.sub(r"[\s\x00-\x1f\x7f]+", " ", text).strip()
    return text if len(text) <= MAX_COMMAND else text[:MAX_COMMAND - 1] + "…"


def flock_command(argv):
    """What `flock [options] <file> <command>` runs, or None when it locks a file its caller opened"""
    rest = argv[1:]
    while rest and rest[0].startswith("-"):
        takes_value = rest[0] in ("-w", "--wait", "--timeout", "-E", "--conflict-exit-code")
        rest = rest[2 if takes_value else 1:]
    if len(rest) < 2:
        return None
    return rest[2:] if rest[1] in ("-c", "--command") else rest[1:]


class Machine:
    """Reads /proc under a root folder, so that tests can use recorded files"""

    def __init__(self, root="/", now=time.time):
        self.root, self.now = Path(root), now
        self.ticks = os.sysconf("SC_CLK_TCK")
        self.boot = now() - float(self.read("proc/uptime").split()[0])

    def read(self, path):
        return (self.root / path).read_text(errors="replace")

    def stat(self, pid):
        """(parent, start in ticks since boot), or None when the process is gone"""
        try:
            fields = self.read(f"proc/{pid}/stat").rsplit(")", 1)[1].split()
            return None if fields[0] == "Z" else (int(fields[1]), int(fields[19]))
        except (OSError, IndexError):
            return None

    def argv(self, pid):
        try:
            return self.read(f"proc/{pid}/cmdline").rstrip("\0").split("\0")
        except OSError:
            return []

    def is_queued(self, pid):
        """Whether the runner of the job queue started it and holds the machine's lock for it"""
        try:
            return re.search(r"(?:^|\0)WVLET_TASK_LOCK=[^\0]", self.read(f"proc/{pid}/environ")) is not None
        except OSError:
            return False

    def folder(self, pid):
        try:
            return os.readlink(self.root / f"proc/{pid}/cwd")[:MAX_FOLDER]
        except OSError:
            return None

    def started(self, pid):
        stat = self.stat(pid)
        return stat and int((self.boot + stat[1] / self.ticks) * 1000)

    def first_child_start(self, pid):
        try:
            children = self.read(f"proc/{pid}/task/{pid}/children").split()
        except OSError:
            return None
        return min((s for s in map(self.started, children) if s), default=None)

    def lock_records(self, path):
        """(pid, exclusive, waiting) of each user of a lock file"""
        try:
            status = os.stat(self.root / path.lstrip("/"))
        except OSError:
            return []
        file = f"{os.major(status.st_dev):02x}:{os.minor(status.st_dev):02x}:{status.st_ino}"
        records = []
        for line in self.read("proc/locks").splitlines():
            fields = line.split()
            waiting = fields[1] == "->"
            kind, _, mode, pid, where = fields[2:7] if waiting else fields[1:6]
            if kind == "FLOCK" and where == file:
                records.append((int(pid), mode == "WRITE", waiting))
        return records

    def openers(self, path):
        """The processes that have a file open, oldest first. Slow, as it looks at every process"""
        found = []
        for folder in (self.root / "proc").iterdir():
            if folder.name.isdigit():
                try:
                    if any(os.readlink(fd) == path for fd in (folder / "fd").iterdir()):
                        stat = self.stat(folder.name)
                        if stat:
                            found.append((stat[1], int(folder.name)))
                except OSError:
                    pass  # it ended, or belongs to another user
        return [pid for _, pid in sorted(found)]


class Tasks:
    def __init__(self, machine, host, locks, test_dir):
        self.machine, self.host, self.locks, self.test_dir = machine, host, locks, test_dir
        self.owners = {}  # the pid of a lock record -> (the process that locks, the task's id)
        self.reported = {}  # the task's id of a finished test run -> the time of its status file

    def sample(self):
        runs, changes = self.test_runs()
        tasks, seen = list(runs.values()), set()
        for path in self.locks:
            records = self.machine.lock_records(path)
            waiters = {pid for pid, _, waiting in records if waiting}
            waiters |= {stat[0] for stat in map(self.machine.stat, waiters) if stat}
            for pid, exclusive, waiting in records:
                seen.add(pid)
                if pid in runs:
                    runs[pid]["mode"] = "exclusive" if exclusive else "shared"
                else:
                    tasks.append(self.lock_user(path, pid, exclusive, waiting, waiters))
        self.owners = {pid: owner for pid, owner in self.owners.items() if pid in seen}
        # Unfinished ones first, should there be too many
        tasks = sorted(tasks, key=lambda t: t["state"] == "ended")[:MAX_TASKS]
        for task in tasks:
            if task["id"] in changes:
                self.reported[task["id"]] = changes[task["id"]]
        return tasks

    def lock_user(self, path, pid, exclusive, waiting, waiters):
        m = self.machine
        task = {"kind": "lock", "state": "waiting" if waiting else "running", "pid": pid,
                "mode": "exclusive" if exclusive else "shared", "waits_for": "the machine" if waiting else ""}
        argv, stat = m.argv(pid), m.stat(pid)
        is_flock = bool(argv) and os.path.basename(argv[0]) == "flock"
        command, owner = argv, pid
        last_owner, task_id = self.owners.get(pid, (None, None))
        if is_flock:
            task["queued_at"] = m.started(pid)
            command = flock_command(argv)
            if command is None:  # `flock 9`, run by the script that opened the file
                owner = stat[0] if stat else pid
                command = m.argv(owner)
            elif not waiting:
                task["started_at"] = m.first_child_start(pid)
        elif stat is None:
            # That flock ended, and its script or its command still has the lock
            owner = last_owner
            if owner is None or m.stat(owner) is None:
                owner = next((p for p in m.openers(path) if p not in waiters), pid)
            command = m.argv(owner)
        owner_stat = m.stat(owner)
        # The pid of the lock's record, as a script may take the lock several times
        task["id"] = task_id or f"{self.host}/{pid}-{owner_stat[1] if owner_stat else 0}"
        self.owners[pid] = (owner, task["id"])
        task["command"] = command_text(command) or "(unknown process)"
        task["folder"] = m.folder(owner)
        return task

    def test_runs(self):
        """The runs of scripts/remote-test by their pid: live ones, and those that finished and aren't
        reported yet. Also the times of the status files of the finished ones, by the task's id"""
        runs, changes = {}, {}
        if not self.test_dir:
            return runs, changes
        logs = self.machine.root / self.test_dir.lstrip("/") / "logs"
        try:
            folders = [f for f in logs.iterdir() if re.fullmatch(r"\d+-\d+", f.name)]
        except OSError:
            return runs, changes
        for folder in folders:
            pid, created = map(int, folder.name.split("-"))
            argv = self.machine.argv(pid)
            alive = any(a.endswith("/host.py") for a in argv[:3])
            task = {"id": f"{self.host}/test-{folder.name}", "kind": "remote-test", "pid": pid,
                    "log_path": f"{self.test_dir}/logs/{folder.name}"}
            try:
                file = folder / "status.json"
                changed = file.stat().st_mtime
                status = json.loads(file.read_text())
            except (OSError, ValueError):
                if not alive:
                    continue  # of a version that keeps no status: nothing tells how it ended
                if self.machine.is_queued(pid):
                    continue  # the server's queue tells about it
                changed, status = None, self.old_status(pid, created, argv, folder)
            if status["state"] == "ended" or not alive:
                old = changed < self.machine.now() - FINISHED_DAYS * 86400
                if old or self.reported.get(task["id"]) == changed or len(changes) == MAX_FINISHED:
                    continue
                changes[task["id"]] = changed
            if status["state"] != "ended" and not alive:
                status.update(state="ended", result="lost", ended_at=int(changed * 1000))
            task.update({k: status.get(k) for k in
                         ("state", "waits_for", "step", "result", "queued_at", "started_at", "ended_at")})
            task["command"] = command_text(["remote-test", *status["command"]])
            runs[pid if task["state"] != "ended" else folder.name] = task
        return runs, changes

    def old_status(self, pid, created, argv, folder):
        records = [r for path in self.locks for r in self.machine.lock_records(path) if r[0] == pid]
        holds = any(not waiting for _, _, waiting in records)
        steps = sorted(folder.glob("*.log"), key=lambda f: f.stat().st_mtime)
        return {"state": "running" if holds else "waiting", "waits_for": "" if holds else "the machine",
                "step": steps[-1].stem if steps else "", "queued_at": created * 1000,
                "command": argv[4:]}  # python3 host.py <commit> <ref> <arguments>


class Load:
    def __init__(self, machine, disk):
        self.machine, self.disk = machine, disk
        self.cpu, self.container_cpu, self.gpu = None, {}, True

    def host(self):
        read = self.machine.read
        memory = {k: int(v.split()[0]) * 1024 for k, v in
                  (line.split(":") for line in read("proc/meminfo").splitlines())}
        loads = [float(x) for x in read("proc/loadavg").split()[:3]]
        disk = os.statvfs(self.disk)
        sample = {"cpu_percent": self.cpu_percent(), "load1": loads[0], "load5": loads[1], "load15": loads[2],
                  "memory_used_bytes": memory["MemTotal"] - memory["MemAvailable"],
                  "swap_used_bytes": memory["SwapTotal"] - memory["SwapFree"],
                  "disk_used_bytes": (disk.f_blocks - disk.f_bfree) * disk.f_frsize,
                  "disk_total_bytes": disk.f_blocks * disk.f_frsize}
        sample.update(self.gpu_load())
        return sample, memory["MemTotal"]

    def cpu_percent(self):
        """The share of all CPUs in use since the last sample; none for the first one"""
        times = [int(x) for x in self.machine.read("proc/stat").splitlines()[0].split()[1:9]]
        total, idle = sum(times), times[3] + times[4]
        last, self.cpu = self.cpu, (total, idle)
        if last is None or total <= last[0]:
            return None
        return round(100 * (1 - (idle - last[1]) / (total - last[0])), 1)

    def gpu_load(self):
        names = ("gpu_percent", "gpu_watts", "gpu_celsius")
        if not self.gpu:
            return {}
        try:
            out = subprocess.run(
                ["nvidia-smi", "--query-gpu=utilization.gpu,power.draw,temperature.gpu", "--format=csv,noheader,nounits"],
                capture_output=True, text=True, timeout=5).stdout.splitlines()
        except FileNotFoundError:
            self.gpu = False
            return {}
        except subprocess.TimeoutExpired:
            return {}
        values = {}
        for name, value in zip(names, out[0].split(",") if out else []):
            try:
                values[name] = float(value)
            except ValueError:
                pass  # [N/A]
        return values

    def containers(self):
        """The running containers, or None when Docker doesn't tell"""
        try:
            connection = http.client.HTTPConnection("localhost", timeout=5)
            connection.sock = socket.socket(socket.AF_UNIX)
            connection.sock.settimeout(5)
            connection.sock.connect("/var/run/docker.sock")
            connection.request("GET", "/containers/json")
            found = json.loads(connection.getresponse().read())
            connection.close()
        except (OSError, ValueError, http.client.HTTPException):
            return None
        rows, usage, now = [], {}, time.monotonic()
        for c in found:
            group = Path("/sys/fs/cgroup/system.slice", f"docker-{c['Id']}.scope")
            row = {"container_id": c["Id"][:12], "name": c["Names"][0].lstrip("/") if c["Names"] else "",
                   "image": c["Image"], "created_at": c["Created"] * 1000}
            try:
                used = int((group / "cpu.stat").read_text().split()[1])
                usage[c["Id"]] = (used, now)
                if c["Id"] in self.container_cpu:
                    before, then = self.container_cpu[c["Id"]]
                    # Of one CPU, as docker stats shows it
                    row["cpu_percent"] = round((used - before) / (now - then) / 1e4, 1)
                row["memory_bytes"] = int((group / "memory.current").read_text())
            except (OSError, ValueError):
                pass
            rows.append(row)
        self.container_cpu = usage
        return rows


def read_log(root, test_dir, log_path):
    """The end of the output of a test run, without secrets. Its steps follow each other in the order they ran"""
    # The path comes from a table, so it must not lead to another file
    if not test_dir or not re.fullmatch(re.escape(test_dir) + r"/logs/\d+-\d+", log_path or ""):
        return {"error": "no log is recorded for this task"}
    try:
        folder = Path(root, log_path.lstrip("/"))
        files = [f for f in folder.glob("*.log") if f.is_file() and not f.is_symlink()]
        files.sort(key=lambda f: f.stat().st_ctime)
        if not files:
            return {"error": "the run has no output yet" if folder.is_dir() else "the log is no longer on the machine"}
        text, truncated, share = "", False, MAX_LOG // len(files)
        for file in files:
            with open(file, "rb") as f:
                length = f.seek(0, os.SEEK_END)
                f.seek(max(0, length - share))
                part = f.read(share).decode(errors="replace")
            if length > share:
                truncated, part = True, part.partition("\n")[2]  # not half a line, which could hold half a secret
            text += f"==> {file.stem} <==\n{redact_log(part)}\n"
    except OSError as e:
        return {"error": str(e)}
    return {"text": text, "truncated": truncated, "error": ""}


class Spool:
    """A file of samples per day (UTC), for a sampler that no collector reads now"""

    def __init__(self, folder):
        self.folder, self.day = Path(folder), None
        self.folder.mkdir(mode=0o700, parents=True, exist_ok=True)

    def write(self, line, at):
        day = time.strftime("%Y-%m-%d", time.gmtime(at))
        if day != self.day:
            self.day = day
            oldest = time.strftime("%Y-%m-%d", time.gmtime(at - SPOOL_DAYS * 86400))
            for file in self.folder.glob("samples-*.jsonl"):
                if file.name < f"samples-{oldest}.jsonl":
                    file.unlink()
            line = "\n" + line  # the last one may have been cut by a crash
        with open(self.folder / f"samples-{day}.jsonl", "a") as f:
            f.write(line + "\n")


def main():
    config = json.loads(sys.argv[1])
    os.nice(10)
    if "logs" in config:
        for path in config["logs"]:
            print(json.dumps(read_log("/", config.get("test_dir"), path)), flush=True)
        return
    spool = Spool(config["spool"]) if config.get("spool") else None
    version = spool and os.stat(__file__).st_mtime_ns
    machine = Machine()
    tasks = Tasks(machine, config["name"], config.get("locks", []), config.get("test_dir"))
    load = Load(machine, config.get("disk", "/"))
    while True:
        begin = time.time()
        sample, memory = load.host()
        found = tasks.sample()
        used = os.times()
        line = json.dumps({"sampled_at": int(begin * 1000), "cpus": os.cpu_count(), "memory_bytes": memory,
                           "load": sample, "containers": load.containers(), "tasks": found,
                           "sampler_cpu_seconds": round(sum(used[:4]), 3)})
        if spool:
            spool.write(line, begin)
            if not os.path.exists(__file__) or os.stat(__file__).st_mtime_ns != version:
                return  # removed, or replaced by a version that cron starts
        else:
            print(line, flush=True)
        time.sleep(max(0.1, config["interval"] - (time.time() - begin)))


if __name__ == "__main__":
    try:
        main()
    except (BrokenPipeError, KeyboardInterrupt):
        os._exit(0)  # the collector is gone
