#!/usr/bin/env python3
"""Runs the tasks of one machine for a wvlet server (`wvlet server job submit`).

    WVLET_SERVER_TOKEN=... runner.py --server http://localhost:9090 --machine bench-1 --lock machine.lock

Or runs one task of a pool, as the server launches it (`--attempt`).

Asks the server for tasks, takes the machine's lock as each needs it, runs the command, and sends
its output and how it ended. Commands run as the user who starts this. Needs Python 3.9 only. See
https://wvlet.org/wvlet/docs/usage/remote-server#commands-on-machines
"""
import argparse
import codecs
import fcntl
import hashlib
import http.client
import json
import os
import pwd
import secrets
import select
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path

API = "/wvlet.lang.api.v1.job.MachineApi/"
LEASE_WAIT = 20  # seconds at most. The server may answer sooner
STEP = 1  # seconds between looks at who uses the benchmark cores
STOP_GRACE = 10  # seconds between SIGTERM and SIGKILL
PULSE = 10  # seconds between the signs of life for a supervisor
SILENCE = 60  # seconds without one after which it stops its command
REPORT_PATIENCE = 1800  # seconds that a querier goes on trying to report to a server that is away
DEADLINE_MARGIN = STOP_GRACE + 15  # seconds before the end of a Lambda function that its command is stopped
REPORT_MARGIN = 8  # seconds before it that the output not sent yet is given up, so that the report is in time
LOG_REQUEST = 40 * 1024  # bytes of JSON. The server reads requests of up to 64 KB
LOG_TAIL = 256 * 1024  # bytes kept of the end of an output that is too long
LOG_DELAY = 1.0  # seconds, so that lines are sent together
MAX_OUTPUT = 1 << 20  # bytes of $WVLET_OUTPUT, as in MachineTasks.scala
# Whatever the ssh configuration says, commands get no agent and no port of this host
SSH = ["ssh", "-T", "-a", "-x", "-S", "none", "-o", "ClearAllForwardings=yes", "-o", "BatchMode=yes",
       "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=15"]


def say(*words):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), *words, flush=True)


# ---- The supervisor: a process per task, between the runner and the command


def lock_users(path):
    """(shared, waiting): whether shared holders have the lock, and whether someone waits for it alone"""
    try:
        lines = Path("/proc/locks").read_text().splitlines()
    except OSError:
        return False, False  # not Linux
    inode, shared, waiting = str(os.stat(path).st_ino), False, False
    for line in lines:
        fields = line.split()
        blocked = fields[1] == "->"
        kind, _, mode, _, where = fields[2:7] if blocked else fields[1:6]
        if kind == "FLOCK" and where.split(":")[-1] == inode:
            waiting |= blocked and mode == "WRITE"
            shared |= not blocked and mode == "READ"
    return shared, waiting


def lock_holders(path):
    """The processes that share the lock"""
    inode = str(os.stat(path).st_ino)
    fields = [line.split() for line in Path("/proc/locks").read_text().splitlines()]
    return {int(f[4]) for f in fields if f[1:4:2] == ["FLOCK", "READ"] and f[5].split(":")[-1] == inode}


def parse_cores(text):
    """The numbers in a list such as 5-9,15-19"""
    ends = [part.split("-") for part in text.split(",")]
    return {n for e in ends for n in range(int(e[0]), int(e[-1]) + 1)}


def processes():
    """pid -> (parent, session, CPU seconds, start) of all processes but the kernel's"""
    found, tick = {}, os.sysconf("SC_CLK_TCK")
    for folder in os.listdir("/proc"):
        if folder.isdigit():
            try:
                f = Path("/proc", folder, "stat").read_text(errors="replace").rpartition(")")[2].split()
            except OSError:
                continue  # it ended
            if "2" not in (folder, f[1]):
                found[int(folder)] = (int(f[1]), int(f[3]), (int(f[11]) + int(f[12])) / tick, f[19])
    return found


def family(root, session, found):
    """`root`, what it started, and the processes of a session"""
    children = {}
    for pid, (parent, *_) in found.items():
        children.setdefault(parent, []).append(pid)
    todo, members = [root, *(p for p, f in found.items() if session and f[1] == session)], set()
    while todo:
        pid = todo.pop()
        if pid not in members:
            members.add(pid)
            todo += children.get(pid, [])
    return members


class SharedCores:
    """Keeps a command that shares the machine off the benchmark cores while a benchmark has them.

    Who may use all cores shares the lock of `<machine's lock>.cores`, and a benchmark holds it alone.
    So the benchmark starts once all others have moved, and one that is killed frees the cores"""

    def __init__(self, path, bench):
        self.path, self.all = path, os.sched_getaffinity(0)
        self.rest = self.all - parse_cores(bench)
        # Open until this process ends, which also tells a benchmark that this one makes room
        self.lock = open(path, "a")
        self.before = {}  # thread -> its cores before
        self.moved = set()  # containers
        self.returned = set()  # containers that have all cores again
        self.settling = 0  # how often to look again for what still has to get its cores back
        self.session = None  # of the command
        # Linux lets a new holder pass a benchmark that waits
        self.has_all = not lock_users(path)[1] and self.try_lock()
        if not self.has_all:
            self.move()

    def try_lock(self):
        try:
            fcntl.flock(self.lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
            return True
        except BlockingIOError:
            return False

    def watch(self):
        while True:
            time.sleep(STEP)
            try:
                self.step()
            except Exception as e:  # the benchmark goes on waiting, or says who disturbs it
                print(f"Can't move this command to other cores: {type(e).__name__}: {e}", file=sys.stderr, flush=True)

    def step(self):
        is_wanted = lock_users(self.path)[1]
        if not self.has_all and not is_wanted:
            self.has_all = self.try_lock()
        if is_wanted or not self.has_all:
            is_off = self.move()  # also what started meanwhile
            if self.has_all and is_off:
                self.has_all = False
                fcntl.flock(self.lock, fcntl.LOCK_UN)
        elif self.settling:
            self.give_back()

    def threads(self):
        found = processes()
        for pid in family(os.getpid(), self.session, found):
            try:
                yield from ((pid, int(t)) for t in os.listdir(f"/proc/{pid}/task"))
            except OSError:
                pass

    def move(self):
        """Whether everything is off the benchmark cores. A thread starts with the cores of its creator, so
        this looks again until it finds none to move"""
        self.returned, self.settling = set(), 5
        again = True
        while again:
            again = False
            for _, thread in self.threads():
                try:
                    cores = os.sched_getaffinity(thread)
                    if cores - self.rest:
                        self.before[thread] = cores
                        os.sched_setaffinity(thread, cores & self.rest or self.rest)
                        again = True
                except (ProcessLookupError, PermissionError):
                    pass
        names = self.containers()
        self.moved &= names
        self.moved |= {name for name in names - self.moved if self.update(name, self.rest)}
        return self.moved == names

    def give_back(self):
        """Also when a benchmark went away before everything had moved. Looks again a few times, as a process or
        container that starts now can still have the cores of before"""
        again = True
        while again:
            again = False
            for _, thread in self.threads():
                try:
                    cores = os.sched_getaffinity(thread)
                    # Not a thread that the command itself keeps on some of the others
                    if cores == self.rest or cores < self.rest and thread in self.before:
                        os.sched_setaffinity(thread, self.before.get(thread, self.all))
                        again = True
                except (ProcessLookupError, PermissionError):
                    pass
        self.moved = set()
        names = self.containers()
        self.returned &= names
        self.returned |= {name for name in names - self.returned if self.update(name, self.all)}
        if self.returned == names:
            self.settling -= 1
            if not self.settling:
                self.before = {}

    def containers(self):
        """The names of the containers that this command runs with `docker run --name`"""
        names = set()
        for pid in {pid for pid, _ in self.threads()}:
            try:
                args = Path(f"/proc/{pid}/cmdline").read_text(errors="replace").split("\0")
            except OSError:
                continue
            if os.path.basename(args[0]) == "docker" and args[1:2] == ["run"] and "--name" in args[:-1]:
                names.add(args[args.index("--name") + 1])
        return names

    @staticmethod
    def update(name, cores):
        # Fails until the container exists, and after its end
        command = ["docker", "update", "--cpuset-cpus", ",".join(map(str, sorted(cores))), name]
        return subprocess.run(command, capture_output=True, stdin=subprocess.DEVNULL).returncode == 0


class BenchCores:
    """The benchmark cores, for a command that others may run beside"""

    LOOK = 5  # seconds
    ENOUGH = 0.2  # of a core, over a look, to count as a disturbance

    def __init__(self, path, bench):
        self.path, self.cores = path, parse_cores(bench)
        self.lock = open(path, "a")
        self.disturbed = {}  # program -> CPU seconds
        self.last = {}

    def has_strangers(self, machine_lock):
        """Whether someone shares the machine who doesn't make room, such as `flock -s`"""
        return any(not self.makes_room(p, machine_lock) for p in lock_holders(machine_lock) - {os.getpid()})

    def makes_room(self, pid, machine_lock):
        try:
            return any(os.path.realpath(f"/proc/{pid}/fd/{fd}") == os.path.realpath(self.path)
                       for fd in os.listdir(f"/proc/{pid}/fd"))
        except FileNotFoundError:
            # The record names who took the lock. That can be a `flock` that ended, whose script still has it
            return pid not in lock_holders(machine_lock)
        except OSError:
            return False

    def take(self):
        fcntl.flock(self.lock, fcntl.LOCK_EX)
        # The command gets them. This process looks around on the other ones
        self.rest = os.sched_getaffinity(0) - self.cores
        self.last = processes()
        self.others = {(pid, p[3]) for pid, p in self.last.items()}

    def watch(self, session, ended):
        while not ended.wait(self.LOOK):
            self.look(session)

    def look(self, session):
        found = processes()
        own = family(os.getpid(), session, found)
        for pid, (_, _, used, start) in found.items():
            before = self.last.get(pid)
            spent = used - (before[2] if before and before[3] == start else 0)
            if pid not in own and spent > self.ENOUGH * self.LOOK:
                try:
                    cores = os.sched_getaffinity(pid)
                    # Started since, and only there: a daemon of the command, such as a database
                    is_own = cores <= self.cores and (pid, start) not in self.others
                    if cores & self.cores and not is_own:
                        name = Path(f"/proc/{pid}/comm").read_text(errors="replace").strip()
                        if not self.disturbed:
                            print(f"[bench cores] {name} may use them too. This timing is disturbed",
                                  file=sys.stderr, flush=True)
                        self.disturbed[name] = self.disturbed.get(name, 0) + spent
                except OSError:
                    pass
        self.last = found

    def summary(self):
        if not self.disturbed:
            return "[bench cores] No other program was seen using them"
        most = sorted(self.disturbed.items(), key=lambda x: -x[1])[:5]
        return ("[bench cores] DISTURBED: programs that may use them too took "
                + ", ".join(f"{seconds:.0f} CPU seconds ({name})" for name, seconds in most))


def read_file_output(path):
    """What the command wrote to $WVLET_OUTPUT, for the runner. It may have put anything there"""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    except FileNotFoundError:
        return {"text": ""}
    except OSError as e:
        return {"error": f"Can't read $WVLET_OUTPUT: {e.strerror}"}
    with open(fd, "rb") as f:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            return {"error": "$WVLET_OUTPUT is no file any more"}
        data = f.read(MAX_OUTPUT + 1)
    if len(data) > MAX_OUTPUT:
        return {"error": "The command wrote more than 1 MB to $WVLET_OUTPUT"}
    try:
        return {"text": data.decode()}
    except UnicodeDecodeError:
        return {"error": "What the command wrote to $WVLET_OUTPUT isn't UTF-8 text"}


def supervise():
    """Holds the machine's lock around one command. The runner closes stdin to stop it, and so does
    the end of the runner itself, however it comes. A network can also drop without a word, so it
    stops as well when the runner's signs of life stay away. Answers on stdout; the command's output
    goes to stderr"""
    task = json.loads(sys.stdin.readline())
    go, ended, mutex = threading.Event(), threading.Event(), threading.Lock()
    state = {"process": None, "stopped": False}

    def kill(sig):
        try:
            os.killpg(state["process"].pid, sig)
        except (ProcessLookupError, PermissionError):
            pass  # nothing is left of the group

    # The runner stops it through stdin. Handlers, as the command would inherit ignored signals
    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(sig, lambda *_: None)

    def is_group_alive():
        try:
            os.killpg(state["process"].pid, 0)
            return True
        except (ProcessLookupError, PermissionError):
            return False

    def listen():
        while select.select([0], [], [], SILENCE)[0]:
            data = os.read(0, 4096)
            if not data:
                break
            if b"go" in data:
                go.set()
        with mutex:
            state["stopped"] = True
            if state["process"] is None:
                os._exit(0)
        kill(signal.SIGTERM)
        if not ended.wait(STOP_GRACE):
            kill(signal.SIGKILL)

    threading.Thread(target=listen, daemon=True).start()
    shared = bench = None
    has_cores = task.get("benchCores") and task["lock"] and hasattr(os, "sched_setaffinity")
    if task["lock"]:
        # Open until this process ends. The command doesn't get it: what it leaves running can't
        # keep the machine
        print("locking", flush=True)
        path = os.path.expanduser(task["lock"])
        lock = open(path, "a")
        if has_cores and task["onBenchCores"]:
            bench = BenchCores(path + ".cores", task["benchCores"])
        if task["exclusive"]:
            fcntl.flock(lock, fcntl.LOCK_EX)
        else:
            # Join others that share it, but not past one that waits to have it alone: that one
            # would never get its turn
            while True:
                while lock_users(path) == (True, True) or bench and bench.has_strangers(path):
                    time.sleep(1)
                fcntl.flock(lock, fcntl.LOCK_SH)
                # One may have waited for the lock beside this one
                if not bench or not bench.has_strangers(path):
                    break
                fcntl.flock(lock, fcntl.LOCK_UN)
            if bench:
                bench.take()
            elif has_cores:
                shared = SharedCores(path + ".cores", task["benchCores"])
    print("locked", flush=True)
    go.wait()
    folder = ""
    with mutex:
        if state["stopped"]:
            os._exit(0)
        try:
            env = {k: v for k, v in os.environ.items() if k != "WVLET_SERVER_TOKEN"}
            # For commands that would take the same lock, and wait for their own task
            env["WVLET_TASK_LOCK"] = ("" if not task["lock"] else "exclusive" if task["exclusive"]
                                      else "bench" if bench else "shared")
            # Of the account that runs the command, and for nobody else
            folder = tempfile.mkdtemp(prefix="wvlet-task-")
            env["WVLET_OUTPUT"] = os.path.join(folder, "output")
            open(env["WVLET_OUTPUT"], "w").close()
            if task.get("onBenchCores") and not bench:
                raise OSError("Benchmark cores need Linux, and a runner with --lock")
            if bench:
                os.sched_setaffinity(0, bench.cores)  # of this thread, which the command starts with
            state["process"] = subprocess.Popen(
                ["bash", "-c", task["command"]], cwd=os.path.expanduser(task["folder"]), env=env, start_new_session=True,
                stdin=subprocess.DEVNULL, stdout=2, stderr=2)
        except OSError as e:
            print("error", e, flush=True)
            shutil.rmtree(folder, ignore_errors=True)
            os._exit(0)
    session = state["process"].pid
    if shared:
        shared.session = session
        threading.Thread(target=shared.watch, daemon=True).start()
    if bench:
        os.sched_setaffinity(0, bench.rest)
        watcher = threading.Thread(target=bench.watch, args=(session, ended), daemon=True)
        watcher.start()
    print("pid", state["process"].pid, flush=True)
    code = state["process"].wait()
    # The shell may end before what it ran, which gets its time to stop too
    until = time.monotonic() + STOP_GRACE
    while state["stopped"] and is_group_alive() and time.monotonic() < until:
        time.sleep(0.1)
    ended.set()
    # What it left in the background would use the machine unseen
    kill(signal.SIGKILL)
    if bench:
        watcher.join()
        bench.look(session)
        print(bench.summary(), file=sys.stderr, flush=True)
    output = read_file_output(env["WVLET_OUTPUT"])
    shutil.rmtree(folder, ignore_errors=True)
    # A runner that started before this file was replaced doesn't know this answer
    if code == 0 and task.get("output"):
        print("output", json.dumps(output), flush=True)
    # As the shell reports a signal
    print("exit", code if code >= 0 else 128 - code, flush=True)
    os._exit(0)


# ---- The runner


class Refused(Exception):
    """The server understood the request and won't do it"""

    def __init__(self, message, code):
        super().__init__(message)
        self.code = code


class NoRedirect(urllib.request.HTTPRedirectHandler):
    # Commands come from the configured server only
    def redirect_request(self, *_):
        return None


class Server:
    def __init__(self, url, token):
        self.url, self.token = url.rstrip("/"), token
        self.patience = float("inf")  # seconds for one call
        # A proxy would get the token of a plain http request
        proxies = [urllib.request.ProxyHandler({})] if self.url.startswith("http:") else []
        self.opener = urllib.request.build_opener(NoRedirect, *proxies)

    def call(self, method, request, timeout=30):
        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["Authorization"] = "Bearer " + self.token
        body = json.dumps({"request": {"request": request}}).encode()  # the parameters by name
        try:
            with self.opener.open(urllib.request.Request(self.url + API + method, body, headers), timeout=timeout) as a:
                return json.loads(a.read())
        except urllib.error.HTTPError as e:
            text = e.read(2000).decode("utf-8", "replace")
            if 300 <= e.code < 500 and e.code not in (408, 429):
                raise Refused(f"{method}: {e.code} {text}", e.code) from None
            raise OSError(f"{method}: {e.code} {text}") from None
        except http.client.HTTPException as e:
            raise OSError(f"{method}: the answer broke off ({type(e).__name__})") from None
        except ValueError as e:
            raise OSError(f"{method}: not an answer of a wvlet server ({e})") from None

    def insist(self, method, request, is_needed=lambda: True):
        """Calls until the server answers, or None once `is_needed` is false or its patience ends"""
        delay, until = 1, time.monotonic() + self.patience
        while is_needed() and time.monotonic() < until:
            try:
                return self.call(method, request)
            except Refused as e:
                say(e)
                return None
            except OSError as e:
                say(f"No answer to {method}, trying again:", e)
            time.sleep(delay)
            delay = min(delay * 2, 10)
        return None


class Output:
    """What a command printed and the server doesn't have yet. Of an output past the limit, the
    middle is left out"""

    def __init__(self, limit):
        self.limit = limit
        self.changed = threading.Condition()
        self.head, self.tail = bytearray(), bytearray()
        self.sent = 0  # the offset of `head` in the log
        self.left_out = 0
        self.closed = False
        self.asked = 0  # bytes of `head` that a request may hold

    def add(self, text):
        data = text.encode()
        with self.changed:
            room = max(self.limit - 2 * LOG_TAIL - self.sent - len(self.head), 0)
            if self.tail or len(data) > room:
                self.tail += data
                extra = len(self.tail) - LOG_TAIL
                if extra > 0:
                    # In steps, as each one moves the rest
                    if extra > LOG_TAIL or self.closed:
                        self.cut(extra)
            else:
                self.head += data
            self.changed.notify_all()

    def cut(self, n):
        # Not inside a character
        while n < len(self.tail) and self.tail[n] & 0xC0 == 0x80:
            n += 1
        del self.tail[:n]
        self.left_out += n

    def close(self):
        with self.changed:
            self.closed = True
            if len(self.tail) > LOG_TAIL:
                self.cut(len(self.tail) - LOG_TAIL)
            if self.left_out:
                self.head += f"\n[{self.left_out} bytes of output are left out here]\n".encode()
            self.head += self.tail
            self.tail.clear()
            self.changed.notify_all()

    def abandon(self):
        """Leaves out what no request holds yet"""
        with self.changed:
            rest = len(self.head) - self.asked
            if rest > 0:
                del self.head[self.asked:]
                self.head += f"\n[{rest} bytes of output are left out here, as there was no time to send them]\n".encode()

    def next(self):
        """(offset, text) to send next, or None at the end"""
        with self.changed:
            while not self.head and not self.closed:
                self.changed.wait()
            if not self.head:
                return None
            n = min(len(self.head), LOG_REQUEST)
            while True:
                while n < len(self.head) and self.head[n] & 0xC0 == 0x80:
                    n -= 1
                text = self.head[:n].decode()
                # Control characters and others take up to 6 bytes in JSON
                if len(json.dumps(text)) <= LOG_REQUEST:
                    self.asked = n
                    return self.sent, text
                n = max(n // 2, 4)

    def has_more(self):
        with self.changed:
            return bool(self.head) or self.closed

    def acknowledge(self, size):
        """The server has the first `size` bytes. False if it takes no more"""
        with self.changed:
            n = size - self.sent
            if n <= 0:
                return False
            del self.head[:n]
            self.sent = size
            return True


class Task:
    def __init__(self, runner, leased, max_log):
        self.cores = {"benchCores": leased.get("benchCores"), "onBenchCores": leased.get("onBenchCores", False)}
        self.runner, self.attempt, self.spec = runner, leased["attempt"], leased["task"]
        self.id = self.attempt["jobId"]
        self.output = Output(max_log)
        self.received = 0  # bytes of output
        self.is_fed = False  # whether the supervisor has its task
        self.is_started = False  # whether the server let it start
        self.waits = False  # for the machine's lock
        self.stop_reason = None  # CANCELED, TIMED_OUT, or UNKNOWN: the server gave the task up
        self.mutex = threading.Lock()
        self.supervisor = None

    def stop(self, reason):
        with self.mutex:
            if self.stop_reason in (None, "CANCELED", "TIMED_OUT") and self.stop_reason != reason:
                say(f"{self.id}: stopping ({reason.lower().replace('_', ' ')})")
                self.stop_reason = reason if reason == "UNKNOWN" or not self.stop_reason else self.stop_reason
            if self.supervisor and not self.supervisor.stdin.closed:
                try:
                    self.supervisor.stdin.close()
                except OSError:
                    pass

    def tell(self, line):
        with self.mutex:
            if not self.stop_reason:
                try:
                    self.supervisor.stdin.write(line + "\n")
                    self.supervisor.stdin.flush()
                except (OSError, ValueError):
                    pass  # it ended, which the reader of its answers sees

    def is_wanted(self):
        return self.stop_reason != "UNKNOWN"

    def request(self, **fields):
        return {"machine": self.runner.machine, "attempt": self.attempt, **fields}

    def read_output(self):
        decoder = codecs.getincrementaldecoder("utf-8")("replace")
        fd = self.supervisor.stderr.fileno()
        while True:
            data = os.read(fd, 65536)
            self.received += len(data)
            self.output.add(decoder.decode(data, final=not data))
            if not data:
                return

    def send_output(self):
        while self.is_wanted():
            part = self.output.next()
            if part is None:
                return
            answer = self.runner.server.insist("appendLog", self.request(offset=part[0], text=part[1]), self.is_wanted)
            if not answer or not answer["accepted"]:
                return
            if not self.output.acknowledge(answer["size"]):
                return  # past the server's limit
            if not self.output.has_more():
                time.sleep(LOG_DELAY)

    def send_file_output(self, text):
        """Sends what the command wrote to $WVLET_OUTPUT. False if the server doesn't take it"""
        rest = Output(MAX_OUTPUT + 2 * LOG_TAIL)  # so that nothing is left out
        rest.add(text)
        rest.close()
        while self.is_wanted() and (part := rest.next()):
            answer = self.runner.server.insist(
                "appendOutput", self.request(offset=part[0], text=part[1]), self.is_wanted)
            if not answer or not answer["accepted"] or not rest.acknowledge(answer["size"]):
                return False
        return True

    def run(self):
        try:
            self.run_command()
        except Exception as e:
            say(f"{self.id}: {type(e).__name__}: {e}")
            self.stop("UNKNOWN")  # the server gives it up when the heartbeats leave it out
        finally:
            self.runner.forget(self)

    def run_command(self):
        with self.mutex:
            self.supervisor = subprocess.Popen(
                self.runner.supervisor(self.id), text=True, start_new_session=True,
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            if self.stop_reason:
                self.supervisor.stdin.close()
        if self.runner.ssh:
            self.tell(json.dumps(Path(__file__).read_text()))
        self.tell(json.dumps({"lock": self.runner.lock, "exclusive": self.spec["exclusive"], **self.cores, "output": True,
                              "command": self.spec["command"], "folder": self.spec.get("folder") or self.runner.folder}))
        self.is_fed = True
        reader = threading.Thread(target=self.read_output, daemon=True)
        reader.start()
        answer = self.supervisor.stdout.readline().strip()
        if answer == "locking":
            self.waits = True
            answer = self.supervisor.stdout.readline().strip()
        locked = answer == "locked"
        self.waits = False
        if not locked:
            # Stopped while it waited for the lock, or the lock can't be opened, which the server
            # has no report for before the start
            reader.join(2)
            text = bytes(self.output.head).decode()
            if text:
                say(f"{self.id}: no lock:", text)
            return
        answer = self.runner.server.insist(
            "startTask", self.request(runnerId=self.runner.id), lambda: self.is_wanted() and self.runner.may_start())
        if not answer or not answer["accepted"]:
            say(f"{self.id}: the server doesn't let this process start it")
            self.stop("UNKNOWN")
            self.supervisor.wait()
            return
        self.is_started = True
        say(f"{self.id}: started")
        sender = threading.Thread(target=self.send_output, daemon=True)
        sender.start()
        limit, left = self.spec["timeLimitSeconds"], self.runner.seconds_left()
        timer = threading.Timer(max(min(limit, left), 0), self.stop, ["TIMED_OUT"])
        timer.daemon = True
        timer.start()
        self.tell("go")
        pid, result, output = None, "", {"text": ""}
        for line in self.supervisor.stdout:
            kind, _, rest = line.strip().partition(" ")
            if kind == "pid":
                pid = int(rest)
            elif kind == "output":
                output = json.loads(rest)
            else:
                result = line.strip()
                break
        timer.cancel()
        if pid and not result:
            # Something killed the supervisor, and the command has lost the machine's lock. Or the ssh
            # connection broke, which the supervisor sees
            if not self.runner.ssh:
                try:
                    os.killpg(pid, signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    pass
            say(f"{self.id}: lost the process that watches the command")
            self.stop("UNKNOWN")
        # Something the command started may have left its group and still hold the output, and with
        # it the ssh connection
        until, size = time.monotonic() + min(30, self.runner.seconds_to_report()), -1
        while reader.is_alive() and self.received != size and time.monotonic() < until:
            size = self.received
            reader.join(max(min(2, until - time.monotonic()), 0))
        self.supervisor.kill()
        self.supervisor.wait()
        self.output.close()
        seconds = self.runner.seconds_to_report()
        if seconds < float("inf"):
            sender.join(max(seconds, 0))
            if sender.is_alive():
                self.output.abandon()
                sender.join(REPORT_MARGIN / 2)
        else:
            sender.join()
        kind, _, rest = result.partition(" ")
        code = int(rest) if kind == "exit" else None
        if self.stop_reason:
            outcome, error = self.stop_reason, None
            if outcome == "TIMED_OUT" and left < limit:
                error = "Stopped shortly before the end of the Lambda function that it ran in"
        elif kind == "exit":
            outcome, error = "EXITED", output.get("error")
        else:
            outcome, error = "NOT_STARTED", rest or "The process that watches the command ended"
        say(f"{self.id}: {outcome.lower().replace('_', ' ')}", "" if code is None else f"with exit code {code}")
        size = 0
        if outcome == "EXITED" and code == 0:
            if not error and not self.send_file_output(output["text"]):
                error = "The server didn't take what the command wrote to $WVLET_OUTPUT"
            if error:
                code = None  # with 0, it would count as succeeded
            else:
                size = len(output["text"].encode())
        if self.is_wanted():
            self.runner.server.insist(
                "finishTask", self.request(outcome=outcome, exitCode=code, error=error, outputBytes=size),
                self.is_wanted)


class Runner:
    def __init__(self, server, machine, lock, folder, ssh):
        self.server, self.machine, self.lock, self.folder, self.ssh = server, machine, lock, folder, ssh
        self.mutex = threading.Lock()
        self.tasks = {}
        self.heartbeat_seconds = None  # the server says
        self.draining = False
        self.id = uuid.uuid4().hex

    def may_start(self):
        return True

    def seconds_left(self):
        """How long a command may still run, whatever its own time limit is"""
        return float("inf")

    def seconds_to_report(self):
        """How long the output of a command that ended may keep its report waiting"""
        return self.seconds_left() + DEADLINE_MARGIN - REPORT_MARGIN

    def reported(self):
        """The tasks for a heartbeat"""
        return self.running()

    def is_over(self, refusal):
        """Whether the answer means that the server gave the tasks up"""
        return False

    def supervisor(self, job):
        """The process for a task. The job's id is there for a monitor of the machine to see"""
        if not self.ssh:
            return [sys.executable, os.path.abspath(__file__), "--supervise", job]
        # The first line of its input is this file, so nothing is installed there
        start = "import json, sys; m = {'__name__': 'runner'}; exec(json.loads(sys.stdin.readline()), m); m['supervise']()"
        return [*SSH, self.ssh, "exec " + shlex.join(["python3", "-c", start, job])]

    def forget(self, task):
        with self.mutex:
            self.tasks.pop(task.attempt["attemptId"], None)

    def running(self):
        with self.mutex:
            return list(self.tasks.values())

    def heartbeats(self):
        while True:
            time.sleep(self.heartbeat_seconds)
            tasks = self.reported()
            if not tasks:
                continue  # asking for tasks shows that the runner lives
            try:
                answer = self.server.call("heartbeat", {
                    "machine": self.machine, "attempts": [t.attempt for t in tasks],
                    "waitsForMachine": [t.id for t in tasks if t.waits]}, timeout=10)
            except (OSError, Refused) as e:
                # The tasks go on: a server that restarts takes them up again
                say("No answer to a heartbeat:", e)
                if self.is_over(e):
                    for t in tasks:
                        t.stop("UNKNOWN")
                continue
            for t in tasks:
                if t.attempt in answer["unknown"]:
                    t.stop("UNKNOWN")
                elif t.attempt in answer["cancel"]:
                    t.stop("CANCELED")

    def pulses(self):
        while True:
            time.sleep(PULSE)
            for t in self.running():
                if t.is_fed:
                    t.tell("alive")

    def lease(self):
        """Takes a task and starts it, or waits a while for one"""
        answer = self.server.call(
            "leaseTask", {"machine": self.machine, "runnerId": self.id, "waitMillis": LEASE_WAIT * 1000},
            timeout=LEASE_WAIT + 10)
        is_first = self.heartbeat_seconds is None
        self.heartbeat_seconds = answer["heartbeatMillis"] / 1000
        if is_first:
            threading.Thread(target=self.heartbeats, daemon=True).start()
        if answer["isReplaced"] and not self.draining:
            say(f"Another runner serves {self.machine} now. Ending after {len(self.running())} running tasks")
            self.draining = True
        leased = answer.get("task")
        if leased:
            task = Task(self, leased, answer["maxLogBytes"])
            say(f"{task.id}: got", task.spec["command"].replace("\n", " ")[:200])
            with self.mutex:
                self.tasks[task.attempt["attemptId"]] = task
            threading.Thread(target=task.run, daemon=True).start()

    def on_signal(self, *_):
        if self.draining:
            say("Stopping now. The server marks the running tasks as lost")
            os._exit(1)  # the supervisors see it and stop their commands
        self.draining = True
        say(f"Taking no more tasks. Waiting for {len(self.running())} running ones; a second signal stops them")

    def run(self):
        signal.signal(signal.SIGTERM, self.on_signal)
        signal.signal(signal.SIGINT, self.on_signal)
        threading.Thread(target=self.pulses, daemon=True).start()
        say(f"Serving {self.machine} for {self.server.url}")
        delay, answered = 1, False
        while not self.draining:
            try:
                self.lease()
                delay, answered = 1, True
                continue
            except Refused as e:
                if not answered:
                    sys.exit(str(e))
                say(e)
            except OSError as e:
                say("No answer to leaseTask, trying again:", e)
            time.sleep(delay)
            delay = min(delay * 2, 15)
        while self.running():
            time.sleep(0.2)


class Querier(Runner):
    """Runs the one task that the server launched this process for, and ends. Another process may have been
    launched for the same attempt, and the server lets one of them start it"""

    def __init__(self, server, pool, attempt, runner_id, launch_seconds, folder, deadline):
        super().__init__(server, pool, None, folder, None)
        job, _, attempt_id = attempt.partition("/")
        self.attempt = {"jobId": job, "attemptId": attempt_id}
        # Of two processes from one launch, each has an id of its own
        self.id = f"{runner_id or 'querier'}.{self.id}"
        self.start_until = time.monotonic() + launch_seconds
        self.deadline = deadline  # of the Lambda function, in milliseconds since 1970
        self.stopped = threading.Event()

    def seconds_left(self):
        return self.deadline / 1000 - time.time() - DEADLINE_MARGIN if self.deadline else float("inf")

    def may_start(self):
        return time.monotonic() < self.start_until and self.seconds_left() > 0 and not self.stopped.is_set()

    def reported(self):
        # Before the start, another process may have the attempt, which this one must not keep alive
        return [t for t in self.running() if t.is_started]

    def is_over(self, refusal):
        # Its token is good for as long as the server knows the attempt
        return isinstance(refusal, Refused) and refusal.code == 401

    def stop(self):
        self.stopped.set()
        for t in self.running():
            t.stop("UNKNOWN")

    def listen(self):
        for line in sys.stdin:
            if line.strip() == "stop":
                say("The server is done with this task. Stopping")
                self.stop()
        # The end of stdin only tells that the server stopped or restarts

    def on_signal(self, *_):
        # The main thread may hold a lock that stopping needs
        threading.Thread(target=self.stop, daemon=True).start()

    def run(self):
        signal.signal(signal.SIGTERM, self.on_signal)
        signal.signal(signal.SIGINT, self.on_signal)
        threading.Thread(target=self.listen, daemon=True).start()
        # The code this process came with is good once, and others may have read it. So it registers a
        # token of its own with it, which only this process knows
        token = f"wvq_{self.attempt['jobId']}_{self.attempt['attemptId']}_{secrets.token_hex(32)}"
        claim = self.server.insist(
            "claimLaunch", {"tokenHash": hashlib.sha256(token.encode()).hexdigest()}, self.may_start)
        if not claim or not claim["accepted"]:
            sys.exit((claim or {}).get("reason") or "The launch of this process is over, or the server didn't answer")
        self.server.token = token
        answer = self.server.insist("fetchTask", {"machine": self.machine, "attempt": self.attempt}, self.may_start)
        leased = answer and answer.get("task")
        if not leased:
            sys.exit("The server has no task for this process any more, or didn't answer")
        self.server.patience = REPORT_PATIENCE
        self.heartbeat_seconds = answer["heartbeatMillis"] / 1000
        for loop in (self.heartbeats, self.pulses):
            threading.Thread(target=loop, daemon=True).start()
        task = Task(self, leased, answer["maxLogBytes"])
        self.tasks[self.attempt["attemptId"]] = task
        if self.stopped.is_set():
            task.stop("UNKNOWN")
        task.run()
        if not task.is_started:
            sys.exit("The task didn't start here")


def serve_lambda():
    """The runtime of an AWS Lambda function: runs a querier for each event. An error would make Lambda send the event
    again, so it never reports one. The server sees whether the task ran"""
    api = f"http://{os.environ['AWS_LAMBDA_RUNTIME_API']}/2018-06-01/runtime/invocation/"
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    while True:
        with opener.open(api + "next") as answer:  # waits for an event
            headers, body = answer.headers, answer.read()
        try:
            event = json.loads(body)
            subprocess.run(
                [sys.executable, os.path.abspath(__file__), *event["arguments"],
                 "--deadline", headers["Lambda-Runtime-Deadline-Ms"]],
                env={**os.environ, "WVLET_LAUNCH_CODE": event["code"]}, stdin=subprocess.DEVNULL)
        except (ValueError, KeyError, TypeError, OSError) as e:
            say("Not an event of a wvlet server:", type(e).__name__)  # it may hold a code
        echo = {k: headers[k] for k in ["Lambda-Runtime-Invocation-Id"] if headers[k]}
        request = urllib.request.Request(api + headers["Lambda-Runtime-Aws-Request-Id"] + "/response", b"null", echo)
        with opener.open(request) as answer:
            answer.read()


def read_line():
    """A line of stdin, and nothing after it, which another reader gets"""
    line = bytearray()
    while not line.endswith(b"\n") and (c := os.read(0, 1)):
        line += c
    return line.decode().strip()


def main():
    if sys.argv[1:2] == ["--supervise"]:
        return supervise()
    if sys.argv[1:2] == ["--lambda"]:
        return serve_lambda()
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--server", required=True, help="URL of the wvlet server")
    parser.add_argument("--machine", required=True, help="the name of this machine in the server's machines file")
    parser.add_argument("--lock", help="a file that others lock with flock to use this machine. Tasks share it, or "
                                       "have it alone if they are exclusive")
    parser.add_argument("--folder", default=".", help="where commands run that name no folder (default: here)")
    parser.add_argument("--ssh", metavar="HOST", help="run the commands there over ssh. The token stays here, out of "
                                                      "their reach. --lock and --folder are paths there")
    parser.add_argument("--token-file", help="a file with the token, instead of WVLET_SERVER_TOKEN")
    querier = parser.add_argument_group("one task of a pool", "The server passes these, and a one-time code as a line of stdin or as WVLET_LAUNCH_CODE")
    querier.add_argument("--attempt", metavar="JOB/ATTEMPT", help="run this task, and end")
    querier.add_argument("--runner-id", help="how the server knows this launch")
    querier.add_argument("--account", help="refuse to run as another user than this one")
    querier.add_argument("--launch-seconds", type=int, default=300, help="how long the task may take to start")
    querier.add_argument("--deadline", type=int, metavar="MILLIS", help="when the Lambda function ends")
    args = parser.parse_args()
    if args.account and pwd.getpwuid(os.getuid()).pw_name != args.account:
        sys.exit(f"This runs as {pwd.getpwuid(os.getuid()).pw_name}, and the pool wants {args.account}")
    if args.attempt and (args.ssh or args.lock):
        sys.exit("--attempt takes neither --ssh nor --lock")
    url = urllib.parse.urlsplit(args.server)
    if url.scheme != "https" and not (url.scheme == "http" and url.hostname in ("localhost", "127.0.0.1", "::1")):
        sys.exit("Use https, or a tunnel to localhost: whoever can change the traffic could run commands here")
    if args.token_file:
        token = Path(args.token_file).read_text().strip()
    else:
        # In a container, the code can't come by stdin. Neither may reach a command
        code = os.environ.pop("WVLET_LAUNCH_CODE", None)
        token = (code or read_line()) if args.attempt else os.environ.get("WVLET_SERVER_TOKEN")
    lock, folder = args.lock, args.folder
    if not args.ssh:
        if lock:
            open(lock, "a").close()  # fail now if it can't be used
            lock = os.path.abspath(lock)
        folder = os.path.abspath(os.path.expanduser(folder))
    if args.attempt:
        try:
            os.setsid()  # Ctrl-C in the server's terminal isn't for this process
        except PermissionError:
            pass  # it leads a group already
        return Querier(Server(args.server, token), args.machine, args.attempt, args.runner_id, args.launch_seconds,
                       folder, args.deadline).run()
    if args.ssh:
        check = "import os, sys; [open(os.path.expanduser(f), 'a').close() for f in sys.argv[1:]]"
        command = shlex.join(["python3", "-c", check, *([lock] if lock else [])])
        if subprocess.run([*SSH, args.ssh, command], stdin=subprocess.DEVNULL).returncode != 0:
            sys.exit(f"Can't run Python on {args.ssh}, or open the lock file there")
    Runner(Server(args.server, token), args.machine, lock, folder, args.ssh).run()


if __name__ == "__main__":
    main()
