#!/usr/bin/env python3
"""Records what machines and CI do in the monitor's tables, through a Wvlet server. See design/monitoring.md

Usage: scripts/monitor/collect.py <config.json> [--for <seconds> | --import]

WVLET_TOKEN  the API key, when the server asks for one. Or name a file with it as "token_file" in the configuration
"""
import argparse
import collections
import http.client
import json
import os
import random
import re
import shlex
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

from sampler import COLOR, only_colors

SAMPLER = Path(__file__).resolve().parent / "sampler.py"
MAX_STATEMENT = 60_000  # bytes. The server refuses a request over 64 KB
MAX_ROWS = 5000  # of a result
MAX_LOG = 512 * 1024  # characters, from the end
MAX_PENDING = 1000  # transactions kept per source while the server doesn't answer
MAX_ATTEMPTS = 10  # for a transaction that the server fails on, rather than one it can't take now

stopping = threading.Event()


def say(*words):
    print(time.strftime("%H:%M:%S"), *words, file=sys.stderr, flush=True)


def now():
    return int(time.time() * 1000)


def literal(value):
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return repr(value)
    return "'" + str(value).replace("'", "''") + "'"


def upsert(table, keys, rows):
    """Statements that insert or update the rows. A column that is None keeps its stored value"""
    groups = collections.OrderedDict()
    for row in rows:
        row = {k: v for k, v in row.items() if v is not None}
        groups.setdefault(tuple(row), []).append(row)
    return [f"append to monitor.{table} on {', '.join(keys)} {{ from ["
            + ", ".join("[" + ", ".join(map(literal, r.values())) + "]" for r in group)
            + f"] as t({', '.join(columns)}) }}"
            for columns, group in groups.items()]


def statements(table, keys, rows):
    """Upserts that each fit in a request"""
    if not rows:
        return []
    found = upsert(table, keys, rows)
    if len(rows) > 1 and any(size(s) > MAX_STATEMENT - 1000 for s in found):
        half = len(rows) // 2
        return statements(table, keys, rows[:half]) + statements(table, keys, rows[half:])
    return found


def size(text):
    """The bytes of a text in a request"""
    return len(json.dumps(text, ensure_ascii=False).encode())


def log_parts(text):
    """(parts, whether the start was cut): text in pieces that fit in a request. Of what a terminal acts on, it keeps colors"""
    text = only_colors(text)
    start = max(0, len(text) - MAX_LOG)
    cut = start > 0
    split = COLOR.match(text, max(0, text.rfind("\x1b", 0, start)))
    if cut and split and split.end() > start:
        start = split.end()
    parts, part, total = [], [], 0
    for line in text[start:].splitlines(keepends=True):
        for piece in (line[i:i + 5000] for i in range(0, len(line), 5000)):
            length = size(piece.replace("'", "''"))
            if total + length > MAX_STATEMENT - 2000:
                parts, part, total = parts + ["".join(part)], [], 0
            part.append(piece)
            total += length
    return parts + (["".join(part)] if part else []), cut


def transaction(statements):
    return "transaction {\n" + "\n".join(statements) + "\n}"


def host_statements(host, sample, checked_at):
    """One sample as one transaction, so that a reader never sees half of it"""
    at, name = sample["sampled_at"], literal(host)
    tasks, containers = sample["tasks"], sample["containers"]
    live = [t for t in tasks if t["state"] != "ended"]
    load = {"sampled_at": at, "host": host, **sample["load"],
            "running_tasks": sum(t["state"] == "running" for t in live),
            "waiting_tasks": sum(t["state"] == "waiting" for t in live),
            "containers": None if containers is None else len(containers)}
    statements = upsert("sources", ["name"], [
        {"name": host, "kind": "machine", "reachable": True, "checked_at": checked_at, "last_seen_at": checked_at,
         "error": "", "cpus": sample["cpus"], "memory_bytes": sample["memory_bytes"]}])
    statements += upsert("host_samples", ["sampled_at", "host"], [load])
    statements += upsert("tasks", ["id"], [{**t, "host": host, "last_seen_at": at} for t in tasks])
    mine = f"from monitor.tasks where host = {name}"
    # Times that the machine couldn't tell: the first sample that saw the task so
    statements.append(f"{mine} and state != 'ended' and queued_at is null update queued_at = {at}")
    statements.append(f"{mine} and state = 'running' and started_at is null update started_at = {at}")
    statements.append(f"{mine} and state != 'ended' and ended_at is not null update ended_at = null")
    # What the sample no longer shows has ended, at some time after it was last seen
    for state in ("running", "waiting"):
        statements.append(f"{mine} and state = '{state}' and last_seen_at < {at} "
                          "update state = 'ended', waits_for = '', ended_at = last_seen_at")
    if containers is not None:
        statements += upsert("containers", ["host", "container_id"],
                             [{**c, "host": host, "last_seen_at": at} for c in containers])
        statements.append(f"from monitor.containers where host = {name} and ended_at is null and last_seen_at < {at} "
                          "update ended_at = last_seen_at")
    return statements


def unreachable_statements(host, error, checked_at):
    """Its tasks keep their last state: nobody knows whether they still run"""
    return upsert("sources", ["name"], [
        {"name": host, "kind": "machine", "reachable": False, "checked_at": checked_at, "error": error[-300:]}])


class ServerFailure(OSError):
    """The server failed on a statement, which may or may not work the next time"""


class Server:
    def __init__(self, url, token=None):
        self.url, self.token = url.rstrip("/"), token

    def run(self, query):
        """Runs a statement without a result. Raises OSError when the server can't run it now, else ValueError"""
        status, headers, _ = self.post("/v1/statement", {"query": query, "language": "wvlet", "waitMillis": 30000,
                                                         "source": "wvlet-monitor"})
        # While it still runs, wait for this one, as a second copy could overtake a later sample
        waits = 0
        while status == 202:
            if waits == 20:
                raise ValueError("a statement ran for more than 10 minutes")
            waits += 1
            query, slug = headers["X-Wvlet-Query-Id"], headers["X-Wvlet-Slug"]
            status, headers, _ = self.post(f"/v1/statement/{query}/{slug}/batch/0?wait=30000")

    def read(self, query):
        """The rows of a small result, each as a dict"""
        def call(method, request):
            path = f"/wvlet.lang.api.v1.frontend.FrontendApi/{method}"
            return json.loads(self.post(path, {"request": {"request": request}})[2])

        # Without a request id of its own, the query would get the answer of an earlier one
        request_id = "0" + "".join(random.choices("0123456789abcdefghjkmnpqrstvwxyz", k=25))
        submitted = call("submitQuery", {
            "query": query, "querySelection": "All", "linePosition": {"line": 1, "column": 1}, "isDebugRun": False,
            "maxRows": MAX_ROWS, "requestId": request_id, "source": "wvlet-monitor"})
        for _ in range(600):
            info = call("getQueryInfo", {"queryId": submitted["queryId"], "pageToken": "0"})
            if info["errors"]:
                raise ValueError(info["errors"][0]["message"][:500])
            if info["status"] == "FINISHED":
                names = [c["name"] for c in info["result"]["schema"]]
                return [dict(zip(names, row)) for row in info["result"]["rows"]]
            time.sleep(0.1)
        raise OSError("the server is busy")

    def post(self, path, content=None):
        """(status, headers, body) of a successful answer"""
        body = b"" if content is None else json.dumps(content, ensure_ascii=False).encode()
        if len(body) > MAX_STATEMENT:
            raise ValueError(f"statement of {len(body)} bytes")
        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["Authorization"] = "Bearer " + self.token
        try:
            with urllib.request.urlopen(urllib.request.Request(self.url + path, body, headers), timeout=60) as answer:
                return answer.status, answer.headers, answer.read()
        except http.client.HTTPException as e:
            raise OSError(f"incomplete answer: {e!r}")
        except urllib.error.HTTPError as e:
            message = e.read().decode(errors="replace")[:500]
            if e.code == 429 or "COMMIT_CONFLICT" in message:
                raise OSError(message)
            if e.code >= 500:
                raise ServerFailure(f"{e.code} {message}")
            raise ValueError(f"{e.code} {message}")


class Writer:
    """Sends the transactions of one source in order, and keeps them while the server is away"""

    def __init__(self, server, name):
        self.server, self.name = server, name
        self.pending, self.changed = collections.deque(maxlen=MAX_PENDING), threading.Condition()
        self.sending, self.failures = False, 0
        threading.Thread(target=self.send, daemon=True).start()

    def add(self, statements):
        with self.changed:
            self.pending.append(transaction(statements))
            self.changed.notify_all()

    def send(self):
        while True:
            with self.changed:
                self.changed.wait_for(lambda: self.pending)
                query, self.sending = self.pending.popleft(), True
            try:
                self.server.run(query)
                if self.failures:
                    say(self.name, "is recorded again")
                self.failures = 0
            except OSError as e:  # writes are keyed, so running one twice changes nothing
                if not self.failures:
                    say(self.name, "can't be recorded now, will retry:", e)
                self.failures += 1
                if isinstance(e, ServerFailure) and self.failures >= MAX_ATTEMPTS:
                    say(self.name, "lost a sample:", e)
                    self.failures = 0
                else:
                    with self.changed:
                        if len(self.pending) < MAX_PENDING:
                            self.pending.appendleft(query)
                    time.sleep(5)
            except ValueError as e:
                say(self.name, "lost a sample:", e)
            with self.changed:
                self.sending = False
                self.changed.notify_all()

    def drain(self, seconds):
        with self.changed:
            return self.changed.wait_for(lambda: not self.pending and not self.sending, seconds)


class Host(threading.Thread):
    def __init__(self, config, interval, writer):
        super().__init__(daemon=True)
        self.config, self.interval, self.writer = config, interval, writer
        self.process, self.samples, self.cpu_seconds, self.reachable = None, 0, 0.0, None

    def command(self):
        return ssh(self.config, "python3", "-u", "-", json.dumps({**self.config, "interval": self.interval}))

    def run(self):
        while True:
            error = self.catch_up() or self.follow()
            if stopping.wait(0.5):
                return  # Ctrl-C also ends ssh. The machine is fine
            self.writer.add(unreachable_statements(self.config["name"], error, now()))
            if self.reachable is not False:
                say(self.config["name"], "is unreachable:", error)
            self.reachable = False
            time.sleep(self.interval)

    def catch_up(self):
        """Records what an installed sampler kept while this one was away, and returns why it couldn't"""
        while self.config.get("import") and not stopping.is_set():
            if not self.writer.drain(5):
                continue
            try:
                error, code, count = import_samples(self.writer.server, self.config)
                if code == 255:  # of ssh itself
                    return error
                if error or count <= 1:
                    return  # else the sampler went on while this was recorded
            except (OSError, ValueError, KeyError) as e:
                say(self.config["name"], "samples can't be imported now, will retry:", repr(e))
                stopping.wait(5)

    def follow(self):
        """Records samples until the machine stops sending them, and returns why"""
        with open(SAMPLER) as script:
            self.process = subprocess.Popen(self.command(), stdin=script, stdout=subprocess.PIPE,
                                            stderr=subprocess.PIPE, text=True)
        # A hung machine keeps the connection: end it when no sample comes
        timer = None
        try:
            while True:
                timer = threading.Timer(self.interval * 3 + 10, self.process.kill)
                timer.start()
                line = self.process.stdout.readline()
                timer.cancel()
                if not line:
                    break
                sample = json.loads(line)
                self.samples, self.cpu_seconds = self.samples + 1, sample["sampler_cpu_seconds"]
                if self.reachable is not True:
                    say(self.config["name"], "is sampled")
                self.reachable = True
                self.writer.add(host_statements(self.config["name"], sample, now()))
        except (ValueError, KeyError) as e:
            self.process.kill()
            return f"unreadable sample: {e!r}"
        finally:
            timer.cancel()
        errors = self.process.stderr.read().strip().splitlines()
        code = self.process.wait()
        return errors[-1] if errors else f"no samples (exit code {code})"


def ssh(machine, *command):
    """The arguments that run a command on a machine"""
    if not machine.get("ssh"):
        return list(command)
    return ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=5",
            "-o", "ServerAliveCountMax=3", machine["ssh"], shlex.join(command)]


class TaskLogs(threading.Thread):
    """Fetches the output of the tasks that someone asked for, and of test runs that failed in the last day"""

    def __init__(self, server, machines, interval):
        super().__init__(daemon=True)
        self.server, self.interval = server, interval
        self.machines = {m["name"]: m for m in machines}
        self.failed_at = None  # when failed runs were looked for
        self.busy, self.retry_at = set(), {}  # by machine, so that one that hangs doesn't hold back the others

    def run(self):
        while not stopping.wait(self.interval):
            try:
                self.cycle()
            except (OSError, ValueError, KeyError) as e:
                say("logs of tasks can't be recorded now, will retry:", repr(e))

    def cycle(self):
        # Less often, since the server records each statement as a job
        if self.failed_at is None or time.monotonic() - self.failed_at >= 30:
            self.request_failed()
            self.failed_at = time.monotonic()
        asked = self.server.read("from monitor.task_logs where state = 'requested' "
                                 "order by requested_at desc limit 200 select task_id, requested_at")
        if not asked:
            return
        ids = ", ".join(literal(row["task_id"]) for row in asked)
        tasks = {t["id"]: t for t in self.server.read(f"from monitor.tasks where id in ({ids}) select id, host, log_path")}
        by_machine = {}
        for row in asked:
            task = tasks.get(row["task_id"])
            if task and task["log_path"] and task["host"] in self.machines:
                by_machine.setdefault(task["host"], []).append((row, task["log_path"]))
            else:
                self.finish(row, {"error": "no log is recorded for this task"}, now())
        for name, requests in by_machine.items():
            if name not in self.busy and self.retry_at.get(name, 0) <= time.monotonic():
                self.busy.add(name)
                threading.Thread(target=self.fetch, args=(self.machines[name], requests[:20]), daemon=True).start()

    def request_failed(self):
        # Again if it was asked for before the end. 10 s allow for the machine's clock and its last lines
        self.server.run(
            "append to monitor.task_logs on task_id { from monitor.tasks "
            f"where result = 'failed' and ended_at > {now() - 86_400_000} and ended_at < {now() - 10_000} "
            "left join { from monitor.task_logs select task_id, requested_at } on id = task_id "
            "where requested_at is null or requested_at < ended_at + 10000 "
            f"select id as task_id, 'requested' as state, {now()} as requested_at }}")

    def fetch(self, machine, requests):
        try:
            read_at, error = now(), ""
            request = json.dumps({"logs": [path for _, path in requests], "test_dir": machine.get("test_dir")})
            try:
                with open(SAMPLER) as script:
                    done = subprocess.run(ssh(machine, "python3", "-", request), stdin=script, capture_output=True, timeout=60)
                answers = [json.loads(line) for line in done.stdout.decode(errors="replace").splitlines()]
                error = done.stderr.decode(errors="replace").strip()[-300:]
            except subprocess.TimeoutExpired:
                answers, error = [], "the machine didn't answer in 60 s"
            for (row, _), answer in zip(requests, answers):
                self.finish(row, answer, read_at)
            if len(answers) < len(requests):
                self.retry_at[machine["name"]] = time.monotonic() + 60
                for row, _ in requests[len(answers):]:
                    for s in upsert("task_logs", ["task_id"], [{"task_id": row["task_id"], "error": error}]):
                        self.server.run(s)
        except (OSError, ValueError, KeyError) as e:
            self.retry_at[machine["name"]] = time.monotonic() + 60
            say(machine["name"], "logs can't be recorded now, will retry:", repr(e))
        finally:
            self.busy.discard(machine["name"])

    def finish(self, row, answer, read_at):
        columns = {"error": literal(answer["error"])}
        state = "if parts is null then 'missing' else 'stored'"  # what was stored stays readable
        if "text" in answer:
            parts, cut = log_parts(answer["text"])
            rows = [{"task_id": row["task_id"], "part": i, "fetched_at": read_at, "text": t} for i, t in enumerate(parts)]
            for s in statements("task_log_parts", ["task_id", "part"], rows):
                self.server.run(s)
            columns.update(fetched_at=read_at, parts=len(parts), truncated=literal(cut or answer["truncated"]))
            state = "'stored'"
        # Someone may have asked again since the log was read
        same = f"requested_at = {row['requested_at']}" if row["requested_at"] is not None else "requested_at is null"
        columns["state"] = f"if {same} then ({state}) else state"
        self.server.run(f"append to monitor.task_logs on task_id {{ from monitor.task_logs where task_id = {literal(row['task_id'])} "
                        f"select task_id, {', '.join(f'{v} as {k}' for k, v in columns.items())} }}")


def import_samples(server, machine):
    """Records the samples that an installed sampler kept, newer than those the tables have.
    Returns why it didn't get all of them if so, the exit code, and how many it recorded"""
    name = machine["name"]
    last = server.read(f"from monitor.host_samples where host = {literal(name)} agg sampled_at.max as at")
    last = last[0]["at"] if last and last[0]["at"] else 0
    spool = shlex.quote(machine.get("folder", "wvlet-monitor") + "/samples")
    # A day more, as the sampler names its files by its own clock
    first = time.strftime("%Y-%m-%d", time.gmtime(max(0, last / 1000 - 86400)))
    script = (f'cd; cd {spool} && for f in samples-*.jsonl; do [ "$f" \\< samples-{first} ] || cat "$f" || exit 1; done')
    process = subprocess.Popen(ssh(machine, "bash", "-c", script), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    count = 0
    with process:
        for line in process.stdout:
            try:
                sample = json.loads(line)
            except ValueError:
                continue  # cut by a crash or a full disk
            if stopping.is_set():
                process.kill()
                break
            try:
                if sample["sampled_at"] > last:
                    run_with_retries(server, transaction(host_statements(name, sample, sample["sampled_at"])))
                    count += 1
            except (ServerFailure, ValueError, KeyError) as e:
                say(name, "lost a sample:", repr(e))
        errors = process.stderr.read().strip().splitlines()
    error = None
    if process.returncode != 0 or stopping.is_set():
        error = errors[-1] if errors else "stopped"
    if count or error:
        say(f"{name}: imported {count} samples" + (f", but not all: {error}" if error else ""))
    return error, process.returncode, count


def run_with_retries(server, query):
    for attempt in range(MAX_ATTEMPTS):
        try:
            return server.run(query)
        except OSError:
            if attempt == MAX_ATTEMPTS - 1 or stopping.wait(2):
                raise


def delete_old(server, days):
    limit = now() - days * 86_400_000
    for table, column in (("host_samples", "sampled_at"), ("tasks", "ended_at"), ("containers", "ended_at"),
                          ("ci_runs", "created_at"), ("ci_jobs", "ended_at"), ("ci_steps", "ended_at"),
                          ("task_logs", "fetched_at"), ("task_log_parts", "fetched_at"), ("ci_logs", "fetched_at"), ("ci_log_parts", "fetched_at")):
        server.run(f"from monitor.{table} where {column} < {limit} delete")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("config")
    parser.add_argument("--for", dest="seconds", type=float, help="stop after this time")
    parser.add_argument("--import", dest="import_only", action="store_true",
                        help="record what installed samplers kept, and stop")
    args = parser.parse_args()
    for s in (signal.SIGINT, signal.SIGTERM):
        signal.signal(s, lambda *_: stopping.set())
    config = json.loads(Path(args.config).read_text())
    token = Path(config["token_file"]).read_text().strip() if "token_file" in config else os.environ.get("WVLET_TOKEN")
    server = Server(config.get("server", "http://localhost:9090"), token)
    if args.import_only:
        errors = [import_samples(server, m)[0] for m in config.get("machines", []) if not stopping.is_set()]
        sys.exit(any(errors) or stopping.is_set())
    hosts = [Host(h, config.get("interval", 10), Writer(server, h["name"])) for h in config.get("machines", [])]
    for host in hosts:
        host.start()
    if hosts:
        TaskLogs(server, config["machines"], config.get("log_interval", 5)).start()
    ci = None
    if "github" in config:
        import github  # it uses this module
        ci = github.GitHub(config["github"], server, stopping)
        ci.start()
    begin, cleaned = time.time(), 0
    while not stopping.wait(1) and (not args.seconds or time.time() - begin < args.seconds):
        if time.time() - cleaned > 86400:
            try:
                delete_old(server, config.get("keep_days", 90))
                cleaned = time.time()
            except (OSError, ValueError) as e:
                say("can't delete old rows:", e)
                cleaned = time.time() - 86400 + 600
    stopping.set()
    if ci:
        ci.workers.shutdown(wait=False, cancel_futures=True)
    for host in hosts:
        host.writer.drain(10)
        if host.process:
            host.process.kill()
        say(f"{host.config['name']}: {host.samples} samples, the sampler used {host.cpu_seconds:.2f} s of CPU")


if __name__ == "__main__":
    main()
