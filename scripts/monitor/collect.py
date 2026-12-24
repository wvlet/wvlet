#!/usr/bin/env python3
"""Records what machines do in the monitor's tables, through a Wvlet server. See design/monitoring.md

Usage: scripts/monitor/collect.py <config.json> [--for <seconds>]

WVLET_TOKEN  the API key, when the server asks for one
"""
import argparse
import collections
import json
import os
import shlex
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

SAMPLER = Path(__file__).resolve().parent / "sampler.py"
MAX_STATEMENT = 60_000  # bytes. The server refuses a request over 64 KB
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
    def __init__(self, url):
        self.url = url.rstrip("/") + "/v1/statement"

    def run(self, query):
        """Runs a statement without a result. Raises OSError when the server can't run it now, else ValueError"""
        body = json.dumps({"query": query, "language": "wvlet", "waitMillis": 30000, "source": "wvlet-monitor"},
                          ensure_ascii=False).encode()
        if len(body) > MAX_STATEMENT:
            raise ValueError(f"statement of {len(body)} bytes")
        headers = {"Content-Type": "application/json"}
        if os.environ.get("WVLET_TOKEN"):
            headers["Authorization"] = "Bearer " + os.environ["WVLET_TOKEN"]
        try:
            url = self.url
            for _ in range(20):
                with urllib.request.urlopen(urllib.request.Request(url, body, headers), timeout=60) as answer:
                    if answer.status != 202:
                        return
                    # Still running. Wait for this one, as a second copy could overtake a later sample
                    query, slug = answer.headers["X-Wvlet-Query-Id"], answer.headers["X-Wvlet-Slug"]
                    url, body = f"{self.url}/{query}/{slug}/batch/0?wait=30000", b""
            raise ValueError("a statement ran for more than 10 minutes")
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
        sampler = ["python3", "-u", "-", json.dumps({**self.config, "interval": self.interval})]
        if not self.config.get("ssh"):
            return sampler
        return ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=5",
                "-o", "ServerAliveCountMax=3", self.config["ssh"], shlex.join(sampler)]

    def run(self):
        while True:
            error = self.follow()
            if stopping.wait(0.5):
                return  # Ctrl-C also ends ssh. The machine is fine
            self.writer.add(unreachable_statements(self.config["name"], error, now()))
            if self.reachable is not False:
                say(self.config["name"], "is unreachable:", error)
            self.reachable = False
            time.sleep(self.interval)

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


def delete_old(server, days):
    limit = now() - days * 86_400_000
    for table, column in (("host_samples", "sampled_at"), ("tasks", "ended_at"), ("containers", "ended_at")):
        server.run(f"from monitor.{table} where {column} < {limit} delete")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("config")
    parser.add_argument("--for", dest="seconds", type=float, help="stop after this time")
    args = parser.parse_args()
    for s in (signal.SIGINT, signal.SIGTERM):
        signal.signal(s, lambda *_: stopping.set())
    config = json.loads(Path(args.config).read_text())
    server = Server(config.get("server", "http://localhost:9090"))
    hosts = [Host(h, config.get("interval", 10), Writer(server, h["name"])) for h in config.get("machines", [])]
    for host in hosts:
        host.start()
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
    for host in hosts:
        host.writer.drain(10)
        if host.process:
            host.process.kill()
        say(f"{host.config['name']}: {host.samples} samples, the sampler used {host.cpu_seconds:.2f} s of CPU")


if __name__ == "__main__":
    main()
