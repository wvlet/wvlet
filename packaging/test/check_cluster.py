#!/usr/bin/env python3
"""Check a running cluster: queries run on its workers, and keep working while a command runs.

usage: check_cluster.py <server url> <workers> <lineitem.parquet on the workers> [command...]
The API key comes from WVLET_API_KEY.
"""

import os
import re
import secrets
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import json

url, workers, data, command = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4:]
key = os.environ.get("WVLET_API_KEY", "")
DIGITS = "0123456789abcdefghjkmnpqrstvwxyz"


def ulid():
    n = (int(time.time() * 1000) << 80) | secrets.randbits(80)
    return "".join(DIGITS[(n >> (5 * i)) & 31] for i in range(25, -1, -1))


def request(path, body=None):
    headers = {"Authorization": f"Bearer {key}"} if key else {}
    if body is not None:
        headers["Content-Type"] = "application/json"
    r = urllib.request.Request(url + path, body, headers, method="GET" if body is None else "POST")
    return urllib.request.urlopen(r, timeout=60)


def metric(name):
    text = request("/metrics").read().decode()
    values = re.findall(rf"^{name}(?:{{.*}})? (\S+)$", text, re.M)
    if not values:
        raise OSError(f"/metrics has no {name}")
    return sum(map(float, values))


def statement(query, session):
    """Run a query and return its number of rows"""
    body = {"query": query, "sessionId": session, "requestId": ulid(), "waitMillis": 1000}
    r = request("/v1/statement", json.dumps(body).encode())
    path = f"/v1/statement/{r.headers['X-Wvlet-Query-Id']}/{r.headers['X-Wvlet-Slug']}"
    deadline = time.time() + 120
    n = 0
    while "X-Wvlet-Row-Count" not in r.headers and r.status != 204:
        if time.time() > deadline:
            raise RuntimeError(f"no result in 120 s: {query}")
        if r.status == 200:
            n += 1
        r = request(f"{path}/batch/{n}?wait=1000", b"")
    return int(r.headers.get("X-Wvlet-Row-Count", 0))


def wait_for(what, condition, seconds=120):
    deadline = time.time() + seconds
    last = None
    while time.time() < deadline:
        try:
            last = condition()
            if last:
                return
        except (OSError, urllib.error.URLError) as e:
            last = e
        time.sleep(0.5)
    sys.exit(f"FAILED: waited {seconds} s for {what}: {last}")


def query(session):
    rows = statement(
        f"from '{data}' group by l_returnflag, l_linestatus agg _.count as n, l_quantity.sum as q",
        session,
    )
    if rows != 4:
        raise RuntimeError(f"expected 4 rows, got {rows}")


wait_for("the server", lambda: request("/ready").status == 200)
wait_for(f"{workers} workers", lambda: metric("wvlet_cluster_workers") >= workers)
statement("use device cluster", "check")
before = metric("wvlet_cluster_tasks_total")
query("check")
tasks = metric("wvlet_cluster_tasks_total") - before
if tasks <= 0:
    sys.exit("FAILED: the query didn't run on the workers")
print(f"A query ran on the cluster in {tasks:.0f} tasks", flush=True)

if command:
    done, failures, count = threading.Event(), [], 0

    def run_command():
        try:
            subprocess.run(command, check=True)
        except Exception as e:
            failures.append(f"command: {e}")
        finally:
            done.set()

    lost = metric("wvlet_cluster_lost_workers_total")
    before = metric("wvlet_cluster_tasks_total")
    threading.Thread(target=run_command).start()
    while not done.is_set():
        try:
            query("check")
            count += 1
        except urllib.error.HTTPError as e:
            failures.append(f"query: {e} {e.read().decode()[:500]}")
        except Exception as e:
            failures.append(f"query: {e}")
    ran = metric("wvlet_cluster_tasks_total") - before
    lost = metric("wvlet_cluster_lost_workers_total") - lost
    print(f"{count} queries and {ran:.0f} tasks ran during: {' '.join(command)}", flush=True)
    if lost:
        failures.append(f"{lost:.0f} workers were lost instead of leaving")
    if not count or not ran:
        failures.append("no query ran on the cluster meanwhile")
    if failures:
        sys.exit("FAILED:\n" + "\n".join(failures[:10]))
print("OK")
