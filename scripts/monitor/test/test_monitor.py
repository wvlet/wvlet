"""Run with: python3 -m unittest discover scripts/monitor/test
UPDATE=1 rewrites samples.wv, which MonitorScriptsTest runs on a real store."""
import http.server
import json
import os
import re
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import collect
import install
import sampler

TICKS = os.sysconf("SC_CLK_TCK")
BOOT = 1_000_000  # seconds


class ServerTest(unittest.TestCase):
    """What the answers of a server mean"""

    def setUp(self):
        self.answers, self.requests = answers, requests = [], []

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                self.rfile.read(int(self.headers["Content-Length"]))
                requests.append((self.path, self.headers["Authorization"]))
                status, body = answers.pop(0)
                self.send_response(status)
                self.send_header("X-Wvlet-Query-Id", "q")
                self.send_header("X-Wvlet-Slug", "s")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body.encode())

            def log_message(self, *_):
                pass

        http_server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
        self.addCleanup(http_server.server_close)
        self.addCleanup(http_server.shutdown)
        threading.Thread(target=http_server.serve_forever, args=(0.01,), daemon=True).start()
        self.server = collect.Server(f"http://127.0.0.1:{http_server.server_port}", "secret")

    def test_which_failures_are_sent_again(self):
        for status, body, kind in ((429, "", OSError), (409, "COMMIT_CONFLICT", OSError), (500, "", collect.ServerFailure),
                                   (400, "", ValueError)):
            self.answers.append((status, body))
            with self.assertRaises((OSError, ValueError)) as raised:
                self.server.run("select 1")
            self.assertIs(type(raised.exception), kind, status)

    def test_waits_for_a_statement_that_still_runs(self):
        self.answers += [(202, ""), (202, ""), (200, "")]
        self.server.run("select 1")
        wait = "/v1/statement/q/s/batch/0?wait=30000"
        self.assertEqual(self.requests, [(p, "Bearer secret") for p in ("/v1/statement", wait, wait)])


class DeleteOldTest(unittest.TestCase):
    def test_deletes_old_rows_by_columns_of_the_schema(self):
        statements, day = [], 86_400_000
        with mock.patch.object(collect, "now", lambda: 100 * day):
            collect.delete_old(mock.Mock(run=statements.append), 90)
        schema = (Path(collect.__file__).parent / "schema.sql").read_text()
        columns = {t: re.findall(r"(\w+) bigint", c) for t, c in re.findall(r"create table (\w+) \((.*?)\n\);", schema, re.S)}
        cleaned = set()
        for statement in statements:
            table, column, limit = re.fullmatch(r"from monitor\.(\w+) where (\w+) < (\d+) delete", statement).groups()
            self.assertIn(column, columns[table])
            self.assertEqual(int(limit), 10 * day)
            cleaned.add(table)
        # It has one row for each machine and repository
        self.assertEqual(set(columns) - cleaned, {"sources"})


class FakeProc:
    """A folder that looks like / of a machine at BOOT + 1000 s"""

    def __init__(self, folder):
        self.root = Path(folder)
        self.write("proc/uptime", "1000.00 5000.00\n")
        self.write("proc/locks", "")
        self.write("home/bench.lock", "")
        self.machine = sampler.Machine(self.root, now=lambda: BOOT + 1000)
        self.lock_lines = []

    def write(self, path, text):
        file = self.root / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(text)

    def process(self, pid, argv, start, parent=1, children=(), opens=()):
        # A command name may hold spaces and parentheses
        fields = ["S", str(parent)] + ["0"] * 17 + [str(start * TICKS)] + ["0"] * 5
        self.write(f"proc/{pid}/stat", f"{pid} (a) b) {' '.join(fields)}\n")
        self.write(f"proc/{pid}/cmdline", "\0".join(argv) + "\0")
        self.write(f"proc/{pid}/task/{pid}/children", " ".join(map(str, children)))
        (self.root / f"proc/{pid}/fd").mkdir()
        os.symlink(f"/work/{pid}", self.root / f"proc/{pid}/cwd")
        for i, path in enumerate(opens):
            os.symlink(path, self.root / f"proc/{pid}/fd/{i}")

    def lock(self, pid, mode="WRITE", waiting=False, kind="FLOCK", inode=None):
        s = os.stat(self.root / "home/bench.lock")
        where = f"{os.major(s.st_dev):02x}:{os.minor(s.st_dev):02x}:{inode or s.st_ino}"
        self.lock_lines.append(f"1: {'-> ' if waiting else ''}{kind}  ADVISORY  {mode} {pid} {where} 0 EOF\n")
        self.write("proc/locks", "".join(self.lock_lines))

    def tasks(self, test_dir=None):
        return sampler.Tasks(self.machine, "m1", ["/home/bench.lock"], test_dir)


class SamplerTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.proc = FakeProc(folder.name)

    def test_holder_and_waiters_of_flock_commands(self):
        p = self.proc
        p.process(10, ["flock", "/home/bench.lock", "bench", "--runs", "7"], 100, children=[11])
        p.process(11, ["bench", "--runs", "7"], 400)
        p.process(20, ["/usr/bin/flock", "-w", "60", "-s", "/home/bench.lock", "-c", "make test"], 500)
        p.lock(10)
        p.lock(20, mode="READ", waiting=True)
        p.lock(30, kind="POSIX")
        p.lock(31, inode=1)
        holder, waiter = p.tasks().sample()
        self.assertEqual(holder["command"], "bench --runs 7")
        self.assertEqual((holder["state"], holder["mode"]), ("running", "exclusive"))
        self.assertEqual((holder["queued_at"], holder["started_at"]), ((BOOT + 100) * 1000, (BOOT + 400) * 1000))
        self.assertEqual(holder["folder"], "/work/10")
        self.assertEqual((waiter["state"], waiter["mode"], waiter["waits_for"]), ("waiting", "shared", "the machine"))
        self.assertEqual(waiter["command"], "'make test'")
        self.assertEqual(waiter["queued_at"], (BOOT + 500) * 1000)
        self.assertNotIn("started_at", waiter)

    def test_script_that_locks_a_file_it_opened_keeps_its_id(self):
        p = self.proc
        p.process(40, ["bash", "bench.sh"], 200, opens=["/home/bench.lock"])
        p.process(41, ["flock", "9"], 300, parent=40)
        p.lock(41, waiting=True)
        waiting = p.tasks().sample()[0]
        self.assertEqual((waiting["command"], waiting["queued_at"]), ("bash bench.sh", (BOOT + 300) * 1000))
        # flock ends once it has the lock, and /proc/locks goes on naming it
        for part in ("stat", "cmdline"):
            (p.root / "proc/41" / part).unlink()
        p.lock_lines.clear()
        p.lock(41)
        running = p.tasks().sample()[0]
        self.assertEqual((running["id"], running["state"]), (waiting["id"], "running"))
        self.assertEqual(running["command"], "bash bench.sh")
        self.assertNotIn("queued_at", running)

    def test_command_that_outlives_its_flock_is_the_same_task(self):
        p = self.proc
        p.process(10, ["flock", "/home/bench.lock", "bench"], 100, children=[11])
        p.process(11, ["bench"], 400, opens=["/home/bench.lock"])
        # Older, and it has the file open too, but it waits
        p.process(5, ["flock", "/home/bench.lock", "other"], 50, opens=["/home/bench.lock"])
        p.lock(10)
        p.lock(5, waiting=True)
        tasks = p.tasks()
        before = tasks.sample()[0]
        for part in ("stat", "cmdline"):
            (p.root / "proc/10" / part).unlink()
        after = tasks.sample()[0]
        self.assertEqual((after["id"], after["command"]), (before["id"], "bench"))

    def test_holder_that_cannot_be_found_is_still_a_holder(self):
        self.proc.lock(99)
        task = self.proc.tasks().sample()[0]
        self.assertEqual((task["state"], task["command"]), ("running", "(unknown process)"))

    def status(self, run, **status):
        self.proc.write(f"home/test/logs/{run}/status.json", json.dumps({"command": ["--full"], **status}))

    def test_test_runs(self):
        p = self.proc
        host = ["python3", "test/bin/abc/host.py", "0123", "refs/runs/1", "langJVM/test"]
        p.process(50, host, 100)
        p.process(51, host, 100)
        p.process(52, ["bash"], 100)  # the pid of a killed run, used again
        p.lock(50, mode="READ")
        self.status("50-1000100", state="running", step="engine, others", waits_for="", queued_at=1, started_at=2)
        p.write("home/test/logs/51-1000100/sbt.log", "")
        p.process(55, host, 100)  # a task of the job queue, which writes no status
        p.write("proc/55/environ", "HOME=/home/test\0WVLET_TASK_LOCK=shared\0")
        p.write("home/test/logs/55-1000100/sbt.log", "")
        p.write("proc/51/environ", "WVLET_TASK_LOCK=\0HOME=/home/test\0")  # takes the lock itself
        self.status("52-1000100", state="waiting", waits_for="a test slot", queued_at=1)
        self.status("53-1000100", state="ended", result="passed", queued_at=1, started_at=2, ended_at=3)
        p.write("home/test/logs/54-1000100/sbt.log", "")
        tasks = p.tasks("/home/test")
        # The files are as old as the fake machine
        for folder in (p.root / "home/test/logs").iterdir():
            for file in folder.iterdir():
                os.utime(file, (BOOT + 900, BOOT + 900))
        found = {t["id"]: t for t in tasks.sample()}
        self.assertEqual(sorted(found), [f"m1/test-{pid}-1000100" for pid in (50, 51, 52, 53)])
        run = found["m1/test-50-1000100"]
        self.assertEqual((run["state"], run["mode"], run["step"]), ("running", "shared", "engine, others"))
        self.assertEqual(run["command"], "remote-test --full")
        self.assertEqual(run["log_path"], "/home/test/logs/50-1000100")
        old = found["m1/test-51-1000100"]
        self.assertEqual((old["state"], old["step"], old["command"]), ("waiting", "sbt", "remote-test langJVM/test"))
        lost = found["m1/test-52-1000100"]
        self.assertEqual((lost["state"], lost["result"], lost["ended_at"]), ("ended", "lost", (BOOT + 900) * 1000))
        self.assertEqual(found["m1/test-53-1000100"]["result"], "passed")
        # Finished runs are reported once
        self.assertEqual(len(tasks.sample()), 2)

    def test_many_finished_runs_are_reported_over_several_samples(self):
        for i in range(sampler.MAX_FINISHED + 5):
            self.status(f"{100 + i}-1000100", state="ended", result="passed", queued_at=1, started_at=2, ended_at=3)
        tasks = self.proc.tasks("/home/test")
        self.assertEqual([len(tasks.sample()) for _ in range(3)], [sampler.MAX_FINISHED, 5, 0])

    def test_a_finished_run_waits_for_room_in_a_sample(self):
        self.status("100-1000100", state="ended", result="passed", queued_at=1, started_at=2, ended_at=3)
        for i in range(sampler.MAX_TASKS):
            self.proc.lock(200 + i, waiting=True)
        tasks = self.proc.tasks("/home/test")
        self.assertEqual({t["kind"] for t in tasks.sample()}, {"lock"})
        self.proc.lock_lines.clear()
        self.proc.write("proc/locks", "")
        self.assertEqual([t["id"] for t in tasks.sample()], ["m1/test-100-1000100"])
        self.assertEqual(tasks.sample(), [])

    def test_secrets_are_removed(self):
        for argv in (["env", "GH_TOKEN=s3cret", "make"], ["x", "--password", "s3cret"], ["x", "--api-key=s3cret"],
                     ["bash", "-c", "export MY_SECRET='s3cret s3cret'; run"], ["git", "clone", "https://me:s3cret@host/x"],
                     ["curl", "-H", "Authorization: Bearer s3cret-s3cret"], ["bash", "-c", "x --token s3cret"],
                     ["sshpass", "-p", "s3cret", "ssh", "h"], ["mysql", "-ps3cret"], ["curl", "-u", "me:s3cret", "https://h"],
                     ["curl", "-d", '{"password": "s3cret"}'], ["curl", "-H", "Authorization: TD1 1234/abc s3cret"],
                     ["env", "DB_PASSWORD=correct& it's s3cret"], ["bash", "-c", "docker login -u me -p s3cret"],
                     ["x", "ghp_s3cret0123456789"], ["x", "s3cretABCDEFGHIJKLMNOPQRSTUVWXYZ0123456"]):
            text = sampler.command_text(argv)
            self.assertNotIn("s3cret", text)
            self.assertIn("***", text)
        for argv in (["bench", "tpch", "--sf", "10", "--out", "/home/leo/wvlet-perf/a1/B2"],
                     ["docker", "run", "-p", "8080:80", "-u", "1000", "image"],
                     ["git", "checkout", "0123456789abcdef0123456789abcdef01234567"],
                     ["remote-test", "runnerJVM/testOnly *RunnerSpecBasic -- spec:basic:hello.wv"]):
            self.assertNotIn("***", sampler.command_text(argv))
        self.assertLessEqual(len(sampler.command_text(["x" * 5000])), sampler.MAX_COMMAND)
        # Fast for long words too: it runs for each task of each sample
        begin = time.process_time()
        for word in ("x" * 100_000, "a1B" * 30_000, "token " * 20_000):
            sampler.command_text(["run", word])
        self.assertLess(time.process_time() - begin, 0.5)
        self.assertNotIn("\n", sampler.command_text(["bash", "-c", "a\nb"]))

    def test_cpu_between_samples(self):
        load = sampler.Load(self.proc.machine, "/")
        self.proc.write("proc/stat", "cpu  100 0 100 700 100 0 0 0 0 0\n")
        self.assertIsNone(load.cpu_percent())
        self.proc.write("proc/stat", "cpu  150 0 100 850 100 0 0 0 0 0\n")
        self.assertEqual(load.cpu_percent(), 25.0)


class SpoolTest(unittest.TestCase):
    def test_a_file_per_day_and_old_ones_go(self):
        with tempfile.TemporaryDirectory() as folder:
            spool, day = sampler.Spool(folder + "/samples"), 86400
            for at in (0, 1, day, (sampler.SPOOL_DAYS + 1) * day):
                spool.write(str(at), at)
            files = sorted(Path(folder, "samples").iterdir())
            self.assertEqual([f.read_text() for f in files], [f"\n{day}\n", f"\n{(sampler.SPOOL_DAYS + 1) * day}\n"])

    def test_install_keeps_the_rest_of_the_crontab_and_runs_the_sampler(self):
        with tempfile.TemporaryDirectory() as home:
            # A crontab command that keeps its table in a file
            Path(home, "bin").mkdir()
            fake = Path(home, "bin/crontab")
            fake.write_text('#!/bin/sh\nif [ "$1" = -l ]; then cat "$HOME/table" || { echo "$MESSAGE" >&2; exit 1; }; else cp "$1" "$HOME/table"; fi\n')
            fake.chmod(0o755)
            table = Path(home, "table")
            os.environ["MESSAGE"] = "cannot read"
            self.addCleanup(os.environ.pop, "MESSAGE")
            failing = {**os.environ, "HOME": home, "PATH": f"{home}/bin:{os.environ['PATH']}"}
            command = ["bash", "-c", install.script("m", "* * * * * new " + install.MARK)]
            nothing = install.archive({})
            self.assertNotEqual(subprocess.run(command, input=nothing, env=failing, cwd=home, capture_output=True).returncode, 0)
            self.assertFalse(table.exists())
            first = {**failing, "MESSAGE": "no crontab for me"}
            subprocess.run(command, input=nothing, env=first, cwd=home, check=True, stderr=subprocess.DEVNULL)
            self.assertEqual(table.read_text(), "* * * * * new " + install.MARK + "\n")
            mine = "# caf\u00e9\n\n0 1 * * * mine\n".encode("latin-1")
            table.write_bytes(mine)
            env = {**os.environ, "HOME": home, "PATH": f"{home}/bin:{os.environ['PATH']}"}

            def run(line, content=b""):
                subprocess.run(["bash", "-c", install.script("a b/monitor", line)], input=content, env=env, cwd="/", check=True)
            line = install.crontab_line("a b/monitor")
            content = install.archive({"sampler.py": b"import sys; open('ran', 'w').write(sys.argv[1])", "config.json": b'{"x": 1}'})
            run(line, content)
            run(line, content)
            self.assertEqual(table.read_bytes(), mine + f"{line}\n".encode())
            # What cron does with the line, with a flock command that macOS doesn't have
            command = line.split(" ", 5)[5].replace("flock -n sampler.lock ", "")
            subprocess.run(["sh", "-c", command], cwd=home, check=True)
            self.assertEqual(Path(home, "a b/monitor/ran").read_text(), '{"x": 1}')
            run(None)
            self.assertEqual(table.read_bytes(), mine)
            self.assertFalse(Path(home, "a b/monitor/sampler.py").exists())

    def test_import_records_only_newer_samples(self):
        with tempfile.TemporaryDirectory() as home:
            folder = Path(home, "m/samples")
            folder.mkdir(parents=True)
            lines = [json.dumps(sample(at * 1000, [])) for at in (5 * 86400, 5 * 86400 + 10)]
            (folder / "samples-1970-01-02.jsonl").write_text("not read\n")
            (folder / "samples-1970-01-06.jsonl").write_text(lines[0] + "\n" + lines[1][:20] + "\n" + lines[1] + "\n")
            ran = []

            class Store:
                def read(self, _):
                    return [{"at": 5 * 86400_000}]

                def run(self, query):
                    if "bad" in query:
                        raise ValueError("400")
                    ran.append(query)
            bad = json.dumps(sample(5 * 86400_000 + 5000, [{"id": "bad", "state": "running"}]))
            with open(folder / "samples-1970-01-07.jsonl", "w") as f:
                f.write(bad + '\n{"sampled_at": 432009000}\n')
            self.assertEqual(collect.import_samples(Store(), {"name": "m1", "folder": f"{home}/m"}), (None, 0, 1))
            self.assertIn("No such file", collect.import_samples(Store(), {"name": "m1", "folder": f"{home}/none"})[0])
            self.assertEqual(ran, [collect.transaction(collect.host_statements(
                "m1", json.loads(lines[1]), 5 * 86400_000 + 10_000))])


def sample(at, tasks, containers=()):
    return {"sampled_at": at, "cpus": 20, "memory_bytes": 1000, "sampler_cpu_seconds": 0.1,
            "load": {"cpu_percent": None if at == 10_000 else 50.0, "load1": 2.0, "memory_used_bytes": 400},
            "containers": containers, "tasks": tasks}


def recorded_transactions():
    bench = {"id": "m1/1-1", "kind": "lock", "mode": "exclusive", "command": "bench 'it''s' \\n ${x} `y`",
             "queued_at": 1000, "started_at": 4000, "state": "running", "waits_for": ""}
    script = {"id": "m1/2-1", "kind": "lock", "mode": "exclusive", "command": "bash b.sh", "pid": 2}
    container = {"container_id": "c1", "name": "db", "image": "db:1", "created_at": 1}
    waiting = {**script, "state": "waiting", "waits_for": "the machine", "queued_at": 5000}
    holding = {**script, "state": "running", "waits_for": ""}
    run = {"id": "m1/test-3-9", "kind": "remote-test", "state": "ended", "result": "passed", "command": "remote-test --full",
           "queued_at": 1000, "started_at": 2000, "ended_at": 9000}
    other = {**script, "id": "m2/2-1", "state": "running"}
    return [collect.transaction(s) for s in (
        collect.host_statements("m1", sample(10_000, [bench, waiting, run], [container]), 10_100),
        collect.host_statements("m2", sample(10_000, [other]), 10_100),
        collect.host_statements("m1", sample(20_000, [holding]), 20_100),
        # Docker didn't answer, so nothing is known about its containers
        collect.host_statements("m1", sample(30_000, [holding], None), 30_100),
        collect.unreachable_statements("m2", "ssh: can't connect", 30_100))]


class CollectTest(unittest.TestCase):
    def test_statements_match_the_file_that_the_store_test_runs(self):
        file = Path(__file__).resolve().parent / "samples.wv"
        text = "\n---\n".join(recorded_transactions()) + "\n"
        if os.environ.get("UPDATE"):
            file.write_text(text)
        self.assertEqual(file.read_text(), text, "run it with UPDATE=1")

    def test_a_full_sample_fits_in_a_request(self):
        for text in ("'", '"', "語"):
            task = {"id": "m1/1234567-123456789", "kind": "lock", "state": "waiting", "waits_for": "the machine",
                    "command": text * sampler.MAX_COMMAND, "folder": "語" * sampler.MAX_FOLDER, "queued_at": 1}
            query = collect.transaction(collect.host_statements("m1", sample(1, [task] * sampler.MAX_TASKS), 1))
            self.assertLess(len(json.dumps(query, ensure_ascii=False).encode()), collect.MAX_STATEMENT)

    def test_writes_wait_for_the_server_in_order(self):
        sent, up = [], threading.Event()

        class Flaky:
            def run(self, query):
                if not up.is_set():
                    raise OSError("connection refused")
                if "bad" in query:
                    raise ValueError("400")
                sent.append(query)

        sleep, collect.time.sleep = collect.time.sleep, lambda _: up.wait(5)
        self.addCleanup(setattr, collect.time, "sleep", sleep)
        writer = collect.Writer(Flaky(), "m1")
        for statement in ("a", "bad", "b"):
            writer.add([statement])
        self.assertFalse(writer.drain(0.05))
        up.set()
        self.assertTrue(writer.drain(5))
        self.assertEqual(sent, [collect.transaction([s]) for s in ("a", "b")])


if __name__ == "__main__":
    unittest.main()
