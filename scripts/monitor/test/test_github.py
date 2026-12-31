"""Run with: python3 -m unittest discover scripts/monitor/test
UPDATE=1 rewrites ci.wv, which MonitorScriptsTest runs on a real store."""
import json
import os
import sys
import threading
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import collect
import github

DAY = 86_400_000
NOW = 100 * DAY


def at(seconds):
    return github.iso(NOW + seconds * 1000)


def run(run_id, status, conclusion=None, created=-600, updated=0, **more):
    return {"id": run_id, "name": "CI", "path": "ci.yml", "event": "push", "head_branch": "develop", "head_sha": "abc",
            "display_title": "It's a \"title\" ✓", "pull_requests": [], "run_attempt": 1, "status": status,
            "conclusion": conclusion, "created_at": at(created), "run_started_at": at(created), "updated_at": at(updated),
            **more}


def job(job_id, run_id, status, conclusion=None, name="test"):
    return {"id": job_id, "run_id": run_id, "name": name, "run_attempt": 1, "status": status, "conclusion": conclusion,
            "runner_name": None if status == "queued" else "r1", "labels": ["ubuntu-latest"], "created_at": at(-500),
            "started_at": at(-440), "completed_at": at(-40) if status == "completed" else None,
            "steps": [{"number": 1, "name": "Set up job", "status": status, "conclusion": conclusion,
                       "started_at": at(-440), "completed_at": at(-430) if status == "completed" else None}]}


class FakeApi(github.GitHubApi):
    def __init__(self):
        super().__init__("o/r")
        self.remaining = 5000
        self.runs = {1: run(1, "in_progress"), 2: run(2, "queued", pull_requests=[{"number": 7}]),
                     3: run(3, "completed", "failure"), 4: run(4, "completed", "skipped")}
        self.jobs = {1: [job(10, 1, "in_progress"), job(11, 1, "queued", name="late")], 2: [],
                     3: [job(30, 3, "completed", "failure"), job(31, 3, "completed", "success", "lint")]}
        self.logs, self.calls = {30: "\x1b[31merror\x1b[0m: it's broken\r\n"}, []

    def json(self, path, again=False):
        self.calls.append(path)
        parts = path.partition("?")[0].split("/")
        if len(parts) == 2:
            runs = [r for r in self.runs.values() if "status=" not in path or f"status={r['status']}" in path]
            return {"total_count": len(runs), "workflow_runs": runs}
        if len(parts) == 3:
            return self.runs[int(parts[2])]
        jobs = self.jobs[int(parts[2])]
        return {"total_count": len(jobs), "jobs": jobs}

    def get(self, path, *options):
        job_id = int(path.split("/")[2])
        if job_id not in self.logs:
            raise github.NotFound("gh: Not Found (HTTP 404)")
        return self.logs[job_id]


class FakeServer:
    """Records statements, and answers reads with what a store would hold"""

    def __init__(self, answers=()):
        self.statements, self.answers = [], list(answers)

    def run(self, query):
        self.statements.append(query)

    def read(self, query):
        self.statements.append(query)
        return self.answers.pop(0)


class Clock:
    """A stop signal whose waits only move the time. Set after some cycles"""

    def __init__(self, test, cycles):
        self.time, self.cycles = NOW, cycles
        patch = mock.patch.object(github, "now", lambda: self.time)
        patch.start()
        test.addCleanup(patch.stop)

    def is_set(self):
        self.cycles -= 1
        return self.cycles < 0

    def wait(self, seconds):
        self.time += int(seconds * 1000)
        return False


class JobPagesTest(unittest.TestCase):
    def test_reads_every_page_and_waits_for_the_last_job(self):
        jobs = [job(i, 3, "completed", "success") for i in range(100)] + [job(100, 3, "in_progress")]
        clock, server = Clock(self, 99), FakeServer()
        api = mock.Mock(json=lambda path, again: {"total_count": len(jobs),
                                                  "jobs": jobs[100:] if path.endswith("&page=2") else jobs[:100]})
        ci = github.GitHub({"repository": "o/r"}, server, clock)
        ci.api = api
        row = {"run_id": 3, "workflow": "CI", "state": "ended", "conclusion": "failure", "updated_at": NOW}
        ci.record_jobs_of(row)
        text = "\n".join(server.statements)
        self.assertEqual({i for i in range(101) if f"[{i}, " in text}, set(range(101)))
        self.assertNotIn("jobs_recorded_at", text)
        jobs[100] = job(100, 3, "completed", "success")
        ci.record_jobs_of(row)
        self.assertIn("jobs_recorded_at", server.statements[-1])


class LimitsTest(unittest.TestCase):
    """GitHubApi with a fake `gh`"""

    def setUp(self):
        self.clock, self.asked, self.answers = Clock(self, 99), [], []
        self.api = github.GitHubApi("o/r")
        patch = mock.patch.object(github.subprocess, "run", self.gh)
        patch.start()
        self.addCleanup(patch.stop)

    def gh(self, command, **_):
        self.asked.append(command)
        status, headers, body = self.answers.pop(0)
        head = "".join(f"{k}: {v}\r\n" for k, v in headers.items())
        failed = not 200 <= status < 300
        return github.subprocess.CompletedProcess(command, int(failed), f"HTTP/2.0 {status} Text\r\n{head}\r\n{body}".encode(),
                                                  f"gh: Text (HTTP {status})".encode() if failed else b"")

    def answer(self, status=200, body="{}", remaining=4000, reset=1800, **headers):
        limits = {} if remaining is None else {"X-Ratelimit-Remaining": remaining,
                                               "X-Ratelimit-Reset": (NOW // 1000) + reset}
        self.answers.append((status, {**limits, **{k.replace("_", "-"): v for k, v in headers.items()}}, body))

    def paused_for(self):
        """Seconds until the next call, which must not reach GitHub before"""
        with self.assertRaises(github.Paused):
            self.api.json("a")
        self.assertEqual(self.answers, [])
        asked = len(self.asked)
        with self.assertRaises(github.Paused) as raised:
            self.api.get("b")
        self.assertEqual(len(self.asked), asked)
        return (raised.exception.until - self.clock.time) / 1000

    def test_a_limit_pauses_all_calls_until_github_says(self):
        self.answer(429, Retry_After=90)
        self.assertEqual(self.paused_for(), 90)
        self.clock.wait(90)
        self.answer(403, remaining=0, reset=1200)
        self.assertEqual(self.paused_for(), 1200 - 90 + github.CLOCKS / 1000)

    def test_waits_grow_when_github_gives_no_time(self):
        for seconds in (60, 120, 240):
            self.answer(403, "You have exceeded a secondary rate limit")
            self.assertEqual(self.paused_for(), seconds)
            self.clock.wait(seconds)
            self.answer()  # one call passes, and the next ones don't
            self.api.json("a")
        self.clock.wait(601)
        self.answer()
        self.api.json("a")
        self.answer(403, "You have exceeded a secondary rate limit")
        self.assertEqual(self.paused_for(), 60)

    def test_calls_at_the_same_time_count_as_one_limit(self):
        for _ in range(3):  # all began before the first answer
            with self.assertRaises(github.Paused):
                self.api.note_limits(403, {}, "secondary rate limit", 0)
        self.assertEqual(self.api.pause[1] - NOW, 60_000)

    def test_other_errors_do_not_pause(self):
        for status, kind in ((403, github.Unavailable), (404, github.NotFound), (502, github.Unavailable)):
            self.answer(status, "Must have admin rights")
            with self.assertRaises(kind) as raised:
                self.api.get("a")
            self.assertNotIsInstance(raised.exception, github.Paused)
        self.answer()
        self.api.get("a")

    def test_the_last_calls_are_left_to_others(self):
        self.answer(remaining=1000, reset=600)
        self.assertEqual(self.api.json("a"), {})
        self.assertEqual(self.paused_for(), 605)
        self.assertEqual(self.api.next_cycle(NOW, 60, 13)[0], NOW + 605_000)
        self.clock.wait(605)
        self.assertEqual(self.api.next_cycle(self.clock.time, 60, 13), (self.clock.time + 60_000, None))
        self.answer(remaining=4999, reset=4200)
        self.api.json("a")

    def test_cycles_get_rarer_as_the_calls_run_out(self):
        waits = []
        for remaining in (5000, 2500, 1500, 1100, 1001):
            self.answer(remaining=remaining, reset=1795)
            self.api.json("a")
            waits.append((self.api.next_cycle(NOW, 60, 20)[0] - NOW) // 1000)
        self.assertEqual(waits, [60, 60, 144, 720, 1800])
        # Unchanged answers cost nothing
        self.assertEqual(self.api.next_cycle(NOW, 60, 0), (NOW + 60_000, None))

    def test_an_unchanged_answer_costs_no_call(self):
        self.answer(body='{"n": 1}', Etag='W/"x"')
        self.assertEqual(self.api.json("a", again=True), {"n": 1})
        self.answer(304, "", Etag='"other"')
        self.assertEqual(self.api.json("a", again=True), {"n": 1})
        self.assertIn('If-None-Match: W/"x"', self.asked[1])
        self.assertEqual(self.api.spent, 1)
        self.answer(body='{"n": 2}', Etag='W/"y"')
        self.assertEqual(self.api.json("a", again=True), {"n": 2})
        for i in range(github.MAX_KEPT + 5):
            self.answer(Etag="e")
            self.api.json(f"b{i}", again=True)
        self.assertEqual(len(self.api.kept), github.MAX_KEPT)


class GitHubTest(unittest.TestCase):
    def setUp(self):
        clock, github.now = github.now, lambda: NOW
        self.addCleanup(setattr, github, "now", clock)

    def collector(self, server, api):
        collector = github.GitHub({"repository": "o/r", "days": 14}, server, threading.Event(), api)
        self.addCleanup(collector.workers.shutdown)
        # One worker, for the same order each time
        collector.workers = github.concurrent.futures.ThreadPoolExecutor(1)
        return collector

    def test_statements_match_the_file_that_the_store_test_runs(self):
        api = FakeApi()
        ended = {"run_id": 3, "workflow": "CI", "state": "ended", "conclusion": "failure", "updated_at": NOW}
        server = FakeServer([
            [], [{"synced_at": NOW - DAY}], [{"job_id": 30}], [ended], [],
            # The next cycle, from memory
            [{"synced_at": NOW}], [], []])
        collector = self.collector(server, api)
        collector.cycle()
        api.runs[1] = run(1, "completed", "success", updated=30)
        api.jobs[1] = [job(10, 1, "completed", "success"), job(11, 1, "completed", "success", "late")]
        collector.cycle()
        self.assertEqual(server.answers, [])
        file = Path(__file__).resolve().parent / "ci.wv"
        text = "\n---\n".join(server.statements) + "\n"
        if os.environ.get("UPDATE"):
            file.write_text(text)
        self.assertEqual(file.read_text(), text, "run it with UPDATE=1")

    def test_a_run_that_left_the_first_page_is_asked_for(self):
        api = FakeApi()
        collector = self.collector(FakeServer([[]]), api)
        collector.known = {9: (NOW, "running")}
        api.runs[9] = run(9, "completed", "cancelled")
        api.json, first = lambda path, **_: ({"total_count": 0, "workflow_runs": []} if "?per_page=100" in path and "jobs" not in path
                                        else first(path)), api.json
        api.jobs[9] = []
        collector.follow_live_runs()
        self.assertIn("actions/runs/9", api.calls)
        self.assertIn("jobs_recorded_at", collector.server.statements[-1])

    def test_a_broken_run_or_log_does_not_hold_back_the_others(self):
        api = FakeApi()
        first = api.json

        def answer(path, **_):
            if "runs/9" in path:
                raise github.NotFound("HTTP 404")
            if "runs/1/jobs" in path:
                raise github.Unavailable("HTTP 502")
            return first(path)
        api.json = answer
        server = FakeServer()
        collector = self.collector(server, api)
        collector.known = {9: (NOW, "running")}  # deleted on GitHub
        collector.follow_live_runs()
        self.assertTrue(any("'deleted'" in s for s in server.statements))
        self.assertNotIn(9, collector.known)
        ended = {"workflow": "CI", "state": "ended", "conclusion": "failure", "updated_at": NOW}
        server.statements.clear()
        collector.record_jobs([{**ended, "run_id": 1}, {**ended, "run_id": 3}])
        self.assertIn("[[3, ", server.statements[-1])
        with self.assertRaises(github.Unavailable):
            collector.record_jobs([{**ended, "run_id": 1}])
        # No longer asked for after three failures
        server.answers = [[]]
        collector.fetch_older_jobs(NOW)
        self.assertIn("run_id not in (0, 1)", server.statements[-1])

    def test_only_github_makes_github_unreachable(self):
        for error, recorded in ((OSError("connection refused"), False), (github.Unavailable("HTTP 502"), True)):
            server, stopping = FakeServer(), Clock(self, cycles=1)
            collector = github.GitHub({"repository": "o/n"}, server, stopping, FakeApi())
            self.addCleanup(collector.workers.shutdown)
            with mock.patch.object(collector, "cycle", side_effect=error):
                collector.run()
            self.assertEqual(any("monitor.sources" in s for s in server.statements), recorded)

    def test_a_limit_is_not_the_fault_of_a_run_or_a_log(self):
        api, server = FakeApi(), FakeServer()

        def limited(*_, **__):
            raise github.Paused("GitHub limits the calls of this login", NOW + 60_000)
        api.json = api.get = limited
        collector = self.collector(server, api)
        for _ in range(github.MAX_ATTEMPTS + 1):
            with self.assertRaises(github.Paused):
                collector.record_jobs([{"run_id": i, "workflow": "CI", "state": "ended", "conclusion": "failure",
                                        "updated_at": NOW} for i in (1, 3)])
            with self.assertRaises(github.Paused):
                collector.fetch_log(30)
        self.assertEqual((dict(collector.failures), server.statements), ({}, []))

    def test_a_long_wait_says_why_and_stays_heard(self):
        server, clock, api = FakeServer(), Clock(self, cycles=1), FakeApi()
        heard = []
        server.run = lambda query: heard.append((clock.time, query))
        api.pause = ("GitHub limits the calls of this login", NOW + 600_000)
        collector = github.GitHub({"repository": "o/r"}, server, clock, api)
        self.addCleanup(collector.workers.shutdown)
        collector.followed_at = NOW - 30_000
        with mock.patch.object(collector, "cycle", side_effect=github.Paused(*api.pause)):
            collector.run()
        self.assertEqual(clock.time, NOW + 600_000)
        self.assertGreaterEqual(heard[0][0], NOW + 90_000)  # until then the data is current
        times = [NOW, *(t for t, _ in heard), clock.time]
        self.assertLess(max(b - a for a, b in zip(times, times[1:])), 180_000)  # when the web UI calls it off
        for _, query in heard:
            self.assertIn("false", query)
            self.assertIn("GitHub limits the calls of this login. Goes on at ", query)

    def test_a_cycle_that_fails_still_costs(self):
        api = FakeApi()

        def answer(path, **_):
            api.spent += 1
            raise github.Unavailable("HTTP 502")
        api.json = answer
        collector = self.collector(FakeServer([[]]), api)
        with self.assertRaises(github.Unavailable):
            collector.cycle()
        self.assertEqual(collector.cost, 1)

    def test_a_log_that_is_not_there_yet_stays_requested(self):
        for ended_at, state in ((NOW - 1000, None), (NOW - DAY, "'missing'")):
            server = FakeServer([[{"state": "ended", "ended_at": ended_at}]])
            self.collector(server, FakeApi()).fetch_log(77)
            self.assertEqual("'missing'" if "'missing'" in server.statements[-1] else None, state)

    def test_older_runs_leave_calls_to_others(self):
        api = FakeApi()
        api.remaining = 100
        server = FakeServer()
        self.collector(server, api).fetch_older_jobs(NOW)
        self.assertEqual(server.statements, [])

    def test_searches_with_too_many_runs_are_split(self):
        api, searched = FakeApi(), []

        def answer(path, **_):
            searched.append(path)
            return {"total_count": 1500 if len(searched) == 1 else 1, "workflow_runs": []}
        api.json = answer
        self.collector(FakeServer(), api).list_runs(NOW - DAY, NOW)
        self.assertEqual([s.split("created=")[1] for s in searched], [
            f"{github.iso(NOW - DAY)}..{github.iso(NOW)}", f"{github.iso(NOW - DAY)}..{github.iso(NOW - DAY // 2)}",
            f"{github.iso(NOW - DAY // 2)}..{github.iso(NOW)}"])

    def test_large_writes_and_logs_fit_in_requests(self):
        def fits(statement):
            return collect.size({"query": statement}) < collect.MAX_STATEMENT
        rows = [github.run_row(run(i, "completed", "success", display_title="語'" * 200), "o/r") for i in range(300)]
        found = collect.statements("ci_runs", ["run_id"], rows)
        self.assertGreater(len(found), 1)
        self.assertTrue(all(map(fits, found)))
        self.assertEqual(sum(s.count("'CI'") for s in found), 300)
        text = "".join(f"{i} it's \"語\" \\ {'y' * (i % 90)}\n" for i in range(20_000)) + "z" * 100_000
        parts, cut = collect.log_parts(text)
        self.assertTrue(cut)
        self.assertEqual("".join(parts), text[-collect.MAX_LOG:])
        for part in parts:
            self.assertTrue(fits(collect.upsert("ci_log_parts", ["job_id", "part"], [{"job_id": 1, "part": 1, "text": part}])[0]))
        self.assertEqual(collect.log_parts(""), ([], False))
        # Colors stay, but not half of one
        self.assertEqual(collect.log_parts("\x1b[31mred\x1b[0m\x1b[2J\x08\r\n"), (["\x1b[31mred\x1b[0m\n"], False))
        for size, kept in ((4, "red\n"), (6, "red\n"), (8, "red\n"), (9, "\x1b[31mred\n"), (10, "a\x1b[31mred\n")):
            with mock.patch.object(collect, "MAX_LOG", size):
                self.assertEqual("".join(collect.log_parts("aa\x1b[31mred\n")[0]), kept)


if __name__ == "__main__":
    unittest.main()
