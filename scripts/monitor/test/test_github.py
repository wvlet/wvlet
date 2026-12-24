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


class FakeApi:
    remaining = 5000

    def __init__(self):
        self.runs = {1: run(1, "in_progress"), 2: run(2, "queued", pull_requests=[{"number": 7}]),
                     3: run(3, "completed", "failure"), 4: run(4, "completed", "skipped")}
        self.jobs = {1: [job(10, 1, "in_progress"), job(11, 1, "queued", name="late")], 2: [],
                     3: [job(30, 3, "completed", "failure"), job(31, 3, "completed", "success", "lint")]}
        self.logs, self.calls = {30: "\x1b[31merror\x1b[0m: it's broken\r\n"}, []

    def json(self, path):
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
        api.json, first = lambda path: ({"total_count": 0, "workflow_runs": []} if "?per_page=100" in path and "jobs" not in path
                                        else first(path)), api.json
        api.jobs[9] = []
        collector.follow_live_runs()
        self.assertIn("actions/runs/9", api.calls)
        self.assertIn("jobs_recorded_at", collector.server.statements[-1])

    def test_a_broken_run_or_log_does_not_hold_back_the_others(self):
        api = FakeApi()
        first = api.json

        def answer(path):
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
            server, stopping = FakeServer(), mock.Mock(is_set=mock.Mock(side_effect=[False, True]), wait=lambda _: False)
            collector = github.GitHub({"repository": "o/n"}, server, stopping, FakeApi())
            self.addCleanup(collector.workers.shutdown)
            with mock.patch.object(collector, "cycle", side_effect=error):
                collector.run()
            self.assertEqual(any("monitor.sources" in s for s in server.statements), recorded)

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

        def answer(path):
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


if __name__ == "__main__":
    unittest.main()
