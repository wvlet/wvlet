"""Run with: python3 -m unittest discover scripts/monitor/test
UPDATE=1 rewrites task_logs.wv, which MonitorScriptsTest runs on a real store."""
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import collect
import sampler
from test_github import FakeServer

NOW = 1_000_000


class ReadLogTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.run = self.root / "t/logs/7-100"
        self.run.mkdir(parents=True)

    def read(self, path="/t/logs/7-100"):
        return sampler.read_log(self.root, "/t", path)

    def test_steps_without_secrets_and_colors(self):
        (self.run / "test.log").write_text("\x1b[31mred\x1b[0m\nexport API_TOKEN=abc123 x\n")
        answer = self.read()
        self.assertEqual(answer["text"].split("\n")[:2], ["==> test <==", "red"])
        self.assertNotIn("abc123", answer["text"])
        self.assertFalse(answer["truncated"])

    def test_secrets_that_are_not_on_a_command_line(self):
        key = "-----BEGIN RSA PRIVATE KEY-----\nMIIab/cd+ef\nMIIgh\n-----END RSA PRIVATE KEY-----\n"
        (self.run / "a.log").write_text('PASSWORD="abc def\n{\\"token\\": \\"abcdef\\", \\"n\\": 1}\n' + key + "after\n")
        (self.run / "b.log").write_text(key.partition("\n")[2] + "end\n")
        text = self.read()["text"]
        for secret in ("abc", "MII"):
            self.assertNotIn(secret, text)
        for kept in ('\\"n\\": 1}', "after", "end"):
            self.assertIn(kept, text)

    def test_keeps_the_end_from_a_whole_line(self):
        (self.run / "test.log").write_text("first\n" + "x" * 99 + "\n" + "last\n" * 3)
        with mock.patch.object(sampler, "MAX_LOG", 40):
            answer = self.read()
        self.assertEqual(answer["text"], "==> test <==\nlast\nlast\nlast\n\n")
        self.assertTrue(answer["truncated"])

    def test_reads_only_logs_of_test_runs(self):
        secret = self.root / "secret.log"
        secret.write_text("secret")
        (self.run / "link.log").symlink_to(secret)
        for path in ("/t/logs/7-100", "/t/logs/../../etc", "/etc/passwd", "/t/logs/7-100/..", "/t/logs/7-100\n", "", None,
                     "/t/logs/8-100"):
            answer = self.read(path)
            self.assertTrue(answer["error"], path)
            self.assertNotIn("text", answer)


class Now:
    """Runs what a thread would"""

    def __init__(self, target, args, daemon):
        self.start = lambda: target(*args)


class TaskLogsTest(unittest.TestCase):
    def test_statements(self):
        asked = [{"task_id": i, "requested_at": NOW} for i in ("m1/test-3-9", "m1/1-1", "m2/test-1-1")]
        paths = [{"id": "m1/test-3-9", "host": "m1", "log_path": "/t/logs/3-9"},
                 {"id": "m1/1-1", "host": "m1", "log_path": None},
                 {"id": "m2/test-1-1", "host": "m2", "log_path": "/t/logs/1-1"}]
        server = FakeServer([asked, paths])
        found = mock.Mock(stdout=b'{"text": "it\'s \\u2713\\n", "truncated": false, "error": ""}\n', stderr=b"")
        lost = mock.Mock(stdout=b"", stderr=b"ssh: can't connect")
        logs = collect.TaskLogs(server, [{"name": "m1", "ssh": "a", "test_dir": "/t"}, {"name": "m2", "ssh": "b"}], 1)
        with mock.patch.object(collect, "now", lambda: NOW), \
                mock.patch.object(collect.subprocess, "run", side_effect=[found, lost]):
            with mock.patch.object(collect.threading, "Thread", Now):
                logs.cycle()
            self.assertEqual((logs.busy, list(logs.retry_at)), (set(), ["m2"]))
        text = "\n---\n".join(server.statements) + "\n"
        file = Path(__file__).resolve().parent / "task_logs.wv"
        if os.environ.get("UPDATE"):
            file.write_text(text)
        self.assertEqual(file.read_text(), text, "run it with UPDATE=1")


if __name__ == "__main__":
    unittest.main()
