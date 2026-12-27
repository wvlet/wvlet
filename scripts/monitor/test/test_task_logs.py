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

    def test_steps_without_secrets(self):
        (self.run / "test.log").write_text("\x1b[31mred\x1b[0m\nexport API_TOKEN=abc123 x\n")
        answer = self.read()
        self.assertEqual(answer["text"].split("\n")[:2], ["==> test <==", "\x1b[31mred\x1b[0m"])
        self.assertNotIn("abc123", answer["text"])
        self.assertFalse(answer["truncated"])

    def test_leaves_out_codes_without_an_effect(self):
        for text, kept in (("\x1b[0m[\x1b[0m\x1b[31merror\x1b[0m\x1b[0m] \x1b[m", "[\x1b[31merror\x1b[0m] "),
                           ("\x1b[1m\x1b[31ma\x1b[32m\x1b[0m\x1b[33mb", "\x1b[1m\x1b[31ma\x1b[0m\x1b[33mb"),
                           ("\x1b[31m\x1b[0ma\x1b[31m", "a\x1b[31m"), ("\x1b[31ma\nb\x1b[0m", "\x1b[31ma\nb\x1b[0m")):
            self.assertEqual(sampler.only_colors(text), kept)
            self.assertEqual(sampler.only_colors(kept), kept)

    def test_colors_do_not_hide_secrets(self):
        self.run.joinpath("test.log").write_text(
            "\x1b[1;31mfailed\x1b[0m\x1b[2K\x07 in \x1b]8;;https://u:pw1@example.com\x1b\\a link\x1b]8;;\x1b\\\n"
            "API_TO\x1b[0mKEN=\x1b[32mpw2\x1b[0m\n--pass\x00word=pw3\n\x1b[1mhttps://u:p\x1b[0mw4@example.com\n"
            "\x1b[33m-----BEGIN \x1b[0mRSA PRIVATE KEY-----\nMII\n-----END RSA PRIVATE KEY-----\n")
        text = self.read()["text"]
        for secret in ("pw", "MII", "w4"):
            self.assertNotIn(secret, text)
        self.assertNotIn("\x1b]", text)
        # This line had one in the target of its link
        self.assertIn("\nfailed in a link\n", text)
        self.run.joinpath("test.log").write_text("\x1b[1;31mfailed\x1b[0m\x1b[2K\x07\nAPI_TO\x1b[0mKEN=pw\n\x1b[32mok\n")
        self.assertEqual(self.read()["text"], "==> test <==\n\x1b[1;31mfailed\x1b[0m\nAPI_TOKEN=***\n\x1b[32mok\n\n")

    def test_control_characters_do_not_join_a_secret_to_a_word(self):
        for line in ("key 100\rAKIAIOSFODNN7EXAMPLE", "ok\rglpat-SECRET0123", "ok\x1b[0mglpat-SECRET0123", "done\r-u bob:SECRET x",
                     "x\r--password SECRET", "--password\x0bSECRET", "x\x08--token=SECRET", "a\x1b]0;t\x07glpat-SECRET0123",
                     "TOKEN=SEC\x1b[1mRET", "--tok\x00en=SECRET \r-u bob:SECRET", "\x1b[31mTOKEN=SECRET\r\x1b[0m"):
            text = sampler.redact_log(f"{line}\nend")
            for secret in ("AKIA", "SEC", "RET"):
                self.assertNotIn(secret, text, ascii(line))
            self.assertTrue(text.endswith("\nend"), ascii(line))

    def test_a_color_ends_where_it_did(self):
        self.assertEqual(sampler.redact_log("\x1b[31mred\nTOKEN=x\x1b[0m\nplain"), "\x1b[31mred\nTOKEN=***\x1b[0m\nplain")
        self.assertEqual(sampler.redact_log("\x1b[31mred\x1b[0m 1\r\n\n2\n"), "\x1b[31mred\x1b[0m 1\n\n2\n")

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
