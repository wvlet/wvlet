"""Run with: python3 -m unittest discover scripts/test"""
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "project/release.rb"
ENV = {**os.environ, "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_SYSTEM": "/dev/null",
       "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.com",
       "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.com"}


class ReleaseTest(unittest.TestCase):
    """Runs the script in a clone, against a bare repository as origin"""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.origin = Path(folder.name) / "origin.git"
        self.clone = Path(folder.name) / "clone"
        self.git("init", "-q", "--bare", "-b", "main", str(self.origin), cwd=folder.name)
        self.git("clone", "-q", str(self.origin), str(self.clone), cwd=folder.name)
        self.git("switch", "-q", "-c", "main")
        self.commit("first")
        self.git("tag", "-a", "-m", "release", "v2025.3.1")
        self.commit("second")
        self.git("tag", "-a", "-m", "not a release", "work-in-progress")
        self.git("push", "-q", "origin", "main", "v2025.3.1")

    def git(self, *args, cwd=None):
        return subprocess.run(["git", *args], cwd=cwd or self.clone, env=ENV, check=True, text=True,
                              stdout=subprocess.PIPE, stderr=subprocess.DEVNULL).stdout.strip()

    def commit(self, message):
        self.git("commit", "-q", "--allow-empty", "-m", message)

    def release(self, answers):
        return subprocess.run(["ruby", str(SCRIPT)], cwd=self.clone, env=ENV, input=answers, text=True,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT)

    def pushed_tags(self):
        return self.git("tag", cwd=self.origin).split()

    def leave_the_clone_behind(self):
        self.commit("third")
        self.git("push", "-q", "origin", "main")
        self.git("reset", "-q", "--hard", "HEAD~1")

    def test_pushes_only_the_tag_of_the_release(self):
        result = self.release("2026.1.0\n")
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("last version: 2025.3.1", result.stdout)
        self.assertEqual(self.pushed_tags(), ["v2025.3.1", "v2026.1.0"])
        self.assertEqual(self.git("rev-parse", "v2026.1.0^{}", cwd=self.origin), self.git("rev-parse", "HEAD"))

    def test_stops_without_an_answer(self):
        self.assertNotEqual(self.release("").returncode, 0)
        self.assertEqual(self.pushed_tags(), ["v2025.3.1"])

    def test_a_failed_push_can_be_repeated(self):
        hook = self.origin / "hooks/pre-receive"
        hook.write_text("#!/bin/sh\nexit 1\n")
        hook.chmod(0o755)
        self.assertNotEqual(self.release("2026.1.0\n").returncode, 0)
        hook.unlink()
        result = self.release("2026.1.0\n")
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("last version: 2025.3.1", result.stdout)
        self.assertEqual(self.pushed_tags(), ["v2025.3.1", "v2026.1.0"])

    def test_stops_when_main_is_behind(self):
        self.leave_the_clone_behind()
        for answers in ("", "\n", "2026.1.0\n"):
            result = self.release(answers)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("1 newer commits", result.stdout)
            self.assertEqual(self.pushed_tags(), ["v2025.3.1"])

    def test_releases_an_older_commit_after_a_yes(self):
        self.leave_the_clone_behind()
        self.assertEqual(self.release("yes\n2026.1.0\n").returncode, 0)
        self.assertEqual(self.git("rev-parse", "v2026.1.0^{}", cwd=self.origin), self.git("rev-parse", "HEAD"))

    def test_stops_when_main_has_commits_of_its_own(self):
        before = self.git("rev-parse", "main", cwd=self.origin)
        self.commit("not reviewed")
        self.assertNotEqual(self.release("2026.1.0\n").returncode, 0)
        self.assertEqual(self.pushed_tags(), ["v2025.3.1"])
        self.assertEqual(self.git("rev-parse", "main", cwd=self.origin), before)

    def test_stops_when_the_version_exists(self):
        self.assertNotEqual(self.release("2025.3.1\n").returncode, 0)
        self.assertEqual(self.pushed_tags(), ["v2025.3.1"])


if __name__ == "__main__":
    unittest.main()
