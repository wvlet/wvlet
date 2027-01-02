"""Run with: python3 -m unittest discover scripts/test"""
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent.parent / "remote-bench"
# The nth submit fails if $FAIL_SUBMIT is n
WVLET = """#!/usr/bin/env bash
[ "$1" != "${REMOVED:-server}" ] || { echo "usage: wvlet [options] <command>"; exit 0; }
[ "$*" != "job --help" ] || echo "usage: job [options] <command>"
[ "$1" != server ] || shift
case "$2" in
  machines) printf "$MACHINES" ;;
  submit)
    [ "$3" != --help ] || exit 0
    n=$(($(cat "$STUBS/n" 2> /dev/null || echo 0) + 1)); echo "$n" > "$STUBS/n"
    [ "$n" != "${FAIL_SUBMIT:-}" ] || { echo "no room" >&2; exit 1; }
    printf 'job%s\\tQUEUED\\n' "$n" ;;
  show) printf 'state: %s\\nmachine: m1\\n' "$STATE" ;;
  logs) printf "$LOGS" ;;
  cancel) echo "${@: -1}" >> "$STUBS/canceled" ;;
esac
"""
RSYNC = """#!/usr/bin/env bash
echo "$2" > "$STUBS/copied"
exit "${RSYNC_EXIT:-0}"
"""


class RemoteBenchTest(unittest.TestCase):
    def bench(self, **env):
        """The exit code, the messages, and the canceled jobs"""
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        root = Path(folder.name)
        stubs = root / "stubs"
        stubs.mkdir()
        for name, text in (("wvlet", WVLET), ("rsync", RSYNC)):
            (stubs / name).write_text(text)
            (stubs / name).chmod(0o755)
        git = {"GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_SYSTEM": "/dev/null", "GIT_AUTHOR_NAME": "a",
               "GIT_AUTHOR_EMAIL": "a@example.com", "GIT_COMMITTER_NAME": "a", "GIT_COMMITTER_EMAIL": "a@example.com"}
        env = {"PATH": f"{stubs}:{os.environ['PATH']}", "HOME": str(root), "STUBS": str(stubs), "STATE": "FINISHED",
               "WVLET_TEST_SETTINGS": "/dev/null", "WVLET_TEST_QUEUE": "http://localhost:1",
               "WVLET_TEST_MACHINES": "m1=host1 m2=host2", "MACHINES": "m1\\tconnected\\t\\nm2\\tconnected\\t\\n",
               "LOGS": "Results: /home/x/results\\n", **git, **env}
        for command in (["init", "-q", "--bare", "remote"], ["clone", "-q", "remote", "repo"],
                        ["-C", "repo", "commit", "-q", "--allow-empty", "-m", "first"], ["-C", "repo", "push", "-q", "origin", "HEAD"]):
            subprocess.run(["git", *command], cwd=root, env=env, check=True, capture_output=True)
        done = subprocess.run([SCRIPT, "A=HEAD", "--", "true"], cwd=root / "repo", env=env, capture_output=True, text=True, timeout=60)
        canceled = stubs / "canceled"
        self.copied = (stubs / "copied").exists()
        return done.returncode, done.stderr, canceled.read_text().split() if canceled.exists() else []

    def test_results_are_copied(self):
        code, messages, canceled = self.bench()
        self.assertEqual((code, canceled, self.copied), (0, [], True), messages)
        self.assertIn("has the results of m1", messages)

    def test_a_wvlet_with_server_job(self):
        code, messages, canceled = self.bench(REMOVED="job")
        self.assertEqual((code, canceled, self.copied), (0, [], True), messages)

    def test_missing_results_are_an_error(self):
        code, messages, _ = self.bench(RSYNC_EXIT="23")
        self.assertEqual(code, 1)
        self.assertIn("They are on m1 in /home/x/results", messages)
        code, messages, _ = self.bench(LOGS="no such line\\n")
        self.assertEqual(code, 1)
        self.assertIn("wvlet job logs job3", messages)

    def test_a_failed_job_keeps_its_message(self):
        code, messages, _ = self.bench(STATE="FAILED")
        self.assertEqual((code, self.copied), (1, True))
        self.assertIn("The job ended as FAILED", messages)

    def test_no_job_stays_when_a_submit_fails(self):
        for n, canceled in (("1", []), ("2", ["job1"]), ("3", ["job1", "job2"])):
            with self.subTest(n):
                self.assertEqual(self.bench(FAIL_SUBMIT=n)[::2], (1, canceled))

    def test_unknown_machines_are_refused_before_a_submit(self):
        code, messages, canceled = self.bench(WVLET_TEST_MACHINES="m1=host1")
        self.assertEqual((code, canceled), (1, []))
        self.assertIn("aren't in WVLET_TEST_MACHINES", messages)
        self.assertNotIn("builds on", messages)


if __name__ == "__main__":
    unittest.main()
