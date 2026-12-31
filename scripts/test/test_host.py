"""Run with: python3 -m unittest discover scripts/test"""
import contextlib
import io
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

# remote-test reads each file of scripts/remote, so a folder in it would stop it
sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "remote"))
import host

CASE = '<testcase classname="{0}" name="should work">{1}</testcase>'


class HostTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        (self.root / "work").mkdir()

    def run_main(self, args, reports, succeeds=True):
        """The exit code and the output of a run whose containers write these reports: folder -> class -> content"""
        def finish(steps, limit):
            for step in steps:
                for suite, content in reports.get(step, {}).items():
                    folder = self.root / "work/run" / ("source" if step == "sbt" else step) / "target/test-reports"
                    folder.mkdir(parents=True, exist_ok=True)
                    (folder / f"TEST-{suite}.xml").write_text(f'<testsuite name="{suite}">{content}</testsuite>')
            return {step: succeeds for step in steps}

        def sh(*command):
            if command[0] == "cp":
                Path(command[-1]).mkdir(parents=True, exist_ok=True)
            return "0" if command[0] == "du" else "tree"

        # What leave() removes, and a new run has logs of its own
        for folder in ("work/run", "logs/run"):
            shutil.rmtree(self.root / folder, ignore_errors=True)
        out = io.StringIO()
        with mock.patch.multiple(host, ROOT=self.root, work=self.root / "work/run", logs=self.root / "logs/run",
                                 commit="c", ref="r", image="i", create=True), \
                mock.patch.multiple(host, sh=sh, finish=finish, start=lambda *a: None, clean_up=lambda: None,
                                    keep_home=lambda home: None, show_errors=lambda step: None), \
                mock.patch.dict(os.environ, {"WVLET_TASK_LOCK": "1"}), contextlib.redirect_stdout(out):
            return host.main(args), out.getvalue()

    def test_each_pattern_needs_a_class(self):
        reports = {"sbt": {"wvlet.lang.ATest": CASE.format("wvlet.lang.ATest", "")}}
        for args, missing in [
                (["langJVM/testOnly *ATest"], None),
                (["langJVM/testOnly *ATest", "runnerJVM/testOnly *Typo"], "*Typo"),
                (["langJVM/testOnly *ATest *Typo"], "*Typo"),
                (["langJVM/testOnly *ATest; runnerJVM/testOnly wvlet.lang.BTest"], "wvlet.lang.BTest"),
                (["langJVM / Test / testOnly wvlet.lang.ATest"], None),
                (["langJVM/testOnly *ATest -- spec:basic:hello.wv"], None),
                (["langJVM/testOnly *ATest -- -l debug", "runnerJVM/testOnly *Typo -- -l debug"], "*Typo"),
                (["langJVM/testOnly * -*FuzzTest"], None),
                (["langJVM/testOnly -*FuzzTest"], None),
                (['set langJVM / Test / fork := true', "langJVM/testOnly *ATest"], None)]:
            with self.subTest(args):
                code, out = self.run_main(args, reports)
                self.assertEqual(code, 1 if missing else 0, out)
                self.assertIn(f"no test ran for {missing}" if missing else "PASSED 1 tests", out)

    def test_commands_that_run_no_test(self):
        for args in (["langJVM/Test/compile"], ["langJVM/test"], ["scalafmtCheckAll", "vscodeRunner/fastLinkJS"]):
            self.assertEqual(self.run_main(args, {})[0], 0)
        for args in (["langJVM/testOnly"], ["langJVM/testOnly -*FuzzTest"], ["langJVM/testOnly *ATest"]):
            self.assertEqual(self.run_main(args, {})[0], 1)

    def test_failures_fail_a_run(self):
        failed = {"sbt": {"x.ATest": CASE.format("x.ATest", "<failure/>")}}
        code, out = self.run_main(["langJVM/test"], failed)
        self.assertEqual(code, 1)
        self.assertIn("FAILED x.ATest: should work", out)
        self.assertEqual(self.run_main(["langJVM/test"], {}, succeeds=False)[0], 1)

    def test_each_shard_needs_tests(self):
        suite = {"x.ATest": CASE.format("x.ATest", "")}
        code, out = self.run_main(["--full"], {shard: suite for shard in host.SHARDS[1:]})
        self.assertEqual(code, 1)
        self.assertIn(f"{host.SHARDS[0]}: no test ran", out)
        self.assertFalse(any((self.root / "passed").iterdir()))

    def test_the_sources_of_a_passed_run_are_remembered(self):
        reports = {shard: {"x.ATest": CASE.format("x.ATest", "")} for shard in host.SHARDS}
        self.assertEqual(self.run_main(["--full"], reports)[0], 0)
        self.assertIn("already passed", self.run_main(["--full"], {})[1])


if __name__ == "__main__":
    unittest.main()
