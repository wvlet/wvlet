"""Run with: python3 -m unittest discover scripts/flaky/test"""
import contextlib
import io
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import changed
import ci_logs
import detect
import repair
import reproduce

T = "2026-12-25T08:37:27.6085823Z "
SUITE = "wvlet.lang.engine.catalog.SmallReadsTest"
TEST = "should fill the window at once with limit_first_parts off"


def log(*lines):
    return "".join(f"{T}{line}\n" for line in lines)


# Lines of run 51754098056
ASSERTION = log(
    f"[\x1b[32minfo\x1b[0m] {SUITE}:",
    "[info]   + should read as many row groups as a limit needs (26ms)",
    f"[\x1b[31merror\x1b[0m]   - {TEST}: Expected <true> but got <false> (SmallReadsTest.scala:184) (10ms)",
    "[error]     184|     n > 1 shouldBe true",
    "[info]   10 tests, 9 passed, 1 failed (1.15s)",
    "[error] failed tests:", f"[error]         {SUITE}",
    "[error] Test summary (1 test task failed):", "[error]   engineJVM / Test / testOnly", f"[error]         {SUITE}     FAIL")


def failed_job(**more):
    return {"id": 1, "name": "Scala 3 (engine)", "conclusion": "failure", "steps": [{"name": "Test", "conclusion": "failure"}], **more}


class LogTest(unittest.TestCase):
    def test_assertion(self):
        parsed = ci_logs.parse(ASSERTION)
        [f] = parsed["failures"]
        self.assertEqual((f["suite"], f["test"], f["module"], f["place"], f["suite_seconds"]),
                         (SUITE, TEST, "engineJVM", "SmallReadsTest.scala:184", 1.15))
        self.assertIn("Expected <true>", f["message"])
        self.assertEqual(parsed["passed"], {"should read as many row groups as a limit needs"})

    def test_exception_beside_another_suite(self):
        # The header of another suite comes between, as in run 51994890245
        [f] = ci_logs.parse(log(
            "[info] wvlet.lang.server.DurableRestartTest:", "[info] wvlet.lang.server.OtherTest:",
            "[error]   x should give the rows, without repeating tasks: null (130.01s)",
            "[error] java.util.concurrent.TimeoutException",
            "[error] \tat wvlet.lang.server.DurableRestartTest.f(DurableRestartTest.scala:290)",
            "[error] Test summary (2 test tasks failed):", "[error]   server / Test / testOnly",
            "[error]         wvlet.lang.server.DurableRestartTest     ERROR",
            "[error]         wvlet.lang.server.OtherTest     FAIL"))["failures"]
        self.assertEqual((f["suite"], f["test"], f["module"]),
                         ("wvlet.lang.server.DurableRestartTest", "should give the rows, without repeating tasks", "server"))

    def test_native_frames_and_unknown_suites(self):
        # Native's frames have no file, and a failure without a frame of a failed suite has no owner
        frames, none = ci_logs.parse(log(
            "[info] wvlet.lang.XTest:", "[error]   x should build it: null (1ms)",
            "[error] \tat wvlet.uni.test.UniTest.run(Unknown Source)", "[error] \tat wvlet.lang.cli.BuildTest$$Lambda$9.apply(Unknown Source)",
            "[info] wvlet.lang.OtherTest:", "[error]   x should stop: null (1ms)",
            "[error] Test summary (2 test tasks failed):", "[error]   cliCoreNative / Test / testOnly",
            "[error]         wvlet.lang.cli.BuildTest     FAIL", "[error]         wvlet.lang.cli.StopTest     FAIL"))["failures"]
        self.assertEqual((frames["suite"], none["suite"]), ("wvlet.lang.cli.BuildTest", ""))
        detect.name_suites([none, {**none, "suite": "wvlet.lang.cli.StopTest", "module": "cliCoreNative"}])
        self.assertEqual((none["suite"], none["module"]), ("wvlet.lang.cli.StopTest", "cliCoreNative"))

    def test_name_with_colons(self):
        self.assertEqual(ci_logs.strip_name("website:docs:flow.md:761: Expected <a: b> but got <c> (F.scala:187) (243ms)")[0],
                         "website:docs:flow.md:761")

    def test_an_error_log_is_no_test(self):
        self.assertEqual(ci_logs.parse(log("[error]   - (WvletMain.scala:166)"))["failures"], [])

    def test_names_for_commands(self):
        self.assertTrue(ci_logs.safe_class(SUITE))
        for name in ("a.b; rm", "Test", 'a.B"', "a.$(x)", "", None):
            self.assertFalse(ci_logs.safe_class(name))
        self.assertEqual(ci_logs.safe_filter('keep "; exit" a filter that is long'), "a filter that is long")
        self.assertEqual(ci_logs.safe_filter('"; !rm"'), "")


class VerdictTest(unittest.TestCase):
    def judge(self, results):
        """p passed, f failed, ? unknown: one run each on a commit of its own. A digit names the commit"""
        words = {"p": "passed", "f": "failed", "?": "unknown"}
        parts = results.split()
        return detect.judge([{"workflow": "CI", "job": "j", "sha": r[1:] or f"c{i}", "result": words[r[0]], "at": ""} for i, r in enumerate(parts)])[0]

    def test_history(self):
        for results, verdict in {
            "p p f p": "suspect", "p f p f p": "suspect", "f p": "suspect", "p f ? p": "suspect",
            "p f f p": "regression", "p f ? f p": "regression", "p p f f": "regression",
            "p p f": "insufficient", "p f ?": "insufficient", "f": "insufficient", "p p": "insufficient", "?": "insufficient",
            "p1 f2 p2": "same-commit", "f1 f2 p2 p3": "same-commit",
        }.items():
            self.assertEqual(self.judge(results), verdict, results)

    def test_jobs_are_judged_alone(self):
        def of(job, *results):
            return [{"workflow": "CI", "job": job, "sha": str(i), "result": r} for i, r in enumerate(results)]
        self.assertEqual(detect.judge(of("JVM", "passed", "failed", "passed") + of("JS", "passed", "failed", "passed"))[0], "suspect")
        self.assertEqual(detect.judge(of("JVM", "passed", "failed", "passed") + of("JS", "passed", "passed", "passed"))[0], "suspect")
        self.assertEqual(detect.judge(of("JVM", "passed", "failed", "passed") + of("JS", "failed", "failed"))[0], "regression")

    def test_failed_jobs_without_a_failed_test(self):
        for line, verdict in {
            "[error] Found 2 unreachable symbols!": "build",
            "[error] (langJVM / Compile / compileIncremental) Compilation failed": "build",
            "The hosted runner lost communication with the server.": "infrastructure",
            "curl: (22) The requested URL returned error: 503": "infrastructure",
            "##[error]Process completed with exit code 1.": "unexplained",
        }.items():
            self.assertEqual(detect.job_verdict(failed_job(), ci_logs.parse(log(line)))[0], verdict, line)
        self.assertEqual(detect.job_verdict(failed_job(conclusion="cancelled"), ci_logs.parse(""))[0], "infrastructure")

    def test_only_the_repository_is_trusted(self):
        run = {"head_branch": "develop", "event": "push", "head_repository": {"full_name": detect.REPO}}
        self.assertTrue(detect.is_trusted(run))
        for change in ({"event": "pull_request"}, {"head_repository": {"full_name": "someone/wvlet"}}, {"head_repository": None},
                       {"head_branch": "feature/x"}):
            self.assertFalse(detect.is_trusted({**run, **change}), change)

    def test_a_pass_must_have_run_the_test(self):
        class Logs:
            def parse(self, job_id):
                return {"passed": {TEST} if job_id == 3 else set()}
        history = [{"workflow": "CI", "job": "j", "job_id": i, "result": r, "sha": str(i), "at": ""} for i, r in enumerate(["passed", "passed", "failed", "passed"])]
        test = {"test": TEST, "history": history}
        detect.confirm([test], Logs())
        self.assertEqual([h["result"] for h in history], ["unknown", "unknown", "failed", "passed"])

    def test_what_blocks_a_repair(self):
        test = {"key": "abc", "file": "wvlet-x/T.scala", "failures": [{"at": "2026-12-25T10:00:00Z"}]}
        def pull(ref=detect.BRANCH + "abc", repo=detect.REPO, **more):
            return {"number": 1, "state": "closed", "merged_at": None, "closed_at": None, "files": [],
                    "head": {"ref": ref, "repo": {"full_name": repo}}, **more}
        blocked = lambda *pulls, repair=False, **attempts: bool(detect.in_the_way(test, pulls, attempts, repair))
        self.assertFalse(blocked())
        self.assertTrue(blocked(pull(state="open")))
        self.assertTrue(blocked(pull("fix/by-hand", state="open", files=["wvlet-x/T.scala"])))
        self.assertTrue(blocked(pull(closed_at="2026-12-25T11:00:00Z")))
        self.assertFalse(blocked(pull(merged_at="2026-12-25T09:00:00Z", closed_at="2026-12-25T09:00:00Z")))
        self.assertFalse(blocked(pull(repo="someone/wvlet", state="open")))
        after, before = "2026-12-25T11:00:00Z", "2026-12-25T09:00:00Z"
        self.assertTrue(blocked(abc={"not-reproduced": after}, repair=True))
        self.assertFalse(blocked(abc={"not-reproduced": before}))
        self.assertTrue(blocked(abc={"flaky": after}))
        self.assertTrue(blocked(abc={"gone": after}))
        self.assertFalse(blocked(abc={"not-run": after}))
        self.assertFalse(blocked(abc={"flaky": after}, repair=True))
        self.assertTrue(blocked(abc={"flaky": after, "repair": after}, repair=True))

    def test_rank(self):
        def test(key, verdict="suspect", failures=1, changes=(), blocked="", crowd=1):
            return {"key": key, "verdict": verdict, "failures": [{"at": key, "crowd": crowd}] * failures, "changes": changes, "blocked": blocked}
        tests = [test("1"), test("2", changes=["x"], failures=5), test("3", failures=2), test("4", "same-commit"),
                 test("5", "regression"), test("6", blocked="x"), test("7", "insufficient"), test("8"), test("9", crowd=9)]
        self.assertEqual([t["key"] for t in detect.rank(tests, 6)], ["4", "3", "8", "1", "9", "2"])

    def test_the_report_keeps_its_table(self):
        test = {"suite": "a.B", "test": "x | y ` z\n| new", "verdict": "suspect", "reason": "r", "blocked": "", "failures": []}
        self.assertEqual(len(detect.report([test], [], [], []).splitlines()), 7)


class EvidenceTest(unittest.TestCase):
    def test_a_failed_job_shows_only_what_its_log_names(self):
        test, failed = {"suite": SUITE, "test": TEST}, {"id": 1, "conclusion": "failure"}
        for parsed, result in (({}, "unknown"), ({1: {"failures": [], "passed": []}}, "unknown"),
                               ({1: {"failures": [], "passed": [TEST]}}, "passed"), ({1: {"failures": [test], "passed": []}}, "failed")):
            self.assertEqual(detect.result_of(test, failed, parsed), result)

    def test_reads_every_artifact_name_that_the_workflow_writes(self):
        workflow = (Path(__file__).resolve().parents[3] / ".github/workflows/flaky-tests.yml").read_text()
        results = re.findall(r'echo "found=([\w-]+)"', workflow)
        self.assertEqual(len(results), 5)
        artifacts = [{"name": f"flaky-reproduction-{r}-0123456789", "created_at": "2026"} for r in results]
        with mock.patch.object(detect, "pages", lambda path, *_, **__: artifacts if "artifacts" in path else [{"id": 1}]):
            self.assertEqual(detect.fetch_attempts(7), {"0123456789": dict.fromkeys(results, "2026")})


class ReproduceTest(unittest.TestCase):
    def test_counts_only_the_test(self):
        text = ASSERTION + log(f"[info]   + {TEST} (4ms)", f"[info]   + {TEST} and more (4ms)")
        self.assertEqual(reproduce.count(text, TEST), [False, True])

    def test_verdicts(self):
        self.assertEqual([reproduce.verdict(r) for r in ([], [True, True], [True, False], [False, False])],
                         ["not run", "not reproduced", "flaky", "regression"])

    def test_runs_needed(self):
        self.assertEqual([reproduce.runs_needed(*x) for x in ((1, 2), (1, 10), (1, 50))], [5, 29, 149])

    def test_command(self):
        def command(seconds, **more):
            return reproduce.test_command({"module": "engineJVM", "suite": SUITE, "test": TEST, "failures": [{"suite_seconds": seconds}], **more})
        self.assertEqual(command(1), f"engineJVM/testOnly {SUITE}")
        self.assertEqual(command(60), f'engineJVM/testOnly {SUITE} -- "{TEST}"')
        for bad in ({"module": "x; y"}, {"suite": "a.B; c"}):
            with self.assertRaises(SystemExit):
                command(1, **bad)

    def test_repeat(self):
        candidate = {"module": "engineJVM", "suite": SUITE, "test": TEST, "failures": [{"suite_seconds": 1}]}
        ok, bad = f"[info]   + {TEST} (1ms)", f"[error]   - {TEST}: Expected <1> but got <2> (1ms)"
        def results(outputs, code=0, **options):
            outputs = iter(outputs)
            old = reproduce.run_sbt, reproduce.busy
            # The first call compiles
            reproduce.run_sbt = lambda commands, limit, file: (code if "testOnly" in commands[0] else 0, log(*next(outputs)[:len(commands)]) if "testOnly" in commands[0] else "")
            reproduce.busy = lambda cores: []
            try:
                found, self.note = reproduce.repeat(candidate, 5, Path("."), **options)
                return found
            finally:
                reproduce.run_sbt, reproduce.busy = old
        self.assertEqual(results([[ok, bad], [ok] * 25], most=6), [True, False, True, True, True, True])
        self.assertEqual(results([[bad]] * 9), [False] * reproduce.GIVE_UP)
        self.assertEqual(results([[ok, bad]] * 9, most=9, stop_at_failure=True), [True, False])
        self.assertEqual((results([[]]), self.note), ([], reproduce.GONE))
        self.assertEqual(results([[]], code=1), [])
        self.assertNotEqual(self.note, reproduce.GONE)
        # Another test of the suite failed: the fix isn't checked
        self.assertEqual(results([[ok, ok]] * 9, code=1, most=9, stop_at_failure=True), [True, True])

    def test_an_interrupt_ends_sbt(self):
        with tempfile.TemporaryDirectory() as folder:
            sbt = Path(folder, "sbt")
            sbt.write_text("#!/bin/sh\necho $$ > pid.part && mv pid.part pid\nexec sleep 60\n")
            sbt.chmod(0o755)
            # A process in the background may ignore SIGINT
            script = ("import signal, sys; from pathlib import Path; signal.signal(signal.SIGINT, signal.default_int_handler); "
                      f"sys.path.insert(0, {str(Path(reproduce.__file__).parent)!r}); import reproduce; "
                      "reproduce.run_sbt(['test'], 60, Path('log'))")
            run = subprocess.Popen([sys.executable, "-c", script], cwd=folder, stderr=subprocess.DEVNULL)
            self.addCleanup(run.kill)
            end = time.time() + 30
            while not Path(folder, "pid").exists() and time.time() < end:
                time.sleep(0.05)
            pid = int(Path(folder, "pid").read_text())
            run.send_signal(signal.SIGINT)
            self.assertNotEqual(run.wait(30), 0)
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, signal.SIGKILL)


FILE = "wvlet-engine/.jvm/src/test/scala/wvlet/lang/engine/catalog/SmallReadsTest.scala"


def patch(*lines, file=FILE):
    return f"diff --git a/{file} b/{file}\nindex 1..2 100644\n--- a/{file}\n+++ b/{file}\n@@ -1,2 +1,2 @@\n" + "\n".join(lines) + "\n"


class ChangedTest(unittest.TestCase):
    def test_suites_of_a_file(self):
        text = "package wvlet.lang.engine\npackage bench\n\nclass ATest extends UniTest:\n  class Inner\nfinal class BTest\nabstract class Base\ncase class Row(a: Int)\n"
        self.assertEqual(changed.suites("wvlet-bench/src/test/scala/x/ATest.scala", text),
                         ["wvlet.lang.engine.bench.ATest", "wvlet.lang.engine.bench.BTest"])
        for path in ["wvlet-engine/.jvm/src/test/scala/A.scala", "wvlet-lang/.jvm-native/src/test/scala/A.scala"]:
            self.assertTrue(changed.suites(path, text), path)
        for path in ["wvlet-engine/.js/src/test/scala/A.scala", "wvlet-lang/.native/src/test/scala/A.scala", "wvlet-ui/src/test/scala/A.scala",
                     "wvlet-engine-gpu/src/test/scala/A.scala", "wvlet-lang/src/main/scala/A.scala", "wvlet-lang/src/test/resources/A.scala"]:
            self.assertEqual(changed.suites(path, text), [], path)

    def test_changed_files(self):
        with tempfile.TemporaryDirectory() as folder:
            def git(*args):
                subprocess.run(["git", "-C", folder, "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false", *args],
                               check=True, capture_output=True)
            git("init", "-q")
            for name in ["same", "edited", "deleted"]:
                Path(folder, name).write_text("1\n")
            git("add", "."), git("commit", "-qm", "a")
            Path(folder, "edited").write_text("2\n")
            Path(folder, "deleted").unlink()
            Path(folder, "a new one").write_text("1\n")
            git("add", "-A"), git("commit", "-qm", "b")
            self.assertEqual(sorted(changed.changed_files("HEAD^1", folder)), ["a new one", "edited"])

    def test_report(self):
        names = ["a.ATest", "a.BTest", "a.Helper"]
        # Suites of two modules run side by side
        part = log("[info] a.ATest:", "[info] a.BTest:", "[info]   1 tests, 1 passed (20ms)")
        run = part + log("[info]   1 tests, 1 passed (20ms)", "[\x1b[32msuccess\x1b[0m] elapsed time: 6 s, cache 77%")
        self.assertEqual(changed.report(names, 0, run * 3, 3), (True, "2 changed test classes ran, and passed 3 full rounds"))
        self.assertEqual(changed.report(names, -9, run * 2 + part, 10),
                         (True, "2 changed test classes ran, and passed 2 full rounds before the time ran out"))
        ok, message = changed.report(names, -9, part, 10)
        self.assertTrue(ok)
        self.assertIn("Not started, or no suite: a.Helper", message)
        self.assertFalse(changed.report(names, 1, "", 10)[0])
        # Also when the limit ends sbt after the failure
        for code in [1, -9]:
            ok, message = changed.report([SUITE], code, ASSERTION, 10)
            self.assertFalse(ok)
            self.assertIn(TEST, message)


class MustPassTest(unittest.TestCase):
    def test_exit_codes(self):
        needed = reproduce.runs_needed(5, 10)
        with tempfile.TemporaryDirectory() as folder:
            candidate, before = Path(folder) / "candidate.json", Path(folder) / "before.json"
            candidate.write_text(json.dumps({"key": "k", "suite": SUITE, "test": TEST, "module": "engineJVM", "job": "test"}))
            before.write_text(json.dumps({"failed": 5, "runs": 10}))
            for results, note, code in (([True] * needed, "", 0), ([True] * (needed - 1), "", 1),
                                        ([True] * needed + [False], "", 1), ([True] * needed, "stopped", 1)):
                argv = ["reproduce.py", str(candidate), "--out", folder, "--must-pass", str(before)]
                with mock.patch.object(sys, "argv", argv), mock.patch.object(reproduce, "repeat", lambda *_: (results, note)), \
                        mock.patch.object(reproduce, "test_command", lambda _: "test"), contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(reproduce.main(), code, (len(results), note))


class RepairTest(unittest.TestCase):
    def refused(self, text):
        return bool(repair.check(text)[0])

    def test_accepts_a_fix(self):
        bad, look = repair.check(patch("-    val n = started()", "+    awaitUntil(started() > 1)", "+    val n = started()",
                                       "-    n > 1 shouldBe true", "+      n > 1 shouldBe true"))
        self.assertEqual(bad, [])
        self.assertEqual(look, ["awaitUntil(started() > 1)"])

    def test_refuses_what_hides_a_failure(self):
        for lines in (["-    n > 1 shouldBe true"], ["-    n > 1 shouldBe true", "+    n > 0 shouldBe true"],
                      ['-  test("a") {', '+  test("a", Flaky) {'], ["+  ignore(\"slow\")"], ["+  pending"], ["+    Thread.sleep(1000)"],
                      ["+    retry(3) {"], ["+    case _: Throwable => ()"], ['+    if sys.env.contains("CI") then'],
                      ["+  val key = \"sk-ant-abc\""], [" same"],
                      ["     x shouldBe", "-      List(1, 2)", "+      List(1)"], ["+    /*", "     x shouldBe 1", "+    */"],
                      ["+    if false then"], ["+    return"], ["+    catch case e: AssertionError => ()"], ["+    Try {"],
                      ["+    val n = 1;\fThread.sleep(1)"], ["+    val n = 1;\rThread.sleep(1)"], ['+    log(" // "); Thread.sleep(1000)'],
                      ["   val knownGaps = Set(", '+    "q1",'], ["+  val tag = Flaky"], ["+    assume(n > 1)"],
                      ["+  excludeFilter := x"], ['+    System.getenv("CI")'], ["+    case NonFatal(e) => n"]):
            self.assertTrue(self.refused(patch(*lines)), lines)

    def test_exit_codes(self):
        with tempfile.TemporaryDirectory() as folder:
            good, bad = Path(folder) / "good", Path(folder) / "bad"
            good.write_text(patch("+  val a = b"))
            bad.write_text(patch('+  val key = "sk-ant-abc"'))
            for command in ("check", "scan"):
                for file, code in ((good, 0), (bad, 1)):
                    with mock.patch.object(sys, "argv", ["repair.py", command, str(file)]), contextlib.redirect_stdout(io.StringIO()):
                        self.assertEqual(repair.main(), code, (command, file.name))

    def test_refuses_other_files(self):
        for file in (".github/workflows/test.yml", "build.sbt", "wvlet-engine/../build.scala", "scripts/flaky/repair.py",
                     "wvlet-engine/src/test/scala/FeatureFloors.scala", "wvlet-engine/x.json"):
            self.assertTrue(self.refused(patch("+  val a = b", file=file)), file)
        self.assertTrue(self.refused(patch("+  val a = b").replace("index 1..2 100644", "deleted file mode 100644")))
        self.assertTrue(self.refused(patch(*["+  val a = b"] * 201)))

    def test_body(self):
        with tempfile.TemporaryDirectory() as folder:
            folder = Path(folder)
            candidate = {"suite": SUITE, "test": TEST, "failures": [
                {"url": "https://x", "job": "j", "sha": "abc", "excerpt": ["~~~", "@someone\x1b[31m"]}]}
            result = {"commit": "abc", "runs": 20, "failed": 2, "command": "./sbt x"}
            for name, value in {"candidate": candidate, "before": result, "after": {**result, "runs": 29, "failed": 0}}.items():
                (folder / f"{name}.json").write_text(json.dumps(value))
            (folder / "repair.patch").write_text(patch("+  val a = b"))
            (folder / "diagnosis.md").write_text("A race\n~~~\n# not a heading")
            title, text = repair.body(folder)
            self.assertIn("SmallReadsTest", title)
            self.assertIn("4.7%", text)
            self.assertEqual(text.count("~~~") % 2, 0)
            self.assertIn("~ ~ ~\n# not a heading", text)
            (folder / "diagnosis.md").write_text("sk-ant-x")
            with self.assertRaises(SystemExit):
                repair.body(folder)


if __name__ == "__main__":
    unittest.main()
