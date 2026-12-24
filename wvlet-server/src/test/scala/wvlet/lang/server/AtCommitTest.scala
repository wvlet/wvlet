/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.server

import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters.*

/** `scripts/runner/at-commit` on a repository whose test script only tells how it was called */
class AtCommitTest extends UniTest:
  private val script =
    Iterator
      .iterate(Path.of("").toAbsolutePath)(_.getParent)
      .takeWhile(_ != null)
      .map(_.resolve("scripts/runner/at-commit"))
      .find(Files.exists(_))
      .get

  // The machines run Linux; macOS has no flock command
  private val isLinux = sys.props("os.name") == "Linux"

  private val base = Path.of("target", "at-commit-test").toAbsolutePath
  Files.createDirectories(base)

  private class Env:
    val home = Files.createTempDirectory(base, "home")
    val repo = Files.createDirectories(home.resolve("origin"))

    def start(command: String*): Process =
      val p = ProcessBuilder(command.asJava).directory(repo.toFile).redirectErrorStream(true)
      p.environment().put("HOME", home.toString)
      p.environment().put("WVLET_TEST_REPO", repo.toString)
      for who <- Seq("AUTHOR", "COMMITTER") do
        p.environment().put(s"GIT_${who}_NAME", "test")
        p.environment().put(s"GIT_${who}_EMAIL", "test@example.com")
      p.start()

    def end(p: Process): (Int, String) =
      val out = String(p.getInputStream.readAllBytes())
      p.waitFor(60, TimeUnit.SECONDS) shouldBe true
      (p.exitValue(), out.trim)

    def git(args: String*): String =
      val (code, out) = end(start(("git" +: args)*))
      if code != 0 then
        fail(s"git ${args.mkString(" ")}: ${out}")
      out

    /** Commits a test script that prints `text`, its arguments, and what the ref names */
    def commit(text: String): String =
      val dir = Files.createDirectories(repo.resolve("scripts/remote"))
      Files.writeString(
        dir.resolve("host.py"),
        s"""import os, subprocess, sys
           |repo = os.path.join(os.path.dirname(__file__), "..", "..", "repo.git")
           |assert sys.argv[2].startswith("refs/at-commit/")  # host.py cleans up refs/runs
           |ref = subprocess.check_output(["git", "-C", repo, "rev-parse", sys.argv[2]], text=True).strip()
           |print("${text}", ref == sys.argv[1], sys.argv[3:])
           |""".stripMargin
      )
      git("add", "-A")
      git("commit", "-q", "-m", text)
      git("rev-parse", "HEAD")

    def atCommit(args: String*): (Int, String) =
      val (code, out) = end(start((script.toString +: args)*))
      (code, out.linesIterator.toList.lastOption.getOrElse(""))

  end Env

  private def withRepo(body: Env => Unit): Unit =
    if !isLinux then
      skip("at-commit needs Linux")
    val e = Env()
    e.git("init", "-q", "-b", "main")
    body(e)

  test("should run the scripts of a commit, given by its id or a branch") {
    withRepo { e =>
      val first = e.commit("one")
      e.git("switch", "-q", "-c", "feature/x")
      e.commit("two")
      e.atCommit(first, "langJVM/test", "a *b") shouldBe (0, "one True ['langJVM/test', 'a *b']")
      e.atCommit(first.take(10), "--full") shouldBe (0, "one True ['--full']")
      e.atCommit("feature/x", "--full", "--force") shouldBe (0, "two True ['--full', '--force']")
      // A branch that moved
      e.commit("three")
      e.atCommit("feature/x", "--full") shouldBe (0, "three True ['--full']")
    }
  }

  test("should leave nothing behind when a commit has no test script, or a run was killed") {
    withRepo { e =>
      Files.writeString(e.repo.resolve("README"), "x")
      e.git("add", "-A")
      e.git("commit", "-q", "-m", "no script")
      e.atCommit("main", "--full") shouldBe (1, "main has no scripts/remote/host.py")
      val folder = e.home.resolve("wvlet-test")
      def refs = e.git("-C", folder.resolve("repo.git").toString, "for-each-ref", "refs/at-commit")
      refs shouldBe ""
      Files.list(folder.resolve("bin")).count() shouldBe 0L
      val first = e.commit("one")
      e.atCommit("main", "--full")._1 shouldBe 0
      e.git("-C", folder.resolve("repo.git").toString, "update-ref", "refs/at-commit/100-1", first)
      e.atCommit("main", "--full")._1 shouldBe 0
      refs.contains("100-1") shouldBe false
    }
  }

  test("should run several commits at once") {
    withRepo { e =>
      val commits = (1 to 4).map(i => e.commit(s"c${i}")).toList
      val started = commits.map(c => e.start(script.toString, c, "--full"))
      started.map(e.end(_)).map((code, out) => (code, out.linesIterator.toList.last)) shouldBe
        (1 to 4).map(i => (0, s"c${i} True ['--full']")).toList
    }
  }

  test("should refuse commits that are on no branch, and names that git would read otherwise") {
    withRepo { e =>
      e.commit("one")
      e.git("switch", "-q", "-c", "gone")
      val gone = e.commit("two")
      e.atCommit(gone, "--full")._1 shouldBe 0
      // As a commit that is only in a fork: the repository has it, but no branch does
      e.git("switch", "-q", "main")
      e.git("branch", "-q", "-D", "gone")
      e.atCommit(gone, "--full") shouldBe (1, s"No branch of the repository has ${gone}")
      e.atCommit("nothing", "--full") shouldBe (1, "No branch of the repository has nothing")
      for name <- Seq("--upload-pack=x", "main^", "main..gone", "$(id)", "main x", "") do
        e.atCommit(name, "--full")._1 shouldBe 2
      e.atCommit("main")._1 shouldBe 2
      e.atCommit("--resolve", "main") shouldBe (0, e.git("rev-parse", "main"))
      e.atCommit("--resolve", gone) shouldBe (1, s"No branch of the repository has ${gone}")
      e.atCommit("--resolve", "main^")._1 shouldBe 2
    }
  }

end AtCommitTest
