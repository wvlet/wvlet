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
import java.nio.file.attribute.FileTime
import java.time.Instant
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters.*

/** `scripts/runner/bench-commits` on a repository whose build writes a script instead of a pack */
class BenchCommitsTest extends UniTest:
  private val script =
    Iterator
      .iterate(Path.of("").toAbsolutePath)(_.getParent)
      .takeWhile(_ != null)
      .map(_.resolve("scripts/runner/bench-commits"))
      .find(Files.exists(_))
      .get

  // The machines run Linux; macOS has no flock command
  private val isLinux = sys.props("os.name") == "Linux"

  private val base = Path.of("target", "bench-commits-test").toAbsolutePath
  Files.createDirectories(base)

  private class Env:
    val home   = Files.createTempDirectory(base, "home")
    val repo   = Files.createDirectories(home.resolve("origin"))
    val output = home.resolve("output")
    val builds = home.resolve("wvlet-bench/builds")

    def start(lock: String, command: String*): Process =
      val p   = ProcessBuilder(command.asJava).directory(repo.toFile).redirectErrorStream(true)
      val env = p.environment()
      env.put("HOME", home.toString)
      env.put("WVLET_TEST_REPO", repo.toString)
      env.put("WVLET_TASK_LOCK", lock)
      env.put("WVLET_OUTPUT", output.toString)
      Seq("WVLET_BENCH_DIR", "WVLET_TEST_DIR").foreach(env.remove(_))
      for who <- Seq("AUTHOR", "COMMITTER") do
        env.put(s"GIT_${who}_NAME", "test")
        env.put(s"GIT_${who}_EMAIL", "test@example.com")
      p.start()

    def end(p: Process): (Int, String) =
      val out = String(p.getInputStream.readAllBytes())
      p.waitFor(60, TimeUnit.SECONDS) shouldBe true
      (p.exitValue(), out.trim)

    def git(args: String*): String =
      val (code, out) = end(start("", ("git" +: args)*))
      if code != 0 then
        fail(s"git ${args.mkString(" ")}: ${out}")
      out

    /** Commits a build whose `engine-bench <query>...` reports each query with this time */
    def commit(ms: Double): String =
      Files.createDirectories(repo.resolve("spec"))
      Files.writeString(repo.resolve("spec/ms"), ms.toString)
      val sbt = repo.resolve("sbt")
      Files.writeString(
        sbt,
        """#!/bin/bash
          |[ "$*" = bench/pack ] || exit 1
          |echo x >> "$HOME/built"
          |mkdir -p wvlet-bench/target/pack/bin
          |cat > wvlet-bench/target/pack/bin/engine-bench <<'EOF'
          |#!/bin/bash
          |{
          |  printf 'query\tengine_median_ms\terror\n'
          |  for q in "$@"; do printf '%s\t%s\t\n' "$q" "$(cat spec/ms)"; done
          |} > "$OUT/tpch-sf10.tsv"
          |EOF
          |chmod +x wvlet-bench/target/pack/bin/engine-bench
          |""".stripMargin
      )
      sbt.toFile.setExecutable(true)
      git("add", "-A")
      git("commit", "-q", "-m", ms.toString)
      git("rev-parse", "HEAD")

    def bench(lock: String)(args: String*): (Int, String) = end(
      start(lock, (script.toString +: args)*)
    )

    def numberOfBuilds: Int = Files.readAllLines(home.resolve("built")).size

  end Env

  private def withRepo(body: Env => Unit): Unit =
    if !isLinux then
      skip("bench-commits needs Linux")
    val e = Env()
    e.git("init", "-q", "-b", "main")
    body(e)

  test("should run the sides in turns with their own builds, and compare them") {
    withRepo { e =>
      val a           = e.commit(100)
      val b           = e.commit(80)
      val (code, out) =
        e.bench("exclusive")("--rounds", "3", s"A=${a}", "B=main", "--", "engine-bench q1 q2")
      code shouldBe 0
      val order = """ ([AB]-\d): exit code 0""".r.findAllMatchIn(out).map(_.group(1)).toList
      order shouldBe List("A-0", "B-0", "A-1", "B-1", "A-2", "B-2", "A-3", "B-3")
      out shouldContain "B/A, round by round: 0.800"
      out shouldContain "tpch-sf10 q1: 0.800 (of 100.0 ms)"
      val rows = Files.readString(e.output)
      rows shouldContain
        s""""side": "B", "commit": "${b}", "round": 3, "query": "tpch-sf10 q2", "ms": 80.0"""
    }
  }

  test("should build a commit once, also when two tasks need it at the same time") {
    withRepo { e =>
      e.commit(100)
      val started = (1 to 3).map(_ => e.start("shared", script.toString, "--build-only", "A=main"))
      started.map(e.end(_)._1) shouldBe Seq(0, 0, 0)
      e.numberOfBuilds shouldBe 1
      // The same commit on both sides shows the noise
      e.bench("exclusive")("--rounds", "1", "A=main", "B=main", "--", "engine-bench q1")._1 shouldBe
        0
      e.numberOfBuilds shouldBe 1
    }
  }

  test("should use a build that a running benchmark uses, without waiting for its end") {
    withRepo { e =>
      e.commit(100)
      e.bench("shared")("--build-only", "A=main")._1 shouldBe 0
      val go      = e.home.resolve("go")
      val running = e.start(
        "shared",
        script.toString,
        "--smoke",
        "A=main",
        "--",
        "touch $HOME/started; until [ -e $HOME/go ]; do sleep 0.1; done"
      )
      val until = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
      while !Files.exists(e.home.resolve("started")) && System.nanoTime() < until do
        Thread.sleep(50)
      e.bench("shared")("--build-only", "A=main")._1 shouldBe 0
      running.isAlive shouldBe true
      Files.createFile(go)
      e.end(running)._1 shouldBe 0
    }
  }

  test("should refuse to time beside others, but for alternating rounds on the benchmark cores") {
    withRepo { e =>
      e.commit(100)
      def run(lock: String, args: String*) =
        e.bench(lock)((args ++ Seq("--", "engine-bench q1"))*)._1
      run("shared", "A=main") shouldBe 1
      run("", "A=main") shouldBe 1
      run("bench", "A=main") shouldBe 1
      run("bench", "--rounds", "4", "A=main", "B=main") shouldBe 1
      run("bench", "A=main", "B=main") shouldBe 0
      val (code, out) = e.bench("shared")("--smoke", "A=main", "--", "engine-bench q1")
      code shouldBe 0
      out shouldContain "SMOKE TEST"
    }
  }

  test("should fail when a run or a build fails, and compare nothing") {
    withRepo { e =>
      e.commit(100)
      val (code, out) = e.bench("exclusive")("A=main", "B=main", "--", "echo broken; exit 3")
      code shouldBe 1
      out shouldContain "broken"
      out.contains("round by round") shouldBe false
      // Fails in sbt, and before it
      Files.writeString(e.repo.resolve("sbt"), "#!/bin/bash\necho no such task; exit 1\n")
      e.git("commit", "-q", "-a", "-m", "broken build")
      val (failed, log) = e.bench("shared")("--build-only", "A=main")
      failed shouldBe 1
      log shouldContain "no such task"
      e.git("rm", "-q", "sbt")
      e.git("commit", "-q", "-m", "no build")
      e.bench("shared")("--build-only", "A=main")._1 shouldBe 1
      Files.list(e.builds).iterator().asScala.count(_.toString.endsWith(".new")) shouldBe 0
      e.bench("shared")("--build-only", "A=nothing")._1 shouldBe 1
    }
  }

  test("should delete its own builds after weeks without use, and nothing else") {
    withRepo { e =>
      val a = e.commit(100)
      e.bench("shared")("--build-only", s"A=${a}")._1 shouldBe 0
      val old    = FileTime.from(Instant.now().minusSeconds(15 * 86400))
      val marker = e.builds.resolve(s"${a.take(12)}/bench-commits.json")
      val others = Files.createDirectories(e.builds.resolve("others"))
      Files.setLastModifiedTime(others, old)
      // A use makes it young again
      Files.setLastModifiedTime(marker, old)
      e.bench("shared")("--build-only", s"A=${a}")._1 shouldBe 0
      Files.exists(marker) shouldBe true
      Files.setLastModifiedTime(marker, old)
      e.commit(80)
      e.bench("shared")("--build-only", "A=main")._1 shouldBe 0
      Files.exists(marker.getParent) shouldBe false
      Files.exists(others) shouldBe true
    }
  }

end BenchCommitsTest
