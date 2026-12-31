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
package wvlet.lang.runner.udf

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.compiler.udf.UdfPolicy
import wvlet.lang.runner.ModelBuildPlan
import wvlet.lang.runner.QueryExecutor
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.WvletScriptRunner
import wvlet.lang.runner.WvletScriptRunnerConfig
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths

/** Script functions (`def f(...): T = native '<path>'`) run by the CLI's runner */
class ScriptUdfTest extends UniTest:
  private val dir = Paths.get(s"target/script-udf-test/${System.nanoTime()}").toAbsolutePath
  private val udf = dir.resolve("udf")
  Files.createDirectories(udf)

  private def script(name: String, body: String, folder: Path = udf): Path =
    val p = folder.resolve(name)
    Files.writeString(p, s"#!/usr/bin/env python3\nimport sys, json, os, time\n${body}")
    p.toFile.setExecutable(true)
    p

  // One answer per input line, as the protocol asks
  private def perLine(f: String) =
    s"""for line in sys.stdin:
       |    row = json.loads(line)
       |    print(json.dumps(${f}), flush=True)
       |""".stripMargin

  script("text_len.py", perLine("None if row['text'] is None else len(row['text'])"))
  script(
    "tokens.py",
    perLine(
      "[] if row['text'] is None else " +
        "[{'token': t, 'pos': i} for i, t in enumerate(row['text'].split(' '))]"
    )
  )

  script("env_of.py", perLine("os.environ.get(row['name'])"))
  script("not_json.py", perLine("'x'").replace("json.dumps('x')", "'not json'"))
  script("crash.py", "sys.stderr.write('boom: bad input\\n')\nsys.exit(3)\n")
  // Its stderr ends after the script does, as when a busy host reads it late
  script(
    "late_error.py",
    "import subprocess\n" +
      "subprocess.Popen(['sh', '-c', 'sleep 0.3; echo late: bad input >&2'], " +
      "stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL)\nsys.exit(3)\n"
  )

  script("pid_of.py", perLine("os.getpid()"))
  script("slow.py", perLine("(time.sleep(5), 1)[1]"))

  private val outside = Files.createDirectories(dir.resolve("outside"))
  script("hidden.py", perLine("1"), outside)
  Files.createSymbolicLink(udf.resolve("link.py"), outside.resolve("hidden.py"))

  private val declarations =
    """def text_len(text: string): long = native 'udf/text_len.py'
      |def tokens(text: string): (token: string, pos: int) = native 'udf/tokens.py'
      |def env_of(name: string): string = native 'udf/env_of.py'
      |def not_json(text: string): long = native 'udf/not_json.py'
      |def crash(text: string): long = native 'udf/crash.py'
      |def late_error(text: string): long = native 'udf/late_error.py'
      |def slow(text: string): long = native 'udf/slow.py'
      |def pid_of(text: string): long = native 'udf/pid_of.py'
      |model pids = { from [['a']] as t(text) select pid_of(text) as pid }
      |def via_link(text: string): long = native 'udf/link.py'
      |""".stripMargin

  private val workEnv  = WorkEnv(dir.toString, logLevel = LogLevel.WARN)
  private val threads  = ThreadManager()
  private val provider = ConnectorProvider(workEnv)

  private def runnerFor(profile: Profile) = WvletScriptRunner(
    workEnv,
    WvletScriptRunnerConfig(
      interactive = false,
      profile = profile,
      catalog = None,
      schema = None,
      precompileSourcePaths = false
    ),
    QueryExecutor(provider, profile, workEnv),
    threads
  )

  private val onEngine = runnerFor(
    Profile("engine", Seq(ConnectorConfig(name = "wvlet", `type` = "wvlet")))
  )

  private val onDuckDB = runnerFor(
    Profile(
      "duckdb",
      Seq(
        ConnectorConfig(
          name = "duckdb",
          `type` = "duckdb",
          catalog = Some("memory"),
          schema = Some("main")
        )
      )
    )
  )

  private val allowed = UdfPolicy.default.withAllowedDirs(Seq(udf.toString))

  override def beforeAll: Unit =
    UdfPolicy.resetProcessPolicyForTest(allowed)
    // Definitions stay visible to the later statements of a runner
    Seq(onEngine, onDuckDB).foreach(r => run(declarations, r))

  override def afterAll: Unit =
    UdfPolicy.resetProcessPolicyForTest()
    onEngine.close()
    onDuckDB.close()
    threads.close()
    provider.close()

  private def run(q: String, runner: WvletScriptRunner = onEngine): QueryResult =
    val result =
      runner.runStatement(
        QueryRequest(query = q, querySelection = QuerySelection.All, isDebugRun = true)
      )(using QueryProgressMonitor.noOp)
    result.getError.foreach(e => throw e)
    result

  private def failure(q: String, runner: WvletScriptRunner = onEngine): WvletLangException =
    intercept[WvletLangException](run(q, runner))

  private def withPolicy[A](p: UdfPolicy)(body: => A): A =
    UdfPolicy.resetProcessPolicyForTest(p)
    try body
    finally UdfPolicy.resetProcessPolicyForTest(allowed)

  private val texts = "from [[1, 'a b'], [2, 'c'], [3, null]] as t(id, text)"

  private def lines(r: QueryResult): Seq[String] = r.toTSV.split("\n").toSeq

  test("know no definition of a model that calls a script, whose code isn't in its SQL") {
    val project = Files.createDirectories(dir.resolve("project"))
    Files.writeString(
      project.resolve("models.wv"),
      s"""def text_len(text: string): long = native '${udf}/text_len.py'
         |model lengths(t: string) = {
         |  from [['a']] as t(x)
         |  select text_len(t) as n
         |}
         |model with_script with { materialized: 'table' } = {
         |  from lengths('abc')
         |}
         |model without with { materialized: 'table' } = {
         |  from [[1]] as t(n)
         |}
         |""".stripMargin
    )
    val plan = ModelBuildPlan.plan(
      project.toString,
      WorkEnv(project.toString, logLevel = LogLevel.WARN),
      Nil,
      DBType.Wvlet
    )
    plan.incrementalBuild(fullRefresh = false).definitions.keySet shouldBe Set("without")
  }

  test("should stop the processes of a script that a delete ran over each file of a table") {
    val pids   = dir.resolve("pids")
    val record =
      s"open('${pids}', 'a').write(str(os.getpid()) + '\\n')\n" + perLine("row['x'] == 2")
    script("is_two.py", record)
    val lake   = dir.resolve(s"lake-${System.nanoTime()}").toString
    val runner = runnerFor(
      Profile(
        "lake",
        Seq(ConnectorConfig(name = "wvlet", `type` = "wvlet", properties = Map("lstore" -> lake)))
      )
    )
    try
      run("def is_two(x: long): boolean = native 'udf/is_two.py'", runner)
      run("from [[1]] as t(id) save to t", runner)
      Seq(2, 3).foreach(i => run(s"from [[${i}]] as t(id) append to t", runner))
      run("from t where is_two(id) delete", runner)
      lines(run("from t order by id", runner)) shouldBe Seq("id", "1", "3")
      val started = Files.readString(pids).linesIterator.toSeq
      started.nonEmpty shouldBe true
      // A stopped process may take a moment to end
      val end                  = System.nanoTime() + 10_000_000_000L
      def running: Seq[String] = started.filter(p =>
        ProcessHandle.of(p.toLong).map[Boolean](_.isAlive).orElse(false)
      )
      while running.nonEmpty && System.nanoTime() < end do
        Thread.sleep(20)
      running shouldBe Nil
    finally
      runner.close()
  }

  test("should call a scalar script function") {
    lines(run(s"${texts} select id, text_len(text) as n order by id")) shouldBe
      Seq("id\tn", "1\t3", "2\t1", "3\t")
  }

  test("should apply a table script function") {
    val tsv = run(s"${texts} apply tokens(text) select id, token, pos order by id, pos").toTSV
    tsv shouldContain "1\ta\t0"
    tsv shouldContain "1\tb\t1"
    tsv shouldContain "2\tc\t0"
    tsv shouldNotContain "3\t"
  }

  test("should run a statement calling a script function on the engine when DuckDB is active") {
    val tsv = run(s"${texts} select id, text_len(text) as n order by id", onDuckDB).toTSV
    tsv shouldContain "1\t3"
  }

  test("should pass only the allowed environment variables") {
    val q = "from [['HOME'], ['PATH']] as t(name) select name, env_of(name) as v order by name"
    lines(run(q)) shouldBe Seq("name\tv", "HOME\t", "PATH\t/usr/local/bin:/usr/bin:/bin")
    withPolicy(allowed.withEnv(Seq("HOME"))) {
      lines(run(q))(1) shouldBe s"HOME\t${sys.env("HOME")}"
    }
  }

  test("should refuse script functions until a folder is allowed") {
    withPolicy(UdfPolicy.default) {
      val e = failure(s"${texts} select text_len(text)")
      e.statusCode shouldBe StatusCode.PERMISSION_DENIED
      e.getMessage shouldContain "--allow-udf-dir"
    }
  }

  test("should take an allowed folder relative to the current folder") {
    val relative = Paths.get("").toAbsolutePath.relativize(udf).toString
    withPolicy(UdfPolicy.default.withAllowedDirs(Seq(relative))) {
      lines(run(s"${texts} select id, text_len(text) as n order by id"))(1) shouldBe "1\t3"
    }
  }

  test("should refuse a script whose real path is outside the allowed folders") {
    val e = failure(s"${texts} select via_link(text)")
    e.statusCode shouldBe StatusCode.PERMISSION_DENIED
    e.getMessage shouldContain "hidden.py"
  }

  test("should fail with UDF_ERROR on a wrong answer, an exit, or a timeout") {
    val bad = failure(s"${texts} select not_json(text)")
    bad.statusCode shouldBe StatusCode.UDF_ERROR
    bad.getMessage shouldContain "not JSON"

    val crashed = failure(s"${texts} select crash(text)")
    crashed.statusCode shouldBe StatusCode.UDF_ERROR
    crashed.getMessage shouldContain "exited with code 3"
    crashed.getMessage shouldContain "boom: bad input"

    withPolicy(allowed.withTimeoutMillis(300)) {
      val slow = failure(s"${texts} select slow(text)")
      slow.statusCode shouldBe StatusCode.UDF_ERROR
      slow.getMessage shouldContain "udf timeout"
    }
  }

  test("should report the last stderr line of a script that is read after its exit") {
    val e = failure(s"${texts} select late_error(text)")
    e.getMessage shouldContain "exited with code 3"
    e.getMessage shouldContain "late: bad input"
  }

  // The process is killed when the statement ends, which takes a moment
  private def shouldHaveEnded(pid: Long): Unit =
    val deadline = System.nanoTime() + 10_000_000_000L
    def isAlive  = ProcessHandle.of(pid).map(_.isAlive).orElse(false)
    while isAlive && System.nanoTime() < deadline do
      Thread.sleep(20)
    isAlive shouldBe false

  test("should stop the processes when a save or a query of a model that calls a script ends") {
    shouldHaveEnded(lines(run("from pids"))(1).toLong)
    run("from [['a']] as t(text) select pid_of(text) as pid save to saved_pids")
    shouldHaveEnded(lines(run("from saved_pids"))(1).toLong)
  }

  test("should stop the processes of an embedded engine") {
    import wvlet.lang.embedded.WvletEmbed
    scala
      .util
      .Using
      .resource(WvletEmbed.open(dir.toString)) { engine =>
        engine.query("def pid_of(text: string): long = native 'udf/pid_of.py'")
        val q = "from [['a']] as t(text) select pid_of(text) as pid"
        shouldHaveEnded(engine.query(q).rows.head.head.toString.toLong)
        val cursor = engine.openQuery(q)
        val pid    = cursor.next().head.toString.toLong
        // At the end of the rows, before the cursor is closed
        cursor.hasNext shouldBe false
        shouldHaveEnded(pid)
        cursor.close()
      }
  }

end ScriptUdfTest
