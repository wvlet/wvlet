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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.v1.frontend.FrontendApi.QueryInfoRequest
import wvlet.lang.api.v1.query.QueryInfo
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.udf.UdfPolicy
import wvlet.lang.engine.exec.MemoryPool
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.WvletScriptRunnerConfig
import wvlet.lang.runner.activity.InMemoryItemStore
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths

/** Script functions in a server (`wvlet server --allow-udf-dir`) */
class ServerScriptUdfTest extends UniTest:
  private val dir   = Paths.get(s"target/server-udf-test/${System.nanoTime()}").toAbsolutePath
  private val udf   = Files.createDirectories(dir.resolve("udf"))
  private val open  = Files.createDirectories(dir.resolve("open"))
  private val pids  = Files.createDirectories(dir.resolve("pids"))
  private val inUdf = udf.resolve("x.csv")

  private def script(folder: Path, name: String, body: String): Path =
    val p = folder.resolve(name)
    Files.writeString(p, s"#!/usr/bin/env python3\nimport sys, json, os, time\n${body}")
    p.toFile.setExecutable(true)
    p

  // Writes its pid to pids/<name>, then answers each line after `delay` seconds
  private def pidScript(folder: Path, name: String, delay: Double): Path = script(
    folder,
    s"${name}.py",
    s"""open('${pids.resolve(name)}', 'w').write(str(os.getpid()))
       |for line in sys.stdin:
       |    time.sleep(${delay})
       |    print(json.dumps(len(json.loads(line)['text'])), flush=True)
       |""".stripMargin
  )

  pidScript(udf, "quick", 0)
  pidScript(udf, "slow", 2)
  pidScript(udf, "stuck", 60)
  pidScript(open, "writable", 0)
  // Read-only for the server's user: the scripts and the folder
  Files.list(udf).forEach(_.toFile.setWritable(false, false))
  udf.toFile.setWritable(false, false)

  // As root, every file is writable: the read-only rule can't be shown
  private val isReadOnly = !Files.isWritable(udf)

  private def declare(name: String, folder: Path = udf) =
    s"def ${name}(text: string): long = native '${folder.resolve(s"${name}.py")}'\n"

  private val workEnv  = WorkEnv(dir.toString, logLevel = LogLevel.WARN)
  private val threads  = ThreadManager()
  private val provider = ConnectorProvider(workEnv)
  private val engine   = ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true)

  private val sessions = ScriptRunnerSessions(
    workEnv,
    WvletScriptRunnerConfig(
      interactive = false,
      profile = Profile(name = "test", connectors = Seq(engine)),
      catalog = engine.catalog,
      schema = engine.schema
    ),
    provider,
    threads,
    TaskQueue(InMemoryItemStore()),
    ScriptRunnerSessions.DefaultIdleTimeout
  )

  private val service = QueryService(
    sessions,
    QueryManagerConfig(),
    (_: QueryEvent) => (),
    QueryIdGenerator(),
    MemoryPool()
  )

  private val serverPolicy = WvletServerConfig(allowUdfDirs = Seq(udf.toString)).udfPolicy

  override def beforeAll: Unit = UdfPolicy.resetProcessPolicyForTest()

  override def afterAll: Unit =
    UdfPolicy.resetProcessPolicyForTest()
    service.close()
    sessions.close()
    threads.close()
    provider.close()
    udf.toFile.setWritable(true)

  // As the server sets it at startup
  private def withServerPolicy[A](config: WvletServerConfig)(body: => A): A =
    UdfPolicy.resetProcessPolicyForTest()
    UdfPolicy.lockProcess(config.udfPolicy)
    try body
    finally UdfPolicy.resetProcessPolicyForTest()

  private def submit(q: String, session: String = "s1"): String =
    service.enqueue(QueryRequest(query = q, sessionId = Some(session))).queryId

  private def info(id: String): QueryInfo = service.fetchNext(QueryInfoRequest(id, "0"))

  private def await(id: String): QueryInfo =
    val deadline = System.currentTimeMillis() + 60000
    while !info(id).status.isFinished && System.currentTimeMillis() < deadline do
      Thread.sleep(20)
    info(id)

  private def run(q: String, session: String = "s1"): QueryInfo = await(submit(q, session))

  private def errorOf(i: QueryInfo): (StatusCode, String) =
    i.status shouldBe QueryStatus.FAILED
    (i.errors.head.statusCode, i.errors.head.message)

  private def pidOf(name: String): Long =
    val f        = pids.resolve(name)
    val deadline = System.currentTimeMillis() + 30000
    while !(Files.exists(f) && Files.size(f) > 0) && System.currentTimeMillis() < deadline do
      Thread.sleep(20)
    Files.readString(f).trim.toLong

  private def isAlive(pid: Long): Boolean = ProcessHandle.of(pid).map(_.isAlive).orElse(false)

  private def awaitExit(pid: Long): Boolean =
    val deadline = System.currentTimeMillis() + 10000
    while isAlive(pid) && System.currentTimeMillis() < deadline do
      Thread.sleep(20)
    !isAlive(pid)

  private val texts = "from [['ab'], ['cde']] as t(text)"

  test("should turn user code on only with --allow-udf-dir") {
    WvletServerConfig().udfPolicy shouldBe UdfPolicy.server
    serverPolicy.enabled shouldBe true
    serverPolicy.readOnlyScripts shouldBe true
    withServerPolicy(WvletServerConfig()) {
      // Nothing loosens a locked policy
      UdfPolicy.lockProcess(serverPolicy)
      UdfPolicy.current.scriptsAllowed shouldBe false
      intercept[Exception](UdfPolicy.configureProcess(serverPolicy))
    }
  }

  test("should run no script without --allow-udf-dir") {
    withServerPolicy(WvletServerConfig()) {
      val (code, _) = errorOf(run(s"${declare("quick")}${texts} select quick(text)"))
      code shouldBe StatusCode.PERMISSION_DENIED
    }
  }

  test("should run a read-only script under an allowed folder") {
    if !isReadOnly then
      skip("Running as a user who can write any file")
    withServerPolicy(WvletServerConfig(allowUdfDirs = Seq(udf.toString))) {
      val i = run(s"${declare("quick")}${texts} select quick(text) as n")
      i.status shouldBe QueryStatus.FINISHED
      i.result.get.rows.map(_.head.toString) shouldBe Seq("2", "3")
      // Stopped when the statement ended
      awaitExit(pidOf("quick")) shouldBe true
    }
  }

  test("should refuse a script the server's user can write") {
    withServerPolicy(WvletServerConfig(allowUdfDirs = Seq(open.toString))) {
      val (code, message) = errorOf(
        run(s"${declare("writable", open)}${texts} select writable(text)")
      )
      code shouldBe StatusCode.PERMISSION_DENIED
      message shouldContain "writable by this server's user"
    }
  }

  test("should refuse saving a file under an allowed folder") {
    withServerPolicy(WvletServerConfig(allowUdfDirs = Seq(udf.toString))) {
      Seq(s"${texts} save to '${inUdf}'", s"${texts} save to '${open}/../udf/y.csv'").foreach { q =>
        val (code, message) = errorOf(run(q))
        code shouldBe StatusCode.PERMISSION_DENIED
        message shouldContain "--allow-udf-dir"
      }
      run(s"${texts} save to '${open}/ok.csv'").status shouldBe QueryStatus.FINISHED
    }
  }

  test("should keep the scripts of a running query when another query ends") {
    if !isReadOnly then
      skip("Running as a user who can write any file")
    withServerPolicy(WvletServerConfig(allowUdfDirs = Seq(udf.toString))) {
      Files.deleteIfExists(pids.resolve("quick"))
      val slow = submit(s"${declare("slow")}${texts} select slow(text) as n", "s1")
      pidOf("slow")
      run(s"${declare("quick")}${texts} select quick(text) as n", "s2").status shouldBe
        QueryStatus.FINISHED
      val i = await(slow)
      i.status shouldBe QueryStatus.FINISHED
      i.result.get.rows.map(_.head.toString) shouldBe Seq("2", "3")
    }
  }

  test("should stop a query's scripts when it is cancelled") {
    if !isReadOnly then
      skip("Running as a user who can write any file")
    withServerPolicy(WvletServerConfig(allowUdfDirs = Seq(udf.toString))) {
      val id  = submit(s"${declare("stuck")}${texts} select stuck(text) as n")
      val pid = pidOf("stuck")
      isAlive(pid) shouldBe true
      service.cancel(id).status shouldBe QueryStatus.CANCELED
      awaitExit(pid) shouldBe true
    }
  }

end ServerScriptUdfTest
