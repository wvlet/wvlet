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
package wvlet.lang.runner

import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.uni.io.IO
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import scala.jdk.CollectionConverters.*

/**
  * Writes staged by `wvlet build` and `transaction { … }` blocks run the after-write maintenance
  * (expiry here) once their commit lands, so an ETL loop that recreates a table keeps only the
  * retention window's copies
  */
class LogMaintenanceAfterCommitTest extends UniTest:
  private given QueryProgressMonitor = QueryProgressMonitor.noOp

  private def newFolder(): String =
    val dir =
      s"target/lstore-maintenance/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
    IO.createDirectoryIfNotExists(IO.path(dir))
    IO.currentDirectory.resolve(dir).posixPath

  private def profile(expiryBytes: Option[Long], expiryFiles: Option[Long] = None): Profile =
    Profile(
      "test",
      List(
        ConnectorConfig(
          name = "wvlet",
          `type` = "wvlet",
          default = true,
          properties =
            Map("lstore" -> "db") ++ expiryBytes.map(b => "lstoreExpiryBytes" -> b.toString) ++
              expiryFiles.map(n => "lstoreExpiryFiles" -> n.toString)
        )
      )
    )

  private def run(dir: String, profile: Profile, statements: String*): Unit =
    val runner = PlanScriptRunner(
      WorkEnv(dir, logLevel = LogLevel.WARN),
      profile,
      interactive = false
    )
    try statements.foreach { q =>
        runner.runStatement(QueryRequest(q)).getAllErrors.headOption.foreach(e => throw e)
      }
    finally runner.close()

  private def dataFiles(dir: String): Int =
    val walk = Files.walk(Paths.get(dir, "db", "data"))
    try walk.iterator().asScala.count(_.toString.endsWith(".parquet"))
    finally walk.close()

  // Builds model m, a table recreated on every build, `n` times
  private def buildLoop(dir: String, profile: Profile, n: Int): Unit =
    val workEnv = WorkEnv(dir, logLevel = LogLevel.WARN)
    (1 to n).foreach { i =>
      IO.writeString(
        IO.path(s"${dir}/m.wv"),
        s"""model m with { materialized: 'table' } = {
           |  from [[${i}]] as t(id)
           |}
           |""".stripMargin
      )
      val builder = ModelBuilder(profile, workEnv)
      val result  =
        try builder.build(ModelBuildPlan.plan(dir, workEnv, Nil, DBType.Wvlet))
        finally builder.close()
      result.isSuccess shouldBe true
    }
    IO.delete(IO.path(s"${dir}/m.wv"))

  private val keepLatest = "call set_retention(days: 0, versions: 1)"

  test("expire after each wvlet build, keeping the retention window's copy") {
    val dir = newFolder()
    val p   = profile(expiryBytes = Some(1))
    run(dir, p, keepLatest)
    buildLoop(dir, p, 5)
    dataFiles(dir) shouldBe 1
    run(dir, p, "from m\ntest _.rows should be [[5]]")
  }

  test("count retired bytes across build processes toward the budget") {
    val dir = newFolder()
    run(dir, profile(expiryBytes = None), keepLatest)
    buildLoop(dir, profile(expiryBytes = None), 1)
    val fileBytes = Files.size(
      Files
        .walk(Paths.get(dir, "db", "data"))
        .iterator()
        .asScala
        .find(_.toString.endsWith(".parquet"))
        .get
    )
    // Each build retires one file, less than the budget; three of them pass it
    val p = profile(expiryBytes = Some(fileBytes * 5 / 2))
    buildLoop(dir, p, 8)
    dataFiles(dir) shouldBe 3
  }

  test("count retired files across build processes toward the file budget") {
    val dir = newFolder()
    run(dir, profile(expiryBytes = None), keepLatest)
    // Each build after the first retires one file: the 3rd and 6th pass a budget of 2, so the 7th
    // leaves 2 files. Counted per process, no build would expire, leaving 8
    val p = profile(expiryBytes = None, expiryFiles = Some(2))
    buildLoop(dir, p, 8)
    dataFiles(dir) shouldBe 2
  }

  test("keep every copy while the retired bytes stay within the budget") {
    val dir = newFolder()
    val p   = profile(expiryBytes = None)
    run(dir, p, keepLatest)
    buildLoop(dir, p, 3)
    dataFiles(dir) shouldBe 3
  }

  test("expire once after a transaction block commits") {
    val dir = newFolder()
    val p   = profile(expiryBytes = Some(1))
    run(
      dir,
      p,
      keepLatest +: (1 to 4).map(i => s"""transaction {
             |  from [[${i}]] as t(id)
             |  save to t
             |
             |  from [[${i}]] as t(id)
             |  save to u
             |}""".stripMargin)*
    )
    dataFiles(dir) shouldBe 2
    run(dir, p, "from t\ntest _.rows should be [[4]]")
  }

  test("reject a budget that isn't a positive integer") {
    val dir = newFolder()
    val e   = intercept[Exception] {
      run(dir, profile(expiryBytes = Some(0)), "from [[1]] as t(id)\nsave to t")
    }
    e.getMessage shouldContain "lstoreExpiryBytes"
  }

end LogMaintenanceAfterCommitTest
