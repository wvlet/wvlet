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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.model.plan.TableScan
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.embedded.WvletEmbed
import wvlet.uni.test.UniTest

/**
  * L-Store databases imported while a SQL connector is active attach to the profile's in-process
  * wvlet engine, and their tables resolve, type, and run there. The Trino connector listens on port
  * 1, which never answers, so a statement sent to it fails
  */
class EngineDatabaseImportTest extends UniTest:

  private val workEnv = WorkEnv()
  private val trino   = ConnectorConfig(
    name = "trino",
    `type` = "trino",
    default = true,
    host = Some("localhost"),
    port = Some(1)
  )

  private val provider = ConnectorProvider(workEnv)
  private val executor = QueryExecutor(provider, Profile("remote", Seq(trino)), workEnv)
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = List("."), workEnv = workEnv, dbType = DBType.Trino)
  )

  private def newDatabasePath(): String =
    s"target/engine-import/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

  // An L-Store database with table main.tags, written by a session of its own
  private val labelsPath =
    val path = newDatabasePath()
    val e    = WvletEmbed.open(".")
    try
      e.query(s"create database '${path}' as labels")
      e.query("from [[1, 'red'], [2, 'blue']] as t(id, name)\nsave to labels.main.tags")
    finally
      e.close()
    path

  override def afterAll: Unit =
    executor.close()
    provider.close()

  private def run(statement: String): QueryResult =
    val unit   = CompilationUnit.fromWvletString(statement)
    val result = compiler.compileSingleUnit(unit)
    executor.executeSingle(unit, result.context)

  test("import an L-Store database while Trino is active and read it on the engine") {
    run(s"import '${labelsPath}' as labels") shouldBe QueryResult.empty
    val unit     = CompilationUnit.fromWvletString("from labels.main.tags order by id select name")
    val compiled = compiler.compileSingleUnit(unit)
    // The table resolves and types at compile time, with no connector to route it to
    val scans = List.newBuilder[TableScan]
    unit
      .resolvedPlan
      .traverse { case t: TableScan =>
        scans += t
      }
    val scan = scans.result().head
    scan.name.fullName shouldBe "labels.main.tags"
    scan.connectorName shouldBe None
    scan.columns.map(_.name.name) shouldBe List("id", "name")
    val tsv = executor.executeSingle(unit, compiled.context).toTSV
    tsv shouldContain "red"
    tsv shouldContain "blue"
  }

  test("read a database imported earlier in the same unit") {
    val tsv =
      run(s"import '${labelsPath}' as same_unit\nfrom same_unit.main.tags select name").toTSV
    tsv shouldContain "red"
  }

  test("match an imported database's alias ignoring case") {
    run(s"import '${labelsPath}' as Upper_Labels") shouldBe QueryResult.empty
    run("from upper_labels.main.tags select name").toTSV shouldContain "red"
  }

  test("create an L-Store database while Trino is active") {
    run(s"create database '${newDatabasePath()}' as scratch") shouldBe QueryResult.empty
  }

  test("join an imported database and a Trino table on the engine") {
    run(s"import '${labelsPath}' as mixed") shouldBe QueryResult.empty
    val out = java.io.ByteArrayOutputStream()
    Console.withOut(out)(
      run("explain from mixed.main.tags as t join nation as n on t.id = n.n_nationkey")
    )
    out.toString shouldContain "federated"
    out.toString shouldContain "part 1 on trino"
    out.toString shouldNotContain "part 2"
  }

  test("read a database imported on the engine after use <trino connector>") {
    val engine = ConnectorConfig(name = "local", `type` = "wvlet", default = true)
    val remote = trino.copy(default = false, catalog = Some("td"))
    val exec   = QueryExecutor(provider, Profile("both", Seq(engine, remote)), workEnv)
    val c      = Compiler(
      CompilerOptions(sourceFolders = List("."), workEnv = workEnv, dbType = DBType.Wvlet)
    )
    def runOn(statement: String): QueryResult =
      val unit = CompilationUnit.fromWvletString(statement)
      exec.executeSingle(unit, c.compileSingleUnit(unit).context)
    try
      runOn(s"import '${labelsPath}' as engine_labels") shouldBe QueryResult.empty
      runOn("use trino") shouldBe QueryResult.empty
      runOn("from engine_labels.main.tags select name").toTSV shouldContain "blue"
    finally
      exec.close()
  }

end EngineDatabaseImportTest
