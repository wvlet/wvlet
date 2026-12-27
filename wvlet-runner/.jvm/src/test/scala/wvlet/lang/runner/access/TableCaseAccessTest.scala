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
package wvlet.lang.runner.access

import wvlet.lang.access.*
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.*
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.nio.file.Files

/** A user who may only create tables can't replace a table by writing its name in other case */
abstract class TableCaseAccessCases(storage: Option[String]) extends UniTest:
  private val workEnv = WorkEnv(path = ".", logLevel = LogLevel.WARN)
  private val profile = WvletEngineProfiles.of(
    storage.map(_ -> Files.createTempDirectory("wv-case").toString).toMap
  )

  private val engine   = profile.defaultEngine
  private val provider = ConnectorProvider(workEnv)
  private val executor = QueryExecutor(provider, profile, workEnv)
  private val compiler =
    val c = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = workEnv, dbType = engine.dbType)
    )
    c.setDefaultCatalog(
      ConnectorCatalogs.catalogOf(
        executor.getConnector(engine),
        engine,
        WvletEngineSession.defaultCatalogName(engine).getOrElse("memory"),
        "main"
      )
    )
    c

  private val catalog = compiler.getDefaultCatalog.catalogName
  private val carol   = Principal("carol", groups = Set("staff"), org = Some("acme"))
  private val main    = SecurableObject.schema(catalog, "main")
  private val access  = InMemoryAccessControl(
    AccessPolicy(grants =
      Seq(
        Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.Org("acme")),
        Grant(Privilege.usage, SecurableObject.catalog(catalog), Grantee.Group("staff")),
        Grant(Privilege.usage, main, Grantee.Group("staff")),
        Grant(Privilege.create, main, Grantee.User("carol"))
      )
    )
  )

  override def afterAll: Unit =
    executor.close()
    provider.close()

  private def run(principal: Principal, text: String): Seq[Seq[Any]] =
    compiler.setAccessControl(principal, access)
    val unit   = CompilationUnit.fromWvletString(text)
    val result = compiler.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    def flatten(q: QueryResult): Seq[QueryResult] =
      q match
        case l: QueryResultList =>
          l.list.flatMap(flatten)
        case p: PlanResult =>
          flatten(p.result)
        case other =>
          Seq(other)
    val all = flatten(executor.executeSingle(unit, result.context))
    all.flatMap(_.getError).headOption.foreach(throw _)
    all
      .collect { case t: TableRows =>
        t.rows.map(_.values.toSeq)
      }
      .lastOption
      .getOrElse(Nil)

  test("should not replace a table by its name in other case") {
    run(Principal.admin, "from [[1]] as t(id) save to `Secret`")
    val names   = Seq("secret", "Secret", "SECRET")
    val queries = (names :+ "main.secret").map(n => s"from [[9]] as t(id) save to ${n}") ++
      names.map(n => s"table ${n} = { id: int }\ncreate or replace table ${n}")
    for query <- queries do
      intercept[WvletLangException](run(carol, query)).statusCode shouldBe
        StatusCode.PERMISSION_DENIED
      run(Principal.admin, "from `Secret`") shouldBe Seq(Seq(1))
    run(carol, "from [[2]] as t(id) save to fresh")
    run(Principal.admin, "from fresh") shouldBe Seq(Seq(2))
  }

end TableCaseAccessCases

class WarehouseTableCaseAccessTest     extends TableCaseAccessCases(Some("warehouse"))
class LStoreTableCaseAccessTest        extends TableCaseAccessCases(Some("lstore"))
class LStoreSchemasTableCaseAccessTest extends TableCaseAccessCases(Some("lstoreSchemas"))
class MemoryTableCaseAccessTest        extends TableCaseAccessCases(None)
