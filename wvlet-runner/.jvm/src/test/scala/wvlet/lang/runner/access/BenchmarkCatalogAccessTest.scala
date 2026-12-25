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

/** Listing the engine's built-in tpch catalog as a principal whose grants are on its schema */
class BenchmarkCatalogAccessTest extends UniTest:
  private val workEnv  = WorkEnv(path = ".", logLevel = LogLevel.WARN)
  private val profile  = WvletEngineProfiles.of(Map("prepareTPCH" -> true))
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

  private val access = InMemoryAccessControl(
    AccessPolicy(grants =
      Seq(
        Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.Org("acme")),
        Grant(Privilege.usage, SecurableObject.catalog("tpch"), Grantee.Group("analysts")),
        Grant(Privilege.read, SecurableObject.schema("tpch", "tiny"), Grantee.Group("analysts")),
        Grant(Privilege.read, SecurableObject.schema("tpch", "tiny"), Grantee.User("sam"))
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
    val r                                         = executor.executeSingle(unit, result.context)
    def flatten(q: QueryResult): Seq[QueryResult] =
      q match
        case l: QueryResultList =>
          l.list.flatMap(flatten)
        case p: PlanResult =>
          flatten(p.result)
        case other =>
          Seq(other)
    val all = flatten(r)
    all.flatMap(_.getError).headOption.foreach(throw _)
    all
      .collect { case t: TableRows =>
        t.rows.map(_.values.toSeq)
      }
      .lastOption
      .getOrElse(Nil)

  private val analyst = Principal("ann", groups = Set("analysts"), org = Some("acme"))
  // Holds `read` on the schema but no `usage` on its catalog
  private val schemaOnly = Principal("sam", org = Some("acme"))

  private val tpchTables = Seq(
    "customer",
    "lineitem",
    "nation",
    "orders",
    "part",
    "partsupp",
    "region",
    "supplier"
  )

  test("should list the tables of a schema granted as a whole") {
    run(Principal.admin, "show tables in tpch.tiny").flatten shouldBe tpchTables
    run(analyst, "show tables in tpch.tiny").flatten shouldBe tpchTables
    run(analyst, "from tpch.tiny.nation select n_name limit 1").size shouldBe 1
  }

  test("should list only the granted schemas and the catalog") {
    run(analyst, "show schemas in tpch") shouldBe Seq(Seq("tpch", "tiny"))
    run(analyst, "show catalogs").flatten shouldContain "tpch"
    run(analyst, "show catalogs").flatten shouldNotContain "tpcds"
    run(analyst, "show tables in tpcds.tiny") shouldBe Nil
  }

  test("should hide a schema whose catalog has no usage grant") {
    run(schemaOnly, "show tables in tpch.tiny") shouldBe Nil
    run(schemaOnly, "show catalogs").flatten shouldNotContain "tpch"
    val e = intercept[WvletLangException](run(schemaOnly, "from tpch.tiny.nation"))
    e.statusCode shouldBe StatusCode.TABLE_NOT_FOUND
  }

end BenchmarkCatalogAccessTest
