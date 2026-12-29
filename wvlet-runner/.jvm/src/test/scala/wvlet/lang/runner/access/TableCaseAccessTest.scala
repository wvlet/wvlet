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

  test("should read and write the schema that use schema chose") {
    val admin = Principal.admin
    run(admin, "from [[1]] as t(id) save to chosen")
    run(admin, "create schema mine")
    run(admin, "from [[2]] as t(id) save to mine.chosen")
    run(admin, "use schema mine")
    try
      run(admin, "from chosen") shouldBe Seq(Seq(2))
      run(admin, "from [[3]] as t(id) append to chosen")
      run(admin, "from [[4]] as t(id) save to renamed")
      run(admin, "rename table renamed to chosen2")
      // carol may create in main, but not in mine
      intercept[WvletLangException](run(carol, "from [[5]] as t(id) save to chosen3"))
        .statusCode shouldBe StatusCode.PERMISSION_DENIED
      intercept[WvletLangException](run(carol, "from chosen"))
    finally
      run(admin, "use schema main")
    run(admin, "from mine.chosen order by id") shouldBe Seq(Seq(2), Seq(3))
    run(admin, "from mine.chosen2") shouldBe Seq(Seq(4))
    run(admin, "from chosen") shouldBe Seq(Seq(1))
  }

  test("should check the tables of the database that use database chose") {
    val admin  = Principal.admin
    val folder = Files.createTempDirectory("wv-case-db").resolve("d2")
    run(admin, s"create database '${folder}' as d2")
    run(admin, "from [[1]] as t(id) save to shared")
    run(admin, "from [[2]] as t(id) save to d2.main.shared")
    access.grantAll(
      Seq(
        Grant(
          Privilege.read,
          SecurableObject.table(catalog, "main", "shared"),
          Grantee.User("carol")
        ),
        Grant(Privilege.usage, SecurableObject.catalog("d2"), Grantee.User("carol"))
      )
    )
    run(carol, "from shared") shouldBe Seq(Seq(1))
    // Names after a switch in the same script were looked up before it
    for q <- Seq(
        "use database d2\nfrom main.shared",
        "use d2\nfrom main.shared",
        "use database d2\nuse schema main\nfrom shared",
        "model m = { from shared }\nuse database d2\nfrom m"
      )
    do
      intercept[WvletLangException](run(carol, q)).statusCode shouldBe StatusCode.PERMISSION_DENIED
    run(admin, s"use database ${catalog}")
    run(carol, "from shared") shouldBe Seq(Seq(1))
    // The switch itself grants nothing
    for switch <- Seq("use database d2", "use d2", "use D2") do
      run(carol, switch)
      try
        for q <- Seq(
            "from shared",
            "from Shared",
            "from main.shared",
            "from [[3]] as t(id) save to made",
            "from [[3]] as t(id) save to shared",
            "from [[3]] as t(id) append to SHARED",
            "drop table shared",
            "model m = { from shared }\nfrom m",
            "create schema other"
          )
        do
          refusalOf(q)
        run(carol, "show tables") shouldBe Nil
        run(carol, s"from ${catalog}.main.shared") shouldBe Seq(Seq(1))
      finally
        run(admin, s"use database ${catalog}")
    access.grantAll(
      Seq(
        Grant(Privilege.usage, SecurableObject.schema("d2", "main"), Grantee.User("carol")),
        Grant(Privilege.read, SecurableObject.schema("d2", "main"), Grantee.User("carol")),
        Grant(Privilege.create, SecurableObject.schema("d2", "main"), Grantee.User("carol"))
      )
    )
    run(carol, "from d2.main.shared") shouldBe Seq(Seq(2))
    run(carol, "show tables in d2") shouldBe Seq(Seq("shared"))
    run(carol, "use database d2")
    try
      for q <- Seq("from shared", "from main.shared", "model m = { from shared }\nfrom m") do
        run(carol, q) shouldBe Seq(Seq(2))
      run(carol, "show tables") shouldBe Seq(Seq("shared"))
      // carol may create a table, but not replace one by its name in other case
      for name <- Seq("shared", "Shared", "main.SHARED", "D2.main.Shared") do
        refusalOf(s"from [[9]] as t(id) save to ${name}")
      run(carol, "from [[3]] as t(id) save to made")
      run(admin, "from d2.main.made") shouldBe Seq(Seq(3))
      run(admin, "from shared") shouldBe Seq(Seq(2))
    finally
      run(admin, s"use database ${catalog}")
    run(carol, "from shared") shouldBe Seq(Seq(1))
  }

  private def refusalOf(query: String): Unit =
    val refusals = Set(StatusCode.PERMISSION_DENIED, StatusCode.TABLE_NOT_FOUND)
    refusals.contains(intercept[WvletLangException](run(carol, query)).statusCode) shouldBe true

end TableCaseAccessCases

class WarehouseTableCaseAccessTest     extends TableCaseAccessCases(Some("warehouse"))
class LStoreTableCaseAccessTest        extends TableCaseAccessCases(Some("lstore"))
class LStoreSchemasTableCaseAccessTest extends TableCaseAccessCases(Some("lstoreSchemas"))
class MemoryTableCaseAccessTest        extends TableCaseAccessCases(None)
