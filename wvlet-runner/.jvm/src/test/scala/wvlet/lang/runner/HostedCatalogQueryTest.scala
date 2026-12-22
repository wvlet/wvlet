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

import wvlet.lang.access.*
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.engine.catalog.RemoteFiles
import wvlet.lang.engine.catalog.hosted.FakeIcebergRest
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.nio.file.Files
import scala.jdk.CollectionConverters.*

/** Queries on the tables of an Iceberg REST catalog that a profile names */
class HostedCatalogQueryTest extends UniTest:
  private val fake    = FakeIcebergRest()
  private val workEnv = WorkEnv(
    path = Files.createTempDirectory("wvlet-hosted").toString,
    logLevel = LogLevel.WARN
  )

  private val lake = ConnectorConfig(
    name = "lake",
    `type` = "iceberg_rest",
    schema = Some("sales"),
    properties = Map("uri" -> fake.uri)
  )

  private val wvletEngine = ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true)

  private class Runner(connectors: ConnectorConfig*) extends AutoCloseable:
    val profile  = Profile("test", connectors).withHostedCatalogs().checkConnectorNames()
    val engine   = profile.defaultEngine
    val provider = ConnectorProvider(workEnv)
    val executor = QueryExecutor(provider, profile, workEnv)
    val compiler = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = workEnv, dbType = engine.dbType)
    )

    if engine.dbType == DBType.Wvlet then
      compiler.setDefaultCatalog(
        ConnectorCatalogs.catalogOf(executor.getConnector(engine), engine, "wvlet", "main")
      )

    ConnectorCatalogs.register(compiler, profile, executor.getConnector, executor.isEngineConnector)

    def result(text: String): Seq[QueryResult] =
      val unit = CompilationUnit.fromWvletString(text)
      val r    = compiler.compileSingleUnit(unit)
      if r.hasFailures then
        throw r.failureException
      def flatten(q: QueryResult): Seq[QueryResult] =
        q match
          case l: QueryResultList =>
            l.list.flatMap(flatten)
          case p: PlanResult =>
            flatten(p.result)
          case other =>
            Seq(other)
      val all = flatten(executor.executeSingle(unit, r.context))
      all.flatMap(_.getError).headOption.foreach(throw _)
      all

    def rows(text: String): Seq[Seq[Any]] = result(text)
      .collect { case t: TableRows =>
        t.rows.map(_.values.toSeq)
      }
      .lastOption
      .getOrElse(Nil)

    override def close(): Unit =
      executor.close()
      provider.close()

  end Runner

  private val runner = Runner(wvletEngine, lake)

  override def afterAll: Unit =
    runner.close()
    fake.close()

  private def fresh(): Unit =
    fake.reset()
    RemoteFiles.clear()
    runner.compiler.setAccessControl(Principal.admin, AccessControl.allowAll)

  private def fails(code: StatusCode)(body: => Any): String =
    val e = intercept[WvletLangException](body)
    if e.statusCode != code then
      fail(s"Expected ${code}, but got ${e.statusCode}: ${e.getMessage}")
    e.getMessage

  private def long(rows: Seq[Seq[Any]]): Long = rows.head.head.toString.toLong

  test("should query a table by its catalog, schema, and name") {
    fresh()
    long(runner.rows("from lake.sales.orders agg _.count as c")) shouldBe 55
    long(runner.rows("from lake.orders where place = 'a' agg _.count as c")) shouldBe 18
    runner.rows("from lake.sales.orders where id < 7 select id order by id") shouldBe
      Seq(Seq(5), Seq(6))
    fake.s3Keys.forall(_.startsWith("VENDED")) shouldBe true
  }

  test("should join a catalog's table with a local one") {
    fresh()
    runner.rows("""from [[5, 'five'], [6, 'six']] as t(id, name)
        |save to names""".stripMargin)
    runner.rows("""from lake.sales.orders as o
        |join names as n on o.id = n.id
        |select n.name order by name""".stripMargin) shouldBe Seq(Seq("five"), Seq("six"))
  }

  test("should read one snapshot per query, though a commit lands in between") {
    fresh()
    // Every load answers another version than the last
    fake.versionOf = n => n % 3 + 1
    val counts = runner.rows("""from lake.sales.orders
        |agg _.count as c
        |concat {
        |  from lake.sales.orders agg _.count as c
        |}""".stripMargin)
    counts.size shouldBe 2
    counts.distinct.size shouldBe 1
  }

  test("should follow the catalog from one query to the next") {
    fresh()
    fake.versionOf = _ => 1
    long(runner.rows("from lake.sales.orders agg _.count as c")) shouldBe 30
    fake.versionOf = _ => 3
    long(runner.rows("from lake.sales.orders agg _.count as c")) shouldBe 55
  }

  test("should list catalogs, schemas, and tables") {
    fresh()
    runner.rows("show catalogs").flatten.contains("lake") shouldBe true
    fake.requests.size shouldBe 0
    runner.rows("show schemas in lake").map(_.last) shouldBe Seq("sales", "web")
    runner.rows("show tables in lake.sales").flatten.contains("orders") shouldBe true
  }

  test("should read a catalog's table while a SQL engine is active") {
    fresh()
    val trino = ConnectorConfig(
      name = "trino",
      `type` = "trino",
      default = true,
      host = Some("localhost"),
      port = Some(1)
    )
    val r = Runner(trino, lake)
    try
      r.profile.defaultEngine.name shouldBe "trino"
      long(r.rows("from lake.sales.orders agg _.count as c")) shouldBe 55
    finally
      r.close()
  }

  test("should say that a table or schema is not found") {
    fresh()
    fails(StatusCode.TABLE_NOT_FOUND)(runner.rows("from lake.sales.nope")) shouldContain "nope"
    fails(StatusCode.TABLE_NOT_FOUND)(runner.rows("from lake.nope.orders")) shouldContain "nope"
  }

  test("should not change a catalog") {
    fresh()
    Seq(
      "from [[1]] as t(id)\nsave to lake.sales.t",
      "from [[1, 'a']] as t(id, place)\nappend to lake.sales.orders",
      "from lake.sales.orders where id = 5\ndelete",
      "drop table lake.sales.orders",
      "create schema lake.other"
    ).foreach { q =>
      fails(StatusCode.NOT_IMPLEMENTED)(runner.rows(q)) shouldContain "read-only"
    }
    fake.requests.asScala.forall(_.method == "GET") shouldBe true
  }

  test("should read a nested namespace by its quoted name") {
    fresh()
    long(runner.rows("from lake.`sales.emea`.orders agg _.count as c")) shouldBe 55
    fails(StatusCode.TABLE_NOT_FOUND)(runner.rows("from lake.`sales.emea`.nope"))
  }

  test("should not create a schema with a catalog's name") {
    fresh()
    fails(StatusCode.INVALID_ARGUMENT)(runner.rows("create schema lake")) shouldContain "lake"
  }

  test("should not use a catalog as the engine") {
    fresh()
    Seq("use lake", "use lake.sales").foreach { q =>
      fails(StatusCode.NOT_IMPLEMENTED)(runner.rows(q)) shouldContain "runs no queries"
    }
    val m = intercept[WvletLangException](runner.rows("from lake.sales.orders at version 1"))
    m.getMessage shouldContain "Iceberg REST catalog"
    fails(StatusCode.INVALID_ARGUMENT)(
      Profile("p", Seq(lake.copy(default = true))).withHostedCatalogs()
    ) shouldContain "default"
  }

  test("should read only files that --allow-remote covers") {
    fresh()
    val before = RemoteAccess.policy
    try
      RemoteAccess.setProcessPolicy(RemoteAccessPolicy.allowPrefixes(Seq("s3://other/")))
      val m = fails(StatusCode.PERMISSION_DENIED)(runner.rows("from lake.sales.orders"))
      m shouldContain "s3://bucket/orders"
      fake.s3.requests.size shouldBe 0
      RemoteAccess.setProcessPolicy(RemoteAccessPolicy.allowPrefixes(Seq("s3://bucket/orders/")))
      long(runner.rows("from lake.sales.orders agg _.count as c")) shouldBe 55
    finally
      RemoteAccess.setProcessPolicy(before)
  }

  test("should hide tables from users without usage, and check reads") {
    fresh()
    val staff  = Grantee.Group("staff")
    val access = InMemoryAccessControl(
      AccessPolicy(grants =
        Seq(
          Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.Org("acme")),
          Grant(Privilege.usage, SecurableObject.catalog("lake"), staff),
          Grant(Privilege.usage, SecurableObject.schema("lake", "sales"), staff),
          Grant(
            Privilege.read,
            SecurableObject.table("lake", "sales", "orders"),
            Grantee.User("alice")
          )
        )
      )
    )
    def as(user: String, groups: String*)(q: String) =
      runner
        .compiler
        .setAccessControl(Principal(user, groups = groups.toSet, org = Some("acme")), access)
      runner.rows(q)
    val q = "from lake.sales.orders agg _.count as c"
    long(as("alice", "staff")(q)) shouldBe 55
    fails(StatusCode.PERMISSION_DENIED)(as("bob", "staff")(q)) shouldContain "lake.sales.orders"
    fake.requests.clear()
    fails(StatusCode.TABLE_NOT_FOUND)(as("carol")(q))
    fails(StatusCode.TABLE_NOT_FOUND)(as("carol")("from lake.orders"))
    // Nor does a request tell the table apart from one that doesn't exist
    fake.requests.size shouldBe 0
    as("carol")("show catalogs").flatten.contains("lake") shouldBe false
  }

  test("should query a Unity Catalog") {
    fresh()
    val uc = ConnectorConfig(
      name = "uc",
      `type` = "unity",
      catalog = Some("main"),
      schema = Some("sales"),
      properties = Map("uri" -> fake.unityUri)
    )
    val r = Runner(wvletEngine, lake, uc)
    try
      long(r.rows("from uc.sales.orders agg _.count as c")) shouldBe 55
      r.rows("show tables in uc.sales").flatten.contains("plain") shouldBe true
      fails(StatusCode.NOT_IMPLEMENTED)(r.rows("from uc.plain")) shouldContain "UniForm"
      fails(StatusCode.NOT_IMPLEMENTED)(r.rows("drop table uc.sales.orders")) shouldContain
        "read-only"
      // Two catalogs in one query
      long(r.rows("""from uc.sales.orders as a
          |join lake.sales.orders as b on a.id = b.id
          |agg _.count as c""".stripMargin)) shouldBe 55
    finally
      r.close()
  }

  test("should query a catalog with the executor of the npm and Native CLIs") {
    fresh()
    val profile                = Profile("test", Seq(wvletEngine, lake)).withHostedCatalogs()
    given QueryProgressMonitor = QueryProgressMonitor.noOp
    val r                      = PlanScriptRunner(workEnv, profile, interactive = false)
    try
      def rows(q: String) = r.runStatement(QueryRequest(q, isDebugRun = false)).toString
      rows("from lake.sales.orders agg _.count as c") shouldContain "55"
      rows("from lake.sales.nope") shouldContain "nope"
      rows("from lake.`sales.emea`.orders agg _.count as c") shouldContain "55"
      // Both names are one table, read at one snapshot
      fake.versionOf = n => n % 3 + 1
      val loads = fake.loads.get
      rows("""from lake.orders as a
          |join lake.sales.orders as b on a.id = b.id
          |agg _.count as c""".stripMargin)
      // Once for each name to compile, once to run
      (fake.loads.get - loads) shouldBe 3
    finally
      r.close()
  }

  test("should add an engine to a profile that has only a catalog") {
    fresh()
    val p = Profile("lake-only", Seq(lake)).withHostedCatalogs()
    p.connectors.map(_.`type`) shouldBe Seq("iceberg_rest", "wvlet")
    p.defaultEngine.`type` shouldBe "wvlet"
    p.withHostedCatalogs().connectors.size shouldBe 2
  }

end HostedCatalogQueryTest
