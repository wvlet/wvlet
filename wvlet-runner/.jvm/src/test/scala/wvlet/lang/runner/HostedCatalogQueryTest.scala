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
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.RemoteS3TestConfig
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.distributed.ClusterAccelerator
import wvlet.lang.engine.distributed.ClusterOptions
import wvlet.lang.engine.distributed.LocalCluster
import wvlet.lang.engine.catalog.RemoteFiles
import wvlet.lang.engine.catalog.hosted.FakeIcebergRest
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.cloud.iceberg.IcebergRestCatalog
import wvlet.uni.cloud.iceberg.IcebergRestConfig
import wvlet.uni.cloud.iceberg.IcebergTableId
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.util.concurrent.atomic.AtomicBoolean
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

  private class Runner(connectors: ConnectorConfig*)(cluster: Option[LocalCluster] = None)
      extends AutoCloseable:
    val profile  = Profile("test", connectors).withHostedCatalogs().checkConnectorNames()
    val engine   = profile.defaultEngine
    val provider = ConnectorProvider(workEnv, cluster = cluster.map(ClusterAccelerator(_)))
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

  private val runner = Runner(wvletEngine, lake)()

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

  test("should read a catalog on the active one of two engines") {
    fresh()
    val second = ConnectorConfig(name = "w2", `type` = "wvlet", catalog = Some("w2cat"))
    val r      = Runner(wvletEngine, second, lake)()
    try
      r.rows("use connector w2")
      r.rows("from [[5, 'five']] as t(id, name) save to only_on_w2")
      r.rows("""from lake.sales.orders as o
          |join only_on_w2 as n on o.id = n.id
          |select n.name""".stripMargin) shouldBe Seq(Seq("five"))
      r.rows("from lake.sales.orders where id < 7 select id save to copied")
      long(r.rows("from w2.copied agg _.count as c")) shouldBe 2
    finally
      r.close()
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
    val r = Runner(trino, lake)()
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

  test("should save, append to, and drop a table") {
    fresh()
    runner.rows("""from [[1, 'a'], [2, null]] as t(id, name)
        |save to lake.sales.t""".stripMargin)
    runner.rows("from lake.sales.t order by id") shouldBe Seq(Seq(1, "a"), Seq(2, null))
    // By name, in another order, and cast to the table's types
    runner.rows("from [['c', '3']] as t(name, id)\nappend to lake.sales.t")
    runner.rows("from [[4]] as t(x)\nappend to lake.t(id)")
    runner.rows("from lake.t order by id") shouldBe
      Seq(Seq(1, "a"), Seq(2, null), Seq(3, "c"), Seq(4, null))
    // A table that reads itself, with other columns
    runner.rows("from lake.sales.t where id > 2 select id, id * 2 as twice\nsave to lake.sales.t")
    runner.rows("from lake.sales.t order by id") shouldBe Seq(Seq(3, 6), Seq(4, 8))
    runner.rows("show tables in lake.sales").flatten.contains("t") shouldBe true
    runner.rows("from [[9]] as t(id)\nsave to lake.sales.t if not exists")
    long(runner.rows("from lake.sales.t agg _.count as c")) shouldBe 2
    fake.s3Keys.forall(_.startsWith("VENDED")) shouldBe true
    runner.rows("drop table lake.sales.t")
    fails(StatusCode.TABLE_NOT_FOUND)(runner.rows("from lake.sales.t"))
    fails(StatusCode.TABLE_NOT_FOUND)(runner.rows("drop table lake.sales.t")) shouldContain "t"
    runner.rows("drop table lake.sales.t if exists")
  }

  test("should write with own credentials, on this process and on a cluster") {
    val s3  = S3Settings().withRegion("us-east-1").withEndpoint(fake.s3.url).withPathStyle(true)
    val own = lake.copy(properties =
      lake.properties ++
        Map(
          "storageCredentials" -> "aws",
          "s3Region"           -> "us-east-1",
          "s3Endpoint"         -> fake.s3.url,
          "s3PathStyle"        -> true
        )
    )
    val source = Files.createTempDirectory("wvlet-hosted-source").resolve("rows")
    runner.rows(
      s"from [[1, 'a'], [2, 'b'], [3, 'c']] as t(id, name)\nsave to '${source}/' with format: 'parquet'"
    )
    Seq(false, true).foreach { clustered =>
      fresh()
      fake.vend = false
      RemoteS3TestConfig.withFakeWrites(s3) {
        val cluster =
          Option.when(clustered)(
            LocalCluster(WvletEngine(), ClusterOptions().withWorkers(2).withSlots(1).withTasks(2))
          )
        val r = Runner(wvletEngine, own)(cluster)
        try
          r.rows(s"from '${source}' where id < 3 select id, name\nsave to lake.sales.t")
          r.rows("from lake.sales.t order by id") shouldBe Seq(Seq(1, "a"), Seq(2, "b"))
          // By name, in another order, and cast to the table's types
          r.rows(
            s"from '${source}' where id = 3 select name, id::string as id\nappend to lake.sales.t"
          )
          r.rows(s"from '${source}' where id = 1 select id + 3 as x\nappend to lake.t(id)")
          r.rows("from lake.sales.t order by id") shouldBe
            Seq(Seq(1, "a"), Seq(2, "b"), Seq(3, "c"), Seq(4, null))
          r.rows(s"from '${source}' select id\nsave to lake.sales.t if not exists")
          long(r.rows("from lake.sales.t agg _.count as c")) shouldBe 4
          // Another writer creates the table while the query runs
          r.rows("drop table lake.sales.t")
          fake.beforeCommit =
            () =>
              fake.vend = true
              runner.rows("from [[9]] as t(id)\nsave to lake.sales.t")
              fake.vend = false
          r.rows(s"from '${source}' select id\nsave to lake.sales.t if not exists")
          r.rows("from lake.sales.t") shouldBe Seq(Seq(9))
          r.rows("from lake.sales.t select id, id * 2 as twice\nsave to lake.sales.t")
          r.rows("from lake.sales.t") shouldBe Seq(Seq(9, 18))
          r.rows("table u in lake.sales = { id: long }\ncreate table lake.sales.u")
          r.rows("from lake.sales.u") shouldBe Nil
          cluster.foreach(_.stats.queries.get() > 0 shouldBe true)
          fake.s3.objects.keySet.asScala.exists(_.contains(".writing")) shouldBe false
        finally
          r.close()
          cluster.foreach(_.close())
        end try
      }
    }
  }

  // Appends a row to lake.sales.t as another client does, whatever credentials the test uses
  private def appendElsewhere(row: String): Unit =
    val vend = fake.vend
    fake.vend = true
    val r = Runner(wvletEngine, lake)()
    try
      r.rows(s"from [[${row}]] as t(id, name)\nappend to lake.sales.t")
    finally
      r.close()
      fake.vend = vend

  // Deletes a row of lake.sales.t by a delete file, so that its data file stays in the table
  private def deleteElsewhere(id: Long): Unit =
    val vend = fake.vend
    fake.vend = true
    val c = IcebergRestCatalog(IcebergRestConfig().withUri(fake.uri).withVendedCredentials)
    try
      c.deleteRows(IcebergTableId.of("sales", "t"), ParquetFilter.col("id") === id) shouldBe 1L
    finally
      c.close()
      fake.vend = vend

  test("should not lose a row that another writer appends while a table is saved to itself") {
    val s3  = S3Settings().withRegion("us-east-1").withEndpoint(fake.s3.url).withPathStyle(true)
    val own = lake.copy(properties =
      lake.properties ++
        Map(
          "storageCredentials" -> "aws",
          "s3Region"           -> "us-east-1",
          "s3Endpoint"         -> fake.s3.url,
          "s3PathStyle"        -> true
        )
    )
    // With the catalog's credentials, with the user's own, and with files that workers write
    Seq((lake, false), (own, false), (own, true)).foreach { (connector, clustered) =>
      fresh()
      fake.vend = connector eq lake
      RemoteS3TestConfig.withFakeWrites(s3) {
        val cluster =
          Option.when(clustered)(
            LocalCluster(WvletEngine(), ClusterOptions().withWorkers(2).withSlots(1).withTasks(2))
          )
        val r = Runner(wvletEngine, connector)(cluster)
        try
          r.rows("from [[1, 'a'], [2, 'b']] as t(id, name)\nsave to lake.sales.t")
          def ids = r.rows("from lake.sales.t select id order by id").flatten

          // The commit itself loses the race: it keeps the row
          fake.beforeCommit = () => appendElsewhere("3, 'c'")
          r.rows("from lake.sales.t where id > 1\nsave to lake.sales.t")
          ids shouldBe Seq(2, 3)
          // It would bring back a row that another engine deletes
          r.rows("from [[1, 'a'], [2, 'b'], [3, 'c']] as t(id, name)\nsave to lake.sales.t")
          fake.beforeCommit = () => deleteElsewhere(1)
          fails(StatusCode.COMMIT_CONFLICT)(r.rows("from lake.sales.t\nsave to lake.sales.t"))
          ids shouldBe Seq(2, 3)
          r.rows("from lake.sales.t\nsave to lake.sales.t")
          ids shouldBe Seq(2, 3)

          // The row comes while the query reads the table's files
          for (columns, i) <- Seq("id, name", "id").zipWithIndex do
            val once = AtomicBoolean(true)
            RemoteFiles.clear()
            fake.s3.requests.clear()
            fake.s3.beforeGet =
              _ =>
                if fake.s3.requests.asScala.exists(_.path.contains("/wh/t/data/")) &&
                  once.compareAndSet(true, false)
                then
                  appendElsewhere(s"${i + 4}, 'd'")
            try
              fails(StatusCode.COMMIT_CONFLICT)(
                r.rows(s"from lake.sales.t where id > 2 select ${columns}\nsave to lake.sales.t")
              ) shouldContain "lake.sales.t"
            finally fake.s3.beforeGet = _ => ()
            ids shouldBe (2 to i + 4)
          end for
        finally
          r.close()
          cluster.foreach(_.close())
        end try
      }
    }
  }

  test("should create a declared table") {
    fresh()
    def declared(columns: String) = s"table t in lake.sales = { ${columns} }\n"
    val t                         = declared("id: long\n name: string")
    runner.rows(s"${t}create table lake.sales.t")
    runner.rows("from lake.sales.t") shouldBe Nil
    runner.rows("from [[1, 'a']] as t(id, name)\nappend to lake.sales.t")
    fails(StatusCode.TABLE_ALREADY_EXISTS)(runner.rows(s"${t}create table lake.sales.t"))
    runner.rows(s"${t}create table lake.sales.t if not exists")
    runner.rows("from lake.sales.t") shouldBe Seq(Seq(1, "a"))
    runner.rows(s"${t}create or replace table lake.sales.t")
    runner.rows("from lake.sales.t") shouldBe Nil
    runner.rows("drop table lake.sales.t")
    // An append creates the table as declared, too
    runner.rows(s"${t}from [['7']] as t(id)\nappend to lake.sales.t")
    runner.rows("from lake.sales.t") shouldBe Seq(Seq(7, null))
    runner.rows("drop table lake.sales.t")
    fails(StatusCode.NOT_IMPLEMENTED)(
      runner.rows(s"${declared("id: long not null")}create table lake.sales.t")
    ) shouldContain "constraint"
  }

  test("should read a table that the same script saves") {
    fresh()
    long(runner.rows("""from [[1], [2]] as t(id)
        |save to lake.sales.t
        |
        |from lake.sales.t
        |agg _.count as c""".stripMargin)) shouldBe 2
  }

  test("should refuse the changes that a catalog doesn't take") {
    fresh()
    runner.rows("from [[1, 'a']] as t(id, name)\nsave to lake.sales.t")
    val requests = fake.requests.asScala.count(_.method != "GET")
    Seq(
      "from [[1, 'b']] as t(id, name)\nappend to lake.sales.t on id",
      "from lake.sales.t where id = 1\ndelete",
      "create schema lake.other"
    ).foreach { q =>
      fails(StatusCode.NOT_IMPLEMENTED)(runner.rows(q)) shouldContain "is not supported on the"
    }
    fake.requests.asScala.count(_.method != "GET") shouldBe requests
    fails(StatusCode.SCHEMA_NOT_FOUND)(
      runner.rows("from [[1]] as t(id)\nsave to lake.nope.t")
    ) shouldContain "lake.nope.t"
  }

  test("should not write from a server, whose policy lists what queries may read") {
    fresh()
    val before = RemoteAccess.policy
    try
      RemoteAccess.setProcessPolicy(RemoteAccessPolicy.allowPrefixes(Seq("s3://bucket/")))
      Seq(
        "from [[1]] as t(id)\nsave to lake.sales.t",
        "table t in lake.sales = { id: long }\ncreate table lake.sales.t",
        "drop table lake.sales.orders"
      ).foreach(q => fails(StatusCode.PERMISSION_DENIED)(runner.rows(q)) shouldContain "server")
      fake.requests.asScala.count(_.method != "GET") shouldBe 0
    finally
      RemoteAccess.setProcessPolicy(before)
  }

  test("should say which engine writes to a catalog while another is active") {
    fresh()
    val trino = ConnectorConfig(
      name = "trino",
      `type` = "trino",
      default = true,
      host = Some("localhost"),
      port = Some(1)
    )
    val r = Runner(trino, lake)()
    try Seq(
        "from lake.sales.orders\nsave to lake.sales.t",
        "for x in ['t'] {\n  from [[1]] as t(id)\n  append to `lake.sales.${x}`\n}",
        "drop table lake.sales.t",
        "truncate lake.sales.t",
        "drop schema lake.sales"
      ).foreach(q => fails(StatusCode.NOT_IMPLEMENTED)(r.rows(q)) shouldContain "use wvlet")
    finally r.close()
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
    // Reading a table doesn't allow changing it
    Seq(
      "from [[1, 'a']] as t(id, place)\nappend to lake.sales.orders",
      "from [[1]] as t(id)\nsave to lake.sales.t",
      "table t in lake.sales = { id: long }\ncreate table lake.sales.t",
      "drop table lake.sales.orders"
    ).foreach(w => fails(StatusCode.PERMISSION_DENIED)(as("alice", "staff")(w)))
    fake.requests.asScala.forall(_.method == "GET") shouldBe true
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
    val r = Runner(wvletEngine, lake, uc)()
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
