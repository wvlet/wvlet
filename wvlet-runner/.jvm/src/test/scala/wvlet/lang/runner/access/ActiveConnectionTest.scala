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
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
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

/**
  * Two Wvlet engines and a DuckDB, and for each catalog a user who owns that catalog alone. A test
  * makes tables that hold the name of their catalog, so a row tells where it is from
  */
trait SeveralConnectors extends UniTest:
  protected val workEnv                     = WorkEnv(path = ".", logLevel = LogLevel.WARN)
  protected def firstSchema: Option[String] = None
  protected val profile                     = Profile(
    "engines",
    Seq(
      ConnectorConfig(name = "w1", `type` = "wvlet", schema = firstSchema, default = true),
      ConnectorConfig(name = "w2", `type` = "wvlet", catalog = Some("w2cat")),
      ConnectorConfig(
        name = "duck",
        `type` = "duckdb",
        catalog = Some("memory"),
        schema = Some("main")
      )
    )
  )

  protected val engine   = profile.defaultEngine
  protected val provider = ConnectorProvider(workEnv)
  protected val executor = QueryExecutor(provider, profile, workEnv)
  protected val compiler =
    val c = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = workEnv, dbType = engine.dbType)
    )
    c.setDefaultCatalog(
      ConnectorCatalogs.catalogOf(
        executor.getConnector(engine),
        engine,
        "wvlet",
        engine.schema.getOrElse("main")
      )
    )
    engine.schema.foreach(c.setDefaultSchema)
    c.setDefaultConnectionName(engine.name)
    ConnectorCatalogs.register(c, profile, executor.getConnector, executor.isEngineConnector)
    c

  protected val catalogs = Seq("wvlet", "w2cat", "memory", "d2")
  protected val access   = InMemoryAccessControl(
    AccessPolicy(grants =
      Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.Org("acme")) +:
        catalogs.flatMap { c =>
          val owner = Grantee.User(s"${c}_owner")
          Grant(Privilege.ownership, SecurableObject.catalog(c), owner) +:
            catalogs.map(o => Grant(Privilege.usage, SecurableObject.catalog(o), owner))
        }
    )
  )

  protected val admin = Principal.admin

  override def afterAll: Unit =
    executor.close()
    provider.close()

  protected def rowsOf(q: QueryResult): Seq[String] =
    q match
      case l: QueryResultList =>
        l.list.flatMap(rowsOf)
      case p: PlanResult =>
        rowsOf(p.result)
      case t: TableRows =>
        t.rows.map(_.values.mkString(","))
      case other =>
        other.getError.foreach(throw _)
        Nil

  protected def run(principal: Principal, text: String): Seq[String] =
    compiler.setAccessControl(principal, access)
    val unit   = CompilationUnit.fromWvletString(text)
    val result = compiler.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    rowsOf(executor.executeSingle(unit, result.context))

  protected def owner(catalog: String): Principal = Principal(
    s"${catalog}_owner",
    org = Some("acme")
  )

  /** `d2`, imported on w1, and a table `t` in each catalog */
  protected def createTables(): Unit =
    val folder = Files.createTempDirectory("wv-connectors").resolve("d2")
    run(admin, s"create database '${folder}' as d2")
    run(admin, "from [['d2']] as r(v) save to d2.main.t")
    for (connector, catalog) <- Seq("duck" -> "memory", "w2" -> "w2cat", "w1" -> "wvlet") do
      run(admin, s"use connector ${connector}")
      run(admin, s"from [['${catalog}']] as r(v) save to t")

end SeveralConnectors

/**
  * Names on several connectors, one of which was left on another database by `use database`. Each
  * table holds the name of its catalog
  */
class ConnectorDatabaseAccessTest extends SeveralConnectors:
  override def beforeAll: Unit =
    createTables()
    run(admin, "use database d2")

  test("should check the names of each connector where that connector reads them") {
    val names = Seq("t", "main.t", "w1.t", "w1.main.t", "w2.t", "duck.t", "d2.t", "d2.main.t")
    val forms =
      names.map(n => s"from ${n}") ++
        names.map(n => s"from ${n} as a join ${n} as b on a.v = b.v select a.v") ++
        Seq("w1", "w2", "duck").flatMap(c =>
          Seq("t", "main.t").map(n => s"model m in ${c} = { from ${n} }\nfrom m")
        )
    val answers =
      for
        connector <- Seq("w1", "w2", "duck")
        query     <- forms
      yield
        run(admin, s"use connector ${connector}")
        def resultFor(p: Principal): Either[String, Seq[String]] =
          try
            Right(run(p, query))
          catch
            case e: WvletLangException =>
              Left(e.getMessage)
        val expected = resultFor(admin)
        val users = catalogs.map(c => c -> resultFor(Principal(s"${c}_owner", org = Some("acme"))))
        for (c, r) <- users do
          // Never a row of another catalog
          (connector, query, c, r.getOrElse(Nil).filter(_ != c)) shouldBe (connector, query, c, Nil)
        expected.foreach { rows =>
          // An owner reads the tables of their catalog by the names that an admin has for them. For a
          // pinned model, the check may refuse a name that the model could read
          if !query.startsWith("model") then
            users.collect {
              case (c, Left(e)) if rows == Seq(c) =>
                (connector, query, c, e)
            } shouldBe Nil
        }
        expected
    // The admin's queries ran, so that the refusals above mean something
    answers.count(_.isRight) shouldMatch {
      case n: Int if n > 50 =>
    }
  }

  test("should not list all databases to the owner of one") {
    var listed = Set.empty[String]
    for connector <- Seq("w1", "w2", "duck") do
      run(admin, s"use connector ${connector}")
      try
        val rows = run(
          Principal("d2_owner", org = Some("acme")),
          "from d2.information_schema.tables select table_name"
        )
        // Only a Wvlet engine leaves out what the user may not see
        (connector, connector != "duck") shouldBe (connector, true)
        (connector, rows.filterNot(_.startsWith("d2."))) shouldBe (connector, Nil)
        listed ++= rows
      catch
        case e: WvletLangException =>
          Set(StatusCode.PERMISSION_DENIED, StatusCode.TABLE_NOT_FOUND) shouldContain e.statusCode
    listed.isEmpty shouldBe false
  }

  test("should check the names of a flow's stages where their connector reads them") {
    val outputs = Seq("wvlet" -> "w1.main.out", "w2cat" -> "w2.main.out", "d2" -> "d2.main.out")
    var count   = 0
    var reached = Set.empty[(String, String)]
    // The owners may use the connections, so only the names in a stage can stop it
    for
      c          <- catalogs
      connection <- Seq("w1", "w2")
    do
      access.grant(
        Grant(Privilege.usage, SecurableObject.connection(connection), Grantee.User(s"${c}_owner"))
      )
    for
      active <- Seq("w1", "w2")
      stage  <- Seq("w1", "w2")
      name   <- Seq("t", "main.t")
      out    <- Seq("out", "main.out")
    do
      val id   = s"out${count}"
      val flow =
        s"flow f${count} = {\n  stage a in ${stage} = from ${name} save to ${out.replace(
            "out",
            id
          )}\n}\nrun flow f${count}"
      count += 1
      for c <- catalogs do
        run(admin, s"use connector ${active}")
        val user = Principal(s"${c}_owner", org = Some("acme"))
        try
          run(user, flow)
        catch
          case e: WvletLangException =>
        run(admin, "use connector w1")
        val seen = outputs.flatMap { (catalog, table) =>
          try
            run(admin, s"from ${table.replace("out", id)}").map(catalog -> _)
          catch
            case e: WvletLangException =>
              Nil
        }
        // Read and written only in the user's own catalog
        (active, flow, c, seen.filter(_ != (c -> c))) shouldBe (active, flow, c, Nil)
        reached ++= seen
        outputs.foreach { (_, table) =>
          val connector =
            if table.startsWith("w2.") then
              "w2"
            else
              "w1"
          run(admin, s"use connector ${connector}")
          run(admin, s"drop table ${table.replace("out", id)} if exists")
        }
    end for
    // Flows of owners ran, so that the missing rows above mean something
    reached shouldBe Set("w2cat" -> "w2cat", "d2" -> "d2")
  }

end ConnectorDatabaseAccessTest

/** `information_schema` of the connector that runs the query, with the grants on its own catalog */
class ConnectorInformationSchemaTest extends SeveralConnectors:
  private val mallory = Principal("mallory", org = Some("acme"))
  // Reads one table, and has no grant on information_schema
  private val trent = Principal("trent", org = Some("acme"))

  private def listing(connector: String, view: String): String =
    s"model m in ${connector} = { from information_schema.${view} }\nfrom m select table_name"

  private def tryRun(user: Principal, text: String): Seq[String] =
    try
      run(user, text)
    catch
      case e: WvletLangException =>
        Set(StatusCode.PERMISSION_DENIED, StatusCode.TABLE_NOT_FOUND) shouldContain e.statusCode
        Nil

  override def beforeAll: Unit =
    createTables()
    access.grantAll(
      Seq(
        Grant(Privilege.read, SecurableObject.catalog("wvlet"), Grantee.User("mallory")),
        Grant(Privilege.usage, SecurableObject.catalog("wvlet"), Grantee.User("trent")),
        Grant(Privilege.usage, SecurableObject.schema("wvlet", "main"), Grantee.User("trent")),
        Grant(Privilege.read, SecurableObject.table("wvlet", "main", "t"), Grantee.User("trent"))
      )
    )

  test("should filter the views of a pinned model by the grants on its connector's catalog") {
    // Both connectors have a table `t`
    for view <- Seq("tables", "columns") do
      run(admin, listing("w2", view)) shouldContain "t"
      tryRun(mallory, listing("w2", view)) shouldBe Nil
      // Seeing the catalog isn't reading its tables
      if view == "columns" then
        tryRun(owner("wvlet"), listing("w2", view)) shouldBe Nil
      run(owner("w2cat"), listing("w2", view)) shouldBe Seq("t")
      run(mallory, s"from information_schema.${view} select table_name") shouldBe Seq("t")
  }

  test("should not list the tables of another engine in a flow's stage") {
    for connector <- Seq("duck", "w2") do
      access.grant(
        Grant(Privilege.usage, SecurableObject.connection(connector), Grantee.User("trent"))
      )
      def result(user: Principal): String = run(
        user,
        s"""flow f = {
           |  stage a in ${connector} = from information_schema.tables select table_name
           |}
           |run flow f""".stripMargin
      ).mkString("\n")
      result(trent) shouldContain "TABLE_NOT_FOUND"
      result(admin) shouldContain "a,success"
  }

  test("should read the views by the name of the connector's own catalog") {
    val nobody = Principal("nobody", org = Some("acme"))
    // `memory` is the catalog in the rows of the views, which tools qualify names by
    for name <- Seq("wvlet", "WVLET", "memory") do
      val query = s"from ${name}.information_schema.columns select table_name"
      (name, run(trent, query)) shouldBe (name, Seq("t"))
      (name, tryRun(nobody, query)) shouldBe (name, Nil)
  }

end ConnectorInformationSchemaTest

/** A connector whose default schema isn't `main` */
class DefaultSchemaInformationSchemaTest extends SeveralConnectors:
  override protected def firstSchema: Option[String] = Some("analytics")

  private def user(name: String, grants: (Privilege, SecurableObject)*): Principal =
    val usage = Privilege.usage -> SecurableObject.catalog("wvlet")
    access.grantAll((usage +: grants).map((p, o) => Grant(p, o, Grantee.User(name))))
    Principal(name, org = Some("acme"))

  private def listed(user: Principal, view: String): Seq[String] =
    run(user, s"from information_schema.${view} select table_name").sorted

  override def beforeAll: Unit =
    run(admin, "from [[1]] as r(v) save to t")
    run(admin, "from [[1]] as r(v) save to orders")

  test("should list the tables of the default schema") {
    val analyst = user("analyst", Privilege.read -> SecurableObject.schema("wvlet", "analytics"))
    val reader  = user("reader", Privilege.read -> SecurableObject.catalog("wvlet"))
    for
      u    <- Seq(analyst, reader)
      view <- Seq("tables", "columns")
    do
      (u.user, view, listed(u, view)) shouldBe (u.user, view, Seq("orders", "t"))
  }

  test("should not take a table of the default schema for one of main") {
    run(admin, "create schema main if not exists")
    run(admin, "from [[1]] as r(v) save to main.t")
    val other = user("other", Privilege.read -> SecurableObject.schema("wvlet", "main"))
    for view <- Seq("tables", "columns") do
      (view, listed(other, view)) shouldBe (view, Seq("main.t"))
  }

end DefaultSchemaInformationSchemaTest

/** `use <connector>` moves raw SQL's `usage` check to the connection it switched to */
class ActiveConnectionTest extends UniTest:
  private val workEnv = WorkEnv(path = ".", logLevel = LogLevel.WARN)
  private val profile = Profile(
    "two-engines",
    Seq(
      ConnectorConfig(name = "w1", `type` = "wvlet"),
      ConnectorConfig(name = "w2", `type` = "wvlet", catalog = Some("w2cat"))
    )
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
    c.setDefaultConnectionName(engine.name)
    ConnectorCatalogs.register(c, profile, executor.getConnector, executor.isEngineConnector)
    c

  private val access = InMemoryAccessControl(
    AccessPolicy(grants =
      Seq(
        Grant(Privilege.usage, SecurableObject.connection("w1"), Grantee.User("alice")),
        Grant(Privilege.run_job, SecurableObject.parse("org acme"), Grantee.parse("org acme"))
      )
    )
  )

  override def afterAll: Unit =
    executor.close()
    provider.close()

  private val alice = Principal("alice", org = Some("acme"))

  private def compileAs(principal: Principal, text: String): CompilationUnit =
    compiler.setAccessControl(principal, access)
    val unit   = CompilationUnit.fromWvletString(text)
    val result = compiler.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    unit

  test("should check raw SQL against the connection `use` switched to") {
    val rawSQL = """from sql"select 1 as x""""
    compileAs(alice, rawSQL)
    val unit = compileAs(Principal.admin, "use connector w2")
    executor.executeSingle(unit, compiler.compileSingleUnit(unit).context)
    val e = intercept[WvletLangException](compileAs(alice, rawSQL))
    e.statusCode shouldBe StatusCode.PERMISSION_DENIED
    e.getMessage shouldContain "connection w2"
  }

end ActiveConnectionTest
