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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException

/**
  * Statements that change a table whose name has values in it, such as of a loop variable, are
  * checked by the real name
  */
abstract class InterpolatedNameCases(profile: Profile) extends UniTest:
  private val workEnv  = WorkEnv(path = ".", logLevel = LogLevel.WARN)
  private val provider = ConnectorProvider(workEnv)
  private val engine   = profile.defaultEngine
  private val executor = QueryExecutor(provider, profile, workEnv)
  private val compiler =
    val c = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = workEnv, dbType = engine.dbType)
    )
    val catalogName = WvletEngineSession.defaultCatalogName(engine).getOrElse("memory")
    c.setDefaultCatalog(
      ConnectorCatalogs.catalogOf(executor.getConnector(engine), engine, catalogName, "main")
    )
    c.setDefaultConnectionName(engine.name)
    ConnectorCatalogs.register(c, profile, executor.getConnector, executor.isEngineConnector)
    c

  private val catalog = compiler.getDefaultCatalog.catalogName
  private val alice   = Principal("alice", org = Some("acme"))
  private val access  = InMemoryAccessControl(
    AccessPolicy(grants =
      Seq(
        Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.Org("acme")),
        Grant(Privilege.usage, SecurableObject.catalog(catalog), Grantee.User("alice")),
        Grant(Privilege.ownership, SecurableObject.schema(catalog, "main"), Grantee.User("alice")),
        Grant(Privilege.usage, SecurableObject.schema(catalog, "shared"), Grantee.User("alice")),
        Grant(Privilege.create, SecurableObject.schema(catalog, "shared"), Grantee.User("alice")),
        // Has nothing on main
        Grant(Privilege.usage, SecurableObject.catalog(catalog), Grantee.User("bob")),
        Grant(Privilege.usage, SecurableObject.schema(catalog, "shared"), Grantee.User("bob")),
        Grant(
          Privilege.read,
          SecurableObject.table(catalog, "shared", "both"),
          Grantee.User("bob")
        ),
        Grant(
          Privilege.write,
          SecurableObject.table(catalog, "shared", "both"),
          Grantee.User("bob")
        ),
        Grant(
          Privilege.write,
          SecurableObject.table(catalog, "shared", "blind"),
          Grantee.User("bob")
        )
      )
    )
  )

  override def afterAll: Unit =
    executor.close()
    provider.close()

  private def rowsOf(q: QueryResult): Seq[String] =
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

  private def run(principal: Principal, text: String, isSQL: Boolean = false): Seq[String] =
    compiler.setAccessControl(principal, access)
    val unit =
      if isSQL then
        CompilationUnit.fromSqlString(text)
      else
        CompilationUnit.fromWvletString(text)
    val result = compiler.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    rowsOf(executor.executeSingle(unit, result.context))

  private val bob = Principal("bob", org = Some("acme"))

  // The ways to put a name together
  private def forms(name: String, statement: String => String): Seq[String] =
    val (schema, table) = name.splitAt(name.indexOf('.') + 1)
    Seq(
      statement(s"s`${name}`"),
      s"val t = '${name}'\n${statement("s`${t}`")}",
      s"for t in ['${name}'] {\n  ${statement("s`${t}`")}\n}",
      s"for t in ['${table}'] {\n  ${statement(s"${schema}s`$${t}`")}\n}",
      s"for t in ['${table}'] {\n  val u = t\n  ${statement(s"s`${schema}$${u}`")}\n}",
      s"for r in (from [['${name}']] as x(n)) {\n  ${statement("s`${r}`")}\n}"
    )

  private val writes = Seq[String => String](
    n => s"from mine save to ${n}",
    n => s"from mine append to ${n}",
    n => s"from mine append to ${n} on v",
    n => s"from ${n} delete",
    n => s"from ${n} update v = 'x'"
  )

  private val ddl = Seq[String => String](
    n => s"drop table ${n}",
    n => s"truncate ${n}",
    n => s"rename table ${n} to taken",
    n => s"drop schema ${n}"
  )

  private def isRefused(text: String, principal: Principal = alice): Boolean =
    try
      run(principal, text)
      false
    catch
      case e: WvletLangException =>
        // What a hidden or a denied object gets, rather than an error of the database
        Set(StatusCode.PERMISSION_DENIED, StatusCode.TABLE_NOT_FOUND, StatusCode.SCHEMA_NOT_FOUND)
          .contains(e.statusCode)

  test("should check the real name of a table to change") {
    val admin = Principal.admin
    Seq("raw", "shared").foreach { s =>
      run(admin, s"create schema ${s}")
      run(admin, s"from [['kept']] as t(v) save to ${s}.daily")
    }
    run(admin, "from [['mine']] as t(v) save to mine")
    val passed =
      for
        name      <- Seq("raw.daily", "raw.fresh", "shared.daily")
        statement <- writes ++ ddl.take(3)
        text      <- forms(name, statement)
        if !isRefused(text)
      yield text
    passed shouldBe Nil
    forms("raw.daily", n => s"show columns in ${n}").filterNot(isRefused(_)) shouldBe Nil
    forms("raw", ddl.last).take(3).filterNot(isRefused(_)) shouldBe Nil
    forms("raw.moved", n => s"rename table mine to ${n}").filterNot(isRefused(_)) shouldBe Nil
    Seq("raw", "shared").foreach { s =>
      run(admin, s"from ${s}.daily") shouldBe Seq("kept")
      run(admin, s"show tables in ${s}").map(_.trim) shouldBe Seq("daily")
    }
    run(alice, "from mine") shouldBe Seq("mine")
  }

  test("should run the statements that a user has the rights for") {
    forms("shared.new", writes.head)
      .zipWithIndex
      .foreach { (text, i) =>
        run(alice, text.replace("new", s"new${i}"))
        run(Principal.admin, s"from shared.new${i}") shouldBe Seq("mine")
      }
    for text <- forms("main.own", n => s"from mine save to ${n}") do
      run(alice, text)
      run(alice, "from own") shouldBe Seq("mine")
    for text <- forms("main.own", n => s"from mine append to ${n}") do
      run(alice, text)
    run(alice, "from own").size shouldBe 7
    run(alice, "for t in ['own'] {\n  rename table s`${t}` to s`${t}_2`\n}")
    run(alice, "from own_2").size shouldBe 7
    run(alice, "for t in ['own_2'] {\n  drop table s`${t}`\n}")
    intercept[WvletLangException](run(alice, "from own_2"))
  }

  test("should need read on a table to change its rows by what they hold") {
    val admin = Principal.admin
    for t <- Seq("both", "blind") do
      run(admin, s"from [['a'], ['b'], ['c']] as t(v) save to shared.${t}")
    val changes = Seq[String => String](
      n => s"from ${n} where v = 'a' delete",
      n => s"from ${n} where v = 'b' update v = 'x'"
    )
    for change <- changes do
      forms("shared.blind", change).filterNot(isRefused(_, bob)) shouldBe Nil
      forms("shared.both", change).foreach(run(bob, _))
    run(admin, "from shared.blind order by v") shouldBe Seq("a", "b", "c")
    run(admin, "from shared.both order by v") shouldBe Seq("c", "x")
    forms("shared.blind", n => s"truncate ${n}").foreach(run(bob, _))
    run(admin, "from shared.blind") shouldBe Nil
  }

  test("should not take a quoted name for another table") {
    val admin = Principal.admin
    run(admin, "from [['kept']] as t(v) save to shared.quoted")
    val passed =
      for
        name <- Seq("shared.\"quoted\"", "\"shared\".quoted", "\"shared\".\"quoted\"")
        text <- writes.take(3).flatMap(forms(name, _)) :+ "from mine save to shared.`\"quoted\"`"
        // A quoted text before a dot doesn't parse
        if !text.contains("\"shared\".s`") && !isRefused(text)
      yield text
    passed shouldBe Nil
    run(admin, "from shared.quoted") shouldBe Seq("kept")
  }

  test("should take the value of a variable named as the prefix") {
    val admin = Principal.admin
    run(admin, "for s in ['a'] {\n  from [['x']] as r(v) save to s`prefix_${s}`\n}")
    run(admin, "for s in ['a'] {\n  drop table s`prefix_${s}`\n}")
    intercept[WvletLangException](run(admin, "from prefix_a"))
  }

  test("should write a name without a schema to the one that use schema chose") {
    val admin = Principal.admin
    run(admin, "create schema other")
    run(admin, "use schema other")
    try run(admin, "for t in ['picked'] {\n  from [['x']] as r(v) save to s`${t}`\n}")
    finally run(admin, "use schema main")
    run(admin, "from other.picked") shouldBe Seq("x")
  }

  test("should say when the name isn't known") {
    val e = intercept[WvletLangException] {
      run(Principal.admin, "from [[1]] as r(v) save to s`a_${nothing}`")
    }
    e.getMessage shouldContain "Can't tell a name"
  }

end InterpolatedNameCases

class DuckDBInterpolatedNameTest
    extends InterpolatedNameCases(
      Profile(
        "names",
        Seq(ConnectorConfig("d1", "duckdb", catalog = Some("memory"), schema = Some("main")))
      )
    )

class EngineInterpolatedNameTest extends InterpolatedNameCases(WvletEngineProfiles.of(Map.empty))
