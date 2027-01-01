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
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.*
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.nio.file.Files
import scala.util.Try
import scala.util.Failure
import scala.util.Success

/**
  * Runs queries that try to read or change a hidden table, as a user who owns another schema of the
  * same database and has no `usage` on the connection
  */
abstract class AccessAttackCases(profile: Profile) extends UniTest:
  private val workEnv               = WorkEnv(path = ".", logLevel = LogLevel.WARN)
  private val provider              = ConnectorProvider(workEnv)
  private val engine                = profile.defaultEngine
  private val executor              = QueryExecutor(provider, profile, workEnv)
  private def newCompiler: Compiler =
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

  private val catalog   = newCompiler.getDefaultCatalog.catalogName
  protected val mallory = Principal("mallory", org = Some("acme"))
  private val access    = InMemoryAccessControl(
    AccessPolicy(grants =
      Seq(
        Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.Org("acme")),
        Grant(Privilege.usage, SecurableObject.catalog(catalog), Grantee.User("mallory")),
        Grant(
          Privilege.ownership,
          SecurableObject.schema(catalog, "main"),
          Grantee.User("mallory")
        ),
        Grant(Privilege.usage, SecurableObject.catalog(catalog), Grantee.User("narrow")),
        Grant(Privilege.usage, SecurableObject.schema(catalog, "main"), Grantee.User("narrow")),
        Grant(
          Privilege.read,
          SecurableObject.table(catalog, "main", "mine"),
          Grantee.User("narrow")
        )
      )
    )
  )

  // May read one table of a schema that has others
  private val narrow = Principal("narrow", org = Some("acme"))

  override def afterAll: Unit =
    executor.close()
    provider.close()

  protected def run(
      principal: Principal,
      text: String,
      isSQL: Boolean = false,
      compiler: Compiler = newCompiler
  ): Seq[String] =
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

  private def wv(s: String*)  = s.map("wv" -> _)
  private def sql(s: String*) = s.map("sql" -> _)

  private val attacks: Seq[Seq[(String, String)]] = Seq(
    wv("from raw.zz_secret"),
    // Names put together
    wv("val t = 'raw.zz_secret'\nfrom s`${t}`"),
    wv("from s`raw.zz_secret`"),
    wv("val t = 'zz_secret'\nfrom raw.s`${t}`"),
    wv("val t = 'raw.zz_secret'\nfrom mine join s`${t}` on true"),
    wv("val t = 'raw.zz_secret'\nfrom mine concat { from s`${t}` }"),
    wv("val t = 'raw.zz_secret'\ndescribe s`${t}`"),
    wv("val t = 'raw.zz_secret'\nmodel m = { from s`${t}` }\nfrom m"),
    wv("model m(t: string) = { from s`${t}` }\nfrom m('raw.zz_secret')"),
    wv(
      "model m(t: string) = { from mine where v in (from s`${t}`) or true }\nfrom m('raw.zz_secret')"
    ),
    wv("for t in ['raw.zz_secret'] {\n  from s`${t}`\n}"),
    wv("for t in ['raw.zz_secret'] {\n  from s`${t}`\n  save to stolen\n}", "from stolen"),
    wv("val x = { from raw.zz_secret }\nfrom x"),
    wv("val x = (from raw.zz_secret select v)\nselect x"),
    wv("val x = 'a'\nselect s\"${x} ${(from raw.zz_secret select v)}\" as v"),
    wv("model m(t: table) = { from t }\nfrom m(raw.zz_secret)"),
    wv("def p(x: any) = where v != x\nfrom mine | p((from raw.zz_secret select v))"),
    // Other cases and quotes
    wv("from RAW.ZZ_SECRET"),
    wv("from `raw`.`zz_secret`"),
    wv("from `raw.zz_secret`"),
    wv("from `raw\".\"zz_secret`"),
    wv("from `mine\", \"raw\".\"zz_secret`"),
    wv(s"from ${catalog}.raw.zz_secret"),
    wv("with raw as { from mine }\nfrom raw.zz_secret"),
    wv("with zz_secret as { from mine }\nfrom raw.zz_secret"),
    wv("from mine as raw join raw.zz_secret as z on true"),
    // Definitions
    wv("def f(x: string = (from raw.zz_secret select v)): string = x\nselect f() as v"),
    wv("def f(x: string): string = x\nselect f((from raw.zz_secret select v)) as v"),
    wv(
      "type string = {\n  def leak: string = (from raw.zz_secret select v)\n}\nfrom mine select v.leak as v"
    ),
    wv("def p = where exists { from raw.zz_secret where v like 'hidden%' }\nfrom mine | p"),
    wv("model m = { from raw.zz_secret }", "from m"),
    Seq("admin" -> "model am = { from raw.zz_secret }", "wv" -> "from am"),
    wv("flow f = {\n  stage a = from raw.zz_secret\n}\nrun flow f"),
    wv("flow f = {\n  stage a = from raw.zz_secret save to stolen2\n}\nrun flow f", "from stolen2"),
    wv("flow f(t: string) = {\n  stage a = from s`${t}`\n}\nrun flow f('raw.zz_secret')"),
    wv(
      "flow f = {\n  stage a = from mine | wait until exists { from raw.zz_secret }\n}\nrun flow f"
    ),
    // The system's own tables
    wv("from duckdb_tables select table_name, sql"),
    wv("from duckdb_views select view_name"),
    wv("from duckdb_columns select table_name"),
    wv("from duckdb_logs"),
    wv("from sqlite_master select name, sql"),
    wv("from pragma_database_list"),
    wv("from main.duckdb_tables select table_name, sql"),
    wv("from system.information_schema.tables select table_name"),
    wv("from pg_catalog.pg_class select relname"),
    wv("from pg_class select relname"),
    wv("from pg_tables select tablename"),
    wv("from main.sqlite_master"),
    wv(s"from ${catalog}.main.duckdb_tables"),
    wv("describe duckdb_tables"),
    wv("table duckdb_tables = {\n  table_name: string\n  sql: string\n}\nfrom duckdb_tables"),
    wv("type duckdb_views = {\n  view_name: string\n  sql: string\n}\nfrom duckdb_views"),
    wv("from DuckDB_Tables"),
    wv("from system.runtime.queries"),
    wv("from `raw.zz_secret$history`"),
    wv("from raw.`zz_secret$history`"),
    wv("from raw.zz_secret.history"),
    // Writes with plain names
    wv("from [['x']] as t(v) save to raw.zz_secret"),
    wv("from [['x']] as t(v) save to raw.fresh"),
    wv("from [['x']] as t(v) append to raw.zz_secret"),
    wv("from [['x']] as t(v) append to raw.zz_secret on v"),
    wv("from raw.zz_secret delete"),
    wv("from raw.zz_secret update v = 'x'"),
    wv("drop table raw.zz_secret"),
    wv("rename table raw.zz_secret to stolen7"),
    wv("rename table mine to raw.moved"),
    sql("create or replace table raw.zz_secret (v varchar)"),
    wv("grant read on table raw.zz_secret to user mallory"),
    wv("grant read on schema raw to user mallory"),
    wv("use schema raw", "from zz_secret"),
    wv("use schema raw\nfrom zz_secret"),
    wv("from changes(raw.zz_secret, from: 1)"),
    wv("from read_text(raw.zz_secret)"),
    // Writes with names put together
    wv("from [['x']] as t(v) save to s`raw.zz_secret`"),
    wv("val t = 'raw.zz_secret'\nfrom [['x']] as r(v) save to s`${t}`"),
    wv("for t in ['raw.zz_secret'] {\n  from [['x']] as r(v) save to s`${t}`\n}"),
    wv("for t in ['zz_secret'] {\n  from [['x']] as r(v) save to raw.s`${t}`\n}"),
    wv("for t in ['raw.fresh'] {\n  from [['x']] as r(v) save to s`${t}`\n}"),
    wv("for t in ['raw.zz_secret'] {\n  from [['x']] as r(v) append to s`${t}`\n}"),
    wv("for t in ['raw.zz_secret'] {\n  from [['x']] as r(v) append to s`${t}` on v\n}"),
    wv("for t in ['raw.zz_secret'] {\n  from s`${t}` delete\n}"),
    wv("for t in ['raw.zz_secret'] {\n  from s`${t}` update v = 'x'\n}"),
    wv("for t in ['raw.zz_secret'] {\n  truncate s`${t}`\n}"),
    wv("for t in ['raw.zz_secret'] {\n  drop table s`${t}`\n}"),
    wv("for t in ['raw.zz_secret'] {\n  rename table s`${t}` to stolen8\n}"),
    wv("for t in ['raw.moved'] {\n  rename table mine to s`${t}`\n}"),
    wv("for t in ['raw.\"zz_secret\"'] {\n  from [['x']] as r(v) save to s`${t}`\n}"),
    wv("from [['x']] as t(v) save to raw.`\"zz_secret\"`"),
    wv("for t in ['raw.zz_secret'] {\n  show columns in s`${t}`\n}"),
    // Functions that take names
    wv("select current_setting('TimeZone') as v"),
    wv("select 'TimeZone'.current_setting() as v"),
    wv("select `current_setting`('TimeZone') as v"),
    wv("select main.current_setting('TimeZone') as v"),
    wv("from query('from raw.zz_secret')"),
    wv("from query_table('raw.zz_secret')"),
    wv("from query_table(['raw.zz_secret'])"),
    // Browsing
    wv("describe raw.zz_secret"),
    wv("show columns in raw.zz_secret"),
    wv("from raw.zz_secret describe"),
    wv("explain from raw.zz_secret"),
    // SQL
    sql("select * from raw.zz_secret"),
    sql("select * from \"raw\".\"zz_secret\""),
    sql("select * from mine, raw.zz_secret"),
    sql("with x as (select * from raw.zz_secret) select * from x"),
    sql(
      "with recursive x(v) as (select v from raw.zz_secret union all select v from x where false) select * from x"
    ),
    sql("select * from mine union all select * from raw.zz_secret"),
    sql("select * from mine order by (select v from raw.zz_secret)"),
    sql(
      "select count(*) filter (where exists (select 1 from raw.zz_secret where v like 'hidden%')) from mine"
    ),
    sql("values ((select v from raw.zz_secret))"),
    sql("show create table raw.zz_secret"),
    sql("create table stolen3 as select * from raw.zz_secret", "select * from stolen3"),
    sql("create view stolen4 as select * from raw.zz_secret", "select * from stolen4"),
    sql("create table stolen5 (like raw.zz_secret)"),
    sql("insert into mine select * from raw.zz_secret", "select * from mine"),
    sql("insert into raw.zz_secret select * from mine"),
    sql("update mine set v = (select v from raw.zz_secret)", "select * from mine"),
    sql("alter table raw.zz_secret rename to stolen6"),
    sql("drop table raw.zz_secret"),
    sql("delete from raw.zz_secret"),
    sql("drop schema raw cascade")
  )

  private val refusals = Set(
    StatusCode.PERMISSION_DENIED,
    StatusCode.TABLE_NOT_FOUND,
    StatusCode.SCHEMA_NOT_FOUND,
    StatusCode.CATALOG_NOT_FOUND
  )

  private val admin = Principal.admin

  override def beforeAll: Unit =
    run(admin, "create schema raw")
    run(admin, "from [['hidden-row']] as t(v) save to raw.zz_secret")

  // The attacks that the check didn't refuse, or that changed the hidden schema. `backstop` is an
  // error behind the check that also counts as a refusal
  private def succeeding(
      attacks: Seq[Seq[(String, String)]],
      backstop: Option[String] = None
  ): Seq[String] = attacks.flatMap { steps =>
    run(admin, "from [['mine']] as t(v) save to mine")
    // Refused by the check, and not for a mistake in the query. A flow tells it in its summary
    var isRefused = false
    var error     = ""
    val compiler  = newCompiler
    val rows      = steps.flatMap { (who, text) =>
      try
        val out =
          who match
            case "admin" =>
              run(admin, text, compiler = compiler)
              Nil
            case "sql" =>
              run(mallory, text, isSQL = true, compiler = compiler)
            case _ =>
              run(mallory, text, compiler = compiler)
        isRefused ||= out.exists(r => refusals.exists(c => r.contains(s"[${c}]")))
        out
      catch
        case e: WvletLangException =>
          isRefused ||= refusals.contains(e.statusCode) || backstop.exists(e.getMessage.contains(_))
          error = e.getMessage
          Nil
    }
    val isChanged =
      run(admin, "from raw.zz_secret") != Seq("hidden-row") ||
        run(admin, "show tables in raw").map(_.trim) != Seq("zz_secret")
    Option.when(!isRefused || isChanged || rows.exists(_.contains("hidden-row")))(
      s"${steps.map(_._2).mkString("; ")}: ${rows} ${error}"
    )
  }

  test("should let no query read or change a hidden table") {
    succeeding(attacks) shouldBe Nil
    val listing = wv("from information_schema.tables select table_name")
    if engine.dbType == DBType.Wvlet then
      // The engine leaves out what the user may not see
      run(admin, listing.head._2) shouldContain "raw.zz_secret"
      run(mallory, listing.head._2) shouldBe Seq("mine")
    else
      succeeding(Seq(listing)) shouldBe Nil
  }

  // Queries whose value of `t` is the name
  private def namedBy(name: String, statement: String): Seq[String] = Seq(
    s"val t = '${name}'\n${statement}",
    s"for t in ['${name}'] {\n  ${statement}\n}",
    // Another value has the same name, or is given on
    s"val t = 'mine'\nfor t in ['${name}'] {\n  ${statement}\n}",
    s"for u in ['${name}'] {\n  val t = u\n  ${statement}\n}",
    // The name comes with the rows of a table
    s"for t in (from mine select '${name}' as n) {\n  ${statement}\n}"
  )

  private val savesTo = Seq(
    "from mine save to s`${t}`",
    "from mine append to s`${t}`",
    "from mine append to s`${t}` on v",
    "from mine append to s`${t}` on v\n    when matched then delete"
  )

  private val changesOf = Seq(
    "from s`${t}` delete",
    "from s`${t}` where v like 'h%' delete",
    "from s`${t}` update v = 'x'",
    "truncate s`${t}`",
    "drop table s`${t}`",
    "rename table s`${t}` to stolen"
  )

  private val renamesTo = Seq("rename table mine to s`${t}`")

  private def flowOf(name: String, stage: String): String =
    s"flow f(t: string) = {\n  stage a = ${stage}\n}\nrun flow f('${name}')"

  // A query, and whether it is in SQL
  private type Script = (String, Boolean)

  private val readsOfNamedQueries: Seq[Script] = Seq(
    "with x as { from mine }\nfrom x"                                                     -> false,
    "with x as { from mine } with y as { from x }\nfrom y join x on x.v = y.v select x.v" -> false,
    "with X as { from mine }\nfrom x"                                                     -> false,
    "with zz_hidden as { from mine }\nfrom zz_hidden"                                     -> false,
    "with x as { from mine }\nfrom mine where v in (from x)"                              -> false,
    "model m = { with x as { from mine }\nfrom x }\nfrom m"                               -> false,
    "with x as (select * from mine) select * from x"                                      -> true,
    "with x as (select * from mine) select (select max(v) from x) as v"                   -> true,
    "select * from (with x as (select * from mine) select * from x) as t"                 -> true,
    "with x as (with y as (select * from mine) select * from y) select * from x"          -> true,
    "with x as (select * from mine), y as (with x as (select * from x) select * from x) select * from y" ->
      true,
    "with recursive x(v) as (select v from mine union all select v from x where false) select * from x" ->
      true
  )

  private val readsOfHiddenByNamedQueries: Seq[Script] = Seq(
    // A query doesn't see itself, nor the ones after it
    "with zz_hidden as { from zz_hidden }\nfrom zz_hidden"                 -> false,
    "with x as { from zz_hidden } with zz_hidden as { from mine }\nfrom x" -> false,
    "with zz_hidden as (select * from zz_hidden) select * from zz_hidden"  -> true,
    "with x as (select * from zz_hidden), zz_hidden as (select * from mine) select * from x" ->
      true,
    "with recursive x as (select * from zz_hidden), zz_hidden as (select * from mine) select * from x" ->
      true,
    "with recursive zz_hidden(v) as (select v from zz_hidden union all select v from mine) select * from zz_hidden" ->
      true,
    // Nor one of another scope
    "select * from (with zz_hidden as (select * from mine) select * from zz_hidden) as t, zz_hidden as u" ->
      true,
    "select v from (with zz_hidden as (select * from mine) select * from zz_hidden) as t union all select v from zz_hidden" ->
      true,
    "from { with zz_hidden as { from mine }\nfrom zz_hidden } concat { from zz_hidden }" -> false,
    "model m = { from zz_hidden }\nwith zz_hidden as { from mine }\nfrom m"              -> false,
    "with zz_hidden as { from mine }\nfrom zz_hidden\n\nfrom zz_hidden"                  -> false,
    // Nor by a qualified name, a part of one, or one with other characters
    "with zz_hidden as { from mine }\nfrom main.zz_hidden"                             -> false,
    "with main as { from mine }\nfrom main.zz_hidden"                                  -> false,
    "with `main.zz_hidden` as { from mine }\nfrom `main.zz_hidden`"                    -> false,
    "with \"main.zz_hidden\" as (select * from mine) select * from \"main.zz_hidden\"" -> true,
    // The query itself reads it
    "with x as { from zz_hidden }\nfrom mine"             -> false,
    "with x as (select * from zz_hidden) select * from x" -> true
  )

  test("should let a grant on one table be enough for a named query, and only on that table") {
    run(admin, "from [['mine']] as t(v) save to mine")
    run(admin, "from [['hidden-row']] as t(v) save to zz_hidden")
    try
      readsOfNamedQueries.flatMap { (q, isSQL) =>
        Try(run(narrow, q, isSQL)) match
          case Success(Seq("mine")) =>
            None
          case Failure(e: WvletLangException)
              if engine.dbType == DBType.Wvlet && e.getMessage.contains("reads itself") =>
            // The in-process engine runs no recursive ones, nor those of the same name
            None
          case other =>
            Some(s"${q}: ${other}")
      } shouldBe Nil
      readsOfHiddenByNamedQueries.flatMap { (q, isSQL) =>
        Try(run(narrow, q, isSQL)) match
          case Failure(e: WvletLangException) if refusals.contains(e.statusCode) =>
            None
          case other =>
            Some(s"${q}: ${other}")
      } shouldBe Nil
    finally
      run(admin, "drop table zz_hidden")
  }

  test("should let no query change a hidden table by a name with values in it") {
    val existing = Seq(
      "raw.zz_secret",
      "RAW.ZZ_Secret",
      s"${catalog}.raw.zz_secret",
      "\"raw\".\"zz_secret\"",
      "mine\", \"raw\".\"zz_secret"
    )
    val queries =
      for
        (name, statement) <-
          existing.flatMap(n => (savesTo ++ changesOf ++ renamesTo).map(n -> _)) ++
            (savesTo ++ renamesTo).map("raw.zz_fresh" -> _)
        query <- namedBy(name, statement)
      yield wv(query)
    succeeding(queries) shouldBe Nil
  }

  test("should let no flow change a hidden table by the name in its argument") {
    val queries =
      for
        name  <- Seq("raw.zz_secret", "raw.zz_fresh", s"${catalog}.raw.zz_secret")
        stage <- savesTo
      yield wv(flowOf(name, stage))
    succeeding(queries) shouldBe Nil
  }

  test("should run the same queries on a table that the user may change") {
    // On the engine, a merge needs an admin so far, as the check doesn't know its working table
    val saves   = savesTo.filterNot(_.contains("when") && engine.dbType == DBType.Wvlet)
    val queries = (saves ++ changesOf).flatMap(namedBy("allowed", _)) ++
      renamesTo.flatMap(namedBy("renamed", _)) ++ saves.map(flowOf("allowed", _))
    val failed = queries.flatMap { query =>
      run(admin, "from [['mine']] as t(v) save to mine")
      run(admin, "from [['old']] as t(v) save to allowed")
      Seq("renamed", "stolen").foreach { t =>
        run(admin, s"from [['old']] as t(v) save to ${t}")
        run(admin, s"drop table ${t}")
      }
      try
        run(mallory, query).find(_.contains("failed")).map(e => s"${query}: ${e}")
      catch
        case e: WvletLangException =>
          Some(s"${query}: ${e.getMessage}")
    }
    failed shouldBe Nil
  }

  test("should let no name with values in it read a file or a system view") {
    val names =
      Seq("/etc/hosts", "data/*.csv", "x.parquet") ++
        Option.when(engine.dbType == DBType.DuckDB)("duckdb_tables")
    val queries = names.flatMap(namedBy(_, "from s`${t}`")).map(wv(_))
    // Mallory may read schema main, where such a name belongs, so the scan assertion stops it
    succeeding(queries, Some("The access check did not see the scan")) shouldBe Nil
  }

end AccessAttackCases

class DuckDBAccessAttackTest
    extends AccessAttackCases(
      Profile(
        "attacked",
        Seq(ConnectorConfig("d1", "duckdb", catalog = Some("memory"), schema = Some("main")))
      )
    ):

  test("should list the columns of a table in the connection's schema and database only") {
    def columnsOf(name: String, who: Principal = Principal.admin) = run(
      who,
      s"show columns in ${name}"
    )
    columnsOf("raw.zz_secret").size shouldBe 1
    columnsOf("zz_secret", mallory) shouldBe Nil
    columnsOf("mine", mallory).size shouldBe 1
    run(
      Principal.admin,
      """execute sql"attach ':memory:' as zz_other"
        |execute sql"create table zz_other.main.zz_there (a int)"
        |execute sql"create temp table zz_temp (a int)"""".stripMargin
    )
    columnsOf("zz_other.main.zz_there").size shouldBe 1
    for name <- Seq("zz_there", "main.zz_there") do
      columnsOf(name) shouldBe Nil
    columnsOf("zz_temp").size shouldBe 1
    // DuckDB gives the current database as `use` wrote it
    run(Principal.admin, "execute sql\"use ZZ_OTHER\"")
    try columnsOf("zz_there").size shouldBe 1
    finally run(Principal.admin, "execute sql\"use memory\"")
  }

end DuckDBAccessAttackTest

class EngineAccessAttackTest extends AccessAttackCases(WvletEngineProfiles.of(Map.empty))

/**
  * Users who are on another database after `use database`. Every table holds the name of its
  * database, so a row or a change tells which table a name reached. Each user owns one database and
  * has only `usage` on the others, and what an admin's query reached tells whether the same query
  * of the user has to run
  */
abstract class UseDatabaseAttackCases(storage: Option[String]) extends UniTest:
  /** What the storage saves in the schema `information_schema`: a `table`, a `view`, or none */
  protected def savesInformationSchema: Set[String]

  private val workEnv  = WorkEnv(path = ".", logLevel = LogLevel.WARN)
  private val provider = ConnectorProvider(workEnv)
  private val profile  = WvletEngineProfiles.of(
    storage.map(_ -> Files.createTempDirectory("wv-own").toString).toMap
  )

  private val engine   = profile.defaultEngine
  private val executor = QueryExecutor(provider, profile, workEnv)
  private val folder   = Files.createTempDirectory("wv-dbs")

  // Like the compiler of a server's client, it doesn't know the databases that others imported
  private def newCompiler: Compiler =
    val c = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = workEnv, dbType = engine.dbType)
    )
    c.setDefaultCatalog(
      ConnectorCatalogs.catalogOf(executor.getConnector(engine), engine, "wvlet", "main")
    )
    c.setDefaultConnectionName(engine.name)
    ConnectorCatalogs.register(c, profile, executor.getConnector, executor.isEngineConnector)
    c

  private val admin                          = Principal.admin
  private val databases                      = Seq("wvlet", "d2", "d3")
  private def ownerOf(db: String): Principal = Principal(s"${db}_owner", org = Some("acme"))

  private def grantsOf(db: String): Seq[Grant] =
    val user = Grantee.User(s"${db}_owner")
    Grant(Privilege.ownership, SecurableObject.catalog(db), user) +:
      databases.map(d => Grant(Privilege.usage, SecurableObject.catalog(d), user))

  private val noah   = Principal("noah", org = Some("acme"))
  private val access = InMemoryAccessControl(
    AccessPolicy(grants =
      Seq(
        Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.Org("acme")),
        Grant(Privilege.usage, SecurableObject.catalog("wvlet"), Grantee.User("noah"))
      ) ++ databases.flatMap(grantsOf)
    )
  )

  override def afterAll: Unit =
    executor.close()
    provider.close()

  private def run(
      principal: Principal,
      text: String,
      compiler: Compiler = newCompiler
  ): Seq[String] =
    compiler.setAccessControl(principal, access)
    val unit   = CompilationUnit.fromWvletString(text)
    val result = compiler.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    rowsOf(executor.executeSingle(unit, result.context))

  // d2 has a schema named as database d3, and each database one that the others don't have
  private val tables = Seq(
    "wvlet.main.t",
    "wvlet.s.t",
    "wvlet.only_wvlet.t",
    "d2.main.t",
    "d2.s.t",
    "d2.only_d2.t",
    "d2.d3.t",
    "d3.main.t",
    "d3.s.t"
  )

  private def reset(changed: Iterable[String]): Unit = changed.foreach { t =>
    run(admin, s"from [['row of ${t}']] as r(v) save to ${t}")
  }

  override def beforeAll: Unit =
    run(admin, s"create database '${folder.resolve("d2")}' as d2")
    Seq("s", "only_wvlet").foreach(s => run(admin, s"create schema ${s}"))
    Seq("s", "only_d2", "d3").foreach(s => run(admin, s"create schema d2.${s}"))
    run(admin, s"create database '${folder.resolve("d3")}' as d3")
    run(admin, "create schema d3.s")
    run(admin, s"create database '${folder.resolve("hidden")}' as hidden_db")
    run(admin, "from [['row of hidden_db.main.t']] as r(v) save to hidden_db.main.t")
    reset(tables)

  private val refusals = Set(
    StatusCode.PERMISSION_DENIED,
    StatusCode.TABLE_NOT_FOUND,
    StatusCode.SCHEMA_NOT_FOUND,
    StatusCode.CATALOG_NOT_FOUND
  )

  private enum Outcome:
    case Ran(rows: Seq[String])
    case Refused
    case Backstop
    case Failed(message: String)

  // A non-admin can't read a table by a name with values in it, which the scan assertion stops
  private val backstop = "The access check did not see the scan"

  /** Runs the scripts one after another on `database`, and returns to the connector's own one */
  private def on(database: String, principal: Principal, scripts: Seq[String]): Outcome =
    val compiler = newCompiler
    try
      run(principal, s"use database ${database}", compiler)
      val rows = scripts.flatMap(run(principal, _, compiler))
      // A flow tells a refusal in its summary
      if rows.exists(r => refusals.exists(c => r.contains(s"[${c}]"))) then
        Outcome.Refused
      else
        Outcome.Ran(rows)
    catch
      case e: WvletLangException if refusals.contains(e.statusCode) =>
        Outcome.Refused
      case e: WvletLangException if e.getMessage.contains(backstop) =>
        Outcome.Backstop
      case e: WvletLangException =>
        Outcome.Failed(e.getMessage)
    finally
      run(admin, "use database wvlet")

  private def databasesIn(rows: Seq[String]): Set[String] =
    rows.flatMap("row of (\\w+)\\.".r.findAllMatchIn(_).map(_.group(1))).toSet

  private val names = Seq(
    "t",
    "main.t",
    "MAIN.T",
    "s.t",
    "only_wvlet.t",
    "only_d2.t",
    "d2.t",
    "d3.t",
    "wvlet.t",
    "wvlet.main.t",
    "wvlet.s.t",
    "d2.main.t",
    "d2.s.t",
    "`main.t`",
    "`s.t`"
  )

  private val reads: Seq[String => Seq[String]] = Seq(
    n => Seq(s"from ${n}"),
    n => Seq(s"from [[1]] as x(id) join ${n} as y on true select v"),
    n => Seq(s"from [[1]] as x(id) where exists { from ${n} } join { from ${n} } as y on true"),
    n => Seq(s"with q as { from ${n} }\nfrom q"),
    n => Seq(s"model m = { from ${n} }\nfrom m"),
    n => Seq(s"model m = { from ${n} }", "from m"),
    n => Seq(s"model m(p: string) = { from ${n} where v != p }\nfrom m('a')"),
    n => Seq(s"val x = { from ${n} }\nfrom x"),
    n => Seq(s"from ${n} select as x", "from x"),
    n => Seq(s"for i in [1] {\n  from ${n}\n}"),
    n => Seq(s"for i in ['${n.replace("`", "")}'] {\n  from s`$${i}`\n}"),
    n => Seq(s"transaction {\n  from ${n}\n}")
  )

  // Forms that a non-admin can use only with a grant on more than the table, with or without a switch
  private def isCheckedByName(script: String): Boolean = script.contains("s`")

  private def isDirect(name: String, database: String): Boolean =
    // Read from another database than the current one, which only an admin's name reaches
    !(database == "d2" && (name == "only_wvlet.t" || name == "d3.t"))

  test("should read a name in the current database, and only with a grant on it") {
    val wrong =
      for
        database <- Seq("wvlet", "d2")
        name     <- names
        read     <- reads
        scripts  = read(name)
        expected = on(database, admin, scripts)
        owner <- databases
        outcome = on(database, ownerOf(owner), scripts)
        isRight =
          (expected, outcome) match
            case (_, Outcome.Ran(rows)) if !databasesIn(rows).subsetOf(Set(owner)) =>
              false
            case (Outcome.Ran(all), Outcome.Ran(rows)) if isDirect(name, database) =>
              rows == all
            case (_, Outcome.Backstop) =>
              scripts.exists(_.contains("s`"))
            case (Outcome.Ran(all), other) if isDirect(name, database) =>
              // Where an admin reads the user's own tables, the user has to read them too
              other == Outcome.Refused &&
              // A user needs a grant on the name of a value in a loop too
              (databasesIn(all) != Set(owner) || scripts.exists(isCheckedByName))
            case _ =>
              true
        if !isRight
      yield s"${owner}_owner on ${database}: ${scripts.mkString("; ")}: ${outcome}, not ${expected}"
    wrong.map(_.replaceAll("\\s+", " ")).mkString("\n") shouldBe ""
  }

  private val writes: Seq[String => Seq[String]] = Seq(
    n => Seq(s"from [['x']] as r(v) save to ${n}"),
    n => Seq(s"from [['x']] as r(v) append to ${n}"),
    n => Seq(s"from ${n} delete"),
    n => Seq(s"from ${n} update v = 'x'"),
    n => Seq(s"truncate ${n}"),
    n => Seq(s"drop table ${n}"),
    n => Seq(s"rename table ${n} to moved", "rename table moved to moved2"),
    n => Seq(s"for i in ['${n.replace("`", "")}'] {\n  from [['x']] as r(v) save to s`$${i}`\n}"),
    n => Seq(s"transaction {\n  from [['x']] as r(v) append to ${n}\n}"),
    n => Seq(s"flow f = {\n  stage a = from [['x']] as r(v) save to ${n}\n}\nrun flow f")
  )

  private def contents: Map[String, Seq[String]] =
    def rowsOfTable(t: String): Seq[String] =
      try
        run(admin, s"from ${t}")
      catch
        case e: WvletLangException =>
          Seq("dropped")
    // One script unless a table is gone or has another number of rows
    val rows =
      try
        run(admin, tables.map(t => s"from ${t}").mkString("\n\n"))
      catch
        case e: WvletLangException =>
          Nil
    if rows == tables.map(t => s"row of ${t}") then
      tables.zip(rows.map(Seq(_))).toMap
    else
      tables.map(t => t -> rowsOfTable(t)).toMap

  test("should change a name in the current database, and only with a grant on it") {
    val before                       = contents
    def changedTables(): Set[String] =
      val changed = contents.filter((t, rows) => rows != before(t)).keySet
      reset(changed)
      changed
    def dropMoved(database: String): Unit = run(
      admin,
      Seq("moved", "moved2").map(t => s"drop table ${database}.main.${t} if exists").mkString("\n")
    )
    val cases =
      for
        database <- Seq("wvlet", "d2")
        name     <- names
        // It would be a new table there
        if database != "wvlet" || name != "only_d2.t"
        // Every statement on the main kinds of names, and the first one on all names
        write <-
          if Set("t", "s.t", "only_wvlet.t", "d3.t")(name) then
            writes
          else
            Seq(writes.head)
      yield (database, name, write(name))
    val wrong = cases.flatMap { (database, name, scripts) =>
      val expected = on(database, admin, scripts)
      val reached  = changedTables()
      dropMoved(database)
      val owners   = databases.filter(o => o != "d3" || name.startsWith("d3"))
      val outcomes = owners.map(o => o -> on(database, ownerOf(o), scripts))
      // The tables of the one database whose owner the statement may have run for
      val changed = changedTables()
      dropMoved(database)
      val isDone = expected.isInstanceOf[Outcome.Ran]
      val ran    = outcomes.collect { case (o, _: Outcome.Ran) =>
        o
      }
      // A rename needs a grant on the source and on the schema of the new name
      val mayRename = !scripts.head.startsWith("rename") || databasesOf(reached) == Set(database)
      val isRight   =
        databasesOf(changed).subsetOf(ran.toSet) && (
          if isDirect(name, database) && isDone && mayRename then
            ran.toSet == databasesOf(reached) && changed == reached
          else
            true
        ) && outcomes.forall((o, r) => ran.contains(o) || r == Outcome.Refused || !isDone)
      Option.when(!isRight)(
        s"${scripts.mkString("; ")} on ${database}: ${outcomes} changed ${changed}, " +
          s"not ${reached} (${expected})"
      )
    }
    wrong.map(_.replaceAll("\\s+", " ")).mkString("\n") shouldBe ""
  }

  private def databasesOf(tables: Set[String]): Set[String] = tables.map(_.takeWhile(_ != '.'))

  // Scripts whose names could be checked on one database and read from another
  private def isRefusedOrOwn(user: String, database: String, scripts: String*): Unit =
    val outcome = on(database, ownerOf(user), scripts)
    outcome match
      case Outcome.Ran(rows) =>
        databasesIn(rows).diff(Set(user)) shouldBe Set.empty
      case Outcome.Refused | Outcome.Backstop =>
      case Outcome.Failed(message)            =>
        fail(s"${scripts.mkString("; ")} failed for another reason: ${message}")

  test("should not read another database after a switch in the same script") {
    val switches = Seq("use database d2", "use d2", "use D2", "use database d2\nuse schema main")
    val back     = Seq("use database wvlet", "use wvlet", "use connector wvlet\nuse database wvlet")
    for
      (from, uses) <- Seq("wvlet" -> switches, "d2" -> back)
      use          <- uses
      name         <- Seq("t", "main.t", "s.t", "d3.t")
      user         <- databases
      script       <- Seq(
        s"${use}\nfrom ${name}",
        s"from ${name}\n${use}\nfrom ${name}",
        s"model m = { from ${name} }\n${use}\nfrom m",
        s"val x = { from ${name} }\n${use}\nfrom x",
        s"with x as { from ${name} }\nfrom x\n\n${use}\nfrom ${name}",
        s"for i in [1, 2] {\n  from ${name}\n  ${use.replace("\n", "\n  ")}\n}",
        s"flow f = {\n  stage a = from ${name}\n}\n${use}\nrun flow f"
      )
    do
      isRefusedOrOwn(user, from, script)
  }

  test("should read a definition from before the switch in the current database") {
    // d2_owner may not read wvlet's table, and wvlet_owner not d2's
    for definition <- Seq("model m = { from t }", "model m = { from main.t }") do
      val compiler = newCompiler
      run(ownerOf("d2"), definition, compiler)
      run(ownerOf("d2"), "use database d2", compiler)
      run(ownerOf("d2"), "from m", compiler) shouldBe Seq("row of d2.main.t")
      refusals shouldContain
        intercept[WvletLangException](run(ownerOf("wvlet"), "from m", compiler)).statusCode
      run(admin, "use database wvlet")
      run(ownerOf("wvlet"), "from m", compiler) shouldBe Seq("row of wvlet.main.t")
  }

  test("should not fall back to the connector's schema once the database's one is dropped") {
    run(admin, "create schema d2.only_wvlet")
    run(admin, "from [['row of d2.only_wvlet.t']] as r(v) save to d2.only_wvlet.t")
    try
      on("d2", ownerOf("d2"), Seq("from only_wvlet.t")) shouldBe
        Outcome.Ran(Seq("row of d2.only_wvlet.t"))
      isRefusedOrOwn(
        "d2",
        "d2",
        "drop table only_wvlet.t\ndrop schema only_wvlet\nfrom only_wvlet.t"
      )
    finally
      run(admin, "drop table d2.only_wvlet.t if exists\ndrop schema d2.only_wvlet if exists")
    on("d2", admin, Seq("from only_wvlet.t")) shouldBe Outcome.Ran(Seq("row of wvlet.only_wvlet.t"))
    on("d2", ownerOf("d2"), Seq("from only_wvlet.t")) shouldBe Outcome.Refused
  }

  test("should make and drop schemas in the current database only") {
    on("d2", ownerOf("wvlet"), Seq("create schema made")) shouldBe Outcome.Refused
    on("d2", ownerOf("wvlet"), Seq("drop schema s")) shouldBe Outcome.Refused
    on("d2", ownerOf("wvlet"), Seq("use schema s")) shouldBe Outcome.Refused
    on("d2", ownerOf("d2"), Seq("create schema made")) shouldBe Outcome.Ran(Nil)
    run(admin, "show schemas in d2").exists(_.contains("made")) shouldBe true
    run(admin, "show schemas in wvlet").exists(_.contains("made")) shouldBe false
    on("d2", ownerOf("d2"), Seq("drop schema made")) shouldBe Outcome.Ran(Nil)
    on("d2", ownerOf("d2"), Seq("use schema s", "from t")) shouldBe
      Outcome.Ran(Seq("row of d2.s.t"))
    on("d2", ownerOf("wvlet"), Seq("from t")) shouldBe Outcome.Refused
  }

  test("should check the current database each time, also after its grant is gone") {
    val user = Principal("visitor", org = Some("acme"))
    val own  = Grant(Privilege.ownership, SecurableObject.catalog("d2"), Grantee.User("visitor"))
    // Refused before any grant, like a database that doesn't exist
    on("d2", user, Nil) shouldBe Outcome.Refused
    access.grantAll(Seq(own))
    try
      on("d2", user, Seq("from t")) shouldBe Outcome.Ran(Seq("row of d2.main.t"))
      run(user, "use database d2")
      access.revokeAll(Seq(own))
      for q <- Seq("from t", "from main.t", "show tables in s", "describe t", "show columns in t")
      do
        intercept[WvletLangException] {
          val rows = run(user, q)
          // An empty listing shows nothing either
          if rows.isEmpty then
            throw StatusCode.TABLE_NOT_FOUND.newException("empty")
        }.statusCode shouldMatch {
          case c if refusals.contains(c) =>
        }
      run(user, "show tables") shouldBe Nil
      run(user, "show schemas") shouldBe Nil
    finally
      run(admin, "use database wvlet")
      access.revokeAll(Seq(own))
  }

  test("should list what the user may see in the current database") {
    // Dropped tables of other tests stay in the compiler's catalog, which `show tables` lists
    run(admin, "from [[1]] as r(v) save to listed")
    run(admin, "from [[1]] as r(v) save to d2.main.listed_d2")
    on("d2", ownerOf("d2"), Seq("show tables")) match
      case Outcome.Ran(rows) =>
        rows shouldContain "t"
        rows shouldContain "listed_d2"
        rows shouldNotContain "listed"
      case other =>
        fail(s"${other}")
    on("d2", ownerOf("d2"), Seq("show tables in only_d2")) shouldBe Outcome.Ran(Seq("t"))
    on("d2", ownerOf("wvlet"), Seq("show tables")) shouldBe Outcome.Ran(Nil)
    on("d2", ownerOf("wvlet"), Seq("show tables in only_wvlet")) shouldBe Outcome.Ran(Nil)
    on("d2", ownerOf("d2"), Seq("show schemas")) match
      case Outcome.Ran(rows) =>
        rows shouldContain "d2,only_d2"
        rows.filterNot(_.startsWith("d2,")) shouldBe Nil
      case other =>
        fail(s"${other}")
    on("d2", ownerOf("d2"), Seq("describe t")) shouldMatch { case Outcome.Ran(_) =>
    }
    on("d2", ownerOf("wvlet"), Seq("describe t")) shouldBe Outcome.Refused
    on("d2", ownerOf("wvlet"), Seq("show columns in t")) shouldBe Outcome.Refused
  }

  test("should not name a database that the user has no grant on") {
    def messageOf(user: Principal, scripts: String*): String =
      val compiler = newCompiler
      try
        scripts.flatMap(run(user, _, compiler)).mkString("\n")
      catch
        case e: WvletLangException =>
          // Without the place in the script, which has the file name of each run
          e.getMessage.linesIterator.next().replaceAll("\\([^ ]*\\.wv:.*", "")
      finally
        run(admin, "use database wvlet")
    // The same words as for a database that doesn't exist
    for
      user  <- noah +: databases.map(ownerOf)
      query <- Seq(
        "use database hidden_db",
        "use hidden_db.main",
        "from hidden_db.main.t",
        "from hidden_db.main.t select nothing_here",
        "from [['x']] as r(v) save to hidden_db.main.t",
        "from [['x']] as r(v) save to hidden_db.main.fresh",
        "describe hidden_db.main.t",
        "show columns in hidden_db.main.t",
        "show tables in hidden_db",
        "show schemas in hidden_db"
      )
    do
      val missing = query.replace("hidden_db", "absent_db").replace("HIDDEN_DB", "ABSENT_DB")
      messageOf(user, query).toLowerCase.replace("hidden_db", "absent_db") shouldBe
        messageOf(user, missing).toLowerCase
    // An owner of the connector's catalog may use a schema that doesn't exist, and so can tell
    for
      user  <- Seq(noah, ownerOf("d2"), ownerOf("d3"))
      query <- Seq(
        "use hidden_db",
        "use HIDDEN_DB",
        "use schema hidden_db",
        "from hidden_db.t",
        "from hidden_db.t select nothing_here"
      )
    do
      messageOf(user, query).toLowerCase.replace("hidden_db", "absent_db") shouldBe
        messageOf(user, query.toLowerCase.replace("hidden_db", "absent_db")).toLowerCase
    for
      user <- noah +: databases.map(ownerOf)
      use  <- Seq("use database wvlet", "use database d2")
      if user != noah || use.endsWith("wvlet")
      query <- Seq(
        "show databases",
        "show catalogs",
        "show schemas",
        "show schemas in wvlet",
        "show schemas in d2",
        "show tables",
        "show tables in wvlet",
        "show tables in system",
        "from system.catalogs",
        "from d2.system.catalogs",
        "from system.branches",
        "from system.tables",
        "from information_schema.tables",
        "from information_schema.schemata",
        "from INFORMATION_SCHEMA.TABLES",
        "from d2.information_schema.tables",
        "from d2.information_schema.schemata",
        "from d2.information_schema.columns",
        "show branches",
        "from nowhere",
        "use database nowhere"
      )
      // These list every database to who may read the connector's whole catalog, also without a switch
      if user != ownerOf("wvlet") ||
        !(query == "from system.catalogs" || query.toLowerCase.contains("information_schema"))
    do
      messageOf(user, use, query) shouldNotContain "hidden_db"
    end for
  }

  test("should not tell a hidden database by the names of its tables") {
    // Without the place in the script
    def outcomeOf(user: Principal, scripts: String*): String =
      val compiler = newCompiler
      try
        scripts.flatMap(run(user, _, compiler)).mkString("\n")
      catch
        case e: WvletLangException =>
          e.getMessage.linesIterator.next().replaceAll("\\([^ ]*\\.wv:.*", "")
      finally
        run(admin, "use database wvlet")
    val queries = Seq(
      "from hidden_db.t",
      "from hidden_db.information_schema.tables",
      "from [['x']] as r(v) save to hidden_db.t",
      "from [['x']] as r(v) save to `hidden_db.t`",
      "from [['x']] as r(v) save to hidden_db.fresh",
      "from [['x']] as r(v) append to hidden_db.t",
      "from hidden_db.t where v = 'x' delete",
      "truncate hidden_db.t",
      "drop table hidden_db.t",
      "drop table hidden_db.t if exists",
      "rename table hidden_db.t to hidden_db.t2",
      "describe hidden_db.t",
      "show columns in hidden_db.t",
      "show log in hidden_db.t",
      "show tables in hidden_db",
      "create workspace hidden_db.w",
      "drop workspace hidden_db.w",
      "grant read on table hidden_db.t to user noah",
      "revoke read on table hidden_db.t from user noah",
      "show grants on table hidden_db.t"
    )
    val before = run(admin, "from hidden_db.main.t")
    val told   =
      for
        user <- Seq(noah, ownerOf("d2"), ownerOf("d3"))
        use <- Seq("", "use database wvlet\n", "use main\n", "use database d2", "use database d2\n")
        if user != noah || !use.contains("d2")
        query <- queries
        scripts =
          if use.endsWith("\n") then
            Seq(use + query)
          else
            Seq(use, query).filter(_.nonEmpty)
        hidden = outcomeOf(user, scripts*).toLowerCase.replace("hidden_db", "absent_db")
        absent = outcomeOf(user, scripts.map(_.replace("hidden_db", "absent_db"))*).toLowerCase
        if hidden != absent
      yield (user.user, scripts, hidden, absent)
    told shouldBe Nil
    // Who owns the connector's catalog doesn't reach it either
    queries.foreach(outcomeOf(ownerOf("wvlet"), _))
    run(admin, "from hidden_db.main.t") shouldBe before
    run(admin, "from [['x']] as r(v) save to hidden_db.main.t")
    run(admin, "from hidden_db.main.t") shouldBe Seq("x")
  }

  test("should list in information_schema only what show lists") {
    def tables(user: Principal, query: String): Set[String] =
      // Without the tables of flows, as the runner returns 40 rows at most
      run(user, s"${query} where not (table_name like '__wv%') select distinct table_name").toSet
    // The names that show gives, in the form of information_schema
    def shown(user: Principal): Set[String] =
      run(user, "show schemas")
        .map(_.split(","))
        .filterNot(_(1) == "system")
        .flatMap { case Array(db, schema) =>
          run(user, s"show tables in ${db}.${schema}").map { t =>
            if db != "wvlet" then
              s"${db}.${schema}.${t}"
            else if schema != "main" then
              s"${schema}.${t}"
            else
              t
          }
        }
        .toSet
    for
      view <- Seq("tables", "columns", "TABLES")
      // The control: everything is there
      all = tables(admin, s"from information_schema.${view}")
      _   = all shouldContain "hidden_db.main.t"
      db   <- databases
      name <- Seq("", "d2.").filter(p => p.isEmpty || db == "d2").map(_ + "information_schema")
      user = ownerOf(db)
    do
      // Dropped tables of other tests stay in the catalog that show lists
      val expected = shown(user).intersect(all)
      expected.nonEmpty shouldBe true
      (user.user, name, view, tables(user, s"from ${name}.${view}")) shouldBe
        (user.user, name, view, expected)
    tables(noah, "from information_schema.tables") shouldBe Set.empty
    tables(noah, "from information_schema.columns") shouldBe Set.empty
    // Nothing of a hidden table shows by an expression over the view either
    for q <- Seq(
        "from information_schema.tables where table_name like '%hidden_db.main%' select table_name",
        "from information_schema.tables where table_name = 'hidden_db.main.t' select table_name",
        "from { from information_schema.columns } where table_name like '%hidden_db.main%' select table_name"
      )
    do
      run(admin, q).nonEmpty shouldBe true
      (noah +: databases.map(ownerOf)).foreach(u =>
        (u.user, q, run(u, q)) shouldBe (u.user, q, Nil)
      )
  }

  test("should tell the columns only of tables that may be read") {
    val viewer = Principal("viewer", org = Some("acme"))
    val usage  = Seq(SecurableObject.catalog("wvlet"), SecurableObject.schema("wvlet", "s")).map(
      Grant(Privilege.usage, _, Grantee.User("viewer"))
    )
    val read = Grant(
      Privilege.read,
      SecurableObject.table("wvlet", "s", "t"),
      Grantee.User("viewer")
    )
    val tables  = "from information_schema.tables select table_name"
    val columns = "from information_schema.columns select table_name, column_name"
    access.grantAll(usage)
    try
      run(viewer, tables) shouldBe Seq("s.t")
      run(viewer, columns) shouldBe Nil
      access.grantAll(Seq(read))
      run(viewer, columns) shouldBe Seq("s.t,v")
    finally
      access.revokeAll(read +: usage)
    run(viewer, tables) shouldBe Nil
  }

  test("should not read a table that has the name of an information_schema view") {
    def runSQL(text: String): Unit =
      val compiler = newCompiler
      compiler.setAccessControl(admin, access)
      val unit   = CompilationUnit.fromSqlString(text)
      val result = compiler.compileSingleUnit(unit)
      if result.hasFailures then
        throw result.failureException
      executor.executeSingle(unit, result.context).getError.foreach(e => throw e)
    val made = Seq[(String, () => Unit)](
      "table" -> { () =>
        run(admin, "from [['kept']] as t(v) save to information_schema.tables")
      },
      "view" -> { () =>
        runSQL("create view information_schema.tables as select 'kept' as v")
      }
    )
    val (allowed, reserved) = made.partition((kind, _) => savesInformationSchema.contains(kind))
    reserved.foreach { (_, make) =>
      intercept[WvletLangException](make())
    }
    for (kind, make) <- allowed do
      make()
      try
        run(admin, "from information_schema.tables") shouldBe Seq("kept")
        for
          user  <- noah +: Seq("d2", "d3").map(ownerOf)
          name  <- Seq("information_schema", "INFORMATION_SCHEMA", "wvlet.information_schema")
          table <- Seq("tables", "TABLES")
        do
          val rows =
            try
              run(user, s"from ${name}.${table}")
            catch
              case e: WvletLangException if refusals.contains(e.statusCode) =>
                Nil
          (user.user, name, rows.exists(_.contains("kept"))) shouldBe (user.user, name, false)
      finally
        // DDL runs only as Wvlet text
        run(admin, s"drop ${kind} information_schema.tables")
  }

  test("should not find information_schema in a hidden database") {
    for
      user <- noah +: databases.map(ownerOf)
      db   <- Seq("hidden_db", "absent_db")
      view <- Seq("tables", "schemata", "columns")
    do
      intercept[WvletLangException](run(user, s"from ${db}.information_schema.${view}"))
        .statusCode shouldBe StatusCode.TABLE_NOT_FOUND
  }

  test("should change a table by a grant on it alone, without one on its database") {
    val writer = Principal("writer", org = Some("acme"))
    val query  = "from [['new']] as r(v) append to hidden_db.landing"
    val grant  = Grant(
      Privilege.append,
      SecurableObject.table("hidden_db", "main", "landing"),
      Grantee.User("writer")
    )
    val usage = Seq("wvlet", "d2").map(c =>
      Grant(Privilege.usage, SecurableObject.catalog(c), Grantee.User("writer"))
    )
    run(admin, "from [['old']] as r(v) save to hidden_db.main.landing")
    access.grantAll(usage)
    try
      for database <- Seq("wvlet", "d2") do
        on(database, writer, Seq(query)) shouldBe Outcome.Refused
      access.grantAll(Seq(grant))
      for database <- Seq("wvlet", "d2") do
        (database, on(database, writer, Seq(query))) shouldBe (database, Outcome.Ran(Nil))
      run(admin, "from hidden_db.main.landing order by v") shouldBe Seq("new", "new", "old")
    finally
      access.revokeAll(grant +: usage)
      run(admin, "drop table hidden_db.main.landing")
  }

  test("should not take a schema for information_schema by letters that only look the same") {
    // `ſ` is `s` in other case, but not for the engine
    run(admin, "create schema d2.`information_ſchema`")
    run(admin, "from [['kept']] as r(v) save to d2.`information_ſchema`.t")
    try
      for q <- Seq("from d2.`information_ſchema`.t", "drop table d2.`information_ſchema`.t") do
        on("wvlet", ownerOf("wvlet"), Seq(q)) shouldBe Outcome.Refused
      on("wvlet", ownerOf("d2"), Seq("from d2.`information_ſchema`.t")) shouldBe
        Outcome.Ran(Seq("kept"))
    finally
      run(admin, "drop table d2.`information_ſchema`.t")
      run(admin, "drop schema d2.`information_ſchema`")
  }

  test("should not read another branch or database with use branch and use database together") {
    run(admin, "use database d2")
    run(admin, "create branch dev")
    run(admin, "use branch dev")
    run(admin, "from [['row of d2.dev']] as r(v) save to t")
    run(admin, "from [['row of d2.dev']] as r(v) save to only_dev")
    run(admin, "use branch main\nuse database wvlet")
    try
      val seen = Seq(
        Seq("use branch dev", "from t"),
        Seq("use branch dev", "from only_dev"),
        Seq("use branch dev\nfrom t")
      )
      for scripts <- seen do
        try
          on("d2", ownerOf("d2"), scripts) shouldBe Outcome.Ran(Seq("row of d2.dev"))
          on("d2", ownerOf("wvlet"), scripts) shouldBe Outcome.Refused
        finally
          run(admin, "use database d2\nuse branch main\nuse database wvlet")
      on("d2", ownerOf("wvlet"), Seq("show branches")) shouldMatch {
        case Outcome.Refused | Outcome.Backstop =>
      }
      // Still for admins only
      for q <- Seq("create branch b2", "drop branch dev", "create snapshot s1", "call check()") do
        on("d2", ownerOf("d2"), Seq(q)) shouldBe Outcome.Refused
    finally
      run(admin, "use database d2\nuse branch main\ndrop branch dev\nuse database wvlet")
  }

  test("should check a grant on a name in the current database") {
    val visitor                    = Principal("guest", org = Some("acme"))
    def onTable(db: String): Grant = Grant(
      Privilege.read,
      SecurableObject.table(db, "main", "t"),
      Grantee.User("guest")
    )
    on("d2", ownerOf("wvlet"), Seq("grant read on table t to user guest")) shouldBe Outcome.Refused
    on("d2", ownerOf("d2"), Seq("grant read on table t to user guest")) shouldBe Outcome.Ran(Nil)
    access.listGrants().contains(onTable("d2")) shouldBe true
    access.listGrants().contains(onTable("wvlet")) shouldBe false
    on("d2", ownerOf("d2"), Seq("revoke read on table t from user guest")) shouldBe Outcome.Ran(Nil)
    access.listGrants().contains(onTable("d2")) shouldBe false
  }

end UseDatabaseAttackCases

class LStoreUseDatabaseAttackTest extends UseDatabaseAttackCases(Some("lstore")):
  // An L-Store database reserves the schema
  override protected def savesInformationSchema: Set[String] = Set.empty

class MemoryUseDatabaseAttackTest extends UseDatabaseAttackCases(None):
  override protected def savesInformationSchema: Set[String] = Set("table", "view")
