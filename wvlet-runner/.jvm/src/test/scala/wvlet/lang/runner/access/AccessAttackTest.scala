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

  private val catalog = newCompiler.getDefaultCatalog.catalogName
  private val mallory = Principal("mallory", org = Some("acme"))
  private val access  = InMemoryAccessControl(
    AccessPolicy(grants =
      Seq(
        Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.Org("acme")),
        Grant(Privilege.usage, SecurableObject.catalog(catalog), Grantee.User("mallory")),
        Grant(Privilege.ownership, SecurableObject.schema(catalog, "main"), Grantee.User("mallory"))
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

  private def run(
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
    wv("from information_schema.tables select table_name"),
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
    )

class EngineAccessAttackTest extends AccessAttackCases(WvletEngineProfiles.of(Map.empty))
