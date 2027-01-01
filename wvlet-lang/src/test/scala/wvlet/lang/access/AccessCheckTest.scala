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
package wvlet.lang.access

import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.InMemoryCatalog
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.analyzer.AccessCheck
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.model.DataType
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

class AccessCheckTest extends UniTest:

  private def newCatalog(name: String, dbType: DBType = DBType.DuckDB): InMemoryCatalog =
    val c = InMemoryCatalog(name, Nil, dbType)
    for (schema, tables) <- Seq("analytics" -> Seq("daily", "weekly"), "raw" -> Seq("events")) do
      c.createSchema(Catalog.TableSchema(Some(name), schema), Catalog.CreateMode.FAIL_IF_EXISTS)
      tables.foreach { t =>
        c.createTable(
          Catalog.TableDef(
            TableName(Some(name), Some(schema), t),
            Seq(
              Catalog.TableColumn("id", DataType.LongType),
              Catalog.TableColumn("v", DataType.StringType)
            )
          ),
          Catalog.CreateMode.FAIL_IF_EXISTS
        )
      }
    c

  private val policy = AccessPolicy(
    groups = Map("analysts" -> Set("alice"), "ops" -> Set("bob")),
    grants = Seq(
      "usage on catalog sales to group analysts",
      "read on schema sales.analytics to group analysts",
      "usage on catalog sales to group ops",
      "usage on schema sales.raw to group ops",
      "read on table sales.analytics.daily to group ops",
      "usage on schema sales.analytics to group ops",
      "read on schema sales.analytics to user carol",
      "run_job on org acme to org acme"
    ).map(grantOf)
  )

  private def grantOf(s: String): Grant =
    val (priv, rest)  = s.span(_ != ' ')
    val Array(on, to) = rest.trim.stripPrefix("on ").split(" to ")
    Grant(Privilege.parse(priv), SecurableObject.parse(on), Grantee.parse(to))

  private val alice = Principal("alice", org = Some("acme"))
  private val bob   = Principal("bob", org = Some("acme"))
  private val carol = Principal("carol", org = Some("acme"))

  private def newCompiler(
      principal: Principal,
      ac: AccessControl = InMemoryAccessControl(policy)
  ): Compiler =
    val c = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.DuckDB))
    c.setDefaultCatalog(newCatalog("sales"))
    c.setDefaultSchema("analytics")
    c.addConnectorCatalog("hr", newCatalog("hr"), "analytics")
    c.setAccessControl(principal, ac)
    c

  // The SQL of the query, or the compile error
  private def sqlOf(compiler: Compiler, wv: String, isSQL: Boolean = false): String =
    val unit =
      if isSQL then
        CompilationUnit.fromSqlString(wv)
      else
        CompilationUnit.fromWvletString(wv)
    val result = compiler.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    GenSQL.generateSQL(unit)(using result.context)

  private def failure(compiler: Compiler, wv: String): WvletLangException =
    intercept[WvletLangException](sqlOf(compiler, wv))

  test("should read a table under a granted schema") {
    sqlOf(newCompiler(alice), "from daily") shouldContain "daily"
    sqlOf(newCompiler(alice), "from sales.analytics.weekly") shouldContain "weekly"
  }

  test("should check the location that a declaration gives to a written table") {
    val writer = AccessPolicy(
      groups = Map.empty,
      grants = Seq(
        "usage on catalog sales to user alice",
        "usage on catalog hr to user alice",
        "usage on schema hr.analytics to user alice",
        "write on schema sales.analytics to user alice",
        "read on schema sales.analytics to user alice",
        "run_job on org acme to org acme"
      ).map(grantOf)
    )
    def run(wv: String): String = sqlOf(newCompiler(alice, InMemoryAccessControl(writer)), wv)
    val table                   = "table daily in hr.analytics = {\n  id: long\n  v: string\n}\n"
    val save                    = "from [[1, 'a']] as t(id, v) save to analytics.daily"
    run(save) shouldContain "daily"
    intercept[WvletLangException](run(s"${table}${save}")).statusCode shouldBe
      StatusCode.PERMISSION_DENIED
  }

  test("should report objects without usage as not found") {
    // alice sees catalog sales and its schema analytics, but not schema raw
    failure(newCompiler(alice), "from raw.events").statusCode shouldBe StatusCode.TABLE_NOT_FOUND
    // carol may read the schema, but has no usage on its catalog
    val e = failure(newCompiler(carol), "from daily")
    e.statusCode shouldNotBe StatusCode.PERMISSION_DENIED
    e.getMessage shouldContain "daily"
    // No grant at all on the hr catalog
    val hr = failure(newCompiler(alice), "from hr.analytics.daily")
    hr.statusCode shouldNotBe StatusCode.PERMISSION_DENIED
  }

  test("should hide a connector's table as if it were absent") {
    val e = failure(newCompiler(alice), "from hr.daily")
    e.statusCode shouldNotBe StatusCode.PERMISSION_DENIED
    sqlOf(newCompiler(Principal.admin), "from hr.daily") shouldContain "daily"
  }

  test("should check each of two models with the same name in different packages") {
    def query(principal: Principal): String =
      val c = newCompiler(principal)
      Seq("model x = { from raw.events }\nmodel y = { from x }", "package p1\nmodel x = { from y }")
        .foreach { text =>
          c.compileStatement(CompilationUnit.fromWvletString(text)).hasFailures shouldBe false
        }
      sqlOf(c, "package p1\nfrom x")
    query(Principal.admin) shouldContain "events"
    intercept[WvletLangException](query(bob)).statusCode shouldBe StatusCode.PERMISSION_DENIED
  }

  test("should deny reading a visible table without read") {
    val e = failure(newCompiler(bob), "from raw.events")
    e.statusCode shouldBe StatusCode.PERMISSION_DENIED
    e.getMessage shouldContain "read"
    e.getMessage shouldContain "sales.raw.events"
  }

  test("should not let the text of a query add SQL that the check doesn't see") {
    // bob may read daily, but not raw.events
    val hidden  = "select v from sales.raw.events"
    val reading = "from daily select"
    failure(newCompiler(bob), s"${reading} v::`int), (${hidden}`").statusCode shouldBe
      StatusCode.SYNTAX_ERROR
    sqlOf(newCompiler(bob), s"${reading} {`a: 1}, (${hidden}) --`: 2} as x") shouldContain
      s"'a: 1}, (${hidden}) --'"
  }

  test("should check the query of an explain, which explain analyze runs") {
    for wv <- Seq("explain from raw.events", "explain analyze from raw.events") do
      failure(newCompiler(bob), wv).statusCode shouldBe StatusCode.PERMISSION_DENIED
    failure(newCompiler(alice), "explain analyze from raw.events").statusCode shouldBe
      StatusCode.TABLE_NOT_FOUND
    failure(newCompiler(alice), "explain analyze sql\"select * from raw.events\"")
      .statusCode shouldBe StatusCode.PERMISSION_DENIED
    newCompiler(alice)
      .compileSingleUnit(CompilationUnit.fromWvletString("explain analyze from daily"))
      .hasFailures shouldBe false
  }

  test("should check workspace statements as writes and reads of the table of their name") {
    // bob has usage on schema raw, but no create, write, read, or ownership there
    for wv <- Seq(
        "create workspace raw.docs",
        "drop workspace raw.events",
        "remove raw.events/'a.md'",
        "put 's3://b/a.md' to raw.events",
        "show log in raw.events",
        "from read_text(raw.events)",
        "from blame(raw.events, 'a.md')"
      )
    do
      failure(newCompiler(bob), wv).statusCode shouldBe StatusCode.PERMISSION_DENIED
    // put reads a local file, which needs an admin
    failure(newCompiler(alice), "put 'a.md' to daily").getMessage shouldContain "read local file"
    // alice may read schema analytics; DuckDB then refuses the statement itself
    failure(newCompiler(alice), "show log in daily").statusCode shouldBe StatusCode.NOT_IMPLEMENTED
  }

  test("should check changes() of a table as a read of the table") {
    failure(newCompiler(bob), "from changes(raw.events, from: 1)").statusCode shouldBe
      StatusCode.PERMISSION_DENIED
    // A reader passes the check; DuckDB then has no changes() to run it with
    failure(newCompiler(alice), "from changes(daily, from: 1)").statusCode shouldBe
      StatusCode.NOT_IMPLEMENTED
  }

  test("should keep subscriptions, which name the tables they follow, to admins") {
    for q <- Seq(
        "show subscriptions",
        "create subscription etl on daily",
        "advance subscription etl to version 3",
        "drop subscription etl",
        "merge branch dev",
        "resolve daily/'a.md' using 'secret.txt'",
        "abort merge",
        "revert changeset 3",
        "cherry-pick changeset 3 from branch dev",
        "rebase branch dev onto main as dev2"
      )
    do
      failure(newCompiler(alice), q).statusCode shouldBe StatusCode.PERMISSION_DENIED
    failure(newCompiler(bob), "from changes(raw.events, since: subscription 'etl')")
      .statusCode shouldBe StatusCode.PERMISSION_DENIED
  }

  test("should check tables in joins and subqueries") {
    val ok = sqlOf(newCompiler(bob), "from daily")
    ok shouldContain "daily"
    failure(newCompiler(bob), "from daily join weekly on daily.id = weekly.id").statusCode shouldBe
      StatusCode.PERMISSION_DENIED
    failure(
      newCompiler(bob),
      "from daily where exists { from raw.events as e where e.id = daily.id }"
    ).statusCode shouldBe StatusCode.PERMISSION_DENIED
    // The query vector of a search
    failure(
      newCompiler(bob),
      "from daily add [1.0] as v apply nearest(v, (from raw.events select [1.0] as v), 3)"
    ).statusCode shouldBe StatusCode.PERMISSION_DENIED
  }

  test("should check a model's body with the caller's grants") {
    val defs = "model m = { from raw.events }\n"
    // Defining a model the caller can't read is fine; using it is not
    sqlOf(newCompiler(bob), defs + "from daily") shouldContain "daily"
    failure(newCompiler(bob), defs + "from m").statusCode shouldBe StatusCode.PERMISSION_DENIED
    sqlOf(newCompiler(Principal.admin), defs + "from m") shouldContain "events"
  }

  test("should need create on the schema to save a new table") {
    failure(newCompiler(alice), "from daily save to analytics.daily_copy").statusCode shouldBe
      StatusCode.PERMISSION_DENIED
    val ac = InMemoryAccessControl(policy)
    ac.grant(grantOf("create on schema sales.analytics to user alice"))
    sqlOf(newCompiler(alice, ac), "from daily save to analytics.daily_copy") shouldContain
      "daily_copy"
  }

  test("should need write to delete from a table") {
    failure(newCompiler(alice), "from daily where id = 1 delete").statusCode shouldBe
      StatusCode.PERMISSION_DENIED
    val ac = InMemoryAccessControl(policy)
    ac.grant(grantOf("write on table sales.analytics.daily to group analysts"))
    sqlOf(newCompiler(alice, ac), "from daily where id = 1 delete") shouldContain "delete"
  }

  test("should need write for a keyed append, and read too for a merge") {
    val dave = Principal("dave", org = Some("acme"))
    val ac   = InMemoryAccessControl(policy)
    Seq(
      "usage on catalog sales to user dave",
      "usage on schema sales.analytics to user dave",
      "read on table sales.analytics.weekly to user dave",
      "append on table sales.analytics.daily to user dave"
    ).foreach(g => ac.grant(grantOf(g)))
    val upsert = "from weekly append to daily on id"
    val merge  = "from weekly append to daily on id when matched and daily.v = 'x' then delete"
    failure(newCompiler(dave, ac), upsert).statusCode shouldBe StatusCode.PERMISSION_DENIED
    ac.grant(grantOf("write on table sales.analytics.daily to user dave"))
    sqlOf(newCompiler(dave, ac), upsert) shouldContain "merge into"
    // The when clauses read the table's rows
    failure(newCompiler(dave, ac), merge).statusCode shouldBe StatusCode.PERMISSION_DENIED
    ac.grant(grantOf("read on table sales.analytics.daily to user dave"))
    sqlOf(newCompiler(dave, ac), merge) shouldContain "when matched and __wv_t.v = 'x' then delete"
  }

  test("should deny raw SQL without usage on the connection") {
    failure(newCompiler(alice), """from sql"select 1 as x"""").statusCode shouldBe
      StatusCode.PERMISSION_DENIED
    val ac = InMemoryAccessControl(policy)
    ac.grant(grantOf("usage on connection sales to user alice"))
    sqlOf(newCompiler(alice, ac), """from sql"select 1 as x"""") shouldContain "select 1"
  }

  private val hiddenRows = "(select max(v) from sales.raw.events)"

  // Queries with raw SQL outside of a plain `sql"..."` in the query itself
  private val rawSQLQueries = Seq(
    s"def leak: string = sql\"${hiddenRows}\"\nfrom daily select leak as m",
    s"def a: string = sql\"${hiddenRows}\"\ndef b: string = a\nfrom daily select b as m",
    s"type string = {\n  def leak: string = sql\"${hiddenRows}\"\n}\nfrom daily select v.leak as m",
    s"def f(x: string = sql\"${hiddenRows}\"): string = x\nfrom daily select f() as m",
    s"model m(x: string = sql\"${hiddenRows}\") = { from daily select x as y }\nfrom m",
    s"def leak: string = sql\"${hiddenRows}\"\nmodel m = { from daily select leak as y }\nfrom m",
    s"val leak = sql\"${hiddenRows}\"\nfrom daily select leak as m"
  )

  test("should deny raw SQL in a definition that the query uses") {
    val ac = InMemoryAccessControl(policy)
    ac.grant(grantOf("usage on connection sales to user alice"))
    for q <- rawSQLQueries do
      failure(newCompiler(alice), q).statusCode shouldBe StatusCode.PERMISSION_DENIED
      planOf(newCompiler(alice, ac), q)
      planOf(newCompiler(Principal.admin), q)
  }

  test("should refuse a string prefix that Wvlet doesn't know") {
    for prefix <- Seq("zz", "SQL", "json") do
      val q = s"from daily select ${prefix}\"${hiddenRows}\" as m"
      for who <- Seq(alice, Principal.admin) do
        failure(newCompiler(who), q).statusCode shouldBe StatusCode.SYNTAX_ERROR
    failure(newCompiler(alice), "from json\"(select * from sales.raw.events)\"").statusCode shouldBe
      StatusCode.PERMISSION_DENIED
  }

  test("should check raw SQL of another file where it is used") {
    val query = s"from daily select sql\"${hiddenRows}\" as m"
    val cases = Seq(
      s"def leak: string = sql\"${hiddenRows}\"" -> "from daily select leak as m",
      s"type string = {\n  def a: string = sql\"${hiddenRows}\"\n}" -> "from daily select v.a as m",
      s"flow etl = {\n  stage s = ${query}\n}"                      -> "run flow etl",
      query                                                         -> "from 'other.wv'",
      query                                                         -> "from './other.wv'",
      query -> "model m = { from 'other.wv' }\nfrom m"
    )
    def compile(who: Principal, other: String, wv: String): Unit = newCompiler(who)
      .compileMultipleUnits(
        List(CompilationUnit(SourceFile.fromString("other.wv", other))),
        CompilationUnit.fromWvletString(wv)
      )
    val allowed = cases.filter { (other, q) =>
      compile(alice, other, "from daily")
      compile(Principal.admin, other, q)
      try
        compile(alice, other, q)
        true
      catch
        case e: WvletLangException =>
          e.statusCode shouldBe StatusCode.PERMISSION_DENIED
          false
    }
    allowed.map(_._2) shouldBe Nil
  }

  test("should check a subquery wherever a node holds it") {
    val e = intercept[WvletLangException](
      sqlOf(
        newCompiler(bob),
        "select * from daily tablesample bernoulli((select max(id) from raw.events))",
        isSQL = true
      )
    )
    e.statusCode shouldBe StatusCode.PERMISSION_DENIED
  }

  test("should check raw SQL against the connection that it reaches") {
    val ac = InMemoryAccessControl(policy)
    Seq(
      "usage on connection sales to user alice",
      "usage on catalog hr to user alice",
      "usage on schema hr.analytics to user alice"
    ).foreach(g => ac.grant(grantOf(g)))
    val queries = Seq(
      "model m in hr = { from sql\"select 1 as x\" }\nfrom m",
      "use connector hr\nfrom sql\"select 1 as x\"",
      "use `hr.analytics`\nfrom sql\"select 1 as x\""
    )
    for q <- queries do
      failure(newCompiler(alice, ac), q).statusCode shouldBe StatusCode.PERMISSION_DENIED
    ac.grant(grantOf("usage on connection hr to user alice"))
    for q <- queries do
      planOf(newCompiler(alice, ac), q)
  }

  test("should deny local files to non-admins") {
    failure(newCompiler(alice), "from 'data.parquet'").statusCode shouldBe
      StatusCode.PERMISSION_DENIED
  }

  test("should list only visible tables and schemas") {
    val tables = sqlOf(newCompiler(alice), "show tables")
    tables shouldContain "daily"
    tables shouldContain "weekly"
    sqlOf(newCompiler(alice), "show tables in raw") shouldNotContain "events"
    val schemas = sqlOf(newCompiler(alice), "show schemas")
    schemas shouldContain "analytics"
    schemas shouldNotContain "raw"
  }

  test("should report show of a hidden table as not found") {
    def sqlFailure(sql: String) = intercept[WvletLangException](
      sqlOf(newCompiler(alice), sql, isSQL = true)
    )
    sqlFailure("show columns from raw.events").statusCode shouldBe StatusCode.TABLE_NOT_FOUND
  }

  test("should check a save into an unknown catalog as a write to an existing table") {
    val ac = InMemoryAccessControl(policy)
    ac.grant(grantOf("usage on catalog other to user alice"))
    ac.grant(grantOf("usage on schema other.s to user alice"))
    ac.grant(grantOf("create on schema other.s to user alice"))
    failure(newCompiler(alice, ac), "from daily save to other.s.t").statusCode shouldBe
      StatusCode.PERMISSION_DENIED
  }

  test("should compile the same SQL for an admin as without a policy") {
    val queries = Seq(
      "from daily",
      "from raw.events join daily on events.id = daily.id select events.v",
      "show tables",
      "model m = { from raw.events }\nfrom m"
    )
    queries.foreach { q =>
      val plain = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.DuckDB))
      plain.setDefaultCatalog(newCatalog("sales"))
      plain.setDefaultSchema("analytics")
      sqlOf(newCompiler(Principal.admin), q) shouldBe sqlOf(plain, q)
    }
  }

  test("should treat a grant on a container as covering what is inside") {
    policy.check(
      alice,
      SecurableObject.table("sales", "analytics", "daily"),
      Privilege.read
    ) shouldBe true
    policy.check(
      alice,
      SecurableObject.table("Sales", "Analytics", "Daily"),
      Privilege.read
    ) shouldBe true
    policy.check(alice, SecurableObject.table("sales", "raw", "events"), Privilege.read) shouldBe
      false
    policy.check(alice, SecurableObject.schema("sales", "analytics"), Privilege.write) shouldBe
      false
    // usage on a catalog shows the catalog, not the schemas in it
    policy.check(alice, SecurableObject.schema("sales", "raw"), Privilege.usage) shouldBe false
    policy.check(alice, SecurableObject.schema("sales", "analytics"), Privilege.usage) shouldBe true
  }

  // The compiled plan of a statement, or the compile error
  private def planOf(compiler: Compiler, text: String, isSQL: Boolean = false): LogicalPlan =
    val unit =
      if isSQL then
        CompilationUnit.fromSqlString(text)
      else
        CompilationUnit.fromWvletString(text)
    val result = compiler.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    unit.resolvedPlan

  private def privilegeCommand(plan: LogicalPlan): PrivilegeCommand =
    var found: Option[PrivilegeCommand] = None
    plan.traverse { case p: PrivilegeCommand =>
      found = Some(p)
    }
    found.get

  // A policy where alice also owns the schema analytics
  private def ownerPolicy(grants: String*): AccessControl =
    val ac = InMemoryAccessControl(policy)
    ("ownership on schema sales.analytics to user alice" +: grants).foreach(g =>
      ac.grant(grantOf(g))
    )
    ac

  private def codeOf(ac: AccessControl, text: String, isSQL: Boolean = false): Option[StatusCode] =
    try
      planOf(newCompiler(alice, ac), text, isSQL)
      None
    catch
      case e: WvletLangException =>
        Some(e.statusCode)

  test("should check the other tables that a DDL statement names") {
    val ac = ownerPolicy()
    codeOf(ac, "create table analytics.t2 (like raw.events)", isSQL = true) shouldBe
      Some(StatusCode.TABLE_NOT_FOUND)
    codeOf(ac, "create table analytics.t2 (like analytics.daily)", isSQL = true) shouldBe None
    codeOf(ac, "rename table daily to raw.stolen") shouldBe Some(StatusCode.PERMISSION_DENIED)
    codeOf(ac, "alter table daily rename to raw.stolen", isSQL = true) shouldBe
      Some(StatusCode.PERMISSION_DENIED)
    codeOf(ac, "restore table daily as raw.stolen") shouldBe Some(StatusCode.PERMISSION_DENIED)
    codeOf(ac, "restore table daily as analytics.old") shouldBe None
    codeOf(ac, "rename table daily to monthly") shouldBe None
    codeOf(ac, "rename table daily to analytics.monthly") shouldBe None
  }

  test("should check a new name as the table that the engine makes") {
    val ac          = ownerPolicy("usage on schema sales.raw to user alice")
    val hr          = "ownership on schema hr.analytics to user alice"
    val inRaw       = "create on schema sales.raw to user alice"
    val renameToRaw = "rename table hr.analytics.daily to raw.x"
    // The database keeps the catalog of the table, where alice may not create
    codeOf(ownerPolicy(hr, inRaw, "usage on catalog hr to user alice"), renameToRaw) shouldBe
      Some(StatusCode.PERMISSION_DENIED)
    // Names of the runner's own tables
    codeOf(ac, "rename table daily to __wv_flow_x") shouldBe Some(StatusCode.TABLE_NOT_FOUND)

    // The Wvlet engine makes a bare name in the default schema, not in the one of the table
    def onWvlet(defaultSchema: String): Option[StatusCode] =
      val c = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.Wvlet))
      c.setDefaultCatalog(newCatalog("sales", DBType.Wvlet))
      c.setDefaultSchema(defaultSchema)
      c.setAccessControl(alice, ac)
      try
        planOf(c, "rename table analytics.daily to x")
        None
      catch
        case e: WvletLangException =>
          Some(e.statusCode)
    onWvlet("analytics") shouldBe None
    onWvlet("raw") shouldBe Some(StatusCode.PERMISSION_DENIED)
  }

  test("should check the subqueries of a DDL statement") {
    val ac = ownerPolicy()
    for q <- Seq(
        "alter table daily execute optimize where id in (select id from raw.events)",
        "alter table daily alter column v set default (select max(v) from raw.events)",
        "create table analytics.t2 (v varchar default (select max(v) from raw.events))"
      )
    do
      codeOf(ac, q, isSQL = true) shouldBe Some(StatusCode.TABLE_NOT_FOUND)
  }

  test("should let an owner run only the maintenance of a table") {
    val ac = ownerPolicy()
    codeOf(ac, "alter table daily execute optimize", isSQL = true) shouldBe None
    for q <- Seq(
        "alter table daily execute add_files(location = 's3://b/raw', format = 'ORC')",
        "alter table daily execute add_files_from_table(schema_name = 'raw', table_name = 'events')"
      )
    do
      codeOf(ac, q, isSQL = true) shouldBe Some(StatusCode.PERMISSION_DENIED)
  }

  test("should let only an admin rebuild the mirror of a store") {
    val ac = InMemoryAccessControl(policy)
    ac.grant(grantOf("usage on connection app to user alice"))
    codeOf(ac, "call app.mirror_status()") shouldBe None
    codeOf(ac, "call app.rebuild_mirror()") shouldBe Some(StatusCode.PERMISSION_DENIED)
    codeOf(ac, "call app.REBUILD_MIRROR()") shouldBe Some(StatusCode.PERMISSION_DENIED)
    // As a flow's activate('app', tool: ...) runs it
    def sinkCode(who: Principal, tool: String): Option[StatusCode] =
      val unit   = CompilationUnit.fromWvletString("from daily")
      val result = newCompiler(who, ac).compileSingleUnit(unit)
      try
        AccessCheck.checkSink("app", Map("tool" -> tool), Span.NoSpan)(using result.context)
        None
      catch
        case e: WvletLangException =>
          Some(e.statusCode)
    sinkCode(alice, "mirror_status") shouldBe None
    sinkCode(alice, "rebuild_mirror") shouldBe Some(StatusCode.PERMISSION_DENIED)
    sinkCode(Principal.admin, "rebuild_mirror") shouldBe None
  }

  test("should check the default of a model's parameter where the model uses it") {
    val model = "model m(x: string = getenv('HOME')) = { from daily select x as y }"
    failure(newCompiler(alice), s"${model}\nfrom m").statusCode shouldBe
      StatusCode.PERMISSION_DENIED
    // The default isn't used
    planOf(newCompiler(alice), s"${model}\nfrom m('a')")
    planOf(newCompiler(alice), s"${model}\nfrom m(x = 'a')")
  }

  test("should need usage on the connection for functions that take names as text") {
    val queries = Seq(
      "select get_ddl('table', 'raw.events')",
      "select GET_DDL('table', 'raw.events')",
      "select upper(getenv('HOME'))",
      "select id from daily where pg_read_file('/etc/passwd') = v"
    )
    for q <- queries do
      codeOf(InMemoryAccessControl(policy), q, isSQL = true) shouldBe
        Some(StatusCode.PERMISSION_DENIED)
      codeOf(ownerPolicy("usage on connection sales to user alice"), q, isSQL = true) shouldBe None
    codeOf(InMemoryAccessControl(policy), "from daily select system$typeof(v) as t") shouldBe
      Some(StatusCode.PERMISSION_DENIED)
  }

  test("should refuse a local file without telling whether it exists") {
    val messages =
      for path <- Seq("spec/basic/person.json", "spec/basic/nobody.json")
      yield
        val e = failure(newCompiler(alice), s"from '${path}' select name")
        e.statusCode shouldBe StatusCode.PERMISSION_DENIED
        e.getMessage.linesIterator.next().replace(path, "")
    messages.distinct.size shouldBe 1
  }

  test("should need usage on the connection for the views that DuckDB adds to every schema") {
    for name <- Seq("duckdb_tables", "analytics.sqlite_master", "PG_Class", "pragma_database_list")
    do
      failure(newCompiler(alice), s"from ${name}").statusCode shouldBe StatusCode.PERMISSION_DENIED
      sqlOf(newCompiler(Principal.admin), s"from ${name}") shouldContain name.split('.').last
    // Declaring a table with the name doesn't make it one of the user's
    failure(
      newCompiler(alice),
      "table duckdb_tables = {\n  table_name: string\n  sql: string\n}\nfrom duckdb_tables"
    ).statusCode shouldBe StatusCode.PERMISSION_DENIED
    val ac = InMemoryAccessControl(policy)
    ac.grant(grantOf("usage on connection sales to user alice"))
    sqlOf(newCompiler(alice, ac), "from duckdb_tables") shouldContain "duckdb_tables"
    // A table of the user is no such view
    val ac2      = InMemoryAccessControl(policy)
    val compiler = newCompiler(alice, ac2)
    compiler
      .getDefaultCatalog
      .createTable(
        Catalog.TableDef(
          TableName(Some("sales"), Some("analytics"), "pg_import"),
          Seq(Catalog.TableColumn("id", DataType.LongType))
        ),
        Catalog.CreateMode.FAIL_IF_EXISTS
      )
    sqlOf(compiler, "from pg_import") shouldContain "pg_import"
    sqlOf(compiler, "from PG_Import") shouldContain "PG_Import"
  }

  test("should need usage on the connection for the system views of other databases") {
    for
      (dbType, views) <- Seq(
        DBType.SQLite     -> Seq("sqlite_master", "pragma_table_list"),
        DBType.PostgreSQL -> Seq("pg_class"),
        DBType.Redshift   -> Seq("pg_class", "stl_query", "svv_tables", "sys_query_history")
      )
      view <- views
    do
      def compiler(principal: Principal): Compiler =
        val c = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
        c.setDefaultCatalog(newCatalog("sales", dbType))
        c.setDefaultSchema("analytics")
        c.setAccessControl(principal, InMemoryAccessControl(policy))
        c
      failure(compiler(alice), s"from ${view}").statusCode shouldBe StatusCode.PERMISSION_DENIED
      sqlOf(compiler(Principal.admin), s"from ${view}") shouldContain view
  }

  test("should refuse a table name that DuckDB reads as a file") {
    for name <- Seq("`data/x.parquet`", "`x.parquet`", "analytics.parquet", "`data/*`") do
      failure(newCompiler(alice), s"from ${name}").statusCode shouldBe StatusCode.PERMISSION_DENIED
  }

  test("should take a table for the same one in other case") {
    for name <- Seq("secret", "Secret", "SECRET", "analytics.secret") do
      val ac = InMemoryAccessControl(policy)
      ac.grant(grantOf("create on schema sales.analytics to user alice"))
      val compiler = newCompiler(alice, ac)
      compiler
        .getDefaultCatalog
        .createTable(
          Catalog.TableDef(
            TableName(Some("sales"), Some("analytics"), "Secret"),
            Seq(Catalog.TableColumn("id", DataType.LongType))
          ),
          Catalog.CreateMode.FAIL_IF_EXISTS
        )
      failure(compiler, s"from daily\nsave to ${name}").statusCode shouldBe
        StatusCode.PERMISSION_DENIED
      val unit = CompilationUnit.fromSqlString(s"create or replace table ${name} as select 1 as id")
      intercept[WvletLangException] {
        val result = compiler.compileSingleUnit(unit)
        if result.hasFailures then
          throw result.failureException
      }.statusCode shouldBe StatusCode.PERMISSION_DENIED
  }

  test("should refuse a name whose parts can be read in two ways") {
    val ac = ownerPolicy("create on schema sales.analytics to user alice")
    for q <- Seq(
        "from analytics.`daily.x`",
        "from daily\nsave to analytics.`x.raw.events`",
        "from daily\nsave to `a.b.c.d`",
        "rename table daily to `raw.stolen`"
      )
    do
      codeOf(ac, q) shouldBe Some(StatusCode.PERMISSION_DENIED)
    codeOf(ac, "from daily\nsave to `analytics.daily`") shouldBe None
  }

  test("should check a nested namespace of a hosted catalog as its own schema") {
    def compiler(grants: String*): Compiler =
      val c    = newCompiler(alice, ownerPolicy())
      val lake = InMemoryCatalog("lake", Nil, DBType.Wvlet)
      lake.createSchema(
        Catalog.TableSchema(Some("lake"), "sales.emea"),
        Catalog.CreateMode.FAIL_IF_EXISTS
      )
      c.addHostedCatalog("lake", lake, "main")
      val ac = InMemoryAccessControl(policy)
      ac.grant(grantOf("ownership on schema sales.analytics to user alice"))
      if grants.nonEmpty then
        ac.grant(
          Grant(
            Privilege.ownership,
            SecurableObject.schema("lake", "sales.emea"),
            Grantee.User("alice")
          )
        )
        ac.grant(grantOf("usage on catalog lake to user alice"))
      c.setAccessControl(alice, ac)
      c

    val save              = "from daily\nsave to lake.`sales.emea`.orders"
    def code(c: Compiler) =
      try
        planOf(c, save)
        None
      catch
        case e: WvletLangException =>
          Some(e.statusCode)
    code(compiler()).isDefined shouldBe true
    code(compiler("owner")) shouldBe None
  }

  test("should need ownership or admin to grant") {
    val e = intercept[WvletLangException](
      planOf(newCompiler(alice), "grant read on table daily to user bob")
    )
    e.statusCode shouldBe StatusCode.PERMISSION_DENIED
    e.getMessage shouldContain "ownership"
    val ac = InMemoryAccessControl(policy)
    ac.grant(grantOf("ownership on schema sales.analytics to user alice"))
    // The object is qualified with the default catalog and schema, as names in queries are
    privilegeCommand(planOf(newCompiler(alice, ac), "grant read on table daily to user bob"))
      .target shouldBe Some(SecurableObject.table("sales", "analytics", "daily"))
    privilegeCommand(
      planOf(newCompiler(Principal.admin), "revoke usage on schema raw from group ops")
    ).target shouldBe Some(SecurableObject.schema("sales", "raw"))
  }

  test("should fail grant statements clearly without a policy") {
    val plain = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.DuckDB))
    plain.setDefaultCatalog(newCatalog("sales"))
    plain.setDefaultSchema("analytics")
    Seq("grant read on table daily to user bob", "show grants to user bob").foreach { q =>
      val e = intercept[WvletLangException](planOf(plain, q))
      e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
      e.getMessage shouldContain "access policy"
    }
  }

  test("should pass SHOW GRANTS ON a table through to Trino without a policy") {
    val trino = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.Trino))
    trino.setDefaultCatalog(newCatalog("sales", DBType.Trino))
    trino.setDefaultSchema("analytics")
    sqlOf(trino, "show grants on table daily", isSQL = true) shouldContain "show grants on daily"
  }

  test("should list grants on an object to its owners") {
    val ac = InMemoryAccessControl(policy)
    ac.grant(grantOf("ownership on schema sales.analytics to user alice"))
    val rows = sqlOf(newCompiler(alice, ac), "show grants on schema analytics")
    rows shouldContain "analysts"
    rows shouldContain "carol"
    rows shouldNotContain "sales.raw"
    failure(newCompiler(bob), "show grants on schema analytics").statusCode shouldBe
      StatusCode.PERMISSION_DENIED
    // SQL's SHOW GRANTS ON TABLE lists the policy's grants under a policy
    val table = sqlOf(newCompiler(Principal.admin), "show grants on table daily", isSQL = true)
    table shouldContain "ops"
  }

  test("should type show grants with the columns of the policy's grants") {
    sqlOf(newCompiler(alice), "show grants | where grantee_name = 'analysts'") shouldContain
      "sales.analytics"
  }

  test("should list grants to a grantee to its members") {
    sqlOf(newCompiler(alice), "show grants to group analysts") shouldContain "sales.analytics"
    failure(newCompiler(alice), "show grants to group ops").statusCode shouldBe
      StatusCode.PERMISSION_DENIED
    sqlOf(newCompiler(Principal.admin), "show grants to group ops") shouldContain "sales.raw"
    // With no target: the grants the principal holds
    val mine = sqlOf(newCompiler(bob), "show grants")
    mine shouldContain "sales.raw"
    mine shouldNotContain "analysts"
  }

  test("should need run_job on the org to run a query, but not to browse") {
    val dave = Principal("dave", Set("analysts"), Some("globex"))
    val e    = failure(newCompiler(dave), "from daily")
    e.statusCode shouldBe StatusCode.PERMISSION_DENIED
    e.getMessage shouldContain "run_job on org globex"
    // Showing objects is not a job
    sqlOf(newCompiler(dave), "show tables") shouldContain "daily"
    failure(newCompiler(dave), "transaction {\n  from daily\n}").getMessage shouldContain "run_job"
    // Without an org, only admins run jobs
    failure(newCompiler(Principal("erin", Set("analysts"))), "from daily").getMessage shouldContain
      "an org with run_job"
    val ac = InMemoryAccessControl(policy.withGrant(grantOf("run_job on org globex to user dave")))
    sqlOf(newCompiler(dave, ac), "from daily") shouldContain "daily"
  }

  test("should let an org admin own the org") {
    val ac   = InMemoryAccessControl(policy.copy(orgAdmins = Map("globex" -> Set("dave"))))
    val dave = Principal("dave", Set("analysts"), Some("globex"))
    sqlOf(newCompiler(dave, ac), "from daily") shouldContain "daily"
    privilegeCommand(planOf(newCompiler(dave, ac), "grant run_job on org globex to group analysts"))
      .target shouldBe Some(SecurableObject.org("globex"))
    failure(newCompiler(dave, ac), "grant run_job on org acme to user dave").statusCode shouldBe
      StatusCode.PERMISSION_DENIED
  }

  test("should let nobody run commands on a machine through another privilege") {
    val ac    = InMemoryAccessControl(AccessPolicy(orgAdmins = Map("a" -> Set("carol"))))
    val spark = SecurableObject.machine("spark")
    ac.grant(grantOf("ownership on org a to user carol"))
    ac.grant(grantOf("ownership on catalog spark to user carol"))
    ac.grant(grantOf("run_task on machine spark to user alice"))
    val carol = Principal("carol", org = Some("a"))
    val alice = Principal("alice", org = Some("a"))
    for p <- Seq(Privilege.run_task, Privilege.serve) do
      ac.check(carol, spark, p) shouldBe false
    ac.check(alice, spark, Privilege.run_task) shouldBe true
    ac.check(alice, spark, Privilege.serve) shouldBe false
    ac.check(alice, SecurableObject.machine("other"), Privilege.run_task) shouldBe false
    ac.check(Principal.admin, spark, Privilege.run_task) shouldBe true
    for bad <- Seq("run_task on org a", "read on machine spark") do
      intercept[WvletLangException] {
        planOf(newCompiler(Principal.admin), s"grant ${bad} to user alice")
      }.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    planOf(newCompiler(Principal.admin), "grant run_task on machine spark to group ops")
  }

  test("should grant project privileges, deploy implying trigger") {
    val ac = InMemoryAccessControl(policy)
    ac.grant(grantOf("deploy on project finance_etl to user alice"))
    val p = SecurableObject.project("finance_etl")
    ac.check(alice, p, Privilege.trigger) shouldBe true
    ac.check(alice, p, Privilege.usage) shouldBe true
    ac.check(alice, p, Privilege.ownership) shouldBe false
    ac.check(bob, p, Privilege.trigger) shouldBe false
    privilegeCommand(
      planOf(newCompiler(Principal.admin), "grant trigger on project finance_etl to group ops")
    ).target shouldBe Some(p)
  }

  test("should reject a privilege on an object kind it doesn't apply to") {
    Seq(
      "grant run_job on catalog sales to user bob",
      "grant deploy on schema analytics to user bob",
      "grant read on project finance_etl to user bob"
    ).foreach { q =>
      val e = intercept[WvletLangException](planOf(newCompiler(Principal.admin), q))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage shouldContain "can't be granted on"
    }
  }

  test("should ignore policy file grants on kinds their privilege doesn't apply to") {
    AccessPolicyFile
      .parse("""{"grants": [
          {"privilege": "usage", "on": "table sales.analytics.daily", "to": "user bob"},
          {"privilege": "read", "on": "table sales.analytics.daily", "to": "user bob"}
        ]}""")
      .grants
      .map(_.privilege) shouldBe Seq(Privilege.read)
  }

  test("should parse database as an alias of catalog") {
    SecurableObject.parse("database sales") shouldBe SecurableObject.catalog("sales")
  }

  private def withLocations[A](body: => A): A =
    val prev = RemoteAccess.policy
    RemoteAccess.setProcessPolicy(
      RemoteAccessPolicy.allowPrefixes(
        Seq("s3://free/"),
        Map("eu" -> "s3://lake/eu/", "us" -> "s3://lake/us/")
      )
    )
    try body
    finally RemoteAccess.setProcessPolicy(prev)

  private def readsOf(path: String): Seq[String] = Seq(
    s"from '${path}'",
    s"from daily where id in (from '${path}' select id)",
    s"with x as { from '${path}' }\nfrom x",
    s"model m = { from '${path}' }\nfrom m",
    s"val x = { from '${path}' }\nfrom x",
    s"from daily concat { from '${path}' }",
    s"describe '${path}'"
  )

  test("should take a name for a named query only where the engine does") {
    // bob may read daily, and not weekly
    def isRead(dbType: DBType, name: String, ref: String): Boolean =
      val c = newCompiler(bob)
      c.setDefaultCatalog(newCatalog("sales", dbType))
      val q = s"with ${name} as (select * from daily) select * from ${ref}"
      try
        sqlOf(c, q, isSQL = true)
        true
      catch
        case e: WvletLangException if e.statusCode == StatusCode.PERMISSION_DENIED =>
          false
    for db <- Seq(DBType.DuckDB, DBType.Trino, DBType.Hive, DBType.Snowflake) do
      (db, isRead(db, "x", "x")) shouldBe (db, true)
      (db, isRead(db, "Weekly", "WEEKLY")) shouldBe (db, true)
      (db, isRead(db, "x", "weekly")) shouldBe (db, false)
      // Letters whose case engines don't agree on
      (db, isRead(db, "\"é\"", "\"é\"")) shouldBe (db, true)
      (db, isRead(db, "\"é\"", "\"É\"")) shouldBe (db, false)
    // Snowflake keeps the case of quoted names
    isRead(DBType.DuckDB, "\"weekly\"", "weekly") shouldBe true
    isRead(DBType.Snowflake, "\"weekly\"", "weekly") shouldBe false
    isRead(DBType.Snowflake, "\"weekly\"", "\"WEEKLY\"") shouldBe false
    isRead(DBType.Snowflake, "\"weekly\"", "\"weekly\"") shouldBe true
    // The generated SQL has quotes around a keyword in lower or upper case
    val c = newCompiler(bob)
    c.setDefaultCatalog(newCatalog("sales", DBType.Snowflake))
    val keywords = Seq("Date" -> "date", "DATE" -> "date", "date" -> "Date")
    keywords.foreach { (name, ref) =>
      val q = s"with ${name} as { from daily }\nfrom ${ref}"
      (q, intercept[WvletLangException](sqlOf(c, q)).statusCode) shouldBe
        (q, StatusCode.PERMISSION_DENIED)
    }
    sqlOf(c, "with date as { from daily }\nfrom date") shouldContain "\"date\""
  }

  test("should check a name that no catalog knows wherever it may not be a named query") {
    // Another program may have made the table since the catalog was read
    def codeOf(run: => Any): Option[StatusCode] =
      try
        run
        None
      catch
        case e: WvletLangException =>
          Some(e.statusCode)
    val d = "(select id from daily)"
    Seq(
      s"with late as ${d} select * from late",
      s"with a as ${d}, late as (select * from a) select * from late, a",
      s"with recursive late as (select id from daily union all select id from late) select * from late"
    ).foreach(q => (q, codeOf(sqlOf(newCompiler(bob), q, isSQL = true))) shouldBe (q, None))
    // Compiled only, since the generation of the SQL checks the names again
    def isRefused(q: String, isSQL: Boolean) =
      (q, codeOf(planOf(newCompiler(bob), q, isSQL))) shouldBe
        (q, Some(StatusCode.PERMISSION_DENIED))
    Seq(
      "with late as (select * from late) select * from late",
      s"with a as (select * from late), late as ${d} select * from a",
      s"with recursive a as (select * from late), late as ${d} select * from a",
      "with recursive late as (select id from late union all select id from daily) select * from late",
      s"with recursive late as (select * from late) select * from late",
      s"select * from (with late as ${d} select * from late) as t, late as u",
      s"select id from (with late as ${d} select * from late) as t union all select id from late",
      s"with late as ${d} select * from analytics.late"
    ).foreach(isRefused(_, isSQL = true))
    Seq(
      "with late as { from daily }\nfrom late\n\nfrom late",
      "model m = { from late }\nwith late as { from daily }\nfrom m",
      "with late as { from late }\nfrom late"
    ).foreach(isRefused(_, isSQL = false))
  }

  test("should read a remote path only with a grant on its location") {
    withLocations {
      val ac  = InMemoryAccessControl(policy)
      val eu  = "s3://lake/eu/x.parquet"
      val us  = "s3://lake/us/x.parquet"
      val out = Seq("s3://free/x.parquet", "s3://lake/x.parquet", "s3://lake/*/x.parquet")
      for
        path <- Seq(eu, us) ++ out
        q    <- readsOf(path)
      do
        codeOf(ac, q) shouldBe Some(StatusCode.PERMISSION_DENIED)
      ac.grant(grantOf("read on location eu to group analysts"))
      readsOf(eu).foreach(q => codeOf(ac, q) shouldBe None)
      for
        path <- us +: out
        q    <- readsOf(path)
      do
        codeOf(ac, q) shouldBe Some(StatusCode.PERMISSION_DENIED)
      // Of another user
      failure(newCompiler(bob, ac), s"from '${eu}'").statusCode shouldBe
        StatusCode.PERMISSION_DENIED
      (Seq(eu, us) ++ out.take(1)).foreach(p =>
        sqlOf(newCompiler(Principal.admin, ac), s"from '${p}'") shouldContain p
      )
      ac.revoke(grantOf("read on location eu to group analysts"))
      codeOf(ac, s"from '${eu}'") shouldBe Some(StatusCode.PERMISSION_DENIED)
    }
  }

  test("should not tell a location that is hidden from a path in none") {
    withLocations {
      def message(path: String): String = failure(newCompiler(alice), s"from '${path}'")
        .getMessage
        .replace(path, "<path>")
        .replaceAll("\\w+\\.wv", "<unit>")
      message("s3://lake/us/x.parquet") shouldBe message("s3://lake/zz/x.parquet")
      message("s3://lake/us/x.parquet") shouldBe message("s3://nowhere/x.parquet")
    }
  }

  test("should check the whole path of a file to save to, whatever dots it has") {
    withLocations {
      val ac = ownerPolicy()
      ac.grant(grantOf("write on location eu to user alice"))
      codeOf(ac, "from daily save to 's3://lake/eu/v1.2.3/x.a.b.parquet'") shouldBe None
      for
        path <- Seq(
          "s3://lake/eu/../us/x.parquet",
          "s3://lake/eu/%2e%2e/us/x.parquet",
          "s3://lake/us/v1.2.3/x.a.b.parquet",
          "../x.parquet",
          "./v1.2.3/x.parquet",
          "/data/v1.2.3.4/x.parquet"
        )
        statement <- Seq("save", "append")
      do
        (path, codeOf(ac, s"from daily ${statement} to '${path}'")) shouldBe
          (path, Some(StatusCode.PERMISSION_DENIED))
    }
  }

  test("should write to a location only with write on it") {
    withLocations {
      val ac     = ownerPolicy()
      val writes = Seq(
        ("from daily save to 's3://lake/eu/x.parquet'", false),
        ("create table t2 (id bigint) with (location = 's3://lake/eu/t2')", true),
        ("create table t2 with (external_location = 's3://lake/eu/t2') as select 1 as id", true),
        ("alter table daily set properties location = 's3://lake/eu/t2'", true)
      )
      def codes = writes.map((q, isSQL) => codeOf(ac, q, isSQL))
      codes shouldBe writes.map(_ => Some(StatusCode.PERMISSION_DENIED))
      ac.grant(grantOf("read on location eu to user alice"))
      codes shouldBe writes.map(_ => Some(StatusCode.PERMISSION_DENIED))
      // Not without a value that says the path, whatever the user may write
      ac.grant(grantOf("write on location eu to user alice"))
      for value <- Seq(
          "concat('s3:', '//lake/us/t2')",
          "concat('s3://lake/eu/', '../us/t2')",
          "cast('s3://lake/us/t2' as varchar)",
          "array['s3://lake/us/t2']",
          "' s3://lake/us/t2'",
          "'file:/data/t2'",
          "'/data/t2'"
        )
      do
        for q <- Seq(
            s"create table t2 (id bigint) with (location = ${value})",
            s"create table t2 with (location = ${value}) as select 1 as id",
            s"alter table daily set properties location = ${value}"
          )
        do
          (q -> codeOf(ac, q, isSQL = true)) shouldBe (q -> Some(StatusCode.PERMISSION_DENIED))
      for value <- Seq("s\"s3://lake/us/t2\"", "p", "'s3://lake/us/t2'") do
        codeOf(ac, s"val p = 's3://lake/us/t2'\nfrom daily save to t2 with location: ${value}")
          .shouldBe(Some(StatusCode.PERMISSION_DENIED))
      codeOf(ac, "from daily save to t2 with location: 's3://lake/eu/t2', n: -1, b: true, c: ['x']")
        .shouldBe(None)
      codes.tail shouldBe writes.tail.map(_ => None)
      ac.grant(grantOf("create on catalog sales to user alice"))
      for (path, expected) <- Seq(
          "s3://lake/eu/s2" -> None,
          "s3://lake/us/s2" -> Some(StatusCode.PERMISSION_DENIED),
          "/data/s2"        -> Some(StatusCode.PERMISSION_DENIED)
        )
      do
        codeOf(ac, s"create schema s2 in '${path}'") shouldBe expected
        codeOf(ac, s"create schema s2 with location: '${path}'") shouldBe expected
      // A comment is no path
      codeOf(ac, "create table t3 (id bigint) comment 'https://example.com/doc'", isSQL = true)
        .shouldBe(None)
    }
  }

  test("should grant read and write on a location that the operator named") {
    withLocations {
      val ac = InMemoryAccessControl(policy)
      planOf(newCompiler(Principal.admin, ac), "grant read, write on location eu to group ops")
      codeOf(ac, "grant read on location eu to user alice") shouldBe
        Some(StatusCode.PERMISSION_DENIED)
      ac.grant(grantOf("ownership on location eu to user alice"))
      codeOf(ac, "grant read on location eu to user bob") shouldBe None
      codeOf(ac, "show grants on location eu") shouldBe None
      codeOf(ac, "from 's3://lake/eu/x.parquet'") shouldBe None
      for bad <- Seq("read on location nowhere", "create on location eu", "usage on location eu") do
        intercept[WvletLangException] {
          planOf(newCompiler(Principal.admin, ac), s"grant ${bad} to user bob")
        }.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      planOf(newCompiler(Principal.admin, ac), "revoke read on location nowhere from user bob")
    }
  }

end AccessCheckTest
