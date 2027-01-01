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
package wvlet.lang.compiler.codegen

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

/**
  * The L-Store statement forms: `import '<path>' as x`, `create database`, `use x`, `create
  * snapshot`, `create table ... clone`, branches, and reads `at version` / `at snapshot` / `at
  * branch`
  */
class TablePinSyntaxTest extends UniTest:
  private def parse(wv: String): LogicalPlan = ParserPhase.parseOnly(
    CompilationUnit.fromWvletString(wv)
  )

  private def print(wv: String): String = WvletGenerator().print(parse(wv))

  private def statements(wv: String): List[LogicalPlan] =
    parse(wv) match
      case p: PackageDef =>
        p.statements
      case other =>
        List(other)

  private def pinsOf(plan: LogicalPlan): List[Option[TablePin]] =
    val pins = List.newBuilder[Option[TablePin]]
    plan.traverse { case t: TableRef =>
      pins += t.pin
    }
    pins.result()

  private def sql(text: String, dbType: DBType): String = SqlGenerator(
    CodeFormatterConfig(sqlDBType = dbType)
  ).print(parse(text))

  test("should round-trip each statement form") {
    for s <- Seq(
        "import database 'data/prod' as prod",
        "use prod",
        "use database prod",
        "use schema s",
        "use device gpu",
        "use device cpu",
        "create database 'scratch' as dev",
        "create database 'scratch' as dev if not exists",
        "create database 's3://b/prod' as prod with profile: 'p'",
        "create snapshot month_close",
        "create table orders_test clone orders",
        "create table orders_test clone orders at version 120",
        "create branch exp",
        "create branch exp at version 120",
        "use branch exp",
        "drop branch exp",
        "from orders at branch exp",
        "restore table orders",
        "restore table orders at version 120",
        "restore table orders as orders_old",
        "restore table orders at snapshot month_close as orders_old",
        "create subscription etl",
        "create subscription etl on orders, crm.customers",
        "create subscription etl on orders with max_lag: '3 days'",
        "drop subscription etl",
        "advance subscription etl to version 130",
        "show subscriptions"
      )
    do
      print(s).trim shouldBe s
  }

  test("should keep the quotes of names in pins") {
    for s <- Seq(
        "from t at snapshot `2026-01`",
        "from t at snapshot `v1.2`",
        "from t at branch `select`",
        "restore table t at snapshot `a b`",
        "from changes(t, from: 1, key: `a b`)",
        "from changes(t, from: 1, key: [id, `order no`])",
        "from changes(t, since: subscription 'it''s')"
      )
    do
      val printed = print(s)
      printed.trim shouldBe s
      pinsOf(parse(printed)) shouldBe pinsOf(parse(s))
  }

  test("should parse restore as a plain name outside restore table") {
    statements("restore table restore") match
      case List(r: RestoreTable) =>
        r.table.fullName shouldBe "restore"
        r.pin shouldBe None
        r.as shouldBe None
      case other =>
        fail(s"Expected restore table, got ${other}")
    statements("from restore\nselect restore, x as restore\nrestore table t at version 3") match
      case List(q: Query, r: RestoreTable) =>
        pinsOf(q) shouldBe List(None)
        r.pin shouldBe Some(TablePin.AtVersion(3))
      case other =>
        fail(s"Expected a query and restore table, got ${other}")
    statements("create table restore clone orders") match
      case List(c: CloneTable) =>
        c.table.fullName shouldBe "restore"
      case other =>
        fail(s"Expected create table ... clone, got ${other}")
    intercept[WvletLangException](parse("restore table t at branch exp")).statusCode shouldBe
      StatusCode.SYNTAX_ERROR
  }

  test("should parse if not exists after the alias of create database") {
    statements(
      "create database 'scratch' as dev if not exists\ncreate database 'x' as y"
    ) shouldMatch { case List(a: CreateDatabase, b: CreateDatabase) =>
      a.alias.leafName shouldBe "dev"
      a.ifNotExists shouldBe true
      b.ifNotExists shouldBe false
    }
  }

  test("should parse reads at a version or a snapshot") {
    pinsOf(parse("from orders at version 120\nfrom prod.main.orders at snapshot s")) shouldBe
      List(Some(TablePin.AtVersion(120)), Some(TablePin.AtSnapshot("s")))
    print("from orders at version 120 as o\njoin items on o.id = items.id") shouldContain
      "orders at version 120"
  }

  test("should keep at, version, snapshot, and database usable as names") {
    statements("from at") shouldMatch { case List(Query(_: TableRef, _)) =>
    }
    statements("use at") shouldMatch { case List(_: UseSchema) =>
    }
    // The printer quotes some of them, which reads back the same
    print("from version\nselect at, version, snapshot, database").replace("`", "") shouldContain
      "select at, version, snapshot, database"
    print("from snapshot at version 3") shouldContain "from snapshot at version 3"
  }

  test("should parse branch statements and reads at a branch") {
    statements("create branch exp at version 3\nuse branch exp\ndrop branch exp") shouldMatch {
      case List(c: CreateBranch, u: UseBranch, d: DropBranch) =>
        c.name.leafName shouldBe "exp"
        c.pin shouldBe Some(TablePin.AtVersion(3))
        u.name.leafName shouldBe "exp"
        d.name.leafName shouldBe "exp"
    }
    pinsOf(parse("from orders at branch exp")) shouldBe List(Some(TablePin.AtBranch("exp")))
    // A branch pins only a table reference, and starts at a version
    intercept[WvletLangException](parse("use prod at branch exp")).statusCode shouldBe
      StatusCode.SYNTAX_ERROR
    intercept[WvletLangException](parse("create branch exp at snapshot s")).statusCode shouldBe
      StatusCode.SYNTAX_ERROR
    // Branches exist only in L-Store databases
    intercept[WvletLangException](sql("from orders at branch exp", DBType.Trino))
      .statusCode shouldBe StatusCode.NOT_IMPLEMENTED
  }

  test("should parse changes() of a table as a read pinned to its changes") {
    pinsOf(parse("from changes(orders, from: 120)")) shouldBe List(Some(TablePin.Changes(120)))
    pinsOf(
      parse("from changes(prod.main.orders, from: 1, to: 5, net: true, key: [id, k])")
    ) shouldBe List(Some(TablePin.Changes(1, Some(5), net = true, key = Seq("id", "k"))))
    pinsOf(parse("from changes(orders, from: 1, key: id)")) shouldBe
      List(Some(TablePin.Changes(1, key = Seq("id"))))
    for s <- Seq(
        "from changes(orders, from: 120)",
        "from changes(prod.main.orders, from: 1, to: 5, net: true, key: [id, k])"
      )
    do
      print(s).trim shouldBe s
    // A model or function named changes stays a call
    parse("from changes(1, 2)").traverse { case t: TableRef =>
      fail(s"Unexpected table reference: ${t}")
    }
    for bad <- Seq(
        "from changes(orders, from: 'a')",
        "from changes(orders, from: 1, net: 1)",
        "from changes(orders, from: 1, key: a + b)",
        "from changes(orders, from: 1, by: a)"
      )
    do
      intercept[WvletLangException](parse(bad)).statusCode shouldBe StatusCode.SYNTAX_ERROR
    intercept[WvletLangException](sql("from changes(orders, from: 1)", DBType.Trino))
      .statusCode shouldBe StatusCode.NOT_IMPLEMENTED
  }

  test("should round-trip workspace statements and reads") {
    for s <- Seq(
        "create workspace docs",
        "create workspace docs if not exists with retention: '30d'",
        "drop workspace docs",
        "drop workspace docs if exists",
        "put 'out' to docs",
        "put 'out/x.json' to prod.main.docs/'runs/' with message: 'run 1'",
        "remove docs/'a.md', docs/'tmp/' with message: 'clean'",
        "merge branch dev",
        "merge branch dev into main with message: 'm'",
        "resolve docs/'a.md' using ours",
        "resolve prod.main.docs/'a.md' using 'fixed/a.md' with merge_id: '01abc'",
        "abort merge",
        "abort merge '01abc'",
        "revert changeset 12",
        "revert changeset 12.1 with message: 'undo'",
        "cherry-pick changeset 7 from branch dev",
        "cherry-pick changeset 7.0",
        "rebase branch dev onto main",
        "rebase branch dev onto main as dev2",
        "from files(docs)",
        "from files(docs, 'notes/')",
        "from read_text(docs, '**/*.md')",
        "from read_bytes(docs)",
        "from blame(docs, 'a.md')",
        "from changes(docs, from: 3, net: true)",
        "show log in docs"
      )
    do
      print(s).trim shouldBe s
    end for
    print("show diff in docs from version 3 to version 5").trim shouldBe
      "from changes(docs, from: 3, to: 5, net: true)"
    pinsOf(parse("from read_text(docs, '*.md')")) shouldBe
      List(Some(TablePin.Files(Some("*.md"), Some("text"))))
    pinsOf(parse("from blame(docs)")) shouldBe List(Some(TablePin.Files(None, Some("blame"))))
    statements("put 'a' to docs with message: 'm'\nput 'b' to docs") shouldMatch {
      case List(p: PutWorkspaceFiles, _: PutWorkspaceFiles) =>
        p.options.map(_.key.leafName) shouldBe List("message")
    }
    statements("remove prod.main.docs/'a', prod.main.docs/'b'") shouldMatch {
      case List(_: RemoveWorkspaceFiles) =>
    }
  }

  test("should keep put, remove, files, and read_text usable as names") {
    statements("from t\nput\nremove") shouldMatch { case List(_: Query) =>
    }
    statements(
      "from t\nresolve docs/'a' using base\nmerge branch b\nabort merge\nfrom u"
    ) shouldMatch {
      case List(_: Query, _: ResolveConflict, _: MergeBranch, _: AbortMerge, _: Query) =>
    }
    statements("from resolve\nselect abort, ours, into") shouldMatch { case List(_: Query) =>
    }
    statements("from t\nrevert changeset 3\ncherry-pick changeset 4.1\nfrom u") shouldMatch {
      case List(_: Query, r: PickChangeset, p: PickChangeset, _: Query) =>
        (r.operation, r.version, r.ordinal) shouldBe ("revert", 3L, None)
        (p.operation, p.version, p.ordinal, p.from) shouldBe ("cherry-pick", 4L, Some(1), None)
    }
    statements("from revert\nselect changeset, cherry - pick") shouldMatch { case List(_: Query) =>
    }
    for bad <- Seq(
        "merge dev",
        "resolve docs/'a' using mine",
        "resolve docs/'a'",
        "abort merge x",
        "revert changeset x",
        "revert changeset 1e3",
        "revert changeset 1.9999999999",
        "rebase branch dev",
        "rebase branch dev onto"
      )
    do
      intercept[WvletLangException](parse(bad)).statusCode shouldBe StatusCode.SYNTAX_ERROR
    statements("from put\nselect remove") shouldMatch { case List(_: Query) =>
    }
    // A string argument is a table function call, as DuckDB's read_text('<path>')
    parse("from read_text('a.txt')").traverse { case t: TableRef =>
      fail(s"Unexpected table reference: ${t}")
    }
    intercept[WvletLangException](parse("remove docs/'a', other/'b'")).statusCode shouldBe
      StatusCode.SYNTAX_ERROR
    intercept[WvletLangException](parse("show diff in docs")).statusCode shouldBe
      StatusCode.SYNTAX_ERROR
  }

  test("should parse changes() since a subscription") {
    pinsOf(parse("from changes(orders, since: subscription 'etl')")) shouldBe
      List(Some(TablePin.Changes(0, since = Some("etl"))))
    print("from changes(orders, since: subscription 'etl', to: 9)").trim shouldBe
      "from changes(orders, since: subscription 'etl', to: 9)"
    for bad <- Seq(
        "from changes(orders, since: 'etl')",
        "from changes(orders, from: 1, since: subscription 'etl')"
      )
    do
      intercept[WvletLangException](parse(bad)).statusCode shouldBe StatusCode.SYNTAX_ERROR
    // advance and subscription stay plain names elsewhere
    statements("from advance\nselect advance, subscription") match
      case List(q: Query) =>
      case other          =>
        fail(s"Expected a query, got ${other}")
  }

  test("should keep branch usable as a name") {
    statements("use branch") shouldMatch { case List(_: UseSchema) =>
    }
    statements("from branch at branch b") shouldMatch { case List(Query(t: TableRef, _)) =>
      t.name.fullName shouldBe "branch"
      t.pin shouldBe Some(TablePin.AtBranch("b"))
    }
    statements("from branch") shouldMatch { case List(Query(t: TableRef, _)) =>
      t.pin shouldBe None
    }
  }

  test("should keep import of a module apart from import of a database") {
    statements("import a.b as x\nimport 'data/prod' as prod\nuse 'x.duckdb' as x") shouldMatch {
      case List(_: Import, d: AttachDatabase, u: AttachDatabase) =>
        d.alias.leafName shouldBe "prod"
        u.alias.leafName shouldBe "x"
    }
  }

  test("should import a database with the database keyword") {
    statements(
      "import database 'data/prod' as prod\nimport database\nimport database.x as y"
    ) shouldMatch { case List(d: AttachDatabase, m: Import, n: Import) =>
      d.path.unquotedValue shouldBe "data/prod"
      d.alias.leafName shouldBe "prod"
      m.importRef.fullName shouldBe "database"
      n.alias.map(_.leafName) shouldBe Some("y")
    }
  }

  test("should take a database alias from the path when as is omitted") {
    statements("""import 'data/mydb'
        |import database 's3://bucket/Sales/'
        |use 'archive.duckdb' with read_only: true
        |create database 'scratch' if not exists""".stripMargin) shouldMatch {
      case List(a: AttachDatabase, b: AttachDatabase, c: AttachDatabase, d: CreateDatabase) =>
        a.alias.leafName shouldBe "mydb"
        b.alias.leafName shouldBe "Sales"
        c.alias.leafName shouldBe "archive"
        c.options.size shouldBe 1
        d.alias.leafName shouldBe "scratch"
        d.ifNotExists shouldBe true
    }
    // The printer writes the alias out
    print("import 'data/mydb'").trim shouldBe "import database 'data/mydb' as mydb"
  }

  test("should ask for as when the path gives no plain name") {
    for p <- Seq("2024-sales", "my db", "data/sales.v2", "data/from", "postgres://h/db?x=1", "/") do
      intercept[WvletLangException] {
        parse(s"import database '${p}'")
      }.getMessage shouldContain "add as <alias>"
    intercept[WvletLangException] {
      parse("create database 'data/sales.v2'")
    }.getMessage shouldContain "add as <alias>"
  }

  test("should reject a version on a database") {
    for s <- Seq(
        "import 'data/prod' as prod at version 120",
        "use 'data/prod' as prod at snapshot s",
        "use prod at version 120",
        "use prod at snapshot month_close",
        "use branch at version 3",
        "use database prod at version 3"
      )
    do
      intercept[WvletLangException] {
        parse(s)
      }.getMessage shouldContain "takes no version"
  }

  test("should parse the explicit kinds of use") {
    statements("use database prod\nuse device gpu\nuse schema s\nuse s") shouldMatch {
      case List(d: UseDatabase, g: UseDevice, s: UseSchema, b: UseSchema) =>
        d.name.leafName shouldBe "prod"
        g.device.leafName shouldBe "gpu"
        s.explicit shouldBe true
        b.explicit shouldBe false
    }
  }

  test("should keep database and device usable as schema names") {
    statements("use database\nuse device") shouldMatch { case List(d: UseSchema, g: UseSchema) =>
      d.schema.fullName shouldBe "database"
      g.schema.fullName shouldBe "device"
    }
  }

  test("should reject use database, use device, and workspaces off the wvlet engine") {
    def compileToSQL(query: String): String =
      val unit     = CompilationUnit.fromWvletString(query)
      val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.DuckDB))
      val result   = compiler.compileSingleUnit(unit)
      GenSQL.generateSQL(unit)(using result.context)
    for s <- Seq(
        "use database prod",
        "use device gpu",
        "create workspace docs",
        "put 'a' to docs",
        "remove docs/'a'",
        "merge branch dev",
        "resolve docs/'a' using ours",
        "abort merge"
      )
    do
      intercept[WvletLangException] {
        compileToSQL(s)
      }.getMessage shouldContain "supported only by the wvlet engine"
  }

  test("should reject a version that isn't a number") {
    intercept[WvletLangException] {
      parse("from orders at version x")
    }.getMessage shouldContain "version number"
  }

  test("should parse the SQL forms") {
    def sqlPlan(text: String): LogicalPlan = ParserPhase.parseOnly(
      CompilationUnit.fromSqlString(text)
    )
    pinsOf(sqlPlan("select * from orders for version as of 120")) shouldBe
      List(Some(TablePin.AtVersion(120)))
    sqlPlan("create table a clone b") shouldMatch { case PackageDef(_, List(c: CloneTable), _, _) =>
      c.table.fullName shouldBe "a"
      c.source.fullName shouldBe "b"
    }
  }

  test("should generate FOR VERSION AS OF only for Trino") {
    sql("from orders at version 120", DBType.Trino) shouldContain "orders FOR VERSION AS OF 120"
    intercept[WvletLangException](sql("from orders at version 120", DBType.DuckDB))
      .statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    intercept[WvletLangException](sql("from orders at snapshot s", DBType.Trino))
      .statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    sql("create table a clone b", DBType.Snowflake) shouldContain "create table a clone b"
  }

end TablePinSyntaxTest
