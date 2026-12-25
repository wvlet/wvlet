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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.embedded.WvletEmbed
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.connector.SqlConnectorProvider
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

/**
  * L-Store databases through the syntax: `create database` / `import '<path>' as x`, `use x`, reads
  * `at version` and `at snapshot`, `create snapshot`, `create table ... clone`, and the `system.*`
  * relations
  */
class LogDatabaseTest extends UniTest:
  private def newWarehouse(): String =
    s"target/engine-warehouse/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

  // Runs a whole script in a new session of a connector whose tables live in L-Store database
  // `w`. The script compiles before it runs, without the session's catalog
  private def run(
      w: String,
      query: String,
      others: List[ConnectorConfig] = Nil,
      onCli: Boolean = false
  ): QueryResult =
    val config = ConnectorConfig(
      name = "wvlet",
      `type` = "wvlet",
      default = true,
      properties = Map("lstore" -> w)
    )
    val profile  = Profile("test", config :: others)
    val workEnv  = WorkEnv(".", logLevel = LogLevel.WARN)
    val compiler = Compiler(
      CompilerOptions(sourceFolders = List("."), workEnv = workEnv, dbType = DBType.Wvlet)
    )
    val unit   = CompilationUnit.fromWvletString(query)
    val result = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    val ctx = result
      .context
      .withCompilationUnit(unit)
      .withDebugRun(true)
      .newContext(Symbol.NoSymbol)
    val provider = ConnectorProvider(workEnv)
    // The JVM command line runs scripts on QueryExecutor, and the other clients on PlanExecutor
    val executor =
      if onCli then
        QueryExecutor(provider, profile, workEnv)
      else
        PlanExecutor(SqlConnectorProvider(profile), profile, workEnv)
    try
      val result = executor.execute(ExecutionPlanner.plan(unit, ctx), ctx)
      result.getError.foreach(e => throw e)
      result
    finally
      executor.close()
      provider.close()

  end run

  // Each query of an embedded engine compiles against the session's catalog, after the earlier
  // statements ran, so attached tables and pinned reads are typed at compile time
  private def withEngine[A](body: WvletEmbed => A): A =
    val e = WvletEmbed.open(".")
    try body(e)
    finally e.close()

  private def rows(e: WvletEmbed, q: String): Seq[Seq[Any]] = e.query(q).rows

  private def prodAndDev(e: WvletEmbed): (String, String) =
    val prod = newWarehouse()
    val dev  = newWarehouse()
    e.query(s"create database '${prod}' as prod")
    e.query(s"create database '${dev}' as dev")
    e.query("from [[1, 'a'], [2, 'b']] as t(id, name)\nsave to prod.main.orders")
    e.query("from [[1, 'x']] as t(id, label)\nsave to dev.main.labels")
    e.query("from [[3, 'c']] as t(id, name)\nappend to prod.main.orders")
    (prod, dev)

  test("call methods on the columns of a database that the script opens") {
    val fx = newWarehouse()
    withEngine { e =>
      e.query(s"create database '${fx}' as fx")
      e.query(
        "from [['apple', 1, '2026-01-05':date], ['bee', 2, '2025-03-01':date]] as t(x, n, d)\n" +
          "save to fx.main.t"
      )
    }
    def script(open: String, query: String, onCli: Boolean): QueryResult = run(
      newWarehouse(),
      s"${open}\n\n${query}",
      onCli = onCli
    )
    val opens = Seq(
      s"create database '${fx}' as fx if not exists\nuse fx",
      s"import database '${fx}' as fx\nuse fx"
    )
    val queries = Seq(
      "from t where x.like('a%')\nselect x, n\ntest _.rows should be [['apple', 1]]",
      "from t where x.in('bee', 'c')\nselect n\ntest _.rows should be [[2]]",
      "from t select d.extract('year') as y\norder by y\ntest _.rows should be [[2025], [2026]]",
      "from t group by x.substring(1, 1) as c\nagg n.sum as s\norder by c\ntest _.rows should be [['a', 1], ['b', 2]]"
    )
    val more = Seq(
      "from t where x.like('a%')\nselect n\nsave to u\n\nfrom u\ntest _.rows should be [[1]]",
      "model m = {\n  from t where x.like('b%') select n\n}\n\nfrom m\ntest _.rows should be [[2]]",
      "model m = {\n  from t\n}\n\nfrom m\nwhere x.like('b%')\nselect n\ntest _.rows should be [[2]]",
      "model m = {\n  from t\n}\n\nfrom m\nwhere x.like('b%')\nselect n\nsave to u\n\nfrom u\ntest _.rows should be [[2]]",
      "from t as a\njoin t as b on a.n = b.n\nwhere a.x.like('b%')\nselect b.n\ntest _.rows should be [[2]]"
    )
    for onCli <- Seq(true, false) do
      for
        o <- opens
        q <- queries ++ more
      do
        script(o, q, onCli)
      // Without a test, the last query takes the path that shows its rows
      script(opens.head, "from t where x.like('a%')\nselect n", onCli).toPrettyBox() shouldContain
        "│   1 │"
      script(opens.head, "explain from t where x.like('a%')", onCli)
      // The default database of the connector isn't open either when the script compiles
      queries.foreach(q => run(fx, q, onCli = onCli))
      def fails(query: String): WvletLangException = intercept[WvletLangException](
        script(opens.head, query, onCli)
      )
      fails("from t where x.no_such('a')").statusCode shouldBe StatusCode.FUNCTION_NOT_FOUND
      fails("from t where n.like('a%')").getMessage shouldContain "like"
      fails("from w where x.like('a%')").statusCode shouldBe StatusCode.TABLE_NOT_FOUND
  }

  test("join tables of two databases") {
    withEngine { e =>
      prodAndDev(e)
      rows(
        e,
        """from prod.main.orders as o
          |join dev.main.labels as l on o.id = l.id
          |select o.name, l.label""".stripMargin
      ) shouldBe Seq(Seq("a", "x"))
    }
  }

  test("read a table at a version next to the latest") {
    withEngine { e =>
      prodAndDev(e)
      rows(e, "from prod.main.orders at version 1\norder by id\nselect id") shouldBe
        Seq(Seq(1L), Seq(2L))
      rows(
        e,
        """from prod.main.orders as cur
          |join prod.main.orders at version 1 as old on cur.id = old.id
          |agg _.count as n""".stripMargin
      ) shouldBe Seq(Seq(2L))
      rows(e, "from prod.main.orders\nagg _.count as n") shouldBe Seq(Seq(3L))
      // Column references qualified by the table name still resolve
      rows(e, "from prod.main.orders at version 1\nwhere orders.id = 2\nselect name") shouldBe
        Seq(Seq("b"))
      val err = intercept[WvletLangException] {
        e.query("from prod.main.orders at version 9")
      }
      err.getMessage shouldContain "Version 9"
    }
  }

  test("import a database and use it as the current one") {
    val (prod, _) = withEngine(prodAndDev)
    withEngine { e =>
      e.query(s"import '${prod}' as prod")
      e.query(s"import '${prod}' as before")
      rows(e, "from before.main.orders at version 1\nagg _.count as n") shouldBe Seq(Seq(2L))
      rows(e, "from prod.main.orders\nagg _.count as n") shouldBe Seq(Seq(3L))
      // `use` switches the current database: names without a catalog part resolve in it
      e.query("use prod")
      rows(e, "from orders\nagg _.count as n") shouldBe Seq(Seq(3L))
      rows(e, "from main.orders at version 1\nagg _.count as n") shouldBe Seq(Seq(2L))
      e.query("from [[4, 'd']] as t(id, name)\nappend to orders")
      rows(e, "from prod.main.orders\nagg _.count as n") shouldBe Seq(Seq(4L))
      rows(e, "from system.catalogs\norder by alias\nselect alias, current") shouldBe
        Seq(Seq("before", false), Seq("prod", true))
      // Snapshots, branches, and catalog relations act on the current database
      e.query("create snapshot month_close")
      rows(e, "from system.snapshots\nselect name") shouldBe Seq(Seq("month_close"))
      e.query("create branch exp")
      rows(e, "show branches\norder by name\nselect name") shouldBe Seq(Seq("exp"), Seq("main"))
      // The connector's own catalog name returns to its database
      e.query("use wvlet")
      intercept[WvletLangException] {
        e.query("from orders")
      }
      // The explicit form names the kind
      e.query("use database prod")
      rows(e, "from orders\nagg _.count as n") shouldBe Seq(Seq(4L))
      e.query("use database wvlet")
      e.query("use database wvlet")
      intercept[WvletLangException] {
        e.query("from orders")
      }
      val missing = intercept[WvletLangException] {
        e.query("use database nope")
      }
      missing.statusCode shouldBe StatusCode.CATALOG_NOT_FOUND
      missing.getMessage shouldContain "import database '<path>' as nope"
      // A database takes no version: reads do
      intercept[WvletLangException] {
        e.query(s"import '${prod}' as old at version 1")
      }.getMessage shouldContain "from <table> at version 1"
      intercept[WvletLangException] {
        e.query("use prod at version 1")
      }.getMessage shouldContain "takes no version"
    }
  }

  test("reject a database alias that names a connector of the profile") {
    val w        = newWarehouse()
    val prod     = newWarehouse()
    val prodConn = ConnectorConfig(name = "prod", `type` = "wvlet")
    List(s"create database '${prod}' as prod", s"import '${w}' as PROD").foreach { stmt =>
      val e = intercept[WvletLangException] {
        run(w, stmt, List(prodConn))
      }
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage shouldContain "names a connector of the profile"
    }
    LogWarehouse.exists(prod) shouldBe false
    // Another alias works, and the connector stays reachable by its name
    run(
      w,
      s"""create database '${prod}' as prod_db
         |use database prod_db
         |from [[1]] as t(id)
         |save to orders
         |from prod_db.main.orders
         |test _.size should be 1""".stripMargin,
      List(prodConn)
    )
    run(w, "use connector prod\nfrom [[1]] as t(id)\ntest _.size should be 1", List(prodConn))
  }

  test("refuse a missing database, a taken alias, and an unknown catalog in a write") {
    withEngine { e =>
      val missing = intercept[WvletLangException] {
        e.query(s"import '${newWarehouse()}' as nothing")
      }
      missing.statusCode shouldBe StatusCode.CATALOG_NOT_FOUND
      val path = newWarehouse()
      e.query(s"create database '${path}' as prod")
      intercept[WvletLangException] {
        e.query(s"create database '${path}' as again")
      }.getMessage shouldContain "exists"
      intercept[WvletLangException] {
        e.query(s"import '${path}' as prod")
      }.getMessage shouldContain "imported already"
      // A taken alias fails before the new database is made
      val other = newWarehouse()
      intercept[WvletLangException] {
        e.query(s"create database '${other}' as prod")
      }.getMessage shouldContain "imported already"
      LogWarehouse.exists(other) shouldBe false
      intercept[WvletLangException] {
        e.query("from [[1]] as t(id)\nsave to nowhere.main.t")
      }.statusCode shouldBe StatusCode.CATALOG_NOT_FOUND
    }
  }

  test("create a database if not exists, or import the one in the folder") {
    val w = newWarehouse()
    withEngine { e =>
      e.query(s"create database '${w}' as dev if not exists")
      e.query("from [[1], [2]] as t(id)\nsave to dev.main.t")
      // Running the same statement again in the session is a no-op
      e.query(s"create database '${w}/' as dev if not exists")
      // A taken alias still fails
      intercept[WvletLangException] {
        e.query(s"create database '${newWarehouse()}' as dev if not exists")
      }.getMessage shouldContain "imported already"
    }
    // A later run opens the database with its tables
    withEngine { e =>
      e.query(s"create database '${w}' as dev if not exists")
      rows(e, "from dev.main.t\nselect id\norder by id") shouldBe Seq(Seq(1), Seq(2))
    }
    LogWarehouse.exists(w) shouldBe true
    // A path that is a file still fails
    val file = java.nio.file.Files.createTempFile("wvlet-lstore", ".txt")
    try withEngine { e =>
        intercept[WvletLangException] {
          e.query(s"create database '${file}' as f if not exists")
        }.getMessage shouldContain "not files"
      }
    finally java.nio.file.Files.deleteIfExists(file)
  }

  test("read a database created in the same script at a version") {
    withEngine { e =>
      // One query: the script compiles before create database and use run
      val script =
        s"""create database '${newWarehouse()}' as db
           |from [[1]] as t(id)
           |save to db.t
           |from [[2]] as t(id)
           |append to db.t
           |from db.t at version 1
           |test _.rows should be [[1]]
           |use db
           |from t at version 1
           |""".stripMargin
      rows(e, script) shouldBe Seq(Seq(1))
    }
  }

  test("name a database's tables <alias>.<table> and list databases with show") {
    withEngine { e =>
      e.query(s"create database '${newWarehouse()}' as mydb")
      e.query("from [[1], [2]] as t(id)\nsave to mydb.lineitem")
      rows(e, "from system.catalogs\nselect alias, version") shouldBe Seq(Seq("mydb", 1L))
      rows(e, "from mydb.lineitem\nagg _.count as n") shouldBe Seq(Seq(2L))
      rows(e, "from mydb.main.lineitem\nagg _.count as n") shouldBe Seq(Seq(2L))
      e.query("from [[1]] as t(id)\nsave to own")

      rows(e, "show catalogs") shouldBe Seq(Seq("wvlet"), Seq("mydb"), Seq("tpch"), Seq("tpcds"))
      rows(e, "show databases") shouldBe Seq(Seq("wvlet"), Seq("mydb"), Seq("tpch"), Seq("tpcds"))
      rows(e, "show schemas") shouldBe
        Seq(Seq("wvlet", "main"), Seq("mydb", "main"), Seq("mydb", "system"))
      rows(e, "show schemas in mydb") shouldBe Seq(Seq("mydb", "main"), Seq("mydb", "system"))
      val relations = Seq(
        "changesets",
        "columns",
        "commits",
        "dropped_tables",
        "partition_set_stats",
        "partition_sets",
        "partition_stats",
        "partitions",
        "roots",
        "schemas",
        "snapshots",
        "subscriptions",
        "tables"
      )
      rows(e, "show tables in mydb.system") shouldBe relations.map(Seq(_))
      rows(e, "show tables in mydb.system\nwhere name like 'partition%'").map(_.head) shouldBe
        relations.filter(_.startsWith("partition"))
      rows(e, "show tables in system") shouldBe Seq(Seq("catalogs"))
      rows(e, "show tables in mydb") shouldBe Seq(Seq("lineitem"))
      rows(e, "show tables in mydb.main") shouldBe Seq(Seq("lineitem"))
      rows(e, "show tables") shouldBe Seq(Seq("own"))
      // After `use`, show tables lists the current database
      e.query("use mydb")
      rows(e, "show tables") shouldBe Seq(Seq("lineitem"))
      rows(e, "show tables in system") shouldBe
        (Seq("branches", "catalogs") ++ relations).sorted.map(Seq(_))
      rows(e, "from mydb.lineitem\nagg _.count as n") shouldBe Seq(Seq(2L))
      e.query("use database wvlet")
      rows(e, "show tables in wvlet.main") shouldBe Seq(Seq("own"))
    }
  }

  test("import a database with the database keyword and the alias its folder name gives") {
    val dir = newWarehouse()
    withEngine { e =>
      e.query(s"create database '${dir}/sales' if not exists")
      e.query("from [[1], [2]] as t(id)\nsave to sales.t")
      // The default alias collides like a written one, and the error says to choose another
      val main =
        intercept[WvletLangException] {
          e.query(s"create database '${dir}/main'")
        }.getMessage
      main shouldContain "names a schema of connector"
      main shouldContain "as <alias>"
    }
    withEngine { e =>
      e.query(s"import database '${dir}/sales'")
      rows(e, "from sales.t\nagg _.count as n") shouldBe Seq(Seq(2L))
      e.query(s"import database '${dir}/sales/' as s2")
      rows(e, "from s2.t\nagg _.count as n") shouldBe Seq(Seq(2L))
    }
  }

  test("refuse a database alias and a schema of the same name") {
    withEngine { e =>
      e.query("create schema s1")
      intercept[WvletLangException] {
        e.query(s"create database '${newWarehouse()}' as s1")
      }.getMessage shouldContain "names a schema of connector"
      // The connector's default schema too, or `main.t` would read the database
      intercept[WvletLangException] {
        e.query(s"create database '${newWarehouse()}' as main")
      }.getMessage shouldContain "names a schema of connector"
      e.query(s"create database '${newWarehouse()}' as mydb")
      intercept[WvletLangException] {
        e.query("create schema mydb")
      }.getMessage shouldContain "would hide database mydb"
    }
  }

  test("list the system relations of the connector's L-Store database with show") {
    run(
      newWarehouse(),
      """from [[1]] as t(id)
        |save to s
        |
        |show schemas
        |where name = 'system'
        |test _.rows should be [['wvlet', 'system']]
        |
        |show tables in system
        |where name in ('branches', 'catalogs', 'commits', 'tables')
        |test _.rows should be [['branches'], ['catalogs'], ['commits'], ['tables']]
        |
        |show tables in wvlet.system
        |where name in ('catalogs', 'commits', 'tables')
        |test _.rows should be [['commits'], ['tables']]
        |""".stripMargin
    )
  }

  test("keep the tables of a schema named system in show tables") {
    withEngine { e =>
      e.query("create schema system")
      e.query("from [[1]] as t(id)\nsave to system.mine")
      rows(e, "show tables in system") shouldBe Seq(Seq("catalogs"), Seq("mine"))
    }
  }

  test("name versions with snapshots, clone tables, and query the catalog's relations") {
    val w = newWarehouse()
    run(
      w,
      """from [[1]] as t(id)
        |save to s
        |
        |create snapshot first
        |
        |from [[2]] as t(id)
        |append to s
        |
        |from s at snapshot first
        |test _.rows should be [[1]]
        |
        |create table s2 clone s at version 1
        |from [[5]] as t(id)
        |append to s2
        |
        |from s2
        |order by id
        |test _.rows should be [[1], [5]]
        |
        |from s
        |order by id
        |test _.rows should be [[1], [2]]
        |
        |from system.snapshots
        |select name, version
        |test _.rows should be [['first', 1]]
        |
        |from system.tables
        |order by name
        |select name
        |test _.rows should be [['s'], ['s2']]
        |
        |from system.tables at version 1
        |select name
        |test _.rows should be [['s']]
        |""".stripMargin
    )
    // Snapshots last across sessions
    run(w, "from s at snapshot first\ntest _.rows should be [[1]]")
  }

  test("list the versions that changed a table with show versions") {
    val w = newWarehouse()
    run(
      w,
      """from [[1], [2]] as t(id)
        |save to s
        |from [[9]] as t(id)
        |save to other
        |from [[3]] as t(id)
        |append to s
        |from s
        |where id = 1
        |delete
        |from [[4]] as t(id)
        |save to s
        |
        |show versions in s
        |select version, change, row_count, author is not null
        |test _.rows should be [
        |  [5, 'replace', 1, true],
        |  [4, 'update', 2, true],
        |  [3, 'append', 3, true],
        |  [1, 'create', 2, true]
        |]
        |
        |create table s2 clone s at version 3
        |show versions in s2
        |select version, change, row_count
        |test _.rows should be [[6, 'create', 3]]
        |
        |from system.tables
        |order by name
        |select name, version, row_count
        |test _.rows should be [['other', 2, 1], ['s', 5, 1], ['s2', 6, 3]]
        |""".stripMargin
    )
    // Later sessions see the same history
    run(w, "show versions in s\nselect version\ntest _.rows should be [[5], [4], [3], [1]]")
    // A delete that rewrites every file is still an update; schema changes and renames are named
    run(
      w,
      """from [[1], [2]] as t(id)
        |save to u
        |from u
        |where id = 1
        |delete
        |reshape u { add c: int }
        |rename table u to u2
        |
        |show versions in u2
        |select change, row_count
        |test _.rows should be [['rename', 1], ['alter', 1], ['update', 1], ['create', 2]]
        |""".stripMargin
    )
    intercept[WvletLangException] {
      run(w, "show versions in missing")
    }.getMessage shouldContain "missing"
  }

  test("describe a table right after another query") {
    withEngine { e =>
      e.query(s"create database '${newWarehouse()}' as db\nuse db")
      e.query("from [[1, 'a']] as t(id, name)\nsave to s")
      rows(e, "show tables\ndescribe s").map(_.head) shouldBe Seq("id", "name")
    }
  }

  test("keep at, version, snapshot, and database usable as names") {
    val w = newWarehouse()
    run(
      w,
      """from [[1, 2, 3, 4]] as t(at, version, snapshot, database)
        |save to version
        |
        |from version
        |select at, version, snapshot, database
        |test _.rows should be [[1, 2, 3, 4]]
        |
        |from version at version 1
        |select version
        |test _.rows should be [[2]]
        |""".stripMargin
    )
  }

end LogDatabaseTest
