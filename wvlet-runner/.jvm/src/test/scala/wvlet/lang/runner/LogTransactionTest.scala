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
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.embedded.WvletEmbed
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.model.DataType
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

/** `transaction { … }` blocks on L-Store databases: stage, audit with `test`, commit or discard */
class LogTransactionTest extends UniTest:
  private def newWarehouse(): String =
    s"target/engine-warehouse/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

  private def withEngine[A](body: WvletEmbed => A): A =
    val e = WvletEmbed.open(".")
    try body(e)
    finally e.close()

  private def rows(e: WvletEmbed, q: String): Seq[Seq[Any]] = e.query(q).rows

  // The latest version of the database at `path`
  private def head(path: String): Long = LogWarehouse.open(path).head

  private def withProd[A](body: (WvletEmbed, String) => A): A = withEngine { e =>
    val prod = newWarehouse()
    e.query(s"create database '${prod}' as prod")
    e.query("from [[1, 'a']] as t(id, name)\nsave to prod.main.orders")
    body(e, prod)
  }

  private def tableNames(e: WvletEmbed): Seq[Any] = rows(
    e,
    "from prod.system.tables\nselect name\norder by name"
  ).map(_.head)

  test("commit several tables at one version") {
    withProd { (e, prod) =>
      val before = head(prod)
      e.query("""transaction {
          |  from [[2, 'b']] as t(id, name)
          |  append to prod.main.orders
          |
          |  from prod.main.orders
          |  select id
          |  save to prod.main.order_ids
          |}""".stripMargin)
      head(prod) shouldBe before + 1
      rows(e, "from prod.main.order_ids\norder by id") shouldBe Seq(Seq(1L), Seq(2L))
      rows(e, "from prod.main.orders\nagg _.count as n") shouldBe Seq(Seq(2L))
      // Neither change is visible at the version before the block
      rows(e, s"from prod.main.orders at version ${before}\nagg _.count as n") shouldBe Seq(Seq(1L))
      intercept[WvletLangException] {
        e.query(s"from prod.main.order_ids at version ${before}")
      }
    }
  }

  test("let tests in the block read the staged writes, and publish nothing when one fails") {
    withProd { (e, prod) =>
      val before = head(prod)
      val err    = intercept[WvletLangException] {
        e.query("""transaction {
            |  from [[2, 'b']] as t(id, name)
            |  append to prod.main.orders
            |
            |  from prod.main.orders
            |  select id
            |  save to prod.main.order_ids
            |
            |  -- passes: the block reads its own writes
            |  from prod.main.order_ids
            |  test _.size should be 2
            |
            |  from prod.main.orders
            |  test _.size should be 5
            |}""".stripMargin)
      }
      err.getMessage shouldContain "should be 5"
      head(prod) shouldBe before
      rows(e, "from prod.main.orders\nagg _.count as n") shouldBe Seq(Seq(1L))
      tableNames(e) shouldBe Seq("orders")
      intercept[WvletLangException] {
        e.query("from prod.main.order_ids")
      }
    }
  }

  test("discard every staged write on an error") {
    withProd { (e, prod) =>
      val before = head(prod)
      intercept[WvletLangException] {
        e.query("""transaction {
            |  from [[9]] as t(id)
            |  save to prod.main.staged
            |
            |  from prod.main.orders
            |  delete
            |
            |  from prod.main.no_such_table
            |  save to prod.main.other
            |}""".stripMargin)
      }
      head(prod) shouldBe before
      tableNames(e) shouldBe Seq("orders")
      rows(e, "from prod.main.orders\nselect name") shouldBe Seq(Seq("a"))
    }
  }

  test("commit drops, renames, and deletes with the writes") {
    withProd { (e, prod) =>
      e.query("from [[7]] as t(id)\nsave to prod.main.scratch")
      val before = head(prod)
      e.query("""transaction {
          |  drop table prod.main.scratch
          |
          |  from prod.main.orders
          |  where id = 1
          |  delete
          |
          |  from [[3, 'c']] as t(id, name)
          |  append to prod.main.orders
          |}""".stripMargin)
      head(prod) shouldBe before + 1
      tableNames(e) shouldBe Seq("orders")
      rows(e, "from prod.main.orders\nselect id") shouldBe Seq(Seq(3L))
    }
  }

  test("keep writes outside one L-Store database out of a block") {
    withProd { (e, _) =>
      e.query(s"create database '${newWarehouse()}' as dev")
      intercept[WvletLangException] {
        e.query("""transaction {
            |  from [[1]] as t(id)
            |  save to prod.main.a
            |  from [[1]] as t(id)
            |  save to dev.main.b
            |}""".stripMargin)
      }.getMessage shouldContain "one database"
      intercept[WvletLangException] {
        e.query("transaction {\n  from [[1]] as t(id)\n  save to memory_table\n}")
      }.getMessage shouldContain "L-Store"
      tableNames(e) shouldBe Seq("orders")
    }
  }

  // A session with its own L-Store database, and a context to run its statements in
  private def session(path: String): (WvletEngineSession, Context) =
    val config = ConnectorConfig(
      name = "wvlet",
      `type` = "wvlet",
      default = true,
      properties = Map("lstore" -> path)
    )
    val workEnv  = WorkEnv(".", logLevel = LogLevel.WARN)
    val compiler = Compiler(
      CompilerOptions(sourceFolders = List("."), workEnv = workEnv, dbType = DBType.Wvlet)
    )
    val unit   = CompilationUnit.fromWvletString("select 1")
    val result = compiler.compileSingleUnit(unit)
    val ctx    = result.context.withCompilationUnit(unit).newContext(Symbol.NoSymbol)
    (WvletEngineSession(config, "."), ctx)

  private val idColumn = Seq("id" -> DataType.LongType)

  test("refuse to create or drop a branch in a block, which a rollback couldn't undo") {
    withProd { (e, prod) =>
      e.query("use database prod")
      e.query("create branch kept")
      val before = head(prod)
      Seq("create branch fresh", "drop branch kept").foreach { statement =>
        val error = intercept[WvletLangException](e.query(s"""transaction {
              |  from [[2, 'b']] as t(id, name)
              |  append to orders
              |
              |  ${statement}
              |}""".stripMargin))
        error.getMessage shouldContain
          s"${statement.split(" ").take(2).mkString(" ")} can't run inside a transaction block"
      }
      head(prod) shouldBe before
      rows(e, "from system.branches\nselect name\norder by name").map(_.head) shouldBe
        Seq("kept", "main")
      // Outside a block, both work
      e.query("create branch fresh")
      e.query("drop branch kept")
      rows(e, "from system.branches\nselect name\norder by name").map(_.head) shouldBe
        Seq("fresh", "main")
    }
  }

  test("re-run a block after a conflict with a concurrent commit") {
    val path         = newWarehouse()
    val (s, ctx)     = session(path)
    val (other, oct) = session(path)
    given Context    = ctx
    s.replaceTableWithRows("t", idColumn, Seq(Seq(1L)))
    var attempts = 0
    s.transaction(rollback = false) { block =>
      attempts += 1
      if attempts == 1 then
        // Commits a save to of t after the version the block started on
        other.replaceTableWithRows("t", idColumn, Seq(Seq(2L)))(using oct)
      block.replaceTableWithRows("t", idColumn, Seq(Seq(3L), Seq(4L)))
      true
    }
    attempts shouldBe 2
    s.rowCount("t") shouldBe Some(2L)
  }

  test("report a conflict that persists after the re-runs") {
    val path         = newWarehouse()
    val (s, ctx)     = session(path)
    val (other, oct) = session(path)
    given Context    = ctx
    s.replaceTableWithRows("t", idColumn, Seq(Seq(1L)))
    var attempts = 0
    val err      = intercept[WvletLangException] {
      s.transaction(rollback = false) { block =>
        attempts += 1
        other.replaceTableWithRows("t", idColumn, Seq(Seq(10L + attempts)))(using oct)
        block.replaceTableWithRows("t", idColumn, Seq(Seq(3L)))
        true
      }
    }
    err.statusCode shouldBe StatusCode.COMMIT_CONFLICT
    attempts shouldBe 1 + WvletEngineSession.TransactionRetries
    // The table shows the other session's last commit
    val rows = s.engine.catalog.find("t").get.scan(ScanSpec()).toList
    rows.flatMap(b => (0 until b.size).map(b.column(0).get(_).toString.toLong)) shouldBe
      List(10L + attempts)
  }

  test("read the tables of a build at the version its writes are checked against") {
    val path         = newWarehouse()
    val (s, ctx)     = session(path)
    val (other, oct) = session(path)
    given Context    = ctx
    s.replaceTableWithRows("t", idColumn, Seq(Seq(1L)))
    s.rowCount("t") shouldBe Some(1L)
    other.replaceTableWithRows("t", idColumn, Seq(Seq(1L), Seq(2L)))(using oct)
    other.replaceTableWithRows("u", idColumn, Seq(Seq(1L)))(using oct)
    s.beginBuild()
    try
      val seen = s.engine.catalog.find("t").get.scan(ScanSpec())
      seen.map(_.size).sum shouldBe 2
      s.engine.catalog.find("u").isDefined shouldBe true
    finally
      s.finishBuild(publish = false)
  }

  test("discard a rolled-back block") {
    val path      = newWarehouse()
    val (s, ctx)  = session(path)
    given Context = ctx
    s.replaceTableWithRows("t", idColumn, Seq(Seq(1L)))
    val before = head(path)
    s.transaction(rollback = true) { block =>
      block.replaceTableWithRows("u", idColumn, Seq(Seq(1L)))
      block.hasTable("u") shouldBe true
      s.hasTable("u") shouldBe false
      true
    }
    head(path) shouldBe before
    s.hasTable("u") shouldBe false
  }

  test("stop a for-loop in the block on its staged writes, and commit once") {
    withProd { (e, prod) =>
      val before = head(prod)
      e.query("""transaction {
          |  from [[0, 9]] as t(pass, changed)
          |  save to prod.main.passes
          |
          |  for p in range(1, 10) until (from prod.main.passes where pass = p and changed = 0) {
          |    from [[p, if p >= 3 then 0 else 1]] as t(pass, changed)
          |    append to prod.main.passes
          |  }
          |}""".stripMargin)
      head(prod) shouldBe before + 1
      rows(e, "from prod.main.passes\nselect pass\norder by pass") shouldBe
        Seq(Seq(0L), Seq(1L), Seq(2L), Seq(3L))
    }
  }

end LogTransactionTest
