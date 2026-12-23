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

import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.LazyCatalog
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.connector.KeyBound
import wvlet.lang.connector.KeyBounds
import wvlet.lang.connector.KeyedTable
import wvlet.lang.model.DataType
import wvlet.lang.oltp.StoreLock
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.connector.KeyAccess
import wvlet.lang.runner.connector.KeyFilters
import wvlet.lang.runner.connector.KeyedFragmentSource
import wvlet.lang.runner.connector.SharedKeyedTransaction
import wvlet.lang.runner.engine.WvletEngineConnector
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

/** Wvlet queries reading the tables of an `oltp` connector on the wvlet engine */
class OltpSourceQueryTest extends UniTest:
  private val workEnv = WorkEnv()
  private val engine  = ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true)
  private val app     = ConnectorConfig(
    name = "app",
    `type` = "oltp",
    properties = Map(
      "ddl" -> """create table accounts (id bigint primary key, name text, balance bigint);
          |create index on accounts (name);
          |create table stock (w_id int, item text, qty int, primary key (w_id, item));
          |""".stripMargin
    )
  )

  private val profile  = Profile(name = "dev", connectors = Seq(engine, app))
  private val provider = ConnectorProvider(workEnv)
  private val executor = QueryExecutor(provider, profile, workEnv)
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = List("."), workEnv = workEnv, catalog = Some("memory"))
  )

  profile
    .connectors
    .foreach { c =>
      val catalogName = c.catalog.getOrElse(c.name)
      compiler.addConnectorCatalog(
        c.name,
        LazyCatalog(
          catalogName,
          c.dbType,
          () => ConnectorCatalogs.catalogOf(provider.getConnector(c), c, catalogName, "main")
        ),
        "main"
      )
    }

  compiler.setDefaultCatalog(
    ConnectorCatalogs.catalogOf(provider.getConnector(engine), engine, "wvlet", "main")
  )

  compiler.setDefaultSchema("main")

  private val store = provider.getConnector(app).keyedTables.get

  locally {
    val t = store.begin()
    Seq((1L, "alice", 100L), (2L, "bob", 200L), (3L, "carol", 300L), (4L, "dave", 400L)).foreach {
      (id, n, b) =>
        t.put("accounts", Array(id, n, b))
    }
    Seq((1, "a", 10), (1, "ab", 11), (1, "b", 12), (2, "a", 20)).foreach { (w, i, q) =>
      t.put("stock", Array(w, i, q))
    }
    t.commit()
  }

  override def afterAll: Unit =
    executor.close()
    provider.close()

  private def run(statement: String): String =
    val unit   = CompilationUnit.fromWvletString(statement)
    val result = compiler.compileSingleUnit(unit)
    executor.executeSingle(unit, result.context).toTSV

  private def rows(statement: String): Seq[String] = run(statement).linesIterator.drop(1).toSeq

  test("should look up a row by its primary key") {
    rows("from app.accounts where id = 2 select name, balance") shouldBe Seq("bob\t200")
  }

  test("should read a key range and an index") {
    rows("from app.accounts where id between 2 and 3 select name order by name") shouldBe
      Seq("bob", "carol")
    rows("from app.accounts where id > 3 select name") shouldBe Seq("dave")
    rows("from app.accounts where name = 'carol' select id") shouldBe Seq("3")
  }

  test("should read a prefix of a key of several columns") {
    rows("from app.stock where w_id = 1 and item >= 'ab' select item order by item") shouldBe
      Seq("ab", "b")
    rows("from app.stock where w_id = 2 and item = 'a' select qty") shouldBe Seq("20")
    rows("from app.stock where w_id > 1 select item") shouldBe Seq("a")
    rows("from app.stock where w_id <= 1 select count(*) as n") shouldBe Seq("3")
    rows("from app.stock where w_id < 1 select count(*) as n") shouldBe Seq("0")
    rows("from app.stock where w_id = 1 and item > 'a' and item < 'b' select item") shouldBe
      Seq("ab")
  }

  test("should aggregate and join OLTP tables on the engine") {
    rows("from app.accounts select sum(balance) as total") shouldBe Seq("1000")
    rows("""from app.stock
        |join app.accounts on stock.w_id = accounts.id
        |group by accounts.name
        |select accounts.name, sum(stock.qty) as qty
        |order by accounts.name""".stripMargin) shouldBe Seq("alice\t33", "bob\t20")
  }

  test("should drop staged OLTP tables after the query") {
    rows("from app.accounts where id = 1 select name") shouldBe Seq("alice")
    provider.getConnector(engine) match
      case w: WvletEngineConnector =>
        w.session.tableNames.filter(_.startsWith("__wv_src_")) shouldBe Nil
      case other =>
        fail(s"Unexpected engine connector: ${other}")
  }

  test("should read OLTP tables through a model") {
    rows("""model rich = {
        |  from app.accounts where balance >= 200 select id, name
        |}
        |from rich select name order by name""".stripMargin) shouldBe Seq("bob", "carol", "dave")
    rows("""model by_id(k: long) = {
        |  from app.accounts where id = k select name
        |}
        |from by_id(3)""".stripMargin) shouldBe Seq("carol")
  }

  test("should save rows read from an OLTP table") {
    run("from app.accounts where balance >= 300 select id, name save to oltp_saved")
    rows("from oltp_saved select name order by name") shouldBe Seq("carol", "dave")
    run("from app.accounts where id = 1 select id, name append to oltp_saved")
    rows("from oltp_saved select count(*) as n") shouldBe Seq("3")
    provider.getConnector(engine) match
      case w: WvletEngineConnector =>
        w.session.tableNames.filter(_.startsWith("__wv_src_")) shouldBe Nil
      case other =>
        fail(s"Unexpected engine connector: ${other}")
  }

  test("should derive key bounds only from literals of the key's type") {
    val stock = KeyedTable(
      "stock",
      Seq("w_id" -> DataType.IntType, "item" -> DataType.StringType, "qty" -> DataType.IntType),
      Seq("w_id", "item")
    )
    def bounds(cond: String): KeyBounds =
      val unit = CompilationUnit.fromWvletString(s"from app.stock where ${cond}")
      var b    = KeyBounds.all
      compiler.compileSingleUnit(unit)
      unit
        .resolvedPlan
        .traverse { case f: wvlet.lang.model.plan.Filter =>
          b = KeyFilters.boundsOf(f.filterExpr, stock)
        }
      b
    bounds("w_id = 1 and item = 'x'") shouldBe KeyBounds(Seq(1, "x"))
    // Text sorts as UTF-8 bytes in keys but as UTF-16 in the engine, so ranges on it don't narrow
    bounds("1 = w_id and item < 'x'") shouldBe KeyBounds(Seq(1))
    bounds("w_id between 1 and 3") shouldBe
      KeyBounds(Nil, Some(KeyBound(1, true)), Some(KeyBound(3, true)))
    bounds("w_id > 1 and w_id <= 3") shouldBe
      KeyBounds(Nil, Some(KeyBound(1, false)), Some(KeyBound(3, true)))
    // A key column after a gap, or a literal of another type, doesn't narrow the scan
    bounds("item = 'x'") shouldBe KeyBounds.all
    bounds("w_id = 1.5") shouldBe KeyBounds.all
    bounds("w_id = 1 or w_id = 2") shouldBe KeyBounds.all
    val accounts = KeyedTable(
      "accounts",
      Seq("id" -> DataType.LongType, "name" -> DataType.StringType),
      Seq("id"),
      Seq("name")
    )
    def access(cond: String): KeyAccess =
      val unit = CompilationUnit.fromWvletString(s"from app.accounts where ${cond}")
      compiler.compileSingleUnit(unit)
      var a = KeyAccess.all
      unit
        .resolvedPlan
        .traverse { case f: wvlet.lang.model.plan.Filter =>
          a = KeyFilters.accessOf(f.filterExpr, accounts)
        }
      a
    access("name = 'carol' and id > 0") shouldBe
      KeyAccess.Range(KeyBounds(Nil, Some(KeyBound(0L, false)), None))
    access("name = 'carol'") shouldBe KeyAccess.Index("name", "carol")
    access("name > 'carol'") shouldBe KeyAccess.all
    // `in` on the key, with every key column fixed, becomes point gets
    access("id in (3, 1, 3)") shouldBe KeyAccess.Keys(Seq(Seq(3L), Seq(1L)))
    access("id in (1, 2) and name = 'bob'") shouldBe KeyAccess.Keys(Seq(Seq(1L), Seq(2L)))
    // A value of another type, or more keys than point gets read, doesn't
    access("id in (1, 2.5)") shouldBe KeyAccess.all
    access(s"id in (${(1 to KeyFilters.maxPointKeys + 1).mkString(", ")})") shouldBe KeyAccess.all
    def keysOf(cond: String): Option[Seq[Seq[Any]]] =
      val unit = CompilationUnit.fromWvletString(s"from app.stock where ${cond}")
      compiler.compileSingleUnit(unit)
      var k: Option[Seq[Seq[Any]]] = None
      unit
        .resolvedPlan
        .traverse { case f: wvlet.lang.model.plan.Filter =>
          k = KeyFilters.keysOf(f.filterExpr, stock)
        }
      k
    keysOf("w_id in (1, 2) and item in ('a', 'b')") shouldBe
      Some(Seq(Seq(1, "a"), Seq(1, "b"), Seq(2, "a"), Seq(2, "b")))
    keysOf("w_id = 1 and item in ('a', 'b')") shouldBe Some(Seq(Seq(1, "a"), Seq(1, "b")))
    // A key column left open reads a range instead
    keysOf("item in ('a', 'b')") shouldBe None
    keysOf("w_id = 1 and item = 'a'") shouldBe None
  }

  test("should narrow scans by the filters the engine pushes down to them") {
    val queries = Seq(
      // The filter is above the join, so only the engine's pushdown brings it to the scans
      """from app.stock join app.accounts on stock.w_id = accounts.id
        |where accounts.id between 1 and 1 and stock.item >= 'ab'
        |select stock.item, accounts.name order by stock.item""".stripMargin ->
        Seq("ab\talice", "b\talice"),
      // A table read twice reads a range on each side
      """from app.accounts as a join app.accounts as b on a.id = b.id + 1
        |where a.id >= 3 and b.id <= 2
        |select a.name as a_name, b.name as b_name""".stripMargin -> Seq("carol\tbob"),
      // Two output columns of the same name keep their own values
      """from app.accounts as a join app.accounts as b on a.id = b.id + 1
        |where a.id >= 3 and b.id <= 2
        |select a.name, b.name""".stripMargin -> Seq("carol\tbob"),
      // Point gets of an int and a text key column
      """from app.stock join app.accounts on stock.w_id = accounts.id
        |where stock.w_id in (1, 2) and stock.item = 'a'
        |select stock.qty order by stock.qty""".stripMargin -> Seq("10", "20"),
      // An index lookup
      """from app.stock join app.accounts on stock.w_id = accounts.id
        |where accounts.name = 'alice' and stock.item < 'b'
        |select stock.item order by stock.item""".stripMargin -> Seq("a", "ab")
    )
    val session =
      provider.getConnector(engine) match
        case w: WvletEngineConnector =>
          w.session
        case other =>
          fail(s"Expected the wvlet engine connector: ${other}")
    queries.foreach((q, expected) => rows(q) shouldBe expected)
    session.setOptimizer(OptimizerOptions.fromSystem().withDisabled(Optimization.KeyRangeScans))
    try queries.foreach((q, expected) => rows(q) shouldBe expected)
    finally session.setOptimizer(OptimizerOptions.fromSystem())
  }

  test("should read the key range or keys of the engine's scan filter") {
    val stock    = store.table("stock").get
    val accounts = store.table("accounts").get
    val w        = ParquetFilter.col("w_id")
    val item     = ParquetFilter.col("item")
    val id       = ParquetFilter.col("id")
    // Int key values arrive as longs
    KeyFilters.accessOf(w >= 1L && w <= 3L, stock) shouldBe
      KeyAccess.Range(KeyBounds(Nil, Some(KeyBound(1, true)), Some(KeyBound(3, true))))
    KeyFilters.accessOf(w === 1L && item === "a", stock) shouldBe
      KeyAccess.Range(KeyBounds(Seq(1, "a")))
    // Text narrows only by equality
    KeyFilters.accessOf(w === 1L && item > "a", stock) shouldBe KeyAccess.Range(KeyBounds(Seq(1)))
    KeyFilters.accessOf(item === "a", stock) shouldBe KeyAccess.all
    // `or` of equalities on the key reads point gets
    KeyFilters.accessOf(id === 3L || id === 1L, accounts) shouldBe
      KeyAccess.Keys(Seq(Seq(3L), Seq(1L)))
    KeyFilters.accessOf(id === 3L || id > 1L, accounts) shouldBe KeyAccess.all
    KeyFilters.accessOf(ParquetFilter.col("name") === "bob", accounts) shouldBe
      KeyAccess.Index("name", "bob")
    // Values of another type don't narrow
    KeyFilters.accessOf(w === 4000000000L, stock) shouldBe KeyAccess.all
    KeyFilters.accessOf(id === 1.0, accounts) shouldBe KeyAccess.all

    // A scan reads only the rows of the access its filter implies
    val txn    = SharedKeyedTransaction(store)
    val source = KeyedFragmentSource("accounts", "app", accounts, txn, KeyAccess.all, None)
    try
      def scanned(filter: Option[ParquetFilter]): Int =
        source.scan(ScanSpec(filter = filter)).map(_.size).sum
      scanned(Some(id >= 2L && id < 4L)) shouldBe 2
      scanned(Some(id === 4L || id === 1L)) shouldBe 2
      scanned(None) shouldBe 4
    finally
      source.close()
  }

  test("should read the keys an in list names") {
    rows("from app.accounts where id in (4, 2, 9) select name order by name") shouldBe
      Seq("bob", "dave")
    rows(
      "from app.stock where w_id in (1, 2) and item in ('a', 'b') select qty order by qty"
    ) shouldBe Seq("10", "12", "20")
    // The engine still applies the whole filter
    rows("from app.accounts where id in (1, 2) and balance > 150 select name") shouldBe Seq("bob")
  }

  test("should read text keys outside the byte order of a range") {
    val t = store.begin()
    t.put("stock", Array(3, "\ud83d\ude00", 1))
    t.commit()
    rows("from app.stock where w_id = 3 and item < '\uff21' select qty") shouldBe Seq("1")
  }

  test("should open a store folder in one process at a time") {
    val base = IOPath.of("target", "oltp-connector-test")
    FileSystem.createDirectoryIfNotExists(base)
    val dir    = FileSystem.createTempDirectory("store", Some(base))
    val config = app.copy(name = "app2", properties = app.properties + ("path" -> dir.path))
    val p1     = ConnectorProvider(workEnv)
    val p2     = ConnectorProvider(workEnv)
    def alreadyOpen(c: ConnectorConfig) =
      intercept[WvletLangException](p2.getConnector(c)).getMessage shouldContain "already open in"
    try
      // Another process holds the folder's lock
      val other = StoreLock.acquire(dir.path)
      try alreadyOpen(config)
      finally other.release()
      // Connectors of this process share the store when they agree on its setup
      val first = p1.getConnector(config)
      alreadyOpen(config.withProperty("isolation", "si"))
      alreadyOpen(config.withProperty("ddl", "create table other (id bigint primary key);"))
      val second = p2.getConnector(config.withName("app3"))
      val t      = first.keyedTables.get.begin()
      t.put("stock", Array(1, "shared", 1))
      t.commit()
      p1.close()
      p1.close()
      second.keyedTables.get.begin().get("stock", Seq(1, "shared")).isDefined shouldBe true
      intercept[WvletLangException](StoreLock.acquire(dir.path))
      p2.close()
      StoreLock.acquire(dir.path).release()
    finally
      p1.close()
      p2.close()
  }

end OltpSourceQueryTest
