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
package wvlet.lang.runner.connector

import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.connector.KeyBound
import wvlet.lang.connector.KeyBounds
import wvlet.lang.connector.KeyedTable
import wvlet.lang.connector.KeyedTableStore
import wvlet.lang.connector.KeyedTransaction
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.KeyFilter
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.StringKeyFilter
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.ExecuteQuery
import wvlet.lang.model.plan.ExecuteTasks
import wvlet.lang.model.plan.ExecutionPlan
import wvlet.lang.model.plan.Relation
import wvlet.lang.oltp.connector.OltpConnectorFactory
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.test.UniTest

import scala.io.Source
import scala.util.Random
import scala.util.Using

/**
  * Build keys of engine hash joins narrowing probe scans of an OLTP table (`keyed_join_filters`):
  * the rows of each join equal a nested loop over the test's own copy of the data, with the toggle
  * on and off, and the store returns only the rows of the keys
  */
class KeyedJoinFilterTest extends UniTest:

  private case class Stock(w: Int, item: String, sku: Long, qty: Int)

  private val warehouses = 200
  // `w` and `item` are the key; `sku` (bigint) and `tag` (text, NULL for some rows) are indexed
  private val stock =
    for
      w <- 0 until warehouses
      i <- 0 until 20
    yield Stock(w, s"item-é${i}", (w * 20L + i) % 500, w + i)

  private def tagOf(s: Stock): String =
    if s.sku % 7 == 0 then
      null
    else
      s"t${s.sku}"

  private val connector = OltpConnectorFactory.create(
    ConnectorConfig(
      name = "app",
      `type` = "oltp",
      properties = Map(
        "ddl" ->
          """create table stock (w int, item text, sku bigint, tag text, qty int, primary key (w, item));
            |create index on stock (sku);
            |create index on stock (tag);
            |create table wide (id bigint primary key, v int);
            |""".stripMargin
      )
    ),
    WorkEnv()
  )

  private val store = connector.keyedTables.get

  locally {
    val t = store.begin()
    stock.foreach(s => t.put("stock", Array[Any](s.w, s.item, s.sku, tagOf(s), s.qty)))
    (0L until 5000L).foreach(i => t.put("wide", Array[Any](i, (i % 10).toInt)))
    t.commit()
  }

  override def afterAll: Unit = connector.close()

  /** The store, counting the rows it returns */
  private class Counting extends KeyedTableStore:
    var rows                             = 0
    override def tables: Seq[KeyedTable] = store.tables

    override def begin(): KeyedTransaction =
      val t                                 = store.begin()
      def counted(it: Iterator[Array[Any]]) = it.map { r =>
        rows += 1
        r
      }
      new KeyedTransaction:
        override def readVersion: Long                      = t.readVersion
        override def scan(table: String, bounds: KeyBounds) = counted(t.scan(table, bounds))
        override def get(table: String, key: Seq[Any])      = counted(t.get(table, key).iterator)
          .nextOption()
        override def hasWrites: Boolean                                = false
        override def hasWritten(table: String, key: Seq[Any]): Boolean = false
        override def storedKey(table: String, key: Seq[Any]): Seq[Any] = key
        override def lookup(table: String, column: String, value: Any) = counted(
          t.lookup(table, column, value)
        )
        override def put(table: String, row: Array[Any]): Unit  = t.put(table, row)
        override def delete(table: String, key: Seq[Any]): Unit = t.delete(table, key)
        override def commit(): Long                             = t.commit()
        override def rollback(): Unit                           = t.rollback()

  end Counting

  private def source(table: String, counting: Counting, access: KeyAccess = KeyAccess.all) =
    KeyedFragmentSource(
      table,
      "app",
      store.table(table).get,
      SharedKeyedTransaction(counting),
      access,
      None
    )

  private val compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
  )

  /** The sorted rows of `query`, and the rows read from the store */
  private def run(query: String, on: Boolean): (Seq[String], Int) =
    val options =
      if on then
        OptimizerOptions()
      else
        OptimizerOptions().withDisabled(Optimization.KeyedJoinFilters)
    val counting = Counting()
    val engine   = WvletEngine().withOptimizer(options)
    val sources  = Seq("stock", "wide").map(source(_, counting))
    sources.foreach(engine.catalog.register)
    try
      val unit = CompilationUnit.fromWvletString(query)
      val r    = compiler.compileSingleUnit(unit)
      r.reportAllErrors
      given Context                                = r.context
      def find(e: ExecutionPlan): Option[Relation] =
        e match
          case ExecuteQuery(q: Relation) =>
            Some(q)
          case ExecuteTasks(ts) =>
            ts.iterator.flatMap(find).nextOption()
          case _ =>
            None
      val rows = engine.execute(find(unit.executionPlan).get).rows.map(_.mkString("|")).toSeq
      (rows.sorted, counting.rows)
    finally
      sources.foreach(_.close())

  end run

  /** Checks `query` with the toggle on and off, and the rows read with it on */
  private def check(query: String, expected: Seq[String], read: Int, all: Int = stock.size): Unit =
    val (on, onRead)   = run(query, on = true)
    val (off, offRead) = run(query, on = false)
    on shouldBe expected.sorted
    off shouldBe expected.sorted
    (query, onRead) shouldBe (query, read)
    offRead shouldBe all

  private def dims(rows: Seq[Seq[Any]], columns: String): String =
    val cells = rows.map(
      _.map {
          case null =>
            "null"
          case s: String =>
            s"'${s}'"
          case v =>
            v.toString
        }
        .mkString("[", ", ", "]")
    )
    s"from [${cells.mkString(", ")}] as d(${columns})"

  test("should read the key prefixes, keys, and index entries that a join's build has") {
    // An int key column joined with bigint keys, twice and with one that has no rows
    check(
      s"${dims(
          Seq(Seq(3), Seq(5), Seq(5), Seq(900)),
          "k"
        )} join stock on d.k = stock.w select stock.w, item",
      stock.filter(_.w == 3).map(s => s"3|${s.item}") ++
        stock.filter(_.w == 5).flatMap(s => Seq.fill(2)(s"5|${s.item}")),
      40
    )
    // Every key column: point gets of the combinations
    check(
      s"${dims(
          Seq(Seq(3, "item-é1"), Seq(4, "item-é2")),
          "k, i"
        )} join stock on d.k = stock.w and d.i = stock.item select qty",
      Seq("4", "6"),
      4
    )
    // A bigint index and a text one, whose NULLs match nothing
    check(
      s"${dims(Seq(Seq(7), Seq(8)), "k")} join stock on d.k = stock.sku select w, item",
      stock.filter(s => s.sku == 7 || s.sku == 8).map(s => s"${s.w}|${s.item}"),
      16
    )
    check(
      s"${dims(
          Seq(Seq("t8"), Seq("t9"), Seq("none")),
          "k"
        )} join stock on d.k = stock.tag select w, item",
      stock.filter(s => s.sku == 8 || s.sku == 9).map(s => s"${s.w}|${s.item}"),
      16
    )
    // Text narrows only by equality, and not without the leading key column
    check(
      s"${dims(
          Seq(Seq("item-é1")),
          "i"
        )} join stock on d.i = stock.item where stock.w < 3 select w",
      Seq("0", "1", "2"),
      60,
      60
    )
  }

  test("should narrow one OLTP table by a filter on the other") {
    check(
      "from stock join wide on stock.w = wide.id where wide.id = 1 select item",
      stock.filter(_.w == 1).map(_.item),
      1 + 20,
      1 + stock.size
    )
  }

  test("should return no row for a build without rows") {
    val q = "from stock join wide on stock.w = wide.id where wide.id = -1 select item"
    run(q, on = true)._1 shouldBe Nil
    run(q, on = false)._1 shouldBe Nil
  }

  test("should combine the build keys with the scan's filter") {
    check(
      s"${dims(
          Seq(Seq(3), Seq(5), Seq(7)),
          "k"
        )} join stock on d.k = stock.w where stock.item = 'item-é2' and stock.w >= 5 select w",
      Seq("5", "7"),
      2,
      stock.count(_.w >= 5)
    )
  }

  test("should keep an index lookup when the build has many key prefixes") {
    val all = (0 until warehouses).map(Seq(_))
    check(
      s"${dims(all, "k")} join stock on d.k = stock.w where stock.sku = 7 select w, item",
      stock.filter(_.sku == 7).map(s => s"${s.w}|${s.item}"),
      8,
      8
    )
  }

  test("should read a key range for more build keys than point gets read") {
    val n = KeyFilters.maxPointKeys + 1
    check(
      s"from wide as d join wide as p on d.id = p.id where d.v = 3 and d.id < 20 select p.id",
      Seq("3", "13"),
      // The build's range, and the two keys
      20 + 2,
      20 + 5000
    )
    val access = KeyFilters.joinAccessOf(
      ScanSpec(keyFilters = Seq(KeyFilter("id", 5, 5L + n, Some((5L to 5L + n).toIndexedSeq)))),
      store.table("wide").get
    )
    access shouldBe
      Some(KeyAccess.Range(KeyBounds(Nil, Some(KeyBound(5L, true)), Some(KeyBound(5L + n, true)))))
  }

  test("should keep unmatched rows of joins that return them") {
    val d = dims(Seq(Seq(3), Seq(900)), "k")
    check(
      s"${d} left join stock on d.k = stock.w select k, item",
      stock.filter(_.w == 3).map(s => s"3|${s.item}") :+ "900|null",
      20
    )
    // The OLTP table is the preserved side: every row comes out
    val preserved = s"from stock left join { ${d} } as d on stock.w = d.k select w, k"
    val (rows, _) = run(preserved, on = true)
    rows shouldBe
      stock
        .map(s =>
          if s.w == 3 then
            "3|3"
          else
            s"${s.w}|null"
        )
        .sorted
    rows shouldBe run(preserved, on = false)._1
  }

  test("should choose the access of build keys and filters") {
    val table                                     = store.table("stock").get
    def access(spec: ScanSpec): Option[KeyAccess] = KeyFilters.joinAccessOf(spec, table)
    def w(keys: Long*) = KeyFilter("w", keys.min, keys.max, Some(keys.toIndexedSeq))
    val items          = StringKeyFilter("item", IndexedSeq("a", "b"))
    access(ScanSpec()) shouldBe None
    access(ScanSpec(keyFilters = Seq(w(1, 2)), stringKeyFilters = Seq(items))) shouldBe
      Some(KeyAccess.Keys(Seq(Seq(1, "a"), Seq(1, "b"), Seq(2, "a"), Seq(2, "b"))))
    access(ScanSpec(keyFilters = Seq(w(1, 2)))) shouldBe
      Some(KeyAccess.Ranges(Seq(KeyBounds(Seq(1)), KeyBounds(Seq(2)))))
    // Keys outside the column's type match no row
    access(ScanSpec(keyFilters = Seq(w(1, 4000000000L)))) shouldBe
      Some(KeyAccess.Ranges(Seq(KeyBounds(Seq(1)))))
    access(ScanSpec(keyFilters = Seq(w(4000000000L, 4000000001L)))) shouldBe
      Some(KeyAccess.Keys(Nil))
    // Only the range is known: the tightest bounds of the join and the filter
    access(
      ScanSpec(
        keyFilters = Seq(KeyFilter("w", -5000000000L, 9, None)),
        filter = Some(ParquetFilter.col("w") >= 4L)
      )
    ) shouldBe
      Some(KeyAccess.Range(KeyBounds(Nil, Some(KeyBound(4, true)), Some(KeyBound(9, true)))))
    // A text key alone fixes no key prefix
    access(ScanSpec(stringKeyFilters = Seq(items))) shouldBe Some(KeyAccess.all)
    // One index lookup beats many key prefixes, but not as many
    val sku7 = Some(ParquetFilter.col("sku") === 7L)
    access(ScanSpec(keyFilters = Seq(w(1, 2)), filter = sku7)) shouldBe
      Some(KeyAccess.IndexKeys("sku", Seq(7L)))
    access(ScanSpec(keyFilters = Seq(w(1)), filter = sku7)) shouldBe
      Some(KeyAccess.Ranges(Seq(KeyBounds(Seq(1)))))
    // A range drops the build keys outside it
    access(
      ScanSpec(keyFilters = Seq(w(1, 2, 3)), filter = Some(ParquetFilter.col("w") > 2L))
    ) shouldBe Some(KeyAccess.Ranges(Seq(KeyBounds(Seq(3)))))
    // Too many index lookups
    access(
      ScanSpec(keyFilters = Seq(KeyFilter("sku", 0, 200, Some((0L to 200L).toIndexedSeq))))
    ) shouldBe Some(KeyAccess.all)
    // A better access chosen by staging stays
    val counting = Counting()
    val staged   = source("stock", counting, KeyAccess.Range(KeyBounds(Seq(1, "item-é1"))))
    try staged.scan(ScanSpec(keyFilters = Seq(w(1, 2)))).map(_.size).sum shouldBe 1
    finally staged.close()
  }

  test("should return the rows of the formal model for lists of build keys") {
    val fixture =
      Using.resource(
        Source.fromInputStream(
          getClass.getResourceAsStream("/wvlet/lang/engine/join-key-filter-traces.json")
        )
      )(s => JSON.parse(s.mkString))
    def field(v: JSON.JSONValue, name: String): Seq[JSON.JSONValue] =
      v match
        case JSONObject(fields) =>
          fields
            .collectFirst { case (`name`, JSONArray(xs)) =>
              xs
            }
            .get
        case other =>
          fail(s"Expected an object: ${other}")
    val table = OltpConnectorFactory.create(
      ConnectorConfig(
        name = "model",
        `type` = "oltp",
        properties = Map("ddl" -> """create table indexed (id bigint primary key, k bigint);
              |create index on indexed (k);
              |create table prefixed (k bigint, id bigint, primary key (k, id));
              |""".stripMargin)
      ),
      WorkEnv()
    )
    try
      val s = table.keyedTables.get
      val t = s.begin()
      field(fixture, "right").foreach {
        case JSONArray(Seq(k, id)) =>
          val key = k.toString.toLongOption
          t.put("indexed", Array[Any](id.toString.toLong, key.map(Long.box).orNull))
          // Key columns are never NULL
          key.foreach(k => t.put("prefixed", Array[Any](k, id.toString.toLong)))
        case other =>
          fail(s"Expected a row: ${other}")
      }
      t.commit()
      val cases = field(fixture, "keyed")
      cases.nonEmpty shouldBe true
      for
        c    <- cases
        name <- Seq("indexed", "prefixed")
      do
        val keys = field(c, "keys").map(_.toString.toLong).toIndexedSeq
        val src  = KeyedFragmentSource(
          name,
          "model",
          s.table(name).get,
          SharedKeyedTransaction(s),
          KeyAccess.all,
          None
        )
        val spec = ScanSpec(
          columns = Some(Seq("id")),
          keyFilters = Seq(
            KeyFilter("k", keys.minOption.getOrElse(0), keys.maxOption.getOrElse(0), Some(keys))
          )
        )
        try
          val ids = src.scan(spec).flatMap(b => (0 until b.size).map(b.columns(0).get(_))).toSeq
          ids.map(_.toString.toLong).sorted shouldBe field(c, "ids").map(_.toString.toLong)
        finally
          src.close()
    finally
      table.close()
    end try
  }

  test("should return a nested loop's rows for random joins") {
    val seeds = Seq(11, 42, 20261223)
    seeds.foreach { seed =>
      val r = Random(seed)
      (1 to 12).foreach { _ =>
        val rows = (0 to r.nextInt(6)).map { _ =>
          val s = stock(r.nextInt(stock.size))
          (
            Option.when(r.nextInt(8) > 0)(s.w + r.nextInt(2) * 300),
            Option.when(r.nextInt(8) > 0)(s.item),
            Option.when(r.nextInt(8) > 0)(s.sku),
            Option.when(r.nextInt(8) > 0)(s"t${s.sku}")
          )
        }
        val on = Random
          .javaRandomToRandom(java.util.Random(r.nextLong()))
          .shuffle(Seq(0, 1, 2, 3))
          .take(1 + r.nextInt(2))
        val maxW = r.nextInt(warehouses * 2)
        val left = r.nextBoolean()
        val cond = on
          .map {
            case 0 =>
              "d.dw = stock.w"
            case 1 =>
              "d.di = stock.item"
            case 2 =>
              "d.ds = stock.sku"
            case _ =>
              "d.dt = stock.tag"
          }
          .mkString(" and ")
        def matches(d: (Option[Int], Option[String], Option[Long], Option[String]), s: Stock) = on
          .forall {
            case 0 =>
              d._1.contains(s.w)
            case 1 =>
              d._2.contains(s.item)
            case 2 =>
              d._3.contains(s.sku)
            case _ =>
              tagOf(s) != null && d._4.contains(tagOf(s))
          }
        // Typed columns also when every value is NULL
        val typed = dims(
          (0, "x", 0, "x").toList +:
            rows.map(d => Seq(d._1.orNull, d._2.orNull, d._3.orNull, d._4.orNull)),
          "dw, di, ds, dt"
        )
        val build    = s"${typed} where not (di = 'x' and dt = 'x') or di is null or dt is null"
        val expected = rows
          .zipWithIndex
          .flatMap { (d, _) =>
            val ms = stock.filter(s => matches(d, s) && (left || s.w < maxW))
            if ms.isEmpty && left then
              Seq(s"${d._3.fold("null")(_.toString)}|null|null")
            else
              ms.map(s => s"${d._3.fold("null")(_.toString)}|${s.w}|${s.item}")
          }
        val query =
          if left then
            s"from { ${build} } as d left join stock on ${cond} select ds, w, item"
          else
            s"from { ${build} } as d join stock on ${cond} where stock.w < ${maxW} select ds, w, item"
        val (withKeys, read)   = run(query, on = true)
        val (without, readAll) = run(query, on = false)
        (seed, query, withKeys) shouldBe (seed, query, expected.sorted)
        (seed, query, without) shouldBe (seed, query, expected.sorted)
        (read <= readAll) shouldBe true
      }
    }
  }

end KeyedJoinFilterTest
