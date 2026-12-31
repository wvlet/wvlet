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
package wvlet.lang.engine

import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.fusion.AggregateMask
import wvlet.lang.engine.catalog.ColumnPartRange
import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Schema
import wvlet.lang.model.plan.Relation
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONNull
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.test.UniTest

import java.util.concurrent.atomic.AtomicInteger
import scala.io.Source
import scala.util.Using

/**
  * Replays the traces of the Lean model of aggregate fusion (formal/, exported by `lake exe
  * fusion-traces`) against the engine's `fuse_aggregates`. The model proves that an aggregate that
  * skips NULLs over the rows of `where W` equals its masked form over the rows of a wider `or`, and
  * that `array_agg` doesn't; with a FILTER clause, as the engine fuses, every aggregate does. Each
  * traced aggregate runs as a cross join of one global aggregation per traced filter, with the rule
  * on and off: both must return the traced rows and DuckDB's, and with the rule on, the table must
  * be read once, except for `count(distinct x)` and `array_agg`, whose aggregations run on one
  * thread.
  */
class FuseAggregatesConformanceTest extends UniTest:

  private val fixture: Map[String, JSONValue] =
    val text =
      Using.resource(
        Source.fromInputStream(
          getClass.getResourceAsStream("/wvlet/lang/engine/fusion-traces.json")
        )
      )(_.mkString)
    obj(JSON.parse(text))

  private def obj(v: JSONValue): Map[String, JSONValue] =
    v match
      case JSONObject(entries) =>
        entries.toMap
      case other =>
        fail(s"Expected a JSON object: ${other.toJSON}")

  private def arr(v: JSONValue): List[JSONValue] =
    v match
      case JSONArray(elems) =>
        elems.toList
      case other =>
        fail(s"Expected a JSON array: ${other.toJSON}")

  private def str(v: JSONValue): String =
    v match
      case JSONString(s) =>
        s
      case other =>
        fail(s"Expected a JSON string: ${other.toJSON}")

  /** A traced value as text: an avg's fraction as a double */
  private def cell(v: JSONValue): String =
    v match
      case _: JSONNull =>
        "null"
      case JSONArray(Seq(n, d)) =>
        (n.toJSON.toDouble / d.toJSON.toDouble).toString
      case other =>
        other.toJSON

  private val tValues = arr(fixture("t"))
    .map(r =>
      arr(r)
        .map {
          case _: JSONNull =>
            "cast(null as bigint)"
          case v =>
            v.toJSON
        }
        .mkString("(", ", ", ")")
    )
    .mkString("values ", ", ", "")

  private val dValues = arr(fixture("d"))
    .map(r =>
      arr(r)
        .map {
          case _: JSONNull =>
            "cast(null as bigint)"
          case v =>
            v.toJSON
        }
        .mkString("(", ", ", ")")
    )
    .mkString("values ", ", ", "")

  private val dir   = s"target/fuse-aggregates/${ProcessHandle.current().pid()}"
  private val tPath = s"${dir}/t.parquet"
  private val dPath = s"${dir}/d.parquet"
  // Rows whose v is a number only for k < 3
  private val gPath = s"${dir}/g.parquet"
  // A table sorted on k and j, written in one part: [[Sorted]] reports 10 parts of it
  private val sortedPath = s"${dir}/sorted.parquet"

  java.io.File(tPath).getParentFile.mkdirs()

  /** A table in memory that counts its scans */
  private class Counting(name: String, batches: Seq[Batch], schema: Schema)
      extends MemTable(name, schema, batches):
    val scans                                          = AtomicInteger(0)
    override def scan(spec: ScanSpec): Iterator[Batch] =
      scans.incrementAndGet()
      super.scan(spec)

  private var t: Counting = null

  private val options     = OptimizerOptions().withValidatePlans(true)
  private val conformance = EngineConformance(
    "spec/tpch",
    Seq(
      s"create table t as select * from (${tValues}) as v(a, b, x)",
      s"copy t to '${tPath}' (format parquet)",
      "create table g as select i as k, case when i < 3 then i::varchar else 'x' || i end as v from range(10) as r(i)",
      s"copy g to '${gPath}' (format parquet)",
      s"create table d as select * from (${dValues}) as v(k, f)",
      "create table dn as select * from d",
      s"copy d to '${dPath}' (format parquet)",
      s"copy (select i as k, 999 - i as j, i % 7 as x from range(1000) as r(i)) to '${sortedPath}' (format parquet)"
    ),
    e =>
      val parquet = ParquetSource("t", tPath)
      t = Counting("t", parquet.scan(ScanSpec()).toSeq, parquet.schema)
      e.catalog.register(t)
      e.catalog.register(ParquetSource("g", gPath))
      val d = ParquetSource("d", dPath)
      // d declares its key k unique; dn has the same rows and declares no key
      e.catalog.register(MemTable("d", d.schema, d.scan(ScanSpec()).toSeq, Seq(Seq("k"))))
      e.catalog.register(MemTable("dn", d.schema, d.scan(ScanSpec()).toSeq))
    ,
    options
  )

  private val engine  = conformance.engine
  private val off     = engine.withOptimizer(options.withDisabled(Optimization.FuseAggregates))
  private val noJoins = engine.withOptimizer(
    options.withDisabled(Optimization.FuseJoinedAggregates)
  )

  private val nullSkippingOnly = engine.withOptimizer(
    options.withDisabled(Optimization.FuseAllAggregates)
  )

  override def afterAll: Unit = conformance.close()

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def compiled[A](query: String)(f: Context ?=> Relation => A): A =
    val unit      = CompilationUnit.fromSqlString(query)
    val result    = compiler.compileSingleUnit(unit)
    given Context = result.context
    f(EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}")))

  /** The result rows, each as its cells' text, and the scans of t it took */
  private def run(e: WvletEngine, query: String): (Seq[Seq[String]], Int) =
    val before = t.scans.get()
    val rows   =
      compiled(query) { q =>
        val r = e.execute(GenSQL.expand(q, summon[Context]))
        r.batches
          .flatMap(b =>
            (0 until b.size).map(i =>
              b.columns
                .map { c =>
                  Option(c.get(i)).fold("null") {
                    case d: Double =>
                      d.toString
                    case n: java.math.BigDecimal =>
                      n.stripTrailingZeros().toPlainString
                    case other =>
                      other.toString
                  }
                }
                .toSeq
            )
          )
          .toSeq
      }
    (rows, t.scans.get() - before)

  private def matchesDuckDB(query: String): Boolean =
    compiled(query) { q =>
      conformance.compare(query, GenSQL.expand(q, summon[Context])).matched
    }

  private val filters = arr(fixture("filters")).map(str)

  private def call(agg: String): String =
    agg match
      case "count_star" =>
        "count(*)"
      case "count_distinct" =>
        "count(distinct x)"
      case other =>
        s"${other}(x)"

  /** One global aggregation per traced filter, cross joined */
  private def crossJoined(agg: String): String = filters
    .zipWithIndex
    .map((w, i) => s"(select ${call(agg)} as v${i} from t where ${w}) as q${i}")
    .mkString(s"select ${filters.indices.map(i => s"v${i}").mkString(", ")} from ", ", ", "")

  /** The masked form of `call(agg)` over the rows of `w`, as the model's `fused` computes it */
  private def masked(agg: String, w: String): String =
    agg match
      case "count_star" =>
        s"count_if(${w})"
      case "count_distinct" =>
        s"count(distinct if(${w}, x, null))"
      case other =>
        s"${other}(if(${w}, x, null))"

  /** One aggregation over the rows of the `or` of the traced filters, masked per filter */
  private def fusedQuery(agg: String): String = filters
    .zipWithIndex
    .map((w, i) => s"${masked(agg, w)} as v${i}")
    .mkString("select ", ", ", s" from t where ${filters.map(w => s"(${w})").mkString(" or ")}")

  /** One aggregation over the rows of the `or` of the traced filters, with a FILTER per filter */
  private def filteredQuery(agg: String): String = filters
    .zipWithIndex
    .map((w, i) => s"${call(agg)} filter (where ${w}) as v${i}")
    .mkString("select ", ", ", s" from t where ${filters.map(w => s"(${w})").mkString(" or ")}")

  private val cases = arr(fixture("cases")).map(obj)

  test("the fixture has traces") {
    cases.size shouldBe 8
    filters.size shouldBe 4
  }

  cases.foreach { c =>
    val agg   = str(c("agg"))
    val masks = c("masks").toJSON == "true"
    test(s"${agg} of global aggregations over different filters of the same table") {
      val query           = crossJoined(agg)
      val (onRows, scans) = run(engine, query)
      val (offRows, _)    = run(off, query)
      onRows shouldBe offRows
      // The engine's FILTER form keeps every aggregate's value
      arr(c("filtered")).map(cell) shouldBe arr(c("rows")).map(cell)
      run(engine, filteredQuery(agg))._1 shouldBe onRows
      if masks then
        // array_agg's cells print as lists, and an empty one as NULL, unlike the model's JSON
        onRows shouldBe Seq(arr(c("rows")).map(cell))
      matchesDuckDB(query) shouldBe true
      // An aggregation that runs on one thread (DISTINCT, array_agg) keeps its own read
      scans shouldBe (
        if agg == "count_distinct" || agg == "array_agg" then
          filters.size
        else
          1
      )
      if masks then
        run(engine, fusedQuery(agg))._1 shouldBe Seq(arr(c("fused")).map(cell))
        arr(c("fused")).map(cell) shouldBe arr(c("rows")).map(cell)
      else
        // array_agg keeps NULLs: its `if` form would see the other filters' rows
        arr(c("fused")) shouldNotBe arr(c("rows"))
    }
  }

  private val joinCases = arr(fixture("joins")).map(obj)

  /** An aggregate over t joined to `d` on its key, and the same aggregate over t alone */
  private def joined(agg: String, d: String): String =
    s"""select v0, v1 from (select ${call(
        agg
      )} as v0 from t, ${d} where a < 4 and b = k and f = 1) as q0,
       |  (select ${call(agg)} as v1 from t where a < 4) as q1""".stripMargin

  test("the fixture has join traces") {
    joinCases.size shouldBe 6
  }

  joinCases.foreach { c =>
    val agg = str(c("agg"))
    test(s"${agg} over an extra join to a table on its unique key, fused as a left join") {
      val query           = joined(agg, "d")
      val (onRows, scans) = run(engine, query)
      onRows shouldBe Seq(arr(c("rows")).map(cell))
      arr(c("fused")).map(cell) shouldBe arr(c("rows")).map(cell)
      run(off, query)._1 shouldBe onRows
      val (noJoinRows, noJoinScans) = run(noJoins, query)
      noJoinRows shouldBe onRows
      matchesDuckDB(query) shouldBe true
      scans shouldBe 1
      noJoinScans shouldBe 2
    }
  }

  test("keep an extra join apart when the joined table declares no unique key") {
    val query         = joined("sum", "dn")
    val (rows, scans) = run(engine, query)
    rows shouldBe run(off, query)._1
    matchesDuckDB(query) shouldBe true
    scans shouldBe 2
  }

  test("the masks cover exactly the aggregates the model proves") {
    def maskable(expr: String): Boolean =
      compiled(s"select ${expr} from t") { q =>
        var found = false
        q.traverseExpressions {
          case e if AggregateMask.callOf(e).isDefined =>
            found = true
        }
        found
      }
    cases.foreach { c =>
      maskable(call(str(c("agg")))) shouldBe (c("masks").toJSON == "true")
    }
  }

  test("fuse scalar subqueries over different filters, as TPC-DS q09's buckets") {
    val query =
      """select
        |  case when (select count(*) from t where a < 3) > 2
        |    then (select avg(x) from t where a < 3) else (select sum(x) from t where a < 3) end as b1,
        |  case when (select count(*) from t where b = 1) > 2
        |    then (select max(x) from t where b = 1) else (select min(x) from t where b = 1) end as b2,
        |  (select count(x) from t where a is null or b is null) as b3
        |""".stripMargin
    val (onRows, onScans)   = run(engine, query)
    val (offRows, offScans) = run(off, query)
    onRows shouldBe offRows
    matchesDuckDB(query) shouldBe true
    onScans shouldBe 1
    offScans shouldBe 3
  }

  test("fuse calls with their own FILTER, and keep aggregates that run on one thread apart") {
    val query =
      """select (select sum(x) from t where a < 3) as s,
        |  (select count(*) filter (where x > 15) from t where b = 2) as c,
        |  (select max(x) filter (where a is not null) from t where b = 1) as m,
        |  (select string_agg(cast(x as varchar), ',' order by x) from t where a = 1) as l,
        |  (select max_by(a, x) from t where b = 1) as mb
        |""".stripMargin
    val (onRows, onScans) = run(engine, query)
    onRows shouldBe run(off, query)._1
    matchesDuckDB(query) shouldBe true
    // sum, count, and max read t once; string_agg and max_by each read it alone
    onScans shouldBe 3
    // Without fuse_all_aggregates, only the sum takes a mask; m and mb read the same exact input
    val (rows, scans) = run(nullSkippingOnly, query)
    rows shouldBe onRows
    scans shouldBe 4
  }

  test("keep a subquery whose aggregate can't take the fused FILTER out of the fused read") {
    val query =
      """select (select sum(x) from t where a < 3) as s,
        |  (select max(x) from t where b = 1) as m,
        |  (select approx_count_distinct(x) from t where a = 1) as d
        |""".stripMargin
    val (onRows, onScans) = run(engine, query)
    onRows shouldBe run(off, query)._1
    onScans shouldBe 2
  }

  test("leave grouped and HAVING inputs of a cross join as they are") {
    // A row per group, and no row when HAVING fails: neither is one row as a select of scalars
    Seq(
      """select * from (select a, count(*) as c from t where b = 1 group by a) as q1,
        |  (select a as a2, sum(x) as s from t where b = 2 group by a) as q2""".stripMargin,
      """select * from (select count(*) as c from t where a < 3 having count(*) > 100) as q1,
        |  (select sum(x) as s from t where b = 1) as q2""".stripMargin,
      """select * from (select count(*) as c from t having count(*) > 1) as q1,
        |  (select sum(x) as s from t having sum(x) > 1000) as q2""".stripMargin
    ).foreach { query =>
      run(engine, query)._1.sortBy(_.mkString(",")) shouldBe
        run(off, query)._1.sortBy(_.mkString(","))
      matchesDuckDB(query) shouldBe true
    }
  }

  /**
    * A sorted table of 10 parts of 100 rows: k ascending and j descending from 0 to 999, so
    * `k < 50` and `j < 50` each prune to one part, but their `or` prunes nothing
    */
  private class Sorted(batches: Seq[Batch], schema: Schema)
      extends Counting("sorted", batches, schema):
    override def partRanges(column: String): Option[IndexedSeq[ColumnPartRange]] =
      Option.when(column == "k" || column == "j")(
        (0 until 10).map { p =>
          val lo =
            if column == "k" then
              p * 100L
            else
              900L - p * 100L
          ColumnPartRange(lo, lo + 99, 100)
        }
      )

  test("leave reads separate when their filters prune row groups that the fused read can't") {
    val parquet = ParquetSource("sorted", sortedPath)
    val sorted  = Sorted(parquet.scan(ScanSpec()).toSeq, parquet.schema)
    val e       = engine.withOptimizer(options)
    e.catalog.register(sorted)
    def scans(query: String): Int =
      val before = sorted.scans.get()
      compiled(query)(q => e.execute(GenSQL.expand(q, summon[Context])).batches.size)
      sorted.scans.get() - before
    // One part each, of different columns: the fused `or` would read the whole table
    scans(
      "select (select sum(x) from sorted where k < 50) as a, (select sum(x) from sorted where j < 50) as b"
    ) shouldBe 2
    // Overlapping parts of the same column: the fused read keeps the larger read's parts
    scans(
      "select (select sum(x) from sorted where k < 150) as a, (select max(x) from sorted where k < 250) as b"
    ) shouldBe 1
  }

  test("a subquery doesn't fail on rows that only another one reads") {
    Seq(
      // In the argument of an aggregate
      "select (select sum(cast(v as int)) from g where k < 3) as a, (select count(*) from g where k = 5) as b",
      "select (select sum(k + 9223372036854775806) from g where k = 1) as a, (select count(*) from g where k = 2) as b",
      // In a condition that both subqueries have, after one that only the first has
      "select (select count(*) from g where k < 3 and cast(v as int) > 0) as a, (select count(*) from g where k = 1 and cast(v as int) > 0) as b",
      // In the inputs of a cross join
      "select a, b from (select sum(cast(v as int)) as a from g where k < 3) as x, (select count(*) as b from g where k = 5) as y"
    ).filterNot(matchesDuckDB) shouldBe Nil
  }

  test("a subquery that fails on its own rows fails the query") {
    val e = intercept[Exception] {
      run(
        engine,
        "select (select sum(cast(v as int)) from g where k < 5) as a, (select count(*) from g where k = 5) as b"
      )
    }
    e.getMessage shouldContain "x3"
  }

end FuseAggregatesConformanceTest
