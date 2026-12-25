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
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.exec.*
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

/** The operators above windows run as morsels over their output (`parallel_above_windows`) */
class EngineParallelAboveWindowsTest extends UniTest:
  private val options  = OptimizerOptions().withValidatePlans(true)
  private val pool     = MemoryPool()
  private val engine   = engineOf(options)
  private val disabled = engineOf(options.withDisabled(Optimization.ParallelAboveWindows))

  private def engineOf(o: OptimizerOptions): WvletEngine =
    val e = WvletEngine(optimizer = o).withMemoryPool(pool)
    EngineTPCHBench
      .tables
      .foreach(t => e.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet"))
    e

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def withQuery[A](query: String)(f: Context ?=> Relation => A): A =
    val unit      = CompilationUnit.fromSqlString(query)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}"))
    f(GenSQL.expand(q, summon[Context]))

  /** Split window outputs into parts of 7 rows, so that small tables have many parts */
  private def split[A](body: => A): A =
    val key  = "wvlet.engine.windowPartRows"
    val prev = sys.props.get(key)
    sys.props(key) = "7"
    try body
    finally
      prev match
        case Some(v) =>
          sys.props(key) = v
        case None =>
          sys.props -= key

  private def rows(e: WvletEngine, query: String): Seq[String] = split {
    withQuery(query) { q =>
      e.execute(q)
        .batches
        .flatMap(b => (0 until b.size).map(i => b.columns.map(_.get(i)).mkString("|")))
    }
  }

  private def explain(e: WvletEngine, query: String): String = split {
    withQuery(query)(q => e.explain(q))
  }

  private val ranked =
    """select l_orderkey, l_linenumber, l_quantity,
      |  sum(l_quantity) over (partition by l_orderkey order by l_linenumber) as running
      |from lineitem""".stripMargin

  private val filtered =
    s"select l_orderkey, running * 2 as r2 from (${ranked}) t where running > 50"

  private val probe =
    s"""select o.o_custkey, t.l_linenumber, t.running
       |from (${ranked}) t join orders o on t.l_orderkey = o.o_orderkey
       |where t.running > 20""".stripMargin

  // Unmatched rows of both sides, each side a window, as in TPC-DS q51
  private val full =
    s"""select a.l_orderkey, a.running, b.o_orderkey, b.n
       |from (select * from (${ranked}) x where running > 40) a
       |full outer join (
       |  select o_orderkey, row_number() over (partition by o_custkey order by o_orderkey) as n
       |  from orders
       |) b on a.l_orderkey = b.o_orderkey and b.n = 1""".stripMargin

  private val aggregated =
    s"select l_linenumber, count(*) as c, max(running) as m from (${ranked}) t group by l_linenumber"

  private val counted = s"select count(*) as c, sum(running) as s from (${ranked}) t"

  test("should return the same rows in the same order as on the calling thread") {
    for q <- Seq(filtered, probe) do
      val r = rows(engine, q)
      r.nonEmpty shouldBe true
      r shouldBe rows(disabled, q)
  }

  test("should return the same rows of outer joins and aggregations over windows") {
    for q <- Seq(full, aggregated, counted, s"${filtered} union all ${filtered}") do
      val r = rows(engine, q)
      r.nonEmpty shouldBe true
      r.sorted shouldBe rows(disabled, q).sorted
  }

  test("should stop at a limit and accept an empty window") {
    rows(engine, s"${filtered} limit 5") shouldBe rows(disabled, s"${filtered} limit 5")
    val none = filtered.replace("from lineitem", "from lineitem where l_quantity < 0")
    rows(engine, none) shouldBe Nil
  }

  test("should read a window as morsels only when an operator above it computes something") {
    if TaskRunner.default.parallelism <= 1 then
      ignore("Plans are not parallelized on one processor")
    explain(engine, filtered) shouldContain "Scan[Window]"
    explain(disabled, filtered) shouldNotContain "Scan[Window]"
    explain(engine, ranked) shouldNotContain "Scan[Window]"
  }

  test("should stream a window that spilled") {
    val limited = engineOf(options).withSpillThreshold(1)
    val inputs  = WindowSpill.inputsSpilled.get()
    val r       = rows(limited, filtered)
    (WindowSpill.inputsSpilled.get() > inputs) shouldBe true
    r.sorted shouldBe rows(disabled, filtered).sorted
  }

  test("should keep the pipelines of a union's inputs apart when one reads a window") {
    if TaskRunner.default.parallelism <= 1 then
      ignore("Plans are not parallelized on one processor")
    val union = s"${filtered} union all ${filtered}"
    explain(engine, union) shouldContain "UnionAll"
    rows(engine, s"${union} limit 3") shouldBe rows(disabled, s"${union} limit 3")
  }

  test("should return the window's memory once its parts are read") {
    val query = MemoryPool().newQuery()
    val op    =
      MemoryContext.withCurrent(query) {
        val schema = Schema(IndexedSeq(Field("x", PType.Int64)))
        WindowOp(
          BatchesOp(
            schema,
            Seq(Batch(Array[Vec](LongVec(PType.Int64, Array.tabulate(100)(_.toLong), null)), 100))
          ),
          IndexedSeq(WindowCall("row_number", Nil, Nil, Nil, None, false, PType.Int64)),
          Schema(schema.fields :+ Field("n", PType.Int64))
        )
      }
    val source = WindowSource(op, 7)
    val splits = source.scanSplits(ScanSpec()).get
    splits.parts.size shouldBe 15
    splits.parts.flatMap(_()).map(_.size).sum shouldBe 100
    (query.reservedBytes > 0) shouldBe true
    source.finish()
    query.reservedBytes shouldBe 0L
  }

  test("should return the window's memory after the query") {
    rows(engine, probe)
    pool.reservedBytes shouldBe 0L
  }

end EngineParallelAboveWindowsTest
