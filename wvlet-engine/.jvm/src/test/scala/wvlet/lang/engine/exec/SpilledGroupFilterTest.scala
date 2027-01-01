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
package wvlet.lang.engine.exec

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.TpchGen
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

import java.io.File
import java.nio.file.Files

/** A spilled aggregation drops what the filter above it drops (`filter_spilled_groups`) */
class SpilledGroupFilterTest extends UniTest:
  private val spillRoot = Files.createTempDirectory("wvlet-group-filter-test").toFile
  private val dataRoot  = Files.createTempDirectory("wvlet-group-filter-data").toFile

  override def afterAll: Unit =
    def rm(f: File): Unit =
      Option(f.listFiles()).foreach(_.foreach(rm))
      f.delete()
    rm(spillRoot)
    rm(dataRoot)
    runner.shutdown()

  private val runner = ThreadPoolRunner(4)

  private def spillFolders: Seq[String] = Option(spillRoot.list()).map(_.toSeq).getOrElse(Nil)

  /** The result of body, and the groups kept and dropped by the filters of spilled aggregations */
  private def counted[A](body: => A): (A, Long, Long) =
    val kept    = SpilledGroupFilter.groupsKept.get()
    val dropped = SpilledGroupFilter.groupsDropped.get()
    val a       = body
    (
      a,
      SpilledGroupFilter.groupsKept.get() - kept,
      SpilledGroupFilter.groupsDropped.get() - dropped
    )

  // --- The operator: every way a spilled file is aggregated

  private val schema = Schema(
    IndexedSeq(Field("k", PType.Int64), Field("s", PType.Str), Field("v", PType.Int64))
  )

  private val keys = IndexedSeq[VExpr](ColRef(0, PType.Int64, "k"), ColRef(1, PType.Str, "s"))
  private val aggs = IndexedSeq(
    AggCall("sum", Seq(ColRef(2, PType.Int64, "v")), false, None, PType.Int64),
    AggCall("count", Nil, false, None, PType.Int64)
  )

  private val outSchema = Schema(
    IndexedSeq(
      Field("k", PType.Int64),
      Field("s", PType.Str),
      Field("sum", PType.Int64),
      Field("n", PType.Int64)
    )
  )

  private val numRows = 40000
  // 20000 keys with two rows each
  private val batches: Seq[Batch] = (0 until numRows)
    .grouped(4000)
    .map { r =>
      val ks = r.map(i => (i % 20000).toLong).toArray
      Batch(
        Array[Vec](
          LongVec(PType.Int64, ks, null),
          StrVec(ks.map(k => s"s${k}"), null),
          LongVec(PType.Int64, r.map(i => (i % 31).toLong).toArray, null)
        ),
        r.size
      )
    }
    .toSeq

  private def rowsOf(op: Operator): Seq[String] =
    val out = op.drain().flatMap(b => (0 until b.size).map(i => b.row(i).mkString("|")))
    op.close()
    out.sorted

  /** Rows of the keys that the first spill files put in one file */
  private def oneFile: Seq[Batch] =
    val all = Batch(
      Array[Vec](
        LongVec(PType.Int64, Array.tabulate(64000)(i => (i / 2).toLong), null),
        StrVec(Array.tabulate(64000)(i => s"s${i / 2}"), null),
        LongVec(PType.Int64, Array.tabulate(64000)(i => (i % 31).toLong), null)
      ),
      64000
    )
    val hashes = GroupTable(keys.map(_.ptype), 0, false).keyHashes(
      keys.map(_.eval(all)).toArray,
      all.size
    )
    val idx = GroupTable.partitionRows(hashes, all.size, AggSpill.Partitions)(0)
    Seq(all.gather(idx, idx.length))

  private def intCol(i: Int, name: String) = ColRef(i, PType.Int64, name)

  private val conditions: Seq[(String, VExpr)] = Seq(
    "few"     -> Compare(CmpOp.Lt, intCol(0, "k"), Const(100L, PType.Int64)),
    "all"     -> Compare(CmpOp.Ge, intCol(3, "n"), Const(0L, PType.Int64)),
    "none"    -> Compare(CmpOp.Gt, intCol(3, "n"), Const(1000L, PType.Int64)),
    "strings" ->
      InList(ColRef(1, PType.Str, "s"), Set("s1", "s2", "s19999"), hasNullValue = false, false)
  )

  // Waves of several files, a file aggregated alone in parallel, and files split first (depth 1)
  for
    path         <- Seq("waves", "alone", "split")
    (name, cond) <- conditions
  do
    test(s"should emit the groups that pass, once each: ${path}, ${name}") {
      val input =
        if path == "split" then
          oneFile
        else
          batches
      val bytes       = input.map(MemoryContext.estimatedBytes).sum
      def unspilled   = HashAggOp(BatchesOp(schema, input), keys, aggs, outSchema)
      val expected    = rowsOf(FilterOp(unspilled, cond))
      val totalGroups = rowsOf(unspilled).size
      val threshold   =
        path match
          case "split" =>
            1L
          case "alone" =>
            bytes / 8
          case _ =>
            bytes / 2
      val memory = MemoryPool().newQuery().withSpill(threshold, spillRoot.getPath)
      // Another holder takes the threshold, so that no wave has headroom for two files
      if path == "alone" then
        memory.child().reserve(threshold)
      val files    = AggSpill.filesWritten.get()
      val splits   = AggSpill.filesSplit.get()
      val routings = PartitionedAggOp.spilledRoutings.get()
      try
        val (rows, kept, dropped) = counted {
          MemoryContext.withCurrent(memory) {
            rowsOf(
              PartitionedAggOp(
                BatchesOp(schema, input),
                keys,
                aggs,
                outSchema,
                runner,
                minParallelRows = 0
              ).withGroupFilter(cond)
            )
          }
        }
        (AggSpill.filesWritten.get() > files) shouldBe true
        (AggSpill.filesSplit.get() > splits) shouldBe (path == "split")
        if path != "waves" then
          (PartitionedAggOp.spilledRoutings.get() > routings) shouldBe true
        rows shouldBe expected
        // Every group was tested exactly once, whichever way its file went
        kept shouldBe expected.size.toLong
        kept + dropped shouldBe totalGroups.toLong
      finally
        memory.close()
      spillFolders shouldBe Nil
    }
  end for

  test("should not test the groups of an aggregation that fits") {
    val memory = MemoryPool().newQuery().withSpill(1L << 30, spillRoot.getPath)
    // A filter that drops everything: an unspilled aggregation ignores it
    val none = conditions(2)._2
    try
      val (rows, kept, dropped) = counted {
        MemoryContext.withCurrent(memory) {
          rowsOf(
            PartitionedAggOp(
              BatchesOp(schema, batches),
              keys,
              aggs,
              outSchema,
              runner,
              minParallelRows = 0
            ).withGroupFilter(none)
          )
        }
      }
      rows.size shouldBe 20000
      kept shouldBe 0L
      dropped shouldBe 0L
    finally
      memory.close()
  }

  // --- The allow-list

  private val long  = ColRef(0, PType.Int64, "l")
  private val dbl   = ColRef(1, PType.Float64, "d")
  private val str   = ColRef(2, PType.Str, "s")
  private val dec   = ColRef(3, PType.Decimal(38, 2), "x")
  private val any   = ColRef(4, PType.AnyT, "a")
  private val date  = ColRef(5, PType.Date, "t")
  private val zero  = Const(0L, PType.Int64)
  private val zeroD = Const(0.0, PType.Float64)

  test("should move only conditions of listed forms") {
    val yes = Seq[VExpr](
      Compare(CmpOp.Gt, long, zero),
      Compare(CmpOp.Eq, date, date),
      NotExpr(Compare(CmpOp.Lt, str, Const("a", PType.Str))),
      AndExpr(Compare(CmpOp.Gt, long, zero), IsNullExpr(dec, true)),
      OrExpr(Compare(CmpOp.Gt, long, zero), IsNullExpr(str, false)),
      InList(str, Set("a"), false, false),
      Compare(
        CmpOp.Gt,
        CastExpr(dec, PType.Float64),
        Arith(ArithOp.Mul, Const(0.5, PType.Float64), dbl, PType.Float64)
      )
    )
    yes.foreach(e => (e.display -> SpilledGroupFilter.movable(e)) shouldBe (e.display -> true))
    def fn(name: String, e: VExpr) = TestRowFn(name, Seq(e), PType.Int64, a => a(0))
    val no                         = Seq[VExpr](
      // Functions, listed or not: random() draws another value, others may fail
      Compare(CmpOp.Lt, TestRowFn("random", Nil, PType.Float64, _ => 0.5), zeroD),
      Compare(CmpOp.Gt, fn("length", str), zero),
      // Casts and arithmetic that can fail
      Compare(CmpOp.Gt, CastExpr(str, PType.Int64), zero),
      Compare(CmpOp.Gt, CastExpr(str, PType.Float64), zeroD),
      Compare(CmpOp.Gt, CastExpr(dec, PType.Int64), zero),
      Compare(CmpOp.Gt, Arith(ArithOp.Add, long, long, PType.Int64), zero),
      Compare(CmpOp.Gt, Arith(ArithOp.Div, dbl, dbl, PType.Float64), zeroD),
      Compare(CmpOp.Gt, Negate(long), zero),
      // Values without a fixed type, and operands of different types
      Compare(CmpOp.Eq, any, any),
      Compare(CmpOp.Eq, long, dbl),
      InList(any, Set(1L), false, false),
      // A bare column, and a part that isn't listed
      ColRef(6, PType.Bool, "b"),
      AndExpr(Compare(CmpOp.Gt, long, zero), Compare(CmpOp.Gt, fn("abs", long), zero)),
      OrExpr(Compare(CmpOp.Gt, long, zero), Compare(CmpOp.Gt, fn("abs", long), zero)),
      Materialized(BoolVec(Array(true), null))
    )
    no.foreach(e => (e.display -> SpilledGroupFilter.movable(e)) shouldBe (e.display -> false))
  }

  test("should move a filter only through column selections") {
    def agg = HashAggOp(BatchesOp(schema, batches), keys, aggs, outSchema)
    def set(f: FilterOp): Option[String] =
      val a = PartitionedAggOp(
        BatchesOp(schema, batches),
        keys,
        aggs,
        outSchema,
        ThreadPoolRunner(2)
      )
      SpilledGroupFilter.install(f, ScanOp(BreakerSource(a, "Aggregate"), outSchema, None, None))
      Option(a.groupFilter).map(_.display)
    def over(i: Int) = Compare(CmpOp.Gt, intCol(i, "c"), Const(1L, PType.Int64))
    set(FilterOp(agg, over(3))) shouldBe Some("(#3>lit(1:long))")
    def select(op: Operator, is: Int*) = ProjectOp(
      op,
      is.map(i => ColRef(i, op.schema(i).ptype, op.schema(i).name)).toIndexedSeq,
      Schema(is.map(op.schema(_)).toIndexedSeq)
    )
    set(FilterOp(select(agg, 3, 0), over(0))) shouldBe Some("(#3>lit(1:long))")
    set(FilterOp(select(select(agg, 3, 0), 1, 0), over(0))) shouldBe Some("(#0>lit(1:long))")
    // A computed column, another filter (which also selects columns), and a limit
    val computed = ProjectOp(
      agg,
      IndexedSeq(Arith(ArithOp.Add, intCol(0, "k"), intCol(3, "n"), PType.Int64)),
      Schema(IndexedSeq(Field("c", PType.Int64)))
    )
    set(FilterOp(computed, over(0))) shouldBe None
    set(FilterOp(FilterOp(agg, over(0), Array(3, 0)), over(0))) shouldBe None
    set(FilterOp(LimitOp(agg, 10, 0), over(3))) shouldBe None
    // An aggregation without keys has no partitions
    val global = HashAggOp(
      BatchesOp(schema, batches),
      IndexedSeq.empty,
      IndexedSeq(aggs(1)),
      Schema(IndexedSeq(outSchema(3)))
    )
    set(FilterOp(global, over(0))) shouldBe None
  }

  // --- Queries

  private val tables   = TpchGen.tables(0.01)
  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  // Tables of several row groups, whose scans split: their aggregations have two phases, and a
  // projection between the partitioned aggregation and the filter
  private lazy val parquetDir: String =
    Class.forName("org.duckdb.DuckDBDriver")
    val conn = java.sql.DriverManager.getConnection("jdbc:duckdb:")
    try Seq("lineitem", "orders").foreach { t =>
        EngineTPCHBench.execute(
          conn,
          s"copy (from 'spec/tpch/data/${t}.parquet') to '${dataRoot}/${t}.parquet' (format parquet, row_group_size 4096)"
        )
      }
    finally conn.close()
    dataRoot.getPath

  private def engineOf(
      threshold: Long,
      disabled: Seq[Optimization] = Nil,
      parquet: Boolean = false
  ): WvletEngine =
    val e = WvletEngine(optimizer =
      OptimizerOptions().withValidatePlans(true).withDisabled(disabled*)
    ).withMemoryPool(MemoryPool())
      .withSpillDirectory(spillRoot.getPath)
      .withSpillThreshold(threshold)
    if parquet then
      Seq("lineitem", "orders").foreach(t =>
        e.catalog.registerParquet(t, s"${parquetDir}/${t}.parquet")
      )
    else
      tables.foreach(e.catalog.register)
    e

  private val small = 64L * 1024
  private val off   = Seq(Optimization.FilterSpilledGroups)

  private val spilling  = engineOf(small)
  private val unspilled = engineOf(1L << 40)

  private def withQuery[A](query: String)(f: Context ?=> Relation => A): A =
    val unit      = CompilationUnit.fromSqlString(query)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    f(EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}")))

  private def rows(e: WvletEngine, query: String): Seq[String] =
    withQuery(query)(q => e.execute(q).rows.map(_.mkString("|")).toSeq.sorted)

  private def explain(e: WvletEngine, query: String): String = withQuery(query)(e.explain(_))

  private val groups =
    "select l_orderkey, count(*) as n, sum(l_quantity) as q from lineitem " + "group by l_orderkey"

  // Whether the filter moves, and the query. Each has a filter above a spilling aggregation
  private val queries: Seq[(String, Boolean, String)] = Seq(
    ("having", true, s"${groups} having count(*) > 6"),
    (
      "a projection between",
      true,
      s"select n, k + 1 from (select n, l_orderkey as k from (${groups}) a) b where n > 6 and k > 100"
    ),
    (
      "an alias of the group key",
      true,
      "select k, n from (select l_orderkey as k, count(*) as n from lineitem group by l_orderkey)" +
        " t where k < n"
    ),
    ("keeps every group", true, s"select * from (${groups}) t where n >= 0"),
    ("keeps no group", true, s"select * from (${groups}) t where n > 100"),
    (
      "NULL conditions",
      true,
      "select * from (select l_orderkey, max(case when l_linenumber > 5 then l_linenumber end) " +
        "as m from lineitem group by l_orderkey) t where m > 5"
    ),
    (
      "a NULL test",
      true,
      "select * from (select l_orderkey, max(case when l_linenumber > 5 then l_linenumber end) " +
        "as m from lineitem group by l_orderkey) t where m is null"
    ),
    (
      "a join above",
      true,
      s"select o.o_custkey, t.n from (${groups}) t join orders o on t.l_orderkey = o.o_orderkey " +
        "where t.n > 6"
    ),
    (
      "a left join above",
      true,
      s"select t.l_orderkey, o.o_custkey from (select * from (${groups}) g where n > 6) t " +
        "left join orders o on t.l_orderkey = o.o_orderkey and o.o_orderstatus = 'F'"
    ),
    (
      "nested aggregations",
      true,
      s"select n, count(*) as c from (select * from (${groups}) t where n > 4) u group by n " +
        "having count(*) > 1"
    ),
    (
      "a union of two aggregations",
      true,
      s"select * from (select l_orderkey, n from (${groups}) t where n > 6 union all select " +
        "l_partkey, n from (select l_partkey, count(*) as n from lineitem group by l_partkey) s " +
        "where n > 35) u"
    ),
    (
      "string keys",
      true,
      "select * from (select l_comment, count(*) as n from lineitem group by " +
        "l_comment) t where n > 1"
    ),
    ("a function", false, s"select * from (${groups}) t where abs(n - 4) > 2"),
    (
      "an aggregate that isn't a column",
      false,
      "select * from (select l_orderkey, " +
        "avg(l_quantity) + 1 as a from lineitem group by l_orderkey) t where a > 40"
    )
  )

  for
    parquet              <- Seq(false, true)
    (name, moves, query) <- queries
  do
    val source =
      if parquet then
        "two phases"
      else
        "one phase"
    test(s"should return the same rows with and without the filter moved: ${name}, ${source}") {
      if TaskRunner.default.parallelism <= 1 then
        ignore("Plans are not parallelized on one processor")
      val on                      = engineOf(small, parquet = parquet)
      val disabled                = engineOf(small, off, parquet)
      val fits                    = engineOf(1L << 40, parquet = parquet)
      val expected                = rows(fits, query)
      val files                   = AggSpill.filesWritten.get()
      val (onRows, kept, dropped) = counted(rows(on, query))
      // Else a filter that doesn't move says nothing
      (AggSpill.filesWritten.get() > files) shouldBe true
      val (offRows, k0, d0) = counted(rows(disabled, query))
      val (_, k1, d1)       = counted(rows(fits, query))
      onRows shouldBe expected
      offRows shouldBe expected
      (kept + dropped > 0) shouldBe moves
      // Off, and for an aggregation that fits, nothing is tested early
      (k0 + d0 + k1 + d1) shouldBe 0L
      explain(on, query) shouldBe explain(disabled, query)
      explain(fits, query) shouldBe explain(on, query)
      spillFolders shouldBe Nil
    }
  end for

  // The groups that pass in the query's only spilled aggregation, counted by the query itself
  test("should keep exactly the groups that pass, NULL conditions among the others") {
    if TaskRunner.default.parallelism <= 1 then
      ignore("Plans are not parallelized on one processor")
    val nullable =
      "select l_orderkey, count(*) as n, max(case when l_linenumber > 5 then l_linenumber end) " +
        "as m, sum(l_quantity) as q from lineitem group by l_orderkey"
    for
      parquet <- Seq(false, true)
      cond    <- Seq("m > 5", "m is null", "not (m > 6)", "n > 6", "n > 6 or m is null")
    do
      val e                    = engineOf(small, parquet = parquet)
      val total                = rows(engineOf(1L << 40, parquet = parquet), nullable).size
      val (out, kept, dropped) = counted(rows(e, s"select * from (${nullable}) t where ${cond}"))
      (cond, kept) shouldBe (cond, out.size.toLong)
      kept + dropped shouldBe total.toLong
      (out.size > 0 && out.size < total) shouldBe true
  }

  test("should not move a filter that draws random values") {
    if TaskRunner.default.parallelism <= 1 then
      ignore("Plans are not parallelized on one processor")
    val q                  = s"select * from (${groups}) t where random() < 0.5 and n > 2"
    val files              = AggSpill.filesWritten.get()
    val (_, kept, dropped) = counted(rows(spilling, q))
    (AggSpill.filesWritten.get() > files) shouldBe true
    kept + dropped shouldBe 0L
  }

  test("should set the filter, over the aggregation's own columns, only with the toggle on") {
    if TaskRunner.default.parallelism <= 1 then
      ignore("Plans are not parallelized on one processor")
    // The projections above an aggregation, and its filter
    def filters(e: WvletEngine, query: String): Seq[(Boolean, String)] =
      withQuery(query) { r =>
        def collect(op: Operator, below: Boolean): Seq[(Boolean, String)] =
          val own =
            op match
              case a: PartitionedAggOp if a.groupFilter != null =>
                Seq((below, a.groupFilter.display))
              case _ =>
                Nil
          own ++ (op.children ++ op.sharedInputs).flatMap(collect(_, op.isInstanceOf[ProjectOp]))
        val op = e.physicalPlan(GenSQL.expand(r, summon[Context]))
        try collect(op, false)
        finally op.close()
      }
    // n is the aggregation's second aggregate, in a plan that keeps the first
    val q =
      "select * from (select l_orderkey, min(l_partkey) as p, count(*) as n from lineitem group " +
        "by l_orderkey) t where n > 6"
    for parquet <- Seq(false, true) do
      filters(engineOf(small, parquet = parquet), q) shouldBe Seq((parquet, "(#2>lit(6:long))"))
      filters(engineOf(small, off, parquet), q) shouldBe Nil
    // A projection that swaps two columns of one type, which nothing pushes the filter through
    val swapped =
      "select * from (select b as x, a as y from (select l_orderkey, min(l_partkey) as a, " +
        "max(l_partkey) as b from lineitem group by l_orderkey) t) u where x > 1990"
    for parquet <- Seq(false, true) do
      filters(engineOf(small, parquet = parquet), swapped).map(_._2) shouldBe
        Seq("(#2>lit(1990:long))")
  }

  test("should return every reservation and file when the query fails, and run the next one") {
    val pool   = MemoryPool()
    val failed = Seq(
      // The filter above fails on a value, so it isn't moved
      spilling.withMemoryPool(pool) ->
        s"select * from (${groups}) t where cast(concat('x', cast(n as varchar)) as bigint) > 6",
      // The projection above the moved filter fails
      spilling.withMemoryPool(pool) ->
        s"select cast(concat('x', cast(n as varchar)) as bigint) from (${groups}) t where n > 6",
      // The input passes the query's limit, before a file is written
      spilling.withMemoryPool(pool).withSpillThreshold(1).withQueryMemoryLimit(1L << 20) ->
        s"${groups} having count(*) > 6"
    )
    for ((e, q), writes) <- failed.zip(Seq(true, true, false)) do
      val files = AggSpill.filesWritten.get()
      intercept[Exception](rows(e, q))
      AggSpill.filesWritten.get() > files shouldBe writes
      pool.reservedBytes shouldBe 0L
      pool.openQueries shouldBe 0
      spillFolders shouldBe Nil
    val q = s"${groups} having count(*) > 6"
    rows(spilling.withMemoryPool(pool), q) shouldBe rows(unspilled, q)
    pool.reservedBytes shouldBe 0L
  }

  test("should stop and release a spilled aggregation when the query is cancelled") {
    if TaskRunner.default.parallelism <= 1 then
      ignore("Plans are not parallelized on one processor")
    val pool = MemoryPool()
    val e    = spilling.withMemoryPool(pool)
    val q    =
      s"select * from (${groups}) t join lineitem l on t.l_orderkey = l.l_orderkey where n > 2"
    def tested = SpilledGroupFilter.groupsKept.get() + SpilledGroupFilter.groupsDropped.get()
    val before = tested
    @volatile
    var ended: Throwable = null
    val t                = Thread { () =>
      try
        while true do
          rows(e, q)
      catch
        case x: Throwable =>
          ended = x
    }
    t.setDaemon(true)
    t.start()
    val deadline = System.nanoTime() + 30000000000L
    // Waves are running
    while tested == before && System.nanoTime() < deadline do
      Thread.sleep(1)
    val ran = tested > before
    // Before any check, so that a failed one leaves no query running for the next tests
    t.interrupt()
    t.join(30000)
    ran shouldBe true
    t.isAlive shouldBe false
    ended match
      case x: WvletLangException =>
        x.statusCode shouldBe StatusCode.QUERY_CANCELLED
      case _: InterruptedException =>
      // Interrupted between two queries
      case other =>
        fail(s"Ended by ${other}")
    pool.reservedBytes shouldBe 0L
    spillFolders shouldBe Nil
  }

end SpilledGroupFilterTest
