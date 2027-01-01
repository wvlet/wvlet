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
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.EngineResult
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TpchGen
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.lang.model.plan.ExecuteQuery
import wvlet.lang.model.plan.ExecuteTasks
import wvlet.lang.model.plan.ExecutionPlan
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

import java.io.File
import java.nio.file.Files

/** Partitioned aggregations past the spill threshold spill their input (`spill_aggregation`) */
class AggSpillTest extends UniTest:
  private val tables    = TpchGen.tables(0.01)
  private val spillRoot = Files.createTempDirectory("wvlet-agg-spill-test").toFile

  override def afterAll: Unit =
    def rm(f: File): Unit =
      Option(f.listFiles()).foreach(_.foreach(rm))
      f.delete()
    rm(spillRoot)

  private def engineOf(opts: OptimizerOptions = OptimizerOptions()) =
    val e = WvletEngine(optimizer = opts)
      .withMemoryPool(MemoryPool())
      .withSpillDirectory(spillRoot.getPath)
    tables.foreach(e.catalog.register)
    e

  private val compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
  )

  private def run(engine: WvletEngine, query: String): EngineResult =
    withRelation(query)(engine.execute(_))

  private def withRelation[A](query: String)(f: Context ?=> Relation => A): A =
    val unit = CompilationUnit.fromWvletString(query)
    val r    = compiler.compileSingleUnit(unit)
    r.reportAllErrors
    given ctx: Context                           = r.context
    def find(e: ExecutionPlan): Option[Relation] =
      e match
        case ExecuteQuery(q: Relation) =>
          Some(q)
        case ExecuteTasks(ts) =>
          ts.iterator.flatMap(find).nextOption()
        case _ =>
          None
    f(find(unit.executionPlan).get)

  private def rowsOf(r: EngineResult): RowBag = RowBag(r.rows)

  /** Spill files and splits the aggregations of `body` made */
  private def spills[A](body: => A): (A, Long, Long) =
    val files  = AggSpill.filesWritten.get()
    val splits = AggSpill.filesSplit.get()
    val a      = body
    (a, AggSpill.filesWritten.get() - files, AggSpill.filesSplit.get() - splits)

  private def spillFolders: Seq[String] = Option(spillRoot.list()).map(_.toSeq).getOrElse(Nil)

  private val queries = Seq(
    "from lineitem group by l_orderkey select l_orderkey, n = _.count, q = l_quantity.sum, " +
      "p = l_extendedprice.avg",
    "from lineitem group by l_shipinstruct, l_shipmode, l_returnflag select l_shipinstruct, " +
      "l_shipmode, l_returnflag, n = _.count, c = l_comment.max",
    "from lineitem group by l_shipdate, l_linestatus select l_shipdate, l_linestatus, " +
      "d = l_discount.sum, s = l_suppkey.min",
    "from orders group by o_custkey, o_orderpriority select o_custkey, o_orderpriority, " +
      "n = _.count, t = o_totalprice.sum"
  )

  test("should give the same groups when aggregations spill as when they fit") {
    val inMemory = engineOf()
    // Under a 256 KB threshold every aggregation spills, and the partitions fit in waves
    val spilling = engineOf().withSpillThreshold(256L * 1024)
    queries.foreach { q =>
      val expected               = rowsOf(run(inMemory, q))
      val (actual, files, split) = spills(rowsOf(run(spilling, q)))
      debug(s"${q}: ${files} spill files, ${split} split")
      files > 0 shouldBe true
      actual shouldBe expected
    }
    spillFolders shouldBe Nil
  }

  test("should split a spilled partition that does not fit alone") {
    val inMemory = engineOf()
    // No headroom at all: every partition is split once, then runs anyway
    val spilling               = engineOf().withSpillThreshold(1)
    val q                      = queries.head
    val expected               = rowsOf(run(inMemory, q))
    val (actual, files, split) = spills(rowsOf(run(spilling, q)))
    split > 0 shouldBe true
    files > split shouldBe true
    actual shouldBe expected
    spillFolders shouldBe Nil
  }

  test("should return every reservation of a spilled aggregation once drained") {
    val engine           = engineOf()
    val memory           = MemoryPool().newQuery().withSpill(256L * 1024, spillRoot.getPath)
    val (rows, files, _) = spills {
      withRelation(queries.head) { r =>
        MemoryContext.withCurrent(memory) {
          val op = engine.physicalPlan(GenSQL.expand(r, summon[Context]))
          try op.drain().map(_.size).sum
          finally op.close()
        }
      }
    }
    files > 0 shouldBe true
    rows > 0 shouldBe true
    memory.reservedBytes shouldBe 0L
    memory.close()
    spillFolders shouldBe Nil
  }

  test("should write fewer bytes for the same rows with latin1_spill_strings") {
    def spilled(opts: OptimizerOptions): (Seq[String], Long) =
      val engine = engineOf(opts).withSpillThreshold(256L * 1024)
      val memory = engine.newQueryMemory()
      try
        withRelation(queries(1)) { r =>
          MemoryContext.withCurrent(memory) {
            val op = engine.physicalPlan(GenSQL.expand(r, summon[Context]))
            try
              val rows =
                op.drain().flatMap(b => (0 until b.size).map(i => b.row(i).mkString("|"))).sorted
              (rows, memory.spilledBytes)
            finally
              op.close()
          }
        }
      finally memory.close()
    val (latin1, small) = spilled(OptimizerOptions())
    val (utf16, large)  = spilled(OptimizerOptions().withDisabled(Optimization.Latin1SpillStrings))
    latin1 shouldBe utf16
    latin1.nonEmpty shouldBe true
    small > 0 shouldBe true
    (small * 10 < large * 9) shouldBe true
    spillFolders shouldBe Nil
  }

  test("should hold the input in memory with spill_aggregation off") {
    val engine = engineOf(OptimizerOptions().withDisabled(Optimization.SpillAggregation))
      .withSpillThreshold(1)
    val (r, files, _) = spills(run(engine, queries.head))
    files shouldBe 0L
    r.numRows > 0 shouldBe true
  }

  test("should route spilled partitions by another hash unless spilled_routing_remix is off") {
    // PartitionedAggOpTest checks what the flag does
    def flags(opts: OptimizerOptions): Seq[Boolean] =
      withRelation("from lineitem group by l_comment select l_comment, n = _.count") { r =>
        def collect(op: Operator): Seq[Boolean] =
          val own =
            op match
              case a: PartitionedAggOp =>
                Seq(a.remixSpilledRouting)
              case _ =>
                Nil
          own ++ op.children.flatMap(collect)
        val op = engineOf(opts).physicalPlan(GenSQL.expand(r, summon[Context]))
        try collect(op)
        finally op.close()
      }
    val on  = flags(OptimizerOptions())
    val off = flags(OptimizerOptions().withDisabled(Optimization.SpilledRoutingRemix))
    on.size shouldBe off.size
    on.forall(identity) shouldBe true
    off.exists(identity) shouldBe false
    // One thread plans no partitioned aggregation
    if TaskRunner.default.parallelism > 1 then
      on.nonEmpty shouldBe true
  }

  // k repeats every 500 rows, and a chunk of the router holds many repeats
  private val partialSchema = Schema(
    IndexedSeq(
      Field("s", PType.Int64),
      Field("k", PType.Int64),
      Field("m", PType.Str),
      Field("d", PType.Float64)
    )
  )

  private def partialRows(distinctKeys: Int): Seq[Batch] = (0 until 40).map { b =>
    val r = Array.tabulate(1000)(i => b * 1000 + i)
    Batch(
      Array(
        LongVec(PType.Int64, r.map(_.toLong), r.map(_ % 7 == 0)),
        LongVec(PType.Int64, r.map(i => (i % distinctKeys).toLong), r.map(_ % distinctKeys == 3)),
        StrVec(r.map(i => s"v${i * 31 % 1009}"), r.map(_ % 11 == 0)),
        DoubleVec(r.map(_ * 0.1), null)
      ),
      1000
    )
  }

  private def agg(name: String, column: Int): AggCall =
    val t = partialSchema.types(column)
    AggCall(name, Seq(ColRef(column, t, "")), false, None, t)

  private val partialKey = IndexedSeq[VExpr](ColRef(1, PType.Int64, "k"))

  // (sorted rows, rows merged, bytes spilled)
  private def spillPartials(
      batches: Seq[Batch],
      aggs: IndexedSeq[AggCall],
      merge: Boolean
  ): (Seq[String], Long, Long) =
    val schema = Schema(IndexedSeq(0, 1, 2).map(partialSchema.fields))
    val out    = Schema(schema.fields(1) +: aggs.map(a => Field(a.name, a.ptype)))
    val memory = MemoryPool().newQuery().withSpill(64L * 1024, spillRoot.getPath)
    val before = SpilledPartials.rowsMerged.get()
    try
      val rows =
        MemoryContext.withCurrent(memory) {
          PartitionedAggOp(
            BatchesOp(schema, batches.map(b => Batch(b.columns.take(3), b.size))),
            partialKey,
            aggs,
            out,
            TaskRunner.default,
            minParallelRows = 0
          ).withMergeSpilledPartials(merge)
            .drain()
            .flatMap(b => (0 until b.size).map(i => b.row(i).mkString("|")))
            .sorted
        }
      memory.reservedBytes shouldBe 0L
      (rows, SpilledPartials.rowsMerged.get() - before, memory.spilledBytes)
    finally
      memory.close()

  test("should merge equal keys of a chunk before spilling it") {
    val batches                = partialRows(distinctKeys = 500)
    val aggs                   = IndexedSeq(agg("max", 2), agg("sum", 0))
    val (on, merged, small)    = spillPartials(batches, aggs, merge = true)
    val (off, unmerged, large) = spillPartials(batches, aggs, merge = false)
    on shouldBe off
    on.size shouldBe 500
    val rows = batches.flatMap(b => (0 until b.size).map(b.row))
    on shouldBe
      rows
        .groupBy(_(1))
        .map { (k, rs) =>
          val texts = rs.map(_(2)).filter(_ != null).map(_.toString)
          val sums  = rs.map(_(0)).filter(_ != null).map(_.toString.toLong)
          s"${k}|${texts.max}|${sums.sum}"
        }
        .toSeq
        .sorted
    merged > 30000 shouldBe true
    unmerged shouldBe 0L
    (small * 4 < large) shouldBe true
    spillFolders shouldBe Nil
  }

  test("should not merge chunks of near-unique keys") {
    val batches         = partialRows(distinctKeys = 39000)
    val aggs            = IndexedSeq(agg("max", 2), agg("sum", 0))
    val (on, merged, _) = spillPartials(batches, aggs, merge = true)
    merged shouldBe 0L
    on shouldBe spillPartials(batches, aggs, merge = false)._1
  }

  test("should merge only aggregates that read their own results") {
    def of(columns: Seq[Int], aggs: AggCall*): Boolean =
      SpilledPartials
        .of(Schema(columns.toIndexedSeq.map(partialSchema.fields)), partialKey, aggs.toIndexedSeq)
        .isDefined
    of(Seq(0, 1, 2), agg("sum", 0), agg("min", 2)) shouldBe true
    of(Seq(0, 1), agg("max", 0)) shouldBe true
    // A column that no aggregate reads, or that two read
    of(Seq(0, 1, 2), agg("sum", 0)) shouldBe false
    of(Seq(0, 1), agg("sum", 0), agg("min", 0)) shouldBe false
    of(Seq(0, 1), agg("count", 0)) shouldBe false
    of(Seq(0, 1), agg("sum", 0).copy(distinct = true)) shouldBe false
    // A sum of another type than its argument
    of(Seq(0, 1), agg("sum", 0).copy(ptype = PType.Decimal(38, 0))) shouldBe false
    // The partial sums of an average of integers
    of(Seq(0, 1, 2, 3), agg("sum", 0), agg("min", 2), agg("sum", 3)) shouldBe true
  }

  test("should estimate the distinct hashes of a chunk") {
    val random = scala.util.Random(42)
    for (rows, distinct) <- Seq(100000 -> 1000, 100000 -> 50000, 65536 -> 65536) do
      val values   = Array.fill(distinct)(random.nextInt())
      val hashes   = IndexedSeq(Array.tabulate(rows)(i => values(i % distinct)))
      val estimate = SpilledPartials.distinctHashes(hashes)
      math.abs(estimate - distinct) < distinct * 0.05 shouldBe true
    SpilledPartials.distinctHashes(IndexedSeq.empty) shouldBe 0L
  }

  test("should aggregate spilled files in what the kept groups leave of the limit") {
    val in   = Schema(IndexedSeq(Field("v", PType.Int64), Field("k", PType.Int64)))
    val out  = Schema(IndexedSeq(Field("k", PType.Int64), Field("sum", PType.Int64)))
    val rows = 1000000
    // Two rows per group: the input doesn't fit in the limit, and its groups do
    val input = (0 until rows by 1000).map { from =>
      val v = Array.tabulate(1000)(i => (from + i).toLong)
      Batch(
        Array[Vec](
          LongVec(PType.Int64, v, null),
          LongVec(PType.Int64, v.map(_ % (rows / 2)), null)
        ),
        1000
      )
    }
    val limit  = 16L << 20
    val pool   = MemoryPool()
    val memory = pool.newQuery(limit).withSpill(SpillThreshold.belowLimit(limit), spillRoot.getPath)
    MemoryContext.withCurrent(memory) {
      val source = BreakerSource(
        PartitionedAggOp(
          BatchesOp(in, input),
          partialKey,
          IndexedSeq(agg("sum", 0)),
          out,
          TaskRunner.default
        ),
        "Aggregate"
      )
      source.scan(ScanSpec()).map(_.size).sum shouldBe rows / 2
      memory.spilledBytes > 0 shouldBe true
      // The groups that the source keeps, once
      (memory.reservedBytes >= 8L * rows && memory.reservedBytes < 9L * rows) shouldBe true
      source.close()
      memory.reservedBytes shouldBe 0L
    }
    memory.close()
    pool.reservedBytes shouldBe 0L
  }

  test("should make holders spill sooner only when kept groups leave less than the threshold") {
    val pool = MemoryPool()
    val ctx  = pool.newQuery(1000).withSpill(700, spillRoot.getPath)
    ctx.holdUnspillable(200)
    ctx.spillHeadroom shouldBe 700L
    ctx.holdUnspillable(300)
    ctx.spillHeadroom shouldBe 500L
    ctx.tryReserve(501) shouldBe false
    ctx.tryReserve(500) shouldBe true
    pool.reservedBytes shouldBe 1000L
    intercept[WvletLangException](ctx.holdUnspillable(1)).statusCode shouldBe
      StatusCode.RESOURCE_EXHAUSTED
    ctx.returnUnspillable(501)
    ctx.reservedBytes shouldBe 500L
    ctx.close()
    ctx.returnUnspillable(10)
    pool.reservedBytes shouldBe 0L
  }

  test("should return what a failed aggregation reserved, and delete its spill files") {
    val in = Schema(IndexedSeq(Field("k", PType.Int64), Field("v", PType.Int64)))
    val n  = 1 << 18
    // Each batch is a chunk of 4 MB, and the third one waits for the first to be written
    def batches = Iterator
      .range(0, 3)
      .map { b =>
        val ks = Array.tabulate(n)(i => (b * n + i).toLong)
        Batch(Array(LongVec(PType.Int64, ks, null), LongVec(PType.Int64, ks, null)), n)
      }
    val child = IteratorOp(
      in,
      () => batches ++ Iterator(0).map(_ => throw IllegalStateException("the input failed")),
      "input"
    )
    val runner = ThreadPoolRunner(2)
    val memory = MemoryPool().newQuery().withSpill(1, spillRoot.getPath)
    val files  = AggSpill.filesWritten.get()
    try
      val op =
        MemoryContext.withCurrent(memory)(
          PartitionedAggOp(
            child,
            IndexedSeq(ColRef(0, PType.Int64, "k")),
            IndexedSeq(AggCall("sum", Seq(ColRef(1, PType.Int64, "v")), false, None, PType.Int64)),
            in,
            runner
          )
        )
      intercept[IllegalStateException](op.drain()).getMessage shouldBe "the input failed"
      AggSpill.filesWritten.get() > files shouldBe true
      spillFolders.size shouldBe 1
      // Returned by the failure itself, before anything is closed
      memory.reservedBytes shouldBe 0L
      op.close()
    finally
      memory.close()
      runner.shutdown()
    spillFolders shouldBe Nil
  }

  test("should delete the spill files when the query's memory context closes") {
    val ctx    = MemoryPool().newQuery().withSpill(1, spillRoot.getPath)
    val schema = Schema(IndexedSeq(Field("i", PType.Int64)))
    val f      = ctx.spillSpace.newFile(schema)
    f.append(Batch(Array(LongVec(PType.Int64, Array(1L, 2L), null)), 2))
    f.finish()
    f.read().map(_.size).sum shouldBe 2
    ctx.spilledBytes > 0 shouldBe true
    spillFolders.size shouldBe 1
    ctx.close()
    spillFolders shouldBe Nil
    intercept[WvletLangException](ctx.spillSpace)
    intercept[WvletLangException](f.read())
  }

  test("should make the spill folder readable by its owner only") {
    val space = FileSpillSpace(spillRoot.getPath)
    val f     = space.newFile(Schema(IndexedSeq.empty))
    val dir   = spillRoot.listFiles().find(_.getName.startsWith("wvlet-spill-")).get
    val perms = Files.getPosixFilePermissions(dir.toPath)
    perms.toString shouldBe "[OWNER_READ, OWNER_WRITE, OWNER_EXECUTE]"
    f.finish()
    space.close()
    space.close()
    spillFolders shouldBe Nil
    intercept[WvletLangException](space.newFile(Schema(IndexedSeq.empty)))
  }

end AggSpillTest
