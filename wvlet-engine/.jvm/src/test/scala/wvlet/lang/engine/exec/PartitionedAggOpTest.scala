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

import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

class PartitionedAggOpTest extends UniTest:
  private val runner = ThreadPoolRunner(4)

  override def afterAll: Unit = runner.shutdown()

  private val schema = Schema(
    IndexedSeq(Field("k", PType.Int64), Field("s", PType.Str), Field("v", PType.Int64))
  )

  /** 10 batches of 1000 rows; k repeats every 997 rows, s is NULL on every 13th row */
  private val batches: Seq[Batch] = (0 until 10).map { b =>
    val n = 1000
    val r = Array.tabulate(n)(i => b * n + i)
    Batch(
      Array(
        LongVec(PType.Int64, r.map(i => (i % 997).toLong), null),
        StrVec(r.map(i => s"s${i % 5}"), r.map(_ % 13 == 0)),
        LongVec(PType.Int64, r.map(i => (i % 31).toLong), null)
      ),
      n
    )
  }

  private val keys = IndexedSeq[VExpr](ColRef(0, PType.Int64, "k"), ColRef(1, PType.Str, "s"))
  private val aggs = IndexedSeq(
    AggCall("count", Nil, false, None, PType.Int64),
    AggCall("sum", Seq(ColRef(2, PType.Int64, "v")), false, None, PType.Int64),
    AggCall("count", Seq(ColRef(2, PType.Int64, "v")), true, None, PType.Int64)
  )

  private val outSchema = Schema(
    IndexedSeq(
      Field("k", PType.Int64),
      Field("s", PType.Str),
      Field("n", PType.Int64),
      Field("total", PType.Int64),
      Field("distinct_v", PType.Int64)
    )
  )

  private def rows(op: Operator): Seq[String] =
    try
      op.drain()
        .flatMap(b => (0 until b.size).map(i => b.row(i).map(String.valueOf).mkString(",")))
        .sorted
    finally op.close()

  test("should return the same groups as a sequential aggregation") {
    val expected = rows(HashAggOp(BatchesOp(schema, batches), keys, aggs, outSchema))
    val actual   = rows(
      PartitionedAggOp(
        BatchesOp(schema, batches),
        keys,
        aggs,
        outSchema,
        runner,
        minParallelRows = 0
      )
    )
    actual.size shouldBe expected.size
    actual shouldBe expected
    // NULL string keys form their own groups
    actual.exists(_.contains(",null,")) shouldBe true
  }

  test("should aggregate small inputs in input order on the calling thread") {
    val small    = batches.take(1)
    val expected = HashAggOp(BatchesOp(schema, small), keys, aggs, outSchema).drain()
    val actual   = PartitionedAggOp(BatchesOp(schema, small), keys, aggs, outSchema, runner).drain()
    actual.map(_.size) shouldBe expected.map(_.size)
    actual.head.row(0).toSeq shouldBe expected.head.row(0).toSeq
  }

  test("should give the same output, in the same order, routing input rows in parallel or not") {
    // Unsorted rows: each partition's groups come in first-seen order, which must not change
    def run(parallel: Boolean): Seq[Seq[Any]] =
      val op = PartitionedAggOp(
        BatchesOp(schema, batches),
        keys,
        aggs,
        outSchema,
        runner,
        minParallelRows = 0,
        parallelPartitioning = parallel
      )
      try op.drain().flatMap(b => (0 until b.size).map(i => b.row(i).toSeq))
      finally op.close()
    val sequential = run(false)
    sequential.nonEmpty shouldBe true
    run(true) shouldBe sequential
  }

  test("should give the same groups routing by a packed key or not") {
    // Two Int64 keys, one with NULLs, pack into one; half the input batches are deferred
    val packSchema = Schema(
      IndexedSeq(Field("a", PType.Int64), Field("b", PType.Int64), Field("v", PType.Int64))
    )
    val input = (0 until 8).map { j =>
      val n = 1000
      val r = Array.tabulate(n)(i => j * n + i)
      val b = Batch(
        Array(
          LongVec(PType.Int64, r.map(i => (i % 101).toLong), r.map(_ % 17 == 0)),
          LongVec(PType.Int64, r.map(i => (i % 7).toLong), null),
          LongVec(PType.Int64, r.map(i => (i % 31).toLong), null)
        ),
        n
      )
      if j % 2 == 0 then
        b.take(Array.tabulate(n / 2)(_ * 2), n / 2)
      else
        b
    }
    val packKeys = IndexedSeq[VExpr](ColRef(0, PType.Int64, "a"), ColRef(1, PType.Int64, "b"))
    val packOut  = Schema(
      IndexedSeq(
        Field("a", PType.Int64),
        Field("b", PType.Int64),
        Field("n", PType.Int64),
        Field("total", PType.Int64),
        Field("distinct_v", PType.Int64)
      )
    )
    def run(packed: Boolean): Seq[Seq[Any]] =
      // Fresh deferred batches per run: reading a deferred column caches it
      val op = PartitionedAggOp(
        BatchesOp(packSchema, input.map(b => b.take(Array.tabulate(b.size)(identity), b.size))),
        packKeys,
        aggs,
        packOut,
        runner,
        minParallelRows = 0,
        packKeys = true
      ).withPackedRouting(packed)
      try
        val out = op.drain().flatMap(b => (0 until b.size).map(i => b.row(i).toSeq))
        op.usedPackedRouting shouldBe packed
        out
      finally
        op.close()
    // Partitions are chosen by the hash of the packed key, so groups come in another order
    def sorted(out: Seq[Seq[Any]]): Seq[String] =
      out.map(_.map(String.valueOf).mkString(",")).sorted
    val expected = rows(HashAggOp(BatchesOp(packSchema, input), packKeys, aggs, packOut))
    val copied   = run(false)
    copied.exists(_.head == null) shouldBe true
    sorted(copied) shouldBe expected
    sorted(run(true)) shouldBe expected
  }

  test("should give the same output sizing partitions by rows under a capped group estimate") {
    def run(byRows: Boolean, pack: Boolean): Seq[Seq[Any]] =
      val op = PartitionedAggOp(
        BatchesOp(schema, batches),
        keys.take(1),
        aggs,
        Schema(outSchema.fields.patch(1, Nil, 1)),
        runner,
        minParallelRows = 0,
        expectedGroups = GroupTable.MaxPresizeGroups,
        packKeys = pack
      ).withSizeByRows(byRows)
      try op.drain().flatMap(b => (0 until b.size).map(i => b.row(i).toSeq))
      finally op.close()
    Seq(false, true).foreach { pack =>
      val split = run(false, pack)
      split.size shouldBe 997
      run(true, pack) shouldBe split
    }
  }

  test("should spill an input that fits when its routed copy does not") {
    val expected = rows(HashAggOp(BatchesOp(schema, batches), keys, aggs, outSchema))
    val input    = batches.map(MemoryContext.estimatedBytes).sum
    val dir      = java.nio.file.Files.createTempDirectory("wvlet-agg-routing-test").toFile
    // The input fits under the threshold; the input and its routed copy don't
    def run(count: Boolean): (Seq[String], Long) =
      val memory = MemoryPool().newQuery().withSpill(input * 3 / 2, dir.getPath)
      val files  = AggSpill.filesWritten.get()
      val op     =
        MemoryContext.withCurrent(memory) {
          PartitionedAggOp(
            BatchesOp(schema, batches),
            keys,
            aggs,
            outSchema,
            runner,
            minParallelRows = 0
          ).withCountRouting(count)
        }
      try
        (rows(op), AggSpill.filesWritten.get() - files)
      finally
        memory.reservedBytes shouldBe 0L
        memory.close()
    val (counted, spilled) = run(count = true)
    spilled > 0 shouldBe true
    counted shouldBe expected
    val (uncounted, none) = run(count = false)
    none shouldBe 0L
    uncounted shouldBe expected
    Option(dir.list()).map(_.toSeq).getOrElse(Nil) shouldBe Nil
    dir.delete()
  }

  test("should gather buffered input batches that take few rows of larger sources") {
    // Every 10th row of each batch, deferred: as a selective join's output, which holds its inputs
    val idx   = Array.tabulate(100)(_ * 10)
    def taken = batches.map(_.take(idx, idx.length))
    PartitionedAggOp.holdsLargerSources(taken.head) shouldBe true
    PartitionedAggOp.holdsLargerSources(batches.head) shouldBe false
    PartitionedAggOp.holdsLargerSources(
      batches.head.take(Array.tabulate(600)(i => i), 600)
    ) shouldBe false
    val expected = rows(HashAggOp(BatchesOp(schema, taken.map(_.compact())), keys, aggs, outSchema))
    Seq(true, false).foreach { compact =>
      val input = taken
      val op    = PartitionedAggOp(
        BatchesOp(schema, input),
        keys,
        aggs,
        outSchema,
        runner,
        minParallelRows = Int.MaxValue
      ).withCompactInput(compact)
      rows(op) shouldBe expected
      if compact then
        input.exists(_.isDeferred) shouldBe false
    }
  }

  /** Rows of distinct keys that the first spill files put in one file */
  private def oneFile: Seq[Batch] =
    val n    = 64000
    val cols = Array[Vec](
      LongVec(PType.Int64, Array.tabulate(n)(_.toLong), null),
      StrVec(Array.tabulate(n)(i => s"s${i}"), null),
      LongVec(PType.Int64, Array.tabulate(n)(i => (i % 31).toLong), null)
    )
    val all    = Batch(cols, n)
    val hashes = GroupTable(keys.map(_.ptype), 0, false).keyHashes(keys.map(_.eval(all)).toArray, n)
    val idx    = GroupTable.partitionRows(hashes, n, AggSpill.Partitions)(0)
    Seq(all.gather(idx, idx.length))

  // Spilled partitions that run one per wave: those that fit, and those that are split first
  for (name, split) <- Seq("first files" -> false, "split files" -> true) do
    test(s"should route a spilled partition of the ${name} to several in-memory partitions") {
      // Split files come from one spill file, so that few files are written
      val batches =
        if split then
          oneFile
        else
          this.batches
      val expected = rows(HashAggOp(BatchesOp(schema, batches), keys, aggs, outSchema))
      val input    = batches.map(MemoryContext.estimatedBytes).sum
      val dir      = java.nio.file.Files.createTempDirectory("wvlet-agg-remix-test").toFile
      // (rows, spilled partitions routed in memory, partitions that got rows, files split)
      def run(remix: Boolean): (Seq[String], Long, Long, Long) =
        val threshold =
          if split then
            1L
          else
            input / 8
        val memory = MemoryPool().newQuery().withSpill(threshold, dir.getPath)
        // Another holder takes the threshold, so that no wave has headroom for two partitions
        if !split then
          memory.child().reserve(threshold)
        val routings = PartitionedAggOp.spilledRoutings.get()
        val got      = PartitionedAggOp.spilledRoutedPartitions.get()
        val splits   = AggSpill.filesSplit.get()
        val op       =
          MemoryContext.withCurrent(memory) {
            PartitionedAggOp(
              BatchesOp(schema, batches),
              keys,
              aggs,
              outSchema,
              runner,
              minParallelRows = 0
            ).withRemixSpilledRouting(remix)
          }
        try (
          rows(op),
          PartitionedAggOp.spilledRoutings.get() - routings,
          PartitionedAggOp.spilledRoutedPartitions.get() - got,
          AggSpill.filesSplit.get() - splits
        )
        finally memory.close()
      end run
      val (on, routed, partitions, onSplits) = run(remix = true)
      on shouldBe expected
      (onSplits > 0) shouldBe split
      routed > 0 shouldBe true
      partitions > routed shouldBe true
      // Without the remix, every routing puts its rows in one partition
      val (off, offRouted, offPartitions, _) = run(remix = false)
      off shouldBe expected
      offRouted shouldBe routed
      offPartitions shouldBe offRouted
      Option(dir.list()).map(_.toSeq).getOrElse(Nil) shouldBe Nil
      dir.delete()
    }

  end for

  test("should count a spilled partition's group keys' Strings as its own") {
    val strs   = StrVec(Array.tabulate(100)(i => s"a string of some length ${i}"), null)
    val shared = strs.gather(Array.tabulate(100)(i => 99 - i), 100)
    shared.asInstanceOf[StrVec].sharesStrings shouldBe true
    val b      = Batch(Array(shared, LongVec(PType.Int64, Array.fill(100)(1L), null)), 100)
    val memory = MemoryPool().newQuery()
    val owned  = PartitionedAggOp.ownStrings(b, memory)
    owned.column(0).asInstanceOf[StrVec].sharesStrings shouldBe false
    owned.column(0).get(0) shouldBe "a string of some length 99"
    val extra = MemoryContext.estimatedBytes(owned) - MemoryContext.estimatedBytes(b)
    extra > 0 shouldBe true
    memory.reservedBytes shouldBe extra
    memory.close()
  }

end PartitionedAggOpTest
