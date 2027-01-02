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
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

/** The bytes reserved for list, map, and binary values, against the heap that they take */
class ListMemoryTest extends UniTest:
  private val dimension = 768
  private val vectors   = PType.ListT(PType.Float64)
  private val schema    = Schema(IndexedSeq(Field("id", PType.Int64), Field("v", vectors)))

  private def vecOf(t: PType, n: Int)(f: Int => Any): ObjVec = ObjVec(
    t,
    Array.tabulate(n)(f(_).asInstanceOf[AnyRef]),
    null
  )

  /** `n` rows that share one array, as those of a Parquet row group */
  private def embeddings(n: Int): ObjVec =
    val data = Array.tabulate(n * dimension)(_.toFloat)
    vecOf(vectors, n)(i => FlatFloatList(data, i * dimension, dimension))

  private def batches(count: Int, rows: Int): Seq[Batch] = (0 until count).map(b =>
    val ids = LongVec(
      PType.Int64,
      Array.tabulate(rows)(i => ((b * rows + i) * 7919L) % 100003),
      null
    )
    Batch(Array[Vec](ids, embeddings(rows)), rows)
  )

  private def usedHeap(): Long =
    for _ <- 0 until 3 do
      System.gc()
      Thread.sleep(20)
    val r = Runtime.getRuntime
    r.totalMemory() - r.freeMemory()

  // The estimate is between 0.75 and 1.7 times the live bytes: it counts references as 8 bytes, of
  // which a small heap uses 4. Other tests of this process also allocate, so it may take a few tries
  private def checkHeap(name: String)(make: => Vec): Unit =
    def ratio(): Double =
      val before = usedHeap()
      val v      = make
      val held   = usedHeap() - before
      val r      = MemoryContext.estimatedBytes(v).toDouble / held
      java.lang.ref.Reference.reachabilityFence(v)
      debug(f"${name}: ${held}%,d bytes, estimated ${r}%.2f times")
      r
    val isNear = Iterator.continually(ratio()).take(10).exists(r => r > 0.75 && r < 1.7)
    (name, isNear) shouldBe (name, true)

  test("should estimate the heap that nested values take") {
    checkHeap("floats of a row group")(embeddings(10000))
    checkHeap("boxed doubles")(vecOf(vectors, 2000)(i => Vector.tabulate(dimension)(_ * 0.5 + i)))
    checkHeap("strings")(
      vecOf(PType.ListT(PType.Str), 20000)(i => Vector.tabulate(20)(j => s"tag ${i} of ${j}"))
    )
    checkHeap("maps")(
      vecOf(PType.MapT(PType.Str, PType.Int64), 20000)(i =>
        (0 until 20).map(j => s"key ${i} of ${j}" -> (i * 1000L + j)).toMap
      )
    )
    checkHeap("blobs")(vecOf(PType.BinaryT, 5000)(_ => Blob.wrap(new Array[Byte](4000))))
  }

  test("should count a list that several rows or holders share once") {
    val v     = embeddings(3000)
    val bytes = 4L * dimension
    MemoryContext.estimatedBytes(v) / 3000 shouldBe bytes + 40
    // The rows of a filter are their own
    val kept = v.gather(Array.tabulate(2000)(identity), 2000)
    MemoryContext.estimatedBytes(kept) / 2000 shouldBe bytes + 40
    // Sorted rows, and those that a join repeats, may be the only holders of their lists
    val moved = v.gather(Array.tabulate(2000)(2999 - _), 2000)
    MemoryContext.estimatedBytes(moved) / 2000 shouldBe bytes + 40
    val doubled = v.gather(Array.tabulate(2000)(_ / 2), 2000)
    MemoryContext.estimatedBytes(doubled) / 2000 shouldBe (bytes + 32) / 2 + 8
    // Those of a holder that counts them are references
    val repeated = v.held.gather(Array.tabulate(2048)(_ % 7), 2048)
    MemoryContext.estimatedBytes(repeated) / 2048 shouldBe 8L
    // A constant is one object, and a range computes its elements
    val constant = Vector.tabulate(dimension)(_.toDouble)
    MemoryContext.estimatedBytes(vecOf(vectors, 2048)(_ => constant)) / 2048 shouldBe
      8L +
      (32L + 24L * dimension) / 2048
    val ranges = vecOf(PType.ListT(PType.Int64), 10)(i => 0L until (1000000000L + i))
    (MemoryContext.estimatedBytes(ranges) < 1000L) shouldBe true
    // A few rows copy theirs
    val few = v.gather(Array(5, 3), 2)
    (MemoryContext.estimatedBytes(few) >= 2 * bytes) shouldBe true
  }

  private def sorted(input: Seq[Batch]): Operator = SortOp(
    BatchesOp(schema, input),
    Seq(SortKey(ColRef(0, PType.Int64, "id"), ascending = true, nullsFirst = false)),
    None
  )

  test("should count the lists of a join build once, however often the join repeats them") {
    val jb = built(batches(1, 2048))
    jb.ensureBuilt()
    val out = jb.build.gather(Array.tabulate(10000)(_ % 100), 10000)
    MemoryContext.estimatedBytes(out) shouldBe 10000L * 16
  }

  private def built(input: Seq[Batch]): JoinBuild = JoinBuild(
    BatchesOp(schema, input),
    IndexedSeq(ColRef(0, PType.Int64, "id")),
    packKeys = true
  )

  private def peakOf(limit: Long)(run: => Unit): Long =
    val q = MemoryPool().newQuery(limit)
    try
      MemoryContext.withCurrent(q)(run)
      q.peakBytes
    finally
      q.close()

  test("should reserve the embeddings of a sort and a join, and fail them at the limit") {
    val rows    = 8 * 2048
    val input   = batches(8, 2048)
    val bytes   = rows * 4L * dimension
    val holders = Seq[(String, () => Unit)](
      "sort" -> (() => sorted(input).drain()),
      "join" -> (() => built(input).ensureBuilt())
    )
    for (name, run) <- holders do
      val peak = peakOf(Long.MaxValue)(run())
      debug(f"${name}: ${peak.toDouble / bytes}%.2f times the embeddings")
      (name, peak >= bytes && peak < 1.3 * bytes) shouldBe (name, true)
      intercept[WvletLangException](peakOf(bytes / 2)(run())).statusCode shouldBe
        StatusCode.RESOURCE_EXHAUSTED
  }

  test("should reserve the values that aggregates, set operations, and as-of joins keep") {
    val in = Schema(IndexedSeq(Field("id", PType.Int64), Field("s", PType.Str)))
    // Texts of 100 characters, each once
    def texts(from: Int): Seq[Batch] = (0 until 8).map { b =>
      val ids = Array.tabulate(1000)(i => (from + b * 1000 + i).toLong)
      Batch(
        Array[Vec](LongVec(PType.Int64, ids, null), StrVec(ids.map(id => f"${id}%0100d"), null)),
        1000
      )
    }
    val chars = 8 * 1000 * 100L
    val id    = ColRef(0, PType.Int64, "id")
    val text  = ColRef(1, PType.Str, "s")

    def agg(call: AggCall): Operator = HashAggOp(
      BatchesOp(in, texts(0)),
      IndexedSeq.empty,
      IndexedSeq(call),
      Schema(IndexedSeq(Field("x", call.ptype)))
    )
    val list      = AggCall("array_agg", Seq(text), false, None, PType.ListT(PType.Str))
    val ascending = Seq(SortDir(ascending = true, nullsFirst = false))
    val holders   = Seq[(String, () => Operator)](
      "array_agg"          -> (() => agg(list)),
      "ordered array_agg"  -> (() => agg(list.copy(args = Seq(text, id), order = ascending))),
      "distinct array_agg" -> (() => agg(list.copy(distinct = true))),
      "string_agg"         -> (() => agg(AggCall("string_agg", Seq(text), false, None, PType.Str))),
      "mode"               -> (() => agg(AggCall("mode", Seq(text), false, None, PType.Str))),
      "quantile"           -> (
        () =>
          agg(
            AggCall("quantile_disc", Seq(text, Const(0.5, PType.Float64)), false, None, PType.Str)
          )
      ),
      "except" ->
        (() => SetOpOp(BatchesOp(in, texts(0)), BatchesOp(in, texts(9000)), false, false, in)),
      "except all" ->
        (() => SetOpOp(BatchesOp(in, texts(0)), BatchesOp(in, texts(9000)), false, true, in)),
      "as-of join" -> (
        () =>
          AsOfJoinOp(
            BatchesOp(in, texts(0)),
            BatchesOp(in, texts(0)),
            IndexedSeq(text),
            IndexedSeq(text),
            id,
            id,
            AsOfOp.Ge,
            JoinKind.Inner,
            Schema(in.fields ++ in.fields)
          )
      )
    )
    for (name, make) <- holders do
      val peak = peakOf(Long.MaxValue)(make().drain())
      debug(f"${name}: ${peak.toDouble / chars}%.2f times the text")
      (name, peak >= chars && peak < 8 * chars) shouldBe (name, true)
      intercept[WvletLangException](peakOf(chars)(make().drain())).statusCode shouldBe
        StatusCode.RESOURCE_EXHAUSTED
    // Quantiles skip NULLs
    val nulls    = LongVec(PType.Int64, new Array[Long](1000), Array.fill(1000)(true))
    val quantile = AggCall(
      "quantile_disc",
      Seq(id, Const(0.5, PType.Float64)),
      false,
      None,
      PType.Int64
    )
    val overNulls = HashAggOp(
      BatchesOp(in, Seq(Batch(Array[Vec](nulls, texts(0).head.column(1)), 1000))),
      IndexedSeq.empty,
      IndexedSeq(quantile),
      Schema(IndexedSeq(Field("x", PType.Int64)))
    )
    peakOf(Long.MaxValue)(overNulls.drain()) shouldBe 0L
    // A state of a fixed size per group counts by the groups alone
    (
      peakOf(Long.MaxValue)(agg(AggCall("max", Seq(text), false, None, PType.Str)).drain()) < 1000L
    ) shouldBe true
  }

  test("should count the values of a distinct string_agg besides its text") {
    val rows   = 1000
    val length = 100
    val text   = Vec.fromValues(PType.Str, (0 until rows).map(i => i.toString.padTo(length, 'x')))
    def held(acc: Accumulator): Long =
      acc.ensureGroups(1)
      acc.update(new Array[Int](rows), rows, Array(text))
      acc.heldBytes
    def stringAgg = Aggregates.accumulator("string_agg", Seq(PType.Str), PType.Str, false)
    val plain     = held(stringAgg)
    (held(DistinctAccumulator(stringAgg)) >= plain + rows * length) shouldBe true
  }

  test("should keep the lists of an aggregate without the rest of their row group") {
    val v        = ColRef(1, vectors, "v")
    val id       = ColRef(0, PType.Int64, "id")
    val fraction = Const(0.5, PType.Float64)
    for (name, args) <- Seq(
        "max"           -> Seq(v),
        "min"           -> Seq(v),
        "any_value"     -> Seq(v),
        "max_by"        -> Seq(v, id),
        "quantile_disc" -> Seq(v, fraction)
      )
    do
      val op = HashAggOp(
        BatchesOp(schema, batches(2, 50)),
        IndexedSeq.empty,
        IndexedSeq(AggCall(name, args, false, None, vectors)),
        Schema(IndexedSeq(Field("x", vectors)))
      )
      val kept =
        op.drain().head.column(0).get(0) match
          case f: FlatDoubles =>
            f.heldLength
          case other =>
            fail(s"Unexpected value: ${other}")
      (name, kept) shouldBe (name, dimension)
  }

end ListMemoryTest
