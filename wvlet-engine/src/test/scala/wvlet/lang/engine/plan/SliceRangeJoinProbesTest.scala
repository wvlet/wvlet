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
package wvlet.lang.engine.plan

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.*
import wvlet.lang.engine.exec.*
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

/**
  * A range join whose probe input has few parts reads it first and joins its row ranges
  * (`slice_range_join_probes`), with the same rows as one run
  */
class SliceRangeJoinProbesTest extends UniTest:

  /** Runs each task when it is submitted, but plans as if tasks ran four at a time */
  private object FourAtATime extends TaskRunner:
    def parallelism: Int                               = 4
    def submit[A](task: () => A): TaskRunner.Handle[A] = TaskRunner.Sequential.submit(task)

  private def col(i: Int): VExpr = ColRef(i, PType.Int64, s"c${i}")

  /** A source of one part per group, as a Parquet file has one per row group, in two batches */
  private class RowGroups(val schema: Schema, groups: Seq[Batch], found: Boolean)
      extends TableSource:
    private def read(b: Batch): Iterator[Batch] =
      if found then
        Iterator(b.slice(0, b.size / 2), b.slice(b.size / 2, b.size))
      else
        Iterator(b.slice(0, 0))

    def name: String                          = "groups"
    def scan(spec: ScanSpec): Iterator[Batch] = groups.iterator.flatMap(read)
    override def estimatedRows: Option[Long]  = Some(groups.map(_.size.toLong).sum)
    override def canSplit: Boolean            = true
    override def scanSplits(spec: ScanSpec): Option[ScanSplits] =
      Option.when(groups.size > 1)(
        ScanSplits(
          groups.map(b => () => read(b)).toIndexedSeq,
          () => (),
          groups.map(_.size.toLong).toIndexedSeq,
          // Estimated bytes of decoding each group
          groups.map(_.size * 8L).toIndexedSeq
        )
      )

  /** A table of one column, `f` of each row number, in batches of the given sizes */
  private def table(name: String, sizes: Seq[Int], found: Boolean = true)(f: Long => Long): ScanOp =
    val schema = Schema(IndexedSeq(Field(name, PType.Int64)))
    val starts = sizes.scanLeft(0L)(_ + _)
    val data   = sizes
      .zip(starts)
      .map { (n, from) =>
        Batch(Array[Vec](LongVec(PType.Int64, Array.tabulate(n)(i => f(from + i)), null)), n)
      }
    ScanOp(RowGroups(schema, data, found), schema, None, None)

  /** How often each row of `op` occurs, which partial aggregates count per part */
  private def counted(op: Operator): Operator =
    val keys = op.schema.fields.indices.map(col)
    HashAggOp(
      op,
      keys,
      IndexedSeq(AggCall("count_star", Nil, false, None, PType.Int64)),
      Schema(op.schema.fields :+ Field("n", PType.Int64))
    )

  private def plan(probe: Seq[Int], build: Int, kind: JoinKind): Operator = counted(
    join(probe, build, kind)
  )

  /** The probe values joined with the build values up to 2 above them, except multiples of 5 */
  private def join(probe: Seq[Int], build: Int, kind: JoinKind, found: Boolean = true): Operator =
    val left  = table("a", probe, found)(i => (i * 7919) % 10007)
    val right = table("b", Seq(build))(i => (i * 104729) % 10007)
    val cond  = AndExpr(
      Compare(CmpOp.Le, col(0), col(1)),
      Compare(CmpOp.Lt, col(1), Arith(ArithOp.Add, col(0), Const(3L, PType.Int64), PType.Int64))
    )
    NestedLoopJoinOp(
      FilterOp(
        left,
        Compare(
          CmpOp.Ne,
          Arith(ArithOp.Mod, col(0), Const(5L, PType.Int64), PType.Int64),
          Const(0L, PType.Int64)
        )
      ),
      right,
      Some(cond),
      kind,
      if kind.outputsProbeOnly then
        left.schema
      else
        Schema(left.schema.fields ++ right.schema.fields)
    )

  end join

  private def rows(op: Operator): Seq[String] =
    try
      op.drain()
        .flatMap(b => (0 until b.size).map(i => b.columns.map(_.get(i)).mkString(",")))
        .sorted
    finally op.close()

  private def morsels(op: Operator): Seq[MorselOp] =
    op match
      case m: MorselOp =>
        Seq(m)
      case _ =>
        op.children.flatMap(morsels)

  /** The rows of the parallelized plan, and the row ranges it ran as */
  private def run(p: Operator, slice: Boolean = true): (Seq[String], Int) =
    val op  = Parallelizer(p, FourAtATime, withToggle(Optimization.SliceRangeJoinProbes, slice))
    val out = rows(op)
    (out, morsels(op).map(_.slicedParts).sum)

  for kind <- Seq(JoinKind.Inner, JoinKind.Left, JoinKind.Semi, JoinKind.Anti) do
    test(s"join row ranges of a probe input of one batch with the same rows: ${kind}") {
      val p            = Seq(6000)
      val (out, parts) = run(plan(p, 6000, kind))
      parts shouldBe 16
      out.size > 0 shouldBe true
      val (whole, noParts) = run(plan(p, 6000, kind), slice = false)
      noParts shouldBe 0
      out shouldBe whole
      out shouldBe rows(plan(p, 6000, kind))
    }

  test("join row ranges of an input of fewer parts than half the threads") {
    val (out, parts) = run(plan(Seq(2000, 4000), 6000, JoinKind.Inner))
    parts shouldBe 14
    out shouldBe rows(plan(Seq(2000, 4000), 6000, JoinKind.Inner))
    run(plan(Seq(2000, 2000, 2000), 6000, JoinKind.Inner))._2 shouldBe 0
  }

  for kind <- Seq(JoinKind.Inner, JoinKind.Left, JoinKind.Semi, JoinKind.Anti) do
    test(s"count 0 rows when the probe scan returns none of its rows: ${kind}") {
      def count(op: Operator): Operator = HashAggOp(
        op,
        IndexedSeq.empty,
        IndexedSeq(AggCall("count_star", Nil, false, None, PType.Int64)),
        Schema(IndexedSeq(Field("n", PType.Int64)))
      )
      // As a filter pushed into the scan that no row passes
      run(count(join(Seq(6000), 6000, kind, found = false)))._1 shouldBe Seq("0")
      run(count(join(Seq(2000, 4000), 6000, kind, found = false)))._1 shouldBe Seq("0")
    }

  test("not read a small input or one with few build rows first") {
    run(plan(Seq(100), 6000, JoinKind.Inner))._2 shouldBe 0
    run(plan(Seq(6000), 100, JoinKind.Inner))._2 shouldBe 0
  }

  test("run under every memory limit that the query runs under without row ranges") {
    // The build and what an ANTI join emits take less memory than the probe rows
    val p                                  = Seq(30000, 30000)
    val expected                           = rows(plan(p, 6000, JoinKind.Anti))
    val pool                               = MemoryPool(1L << 30)
    def under(limit: Long, slice: Boolean) =
      val query = pool.newQuery(limit)
      try MemoryContext.withCurrent(query)(run(plan(p, 6000, JoinKind.Anti), slice))
      finally query.close()
    val limits = (256L to 4096L by 256L)
      .map(_ << 10)
      .filter { limit =>
        try
          under(limit, slice = false)._1 == expected
        catch
          case e: WvletLangException if e.statusCode == StatusCode.RESOURCE_EXHAUSTED =>
            false
      }
    val runs = limits.map(under(_, slice = true))
    runs.map(_._1).distinct shouldBe Seq(expected)
    // Without room for the probe rows, some of them stream through one part
    runs.head._2 < 16 shouldBe true
    runs.last._2 shouldBe 16
    pool.reservedBytes shouldBe 0L
  }

  test("not read parts first that the decode budget has no room for together") {
    val groups                = Seq(3000, 3000)
    def parts(capacity: Long) =
      val op     = Parallelizer(plan(groups, 6000, JoinKind.Inner), FourAtATime)
      val budget = ScanDecodeBudget(capacity)
      morsels(op).foreach(_.withDecodeBudget(budget))
      rows(op) shouldBe rows(plan(groups, 6000, JoinKind.Inner))
      budget.inFlightBytes shouldBe 0L
      morsels(op).map(_.slicedParts).sum
    parts(48000L) shouldBe 16
    parts(47999L) shouldBe 0
  }

  test("stream joined rows that nothing aggregates") {
    val p            = join(Seq(6000), 6000, JoinKind.Inner)
    val (out, parts) = run(p)
    parts shouldBe 0
    out shouldBe rows(join(Seq(6000), 6000, JoinKind.Inner))
  }

  test("keep the parts of an input that a percentage sample reads") {
    val sample = PercentageSampleOp(join(Seq(6000), 6000, JoinKind.Inner), 50.0, 1L)
    run(counted(sample))._2 shouldBe 0
  }

end SliceRangeJoinProbesTest
