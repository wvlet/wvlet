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

import wvlet.lang.engine.catalog.*
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

/** Morsel part outputs counted in the query's memory and spilled past its threshold */
class PartOutputSpillTest extends UniTest:
  private val runner = ThreadPoolRunner(8)

  override def afterAll: Unit = runner.shutdown()

  private val schema = Schema(IndexedSeq(Field("x", PType.Int64), Field("s", PType.Str)))

  /** `parts` parts of two batches of 500 rows each */
  private class Parts(parts: Int) extends TableSource:
    val name              = "t"
    val schema            = PartOutputSpillTest.this.schema
    override def canSplit = true

    private def batch(k: Int, j: Int): Batch =
      val from = k * 1000 + j * 500
      Batch(
        Array(
          LongVec(PType.Int64, Array.tabulate(500)(i => (from + i).toLong), null),
          StrVec(Array.tabulate(500)(i => s"row-${from + i}"), null)
        ),
        500
      )

    private def part(k: Int): Iterator[Batch] = Iterator(batch(k, 0), batch(k, 1))

    def scan(spec: ScanSpec): Iterator[Batch] = Iterator.range(0, parts).flatMap(part)
    override def scanSplits(spec: ScanSpec): Option[ScanSplits] = Some(
      ScanSplits((0 until parts).map(k => () => part(k)), () => (), IndexedSeq.fill(parts)(1000L))
    )

  end Parts

  // The operator counts in the context current when it's built
  private def morsel(parts: Int, memory: MemoryContext): MorselOp =
    MemoryContext.withCurrent(memory)(
      MorselOp(ScanOp(Parts(parts), schema, None, None), x => x, schema, runner)
    )

  /** The rows of op, read in the query of `memory` */
  private def rows(op: MorselOp, memory: MemoryContext): Seq[(Long, String)] =
    try
      MemoryContext.withCurrent(memory) {
        op.drain()
          .flatMap(b =>
            (0 until b.size).map(i =>
              (b.column(0).get(i).asInstanceOf[Long], b.column(1).get(i).toString)
            )
          )
      }
    finally op.close()

  private val expected = (0 until 40000).map(i => (i.toLong, s"row-${i}"))

  private def spillingQuery(thresholdBytes: Long): MemoryContext = MemoryPool()
    .newQuery()
    .withSpill(thresholdBytes, SpillCompat.defaultDirectory)

  test("should spill the outputs of parts past the spill threshold, with the same rows") {
    val memory = spillingQuery(64L << 10)
    val op     = morsel(40, memory)
    rows(op, memory) shouldBe expected
    (op.spilledOutputs > 0) shouldBe true
    (memory.spilledBytes > 0) shouldBe true
    memory.reservedBytes shouldBe 0L
    memory.close()
  }

  test("should count the outputs of parts without a spill threshold, and return them once read") {
    val memory = MemoryPool().newQuery()
    val op     = morsel(40, memory)
    rows(op, memory) shouldBe expected
    op.spilledOutputs shouldBe 0
    (memory.peakBytes > 0) shouldBe true
    memory.reservedBytes shouldBe 0L
    memory.close()
  }

  test("should return the outputs of parts not read when the operator closes early") {
    val memory = spillingQuery(64L << 10)
    val op     = morsel(40, memory)
    MemoryContext.withCurrent(memory) {
      op.next() shouldNotBe null
    }
    op.close()
    memory.reservedBytes shouldBe 0L
    memory.close()
  }

  test("should keep part outputs in memory, uncounted, with spill_part_output off") {
    val memory = spillingQuery(64L << 10)
    val op     = morsel(40, memory)
    op.spillsOutput shouldBe true
    wvlet.lang.engine.plan.Planner.disableSpillPartOutput(op)
    op.spillsOutput shouldBe false
    rows(op, memory) shouldBe expected
    op.spilledOutputs shouldBe 0
    memory.peakBytes shouldBe 0L
    memory.close()
  }

end PartOutputSpillTest
