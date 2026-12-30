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
import wvlet.lang.engine.ReaderFuzzTest
import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.arrow.Arrow
import wvlet.uni.cloud.arrow.ArrowField
import wvlet.uni.cloud.arrow.ArrowSchema
import wvlet.uni.cloud.arrow.ArrowType
import wvlet.uni.cloud.parquet.ColumnBatch
import wvlet.uni.cloud.parquet.ColumnVector

import java.io.ByteArrayOutputStream
import scala.collection.mutable.ArrayBuffer

/** Result batches, which the client of a server reads */
class ResultArrowFuzzTest extends ReaderFuzzTest:
  override protected def corpusDir: String = "wvlet-runner/src/test/resources/fuzz"

  private def streamOf(types: IndexedSeq[PType], rows: IndexedSeq[IndexedSeq[Any]]): Array[Byte] =
    val out     = ArrayBuffer.empty[Array[Byte]]
    val names   = types.indices.map(i => s"c${i}")
    val encoder = ResultArrow.StreamEncoder(names, types, 1L << 20, (b, _) => out += b)
    encoder.addRows(rows)
    encoder.finish()
    out.head

  test("should end any result batch in rows or an error") {
    val seeds = Seq(
      streamOf(
        IndexedSeq(PType.Int64, PType.Str, PType.Decimal(30, 2)),
        IndexedSeq(IndexedSeq(1L, "a", "9.50"), IndexedSeq(null, null, null))
      ),
      streamOf(
        IndexedSeq(PType.Date, PType.Timestamp, PType.Bool, PType.ListT(PType.Int64)),
        IndexedSeq(IndexedSeq("2026-12-22", "2026-12-22 01:02:03", true, Seq(1L, 2L)))
      )
    )
    seeds.foreach(ResultArrow.decode)
    fuzz("result-batch")
      .withMaxLength(8192)
      .withSeedBytes(seeds*) { b =>
        bounded(b)(ResultArrow.decode(b))
      }
  }

  test("should refuse columns whose rows take no bytes") {
    val rows    = 1 << 25
    val nothing = ArrowField("n", ArrowType.Null, nullable = true)
    val schema  = ArrowSchema(IndexedSeq(nothing))
    val nulls   = ColumnVector.IntColumn(
      schema.toParquet.columns.head,
      new Array[Int](rows),
      Array.fill(rows)(true)
    )
    val out    = ByteArrayOutputStream()
    val writer = Arrow.newStreamWriter(out, schema)
    writer.write(ColumnBatch(rows, IndexedSeq(nulls)))
    writer.close()
    val bytes = out.toByteArray
    (bytes.length < 1024) shouldBe true
    bounded(bytes)(intercept[WvletLangException](ResultArrow.decode(bytes)))
  }

  test("should not take memory for the rows of a batch without columns") {
    val out    = ByteArrayOutputStream()
    val writer = Arrow.newStreamWriter(out, ArrowSchema(IndexedSeq.empty))
    writer.write(ColumnBatch(Int.MaxValue - 8, IndexedSeq.empty))
    writer.close()
    val bytes = out.toByteArray
    bounded(bytes)(intercept[WvletLangException](ResultArrow.decode(bytes)))
  }

end ResultArrowFuzzTest
