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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.arrow.Arrow
import wvlet.uni.cloud.arrow.ArrowType
import wvlet.uni.test.UniTest

import java.io.ByteArrayInputStream
import java.math.BigDecimal as JBigDecimal
import scala.collection.mutable.ArrayBuffer

class ResultArrowTest extends UniTest:

  private def encodeAll(
      names: IndexedSeq[String],
      types: IndexedSeq[PType],
      batches: Seq[Batch],
      targetBytes: Long = 1L << 20
  ): Seq[(Array[Byte], Long)] =
    val out     = ArrayBuffer.empty[(Array[Byte], Long)]
    val encoder = ResultArrow.StreamEncoder(names, types, targetBytes, (b, n) => out += b -> n)
    batches.foreach(encoder.add)
    encoder.finish()
    out.toSeq

  test("should round-trip each engine type through an Arrow stream") {
    val nulls = Array(false, true)
    val types = IndexedSeq(
      PType.Bool,
      PType.Int32,
      PType.Int64,
      PType.Float64,
      PType.Decimal(10, 2),
      PType.Decimal(30, 4),
      PType.Str,
      PType.Date,
      PType.Timestamp,
      PType.ListT(PType.Int64)
    )
    val batch = Batch(
      Array[Vec](
        BoolVec(Array(true, false), nulls),
        IntVec(PType.Int32, Array(7, 0), nulls),
        LongVec(PType.Int64, Array(1L << 40, 0L), nulls),
        DoubleVec(Array(1.5, 0.0), nulls),
        LongVec(PType.Decimal(10, 2), Array(12345L, 0L), nulls),
        ObjVec(
          PType.Decimal(30, 4),
          Array[AnyRef](JBigDecimal("12345678901234567890.1234"), null),
          nulls
        ),
        StrVec(Array("日本", null), nulls),
        IntVec(PType.Date, Array(19000, 0), nulls),
        LongVec(PType.Timestamp, Array(1_700_000_000_000_000L, 0L), nulls),
        ObjVec(PType.ListT(PType.Int64), Array[AnyRef](Seq(1L, 2L), null), nulls)
      ),
      2
    )
    val names   = types.indices.map(i => s"c${i}")
    val streams = encodeAll(names, types, Seq(batch))
    streams.map(_._2) shouldBe Seq(2L)

    val decoded = ResultArrow.decode(streams.head._1)
    decoded.columns.map(_.typeName) shouldBe types.map(_.toDataType.typeDescription)
    decoded.rows(0) shouldBe
      IndexedSeq(
        true,
        7L,
        1L << 40,
        1.5,
        "123.45",
        "12345678901234567890.1234",
        "日本",
        ValueOps.formatDate(19000),
        ValueOps.formatTimestamp(1_700_000_000_000_000L),
        Seq(1L, 2L)
      )
    decoded.rows(1).forall(_ == null) shouldBe true
  }

  test("should print infinite dates and timestamps as DuckDB does") {
    val types = IndexedSeq(PType.Date, PType.Timestamp, PType.TimestampTz)
    val batch = Batch(
      Array[Vec](
        IntVec(PType.Date, Array(Int.MaxValue, -Int.MaxValue), null),
        LongVec(PType.Timestamp, Array(Long.MaxValue, -Long.MaxValue), null),
        LongVec(PType.TimestampTz, Array(Long.MaxValue, -Long.MaxValue), null)
      ),
      2
    )
    val bytes = encodeAll(types.indices.map(i => s"c${i}"), types, Seq(batch), 1L << 20).head._1
    ResultArrow.decode(bytes).rows shouldBe
      Seq(IndexedSeq.fill(3)("infinity"), IndexedSeq.fill(3)("-infinity"))
  }

  test("should keep NaN and infinities in lists, maps, and structs") {
    val inf     = Double.PositiveInfinity
    val doubles = Seq(1.5, Double.NaN, inf, -inf, null)
    val types   = IndexedSeq(
      PType.ListT(PType.Float64),
      PType.ListT(PType.ListT(PType.Float64)),
      PType.MapT(PType.Str, PType.Float64),
      PType.StructT(List("x" -> PType.Float64, "n" -> PType.Int64))
    )
    val values = Seq[AnyRef](
      doubles,
      Seq(doubles),
      Map("a"                                -> Double.NaN),
      scala.collection.immutable.ListMap("x" -> -inf, "n" -> 1L)
    )
    val batch = Batch(
      types.zip(values).map((t, v) => ObjVec(t, Array[AnyRef](v), null): Vec).toArray,
      1
    )
    val bytes = encodeAll(types.indices.map(i => s"c${i}"), types, Seq(batch), 1L << 20).head._1
    val row   = ResultArrow.decode(bytes).rows.head
    // NaN isn't equal to itself
    row.take(3).map(_.toString) shouldBe
      IndexedSeq(
        "List(1.5, NaN, Infinity, -Infinity, null)",
        "List(List(1.5, NaN, Infinity, -Infinity, null))",
        "Map(a -> NaN)"
      )
    row(0).asInstanceOf[Seq[Any]](2) shouldBe inf
    row(3).asInstanceOf[Map[String, Any]] shouldBe Map("x" -> "-Infinity", "n" -> 1L)
  }

  test("should write Arrow types any Arrow reader understands") {
    val types = IndexedSeq(PType.Int64, PType.Decimal(15, 2), PType.TimestampTz)
    val batch = Batch(
      Array[Vec](
        LongVec(PType.Int64, Array(1L), null),
        LongVec(PType.Decimal(15, 2), Array(100L), null),
        LongVec(PType.TimestampTz, Array(0L), null)
      ),
      1
    )
    val bytes  = encodeAll(IndexedSeq("a", "b", "c"), types, Seq(batch)).head._1
    val reader = Arrow.openStream(ByteArrayInputStream(bytes))
    try
      reader.schema.fields.map(_.tpe) shouldBe
        IndexedSeq(
          ArrowType.Int(64, isSigned = true),
          ArrowType.Decimal(15, 2, 128),
          ArrowType.Timestamp(wvlet.uni.cloud.arrow.ArrowTimeUnit.MICROSECOND, Some("UTC"))
        )
      reader.schema.fields(1).metadata("wvlet.type") shouldBe "decimal(15,2)"
    finally
      reader.close()
  }

  test("should cut a result into streams of about the target size, each readable alone") {
    val batches = (0 until 10).map(i =>
      Batch(
        Array[Vec](LongVec(PType.Int64, Array.tabulate(100)(j => (i * 100 + j).toLong), null)),
        100
      )
    )
    val streams = encodeAll(IndexedSeq("n"), IndexedSeq(PType.Int64), batches, targetBytes = 2000)
    streams.size > 1 shouldBe true
    streams.map(_._2).sum shouldBe 1000L
    streams.flatMap(s => ResultArrow.decode(s._1).rows.map(_.head)) shouldBe
      (0 until 1000).map(_.toLong)
  }

  test("should keep the schema of a result with no rows") {
    val streams = encodeAll(IndexedSeq("a", "b"), IndexedSeq(PType.Int64, PType.Str), Nil)
    streams.map(_._2) shouldBe Seq(0L)
    val decoded = ResultArrow.decode(streams.head._1)
    decoded.columns.map(_.name) shouldBe IndexedSeq("a", "b")
    decoded.rows shouldBe IndexedSeq.empty
  }

  test("should encode rows of another engine with their declared types") {
    val out     = ArrayBuffer.empty[Array[Byte]]
    val encoder = ResultArrow.StreamEncoder(
      IndexedSeq("id", "price", "name"),
      IndexedSeq(PType.Int64, PType.Decimal(10, 2), PType.Str),
      1L << 20,
      (b, _) => out += b
    )
    encoder.addRows(
      IndexedSeq(IndexedSeq(1, "9.50", "a"), IndexedSeq(java.lang.Long.valueOf(2), null, null))
    )
    encoder.finish()
    ResultArrow.decode(out.head).rows shouldBe
      IndexedSeq(IndexedSeq(1L, "9.50", "a"), IndexedSeq(2L, null, null))
  }

  test("should encode the text of dates and times in rows of another engine") {
    val out     = ArrayBuffer.empty[Array[Byte]]
    val encoder = ResultArrow.StreamEncoder(
      IndexedSeq("d", "ts", "t"),
      IndexedSeq(PType.Date, PType.Timestamp, PType.TimeT),
      1L << 20,
      (b, _) => out += b
    )
    val rows = IndexedSeq(
      IndexedSeq[Any]("2026-12-22", "2026-12-22 01:02:03", "12:34:56"),
      IndexedSeq[Any](null, null, null)
    )
    encoder.addRows(rows)
    encoder.finish()
    ResultArrow.decode(out.head).rows shouldBe rows
  }

  test("should reject a stream cut short") {
    val bytes =
      encodeAll(
        IndexedSeq("n"),
        IndexedSeq(PType.Int64),
        Seq(Batch(Array[Vec](LongVec(PType.Int64, Array(1L, 2L), null)), 2))
      ).head._1
    for cut <- Seq(bytes.length - 8, bytes.length / 2) do
      intercept[WvletLangException](ResultArrow.decode(bytes.take(cut))).statusCode shouldBe
        StatusCode.CORRUPTED_RESULT_BATCH
  }

end ResultArrowTest
