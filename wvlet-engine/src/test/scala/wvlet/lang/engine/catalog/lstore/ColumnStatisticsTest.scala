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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LogValue
import wvlet.lang.lstore.LogValue.*
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.test.UniTest

import java.math.BigDecimal as JBigDecimal
import java.time.Instant

class ColumnStatisticsTest extends UniTest:
  private def statsOf(t: PType, values: Seq[Any]): Seq[ColumnStats] = ColumnStatistics.of(
    Schema(IndexedSeq(Field("c", t))),
    IndexedSeq(Some(7)),
    Seq(Batch(Array(Vec.fromValues(t, values)), values.size))
  )

  test("should keep a long string's max above every string with its prefix") {
    val long = "a" * 70
    val s    = statsOf(PType.Str, Seq("b", long)).head
    s.min shouldBe StringValue("a" * 64)
    s.max shouldBe StringValue("b")
    val top = statsOf(PType.Str, Seq(long)).head
    top.max shouldBe StringValue("a" * 63 + "b")
    // A last unit that can't be incremented leaves the max unknown
    statsOf(PType.Str, Seq("a" * 63 + "￿" + "z")).head.max shouldBe NullValue
  }

  test("should give the range of strings as a file holds them, without half surrogate pairs") {
    def range(values: String*): (LogValue, LogValue) =
      val s = statsOf(PType.Str, values).head
      (s.min, s.max)
    // The file holds "?" for the half
    range("a", "\ud83d") shouldBe (StringValue("?"), StringValue("a"))
    range("a\ud83d", "ab") shouldBe (StringValue("a?"), StringValue("ab"))
    range("\ude00\ud83d", "~") shouldBe (StringValue("??"), StringValue("~"))
    range("a", "\ud83d\ude00") shouldBe (StringValue("a"), StringValue("\ud83d\ude00"))
  }

  test("should give the range of the stored strings for any order of values") {
    val random = scala.util.Random(7)
    val units  = "ab~\uffff\ud83d\ud83e\ude00\ude01"
    (1 to 2000).foreach { _ =>
      val values =
        Seq.fill(1 + random.nextInt(4))(
          Seq.fill(random.nextInt(4))(units(random.nextInt(units.length))).mkString
        )
      val stored = values.map(v => String(v.getBytes("UTF-8"), "UTF-8"))
      val s      = statsOf(PType.Str, values).head
      (s.min, s.max) shouldBe (StringValue(stored.min), StringValue(stored.max))
    }
  }

  test("should find a row next to a string that a file can't hold") {
    val root   = s"target/engine-lstore-statistics/${System.nanoTime()}"
    val schema = Schema(IndexedSeq(Field("s", PType.Str)))
    val rows   = Batch(Array(Vec.fromValues(PType.Str, Seq("a", "\ud83d"))), 2)
    LogWarehouse(root).replace("t", schema, Seq(rows))
    LogWarehouse(root).table("t") match
      case t: LogTable =>
        t.pruned(ParquetFilter.col("s") === "a").scan(ScanSpec()).map(_.size).sum shouldBe 2
      case other =>
        fail(s"Unexpected table: ${other}")
  }

  test("should never cut a long string within a surrogate pair, nor make a max of half a pair") {
    def rangeOf(s: String): (Any, Any) =
      val r = statsOf(PType.Str, Seq(s)).head
      (r.min, r.max)
    val pair = "\ud83d\ude00"
    // The pair is units 64 and 65
    rangeOf("a" * 63 + pair + "z") shouldBe (StringValue("a" * 63), StringValue("a" * 62 + "b"))
    // The pair ends at unit 64, whose increment may be no low surrogate
    rangeOf("a" * 62 + pair + "z") shouldBe (StringValue("a" * 62 + pair), NullValue)
    // The unit after U+D7FF is a surrogate
    rangeOf("a" * 63 + "\ud7ff" + "z") shouldBe (StringValue("a" * 63 + "\ud7ff"), NullValue)
  }

  test("should give no statistics for a double column holding NaN") {
    statsOf(PType.Float64, Seq(1.0, Double.NaN)) shouldBe Nil
    statsOf(PType.Float64, Seq(1.5, null, -2.0)) shouldBe
      Seq(ColumnStats(7, DoubleValue(-2.0), DoubleValue(1.5), 1))
  }

  test("should store decimals up to 18 digits as unscaled longs") {
    val d = PType.Decimal(10, 2)
    statsOf(d, Seq(JBigDecimal("1.25"), JBigDecimal("-3.00"))) shouldBe
      Seq(ColumnStats(7, LongValue(-300), LongValue(125), 0))
    statsOf(PType.Decimal(30, 2), Seq(JBigDecimal("1.25"))) shouldBe Nil
  }

  private val columns: String => Option[(Int, PType)] =
    Map(
      "i"  -> (1, PType.Int64),
      "ts" -> (2, PType.Timestamp),
      "d"  -> (3, PType.Decimal(10, 2)),
      "s"  -> (4, PType.Str)
    ).get

  test("should turn a scan filter into the column ranges it implies") {
    import ParquetFilter.col
    ColumnStatistics.ranges(col("i") >= 3L && col("i") < 9L, columns) shouldBe
      Seq(ColumnRange(1, LongValue(3), NullValue), ColumnRange(1, NullValue, LongValue(9)))
    // An or of one column is its hull; of two columns, nothing
    ColumnStatistics.ranges(col("i") === 3L || col("i") === 9L, columns) shouldBe
      Seq(ColumnRange(1, LongValue(3), LongValue(9)))
    ColumnStatistics.ranges(col("i") === 3L || col("s") === "x", columns) shouldBe Nil
    // A constant finer than the encoding rounds outwards
    val t = Instant.ofEpochSecond(1, 1500)
    ColumnStatistics.ranges(col("ts") === t, columns) shouldBe
      Seq(ColumnRange(2, LongValue(1000001), LongValue(1000002)))
    ColumnStatistics.ranges(col("d") === JBigDecimal("1.234"), columns) shouldBe
      Seq(ColumnRange(3, LongValue(123), LongValue(124)))
    // Unknown columns and null tests imply nothing
    ColumnStatistics.ranges(col("x") === 1L || ParquetFilter.IsNull("i"), columns) shouldBe Nil
  }

end ColumnStatisticsTest
