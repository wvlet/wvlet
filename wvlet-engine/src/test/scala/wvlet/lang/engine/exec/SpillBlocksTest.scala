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

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import java.math.BigDecimal as JBigDecimal

/** The spill block format keeps every spillable vector exactly, on every platform */
class SpillBlocksTest extends UniTest:
  private def roundTrip(schema: Schema, b: Batch): Batch = SpillBlocks.decode(
    schema,
    SpillBlocks.encode(b)
  )

  private def rowsOf(b: Batch): Seq[Seq[Any]] = (0 until b.size).map(i => b.row(i).toSeq)

  private val nulls = Array(false, true, false, false)

  test("should round-trip primitive, decimal, and null columns with their nulls") {
    val schema = Schema(
      IndexedSeq(
        Field("b", PType.Bool),
        Field("i", PType.Int32),
        Field("d", PType.Date),
        Field("l", PType.Int64),
        Field("ts", PType.Timestamp),
        Field("dec", PType.Decimal(12, 2)),
        Field("wide", PType.Decimal(38, 4)),
        Field("f", PType.Float64),
        Field("n", PType.Null)
      )
    )
    val b = Batch(
      Array(
        BoolVec(Array(true, false, false, true), nulls),
        IntVec(PType.Int32, Array(1, 0, Int.MinValue, Int.MaxValue), nulls),
        IntVec(PType.Date, Array(19000, 0, -1, 3), null),
        LongVec(PType.Int64, Array(Long.MinValue, 0L, -1L, Long.MaxValue), nulls),
        LongVec(PType.Timestamp, Array(1L, 2L, 3L, 4L), null),
        LongVec(PType.Decimal(12, 2), Array(12345L, 0L, -99L, 1L), nulls),
        ObjVec(
          PType.Decimal(38, 4),
          Array(
            JBigDecimal("123456789012345678901234.5678"),
            null,
            JBigDecimal("-0.0001"),
            JBigDecimal("0")
          ),
          nulls
        ),
        DoubleVec(Array(-0.0, 0.0, Double.NaN, Double.NegativeInfinity), nulls),
        Vec.nullVec(PType.Null, 4)
      ),
      4
    )
    val r = roundTrip(schema, b)
    r.size shouldBe 4
    rowsOf(r).map(_.toString) shouldBe rowsOf(b).map(_.toString)
    val f = r.column(7).asInstanceOf[DoubleVec].values
    java.lang.Double.doubleToRawLongBits(f(0)) shouldBe java.lang.Double.doubleToRawLongBits(-0.0)
    r.column(5).ptype shouldBe PType.Decimal(12, 2)
  }

  test("should round-trip plain and entry-coded strings") {
    val schema = Schema(IndexedSeq(Field("s", PType.Str), Field("e", PType.Str)))
    val plain  = StrVec(Array("abc", null, "", "日本語 😀 \uD800"), nulls)
    val coded  = StrVec.ofEntries(Array("x", "yy"), Array(1, -1, 0, 1), nulls, 4)
    val r      = roundTrip(schema, Batch(Array(plain, coded), 4))
    rowsOf(r) shouldBe rowsOf(Batch(Array(plain, coded), 4))
    r.column(1).asInstanceOf[StrVec].holdsEntries shouldBe true
  }

  test("should round-trip strings exactly, as Latin-1 bytes or not") {
    val schema = Schema(IndexedSeq(Field("s", PType.Str)))
    // Past the strings sampled before the block is tried as Latin-1
    def late(x: String): Array[String] = Array.tabulate(200)(i => s"row ${i}") :+ x
    val latin1                         = Seq(
      late("caf\u00e9 \u00ff \u0080 ? ??"),
      late("\u0000\u0001\u007f"),
      Array("", "", ""),
      Array("a", null, "", "?")
    )
    val others = Seq(
      late("\u0100"),
      late("\u65e5\u672c\u8a9e"),
      late("\ud83d\ude00"),
      // Unpaired surrogates, which no charset can encode
      late("\ud800"),
      late("x\udc00y"),
      late("\ude00\ud83d"),
      Array("\ud800", "?"),
      Array("\u0100", "a")
    )
    def check(values: Array[String], fits: Boolean): Unit =
      val nulls = values.map(_ == null)
      val b     = Batch(Array[Vec](StrVec(values, nulls)), values.length)
      val on    = SpillBlocks.encode(b)
      val off   = SpillBlocks.encode(b, latin1Strings = false)
      Seq(on, off).foreach(bytes => rowsOf(SpillBlocks.decode(schema, bytes)) shouldBe rowsOf(b))
      val chars = values.filter(_ != null).map(_.length).sum
      off.length - on.length shouldBe (
        if fits then
          chars
        else
          0
      )
    latin1.foreach(check(_, fits = true))
    others.foreach(check(_, fits = false))
    // Entries and codes; every string of a decoded block stays its own
    val coded = Batch(
      Array[Vec](StrVec.ofEntries(Array("caf\u00e9", "b"), Array(1, -1, 0, 1), nulls, 4)),
      4
    )
    Seq(true, false).foreach { l =>
      val r = SpillBlocks.decode(schema, SpillBlocks.encode(coded, l))
      rowsOf(r) shouldBe rowsOf(coded)
      r.column(0).asInstanceOf[StrVec].holdsEntries shouldBe true
    }
  }

  test("should keep columns' encodings apart in one block") {
    val schema = Schema(
      IndexedSeq(Field("a", PType.Str), Field("k", PType.Int64), Field("b", PType.Str))
    )
    val b = Batch(
      Array[Vec](
        StrVec(Array("plain", "caf\u00e9", null), Array(false, false, true)),
        LongVec(PType.Int64, Array(1L, -2L, 3L), null),
        StrVec(Array("\u65e5\u672c", "x", "y"), null)
      ),
      3
    )
    rowsOf(roundTrip(schema, b)) shouldBe rowsOf(b)
  }

  test("should round-trip an empty batch and gather deferred columns") {
    val schema = Schema(IndexedSeq(Field("i", PType.Int64)))
    roundTrip(schema, Batch.empty(schema)).size shouldBe 0
    val src      = Batch(Array(LongVec(PType.Int64, Array(10L, 20L, 30L), null)), 3)
    val deferred = src.take(Array(2, 0), 2)
    rowsOf(roundTrip(schema, deferred)) shouldBe Seq(Seq(30L), Seq(10L))
  }

  test("should round-trip lists, maps, and structs in an any column") {
    import scala.collection.immutable.ListMap
    val schema = Schema(IndexedSeq(Field("a", PType.AnyT), Field("i", PType.Int64)))
    val values = Array[AnyRef](
      Seq(1, null, Seq("x", "\uD800"), JBigDecimal("-1.50")),
      null,
      ListMap("b" -> 2L, "a"  -> ListMap("k" -> Interval(1, 2, 3L)), "n" -> null),
      ListMap(10  -> "ten", 3 -> Seq.empty, 7                            -> true),
      "plain",
      java.lang.Double.valueOf(1.5),
      Array[Byte](1, 2, 3)
    )
    val n     = values.length
    val nulls = Array.tabulate(n)(_ == 1)
    val b     = Batch(
      Array(ObjVec(PType.AnyT, values, nulls), LongVec(PType.Int64, Array.fill(n)(7L), null)),
      n
    )
    val r = roundTrip(schema, b)
    r.column(0).ptype shouldBe PType.AnyT
    rowsOf(r).take(n - 1).map(_.toString) shouldBe rowsOf(b).take(n - 1).map(_.toString)
    r.column(0).get(1) shouldBe null
    // Keys keep their order, which a struct's fields need
    r.column(0).get(2).asInstanceOf[Map[?, ?]].keys.toSeq shouldBe Seq("b", "a", "n")
    r.column(0).get(n - 1).asInstanceOf[Array[Byte]].toSeq shouldBe Seq[Byte](1, 2, 3)
  }

  private val any = Schema(IndexedSeq(Field("a", PType.AnyT)))

  private def anyColumn(values: AnyRef*): Batch = Batch(
    Array(ObjVec(PType.AnyT, values.toArray, null)),
    values.size
  )

  test("should read a map of very many keys in time linear to them") {
    // Few chars each, and one hash code for all keys of the second map
    val n                              = 100000
    def same(i: Int): java.lang.Long   = (i.toLong << 32) | i
    def mapOf(key: Int => Any): AnyRef =
      new scala.collection.immutable.AbstractMap[Any, Any]:
        def get(k: Any)                     = None
        def removed(k: Any)                 = this
        def updated[V >: Any](k: Any, v: V) = this
        def iterator                        = Iterator.tabulate(n)(i => key(i) -> null)
        override def size                   = n
    Seq[Int => Any](i => n - i, same).foreach { key =>
      val bytes = SpillBlocks.encode(anyColumn(mapOf(key)))
      val start = System.nanoTime()
      val r     = SpillBlocks.decode(any, bytes).column(0).get(0).asInstanceOf[Map[Any, Any]]
      val ms    = (System.nanoTime() - start) / 1000000
      debug(s"Read ${n} keys of ${bytes.length} bytes in ${ms} ms")
      r.keysIterator.sameElements(Iterator.tabulate(n)(key)) shouldBe true
      // About 20 ms. Comparing each key with all before it takes over 10 seconds
      (ms < 5000) shouldBe true
    }
  }

  test("should read maps back equal to those written, whatever their keys") {
    import scala.collection.immutable.ListMap
    val maps = Seq[Map[Any, Any]](
      ListMap.empty,
      ListMap("b"        -> 1, "a"   -> null),
      ListMap(3L         -> "x", 1.5 -> "y", JBigDecimal("1.50") -> "z", true -> "w", (null, "v")),
      ListMap(List(1, 2) -> ListMap("k" -> List(ListMap(2 -> 1, 1 -> 2))))
    )
    val r = SpillBlocks.decode(any, SpillBlocks.encode(anyColumn(maps*))).column(0)
    maps
      .zipWithIndex
      .foreach { (m, i) =>
        val x = r.get(i).asInstanceOf[Map[Any, Any]]
        x shouldBe m
        x.hashCode shouldBe m.hashCode
        x.isInstanceOf[ListMap[?, ?]] shouldBe true
        x.toSeq shouldBe m.toSeq
        m.foreach((k, v) => x.get(k) shouldBe Some(v))
        x.updated("new", 1).toSeq shouldBe m.updated("new", 1).toSeq
      }
  }

  test("should refuse lengths of lists and maps that the bytes can't hold") {
    // The tags of a list and a map, then the length
    for
      tag    <- Seq[Byte](9, 10)
      length <- Seq(Seq[Byte](127, -1, -1, -1), Seq[Byte](-1, -1, -1, -1))
    do
      val bytes = (tag +: length).toArray ++ Array[Byte](0, 0)
      intercept[WvletLangException](SpillValues.decode(bytes, 0, bytes.length, 1))
        .getMessage shouldContain "The bytes are damaged"
  }

  test("should refuse decimals of scales that no writer makes") {
    def decimalOf(scale: Int)  = JBigDecimal(java.math.BigInteger.ONE, scale)
    val wide                   = Schema(IndexedSeq(Field("d", PType.Decimal(38, 4))))
    def column(d: JBigDecimal) = Batch(Array(ObjVec(PType.Decimal(38, 4), Array(d), null)), 1)
    // The smallest and largest doubles too
    Seq(0, 38, 76, 2048, -2048, JBigDecimal("4.9E-324").scale, JBigDecimal("1E+308").scale)
      .map(decimalOf)
      .foreach { d =>
        SpillBlocks.decode(any, SpillBlocks.encode(anyColumn(d))).column(0).get(0) shouldBe d
        SpillBlocks.decode(wide, SpillBlocks.encode(column(d))).column(0).get(0) shouldBe d
      }
    Seq(2049, -2049, Int.MaxValue, Int.MinValue)
      .map(decimalOf)
      .foreach { d =>
        Seq(any -> anyColumn(d), any -> anyColumn(List(d)), wide -> column(d)).foreach { (s, b) =>
          intercept[WvletLangException](SpillBlocks.decode(s, SpillBlocks.encode(b)))
            .getMessage shouldContain s"a decimal of scale ${d.scale}"
        }
      }
  }

  test("should not spill nested values") {
    SpillBlocks.spillable(Schema(IndexedSeq(Field("a", PType.AnyT)))) shouldBe false
    SpillBlocks.spillable(Schema(IndexedSeq(Field("s", PType.Str)))) shouldBe true
  }

end SpillBlocksTest
