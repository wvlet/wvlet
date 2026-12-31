package wvlet.lang.oltp.table

import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.SecondaryIndex
import wvlet.uni.test.UniTest

class TableCodecTest extends UniTest:
  private val accounts = OltpTable(
    "accounts",
    Seq(
      OltpColumn("id", ColumnType.Int8),
      OltpColumn("email", ColumnType.Text),
      OltpColumn("balance", ColumnType.Int4),
      OltpColumn("score", ColumnType.Float8),
      OltpColumn("active", ColumnType.Bool)
    ),
    primaryKey = Seq("id"),
    indexes = Seq("email")
  )

  test("should order encoded keys as their values") {
    val values = Seq[(ColumnType, Seq[Any])](
      ColumnType.Int8   -> Seq(Long.MinValue, -5L, -1L, 0L, 1L, 42L, Long.MaxValue),
      ColumnType.Int4   -> Seq(Int.MinValue, -1, 0, 7, Int.MaxValue),
      ColumnType.Float8 ->
        Seq(Double.NegativeInfinity, -2.5, 0.0, 1e-10, 3.0, Double.PositiveInfinity),
      ColumnType.Bool -> Seq(false, true),
      ColumnType.Text -> Seq("", "a", "a\u0000", "ab", "b", "\u00e9", "\u65e5")
    )
    values.foreach { (t, vs) =>
      val keys = vs.map(TableCodec.key(t, _))
      keys.distinct.size shouldBe vs.size
      keys shouldBe keys.sorted
      keys.map(TableCodec.decodeKey(t, _)) shouldBe vs
    }
    TableCodec.key(ColumnType.Float8, -0.0) shouldBe TableCodec.key(ColumnType.Float8, 0.0)
    // As in PostgreSQL, NaN is the greatest number
    val nan = TableCodec.key(ColumnType.Float8, Double.NaN)
    (nan > TableCodec.key(ColumnType.Float8, Double.PositiveInfinity)) shouldBe true
    TableCodec.decodeKey(ColumnType.Float8, nan).asInstanceOf[Double].isNaN shouldBe true
  }

  test("should round-trip rows with NULLs") {
    val row     = Array[Any](7L, "a@x", null, 1.5, true)
    val encoded = accounts.encodeRow(row)
    accounts.decodeRow(accounts.encodeKey(Seq(7L)), encoded).toSeq shouldBe row.toSeq
  }

  test("should print values as PostgreSQL does") {
    ColumnType.formatDouble(1.0) shouldBe "1"
    ColumnType.formatDouble(-2.5) shouldBe "-2.5"
    ColumnType.formatDouble(0.1) shouldBe "0.1"
    ColumnType.formatDouble(1e300) shouldBe "1e+300"
    ColumnType.formatDouble(1.5e-7) shouldBe "1.5e-07"
    ColumnType.formatDouble(123456789012345.0) shouldBe "123456789012345"
    ColumnType.formatDouble(1e15) shouldBe "1e+15"
    ColumnType.formatDouble(Double.NaN) shouldBe "NaN"
    ColumnType.formatDouble(Double.NegativeInfinity) shouldBe "-Infinity"
    ColumnType.Bool.formatText(true) shouldBe "t"
  }

  test("should parse and coerce text values") {
    ColumnType.Int8.parseText(" 42 ") shouldBe 42L
    ColumnType.Bool.parseText("yes") shouldBe true
    ColumnType.Float8.parseText("-Infinity") shouldBe Double.NegativeInfinity
    ColumnType.Int4.coerce(2.5) shouldBe 2
    ColumnType.Int4.coerce(3.5) shouldBe 4
    ColumnType.Text.coerce(12L) shouldBe "12"
    ColumnType.Text.coerce(true) shouldBe "true"
    ColumnType.Text.coerce(false) shouldBe "false"
    intercept[TableError](ColumnType.Int8.parseText("x")).state shouldBe
      SqlState.InvalidTextRepresentation
    intercept[TableError](ColumnType.Int4.coerce(1L << 40)).state shouldBe
      SqlState.NumericValueOutOfRange
  }

  test("should round decimals to integers as PostgreSQL does") {
    def dec(s: String) = java.math.BigDecimal(s)
    Seq("150.0" -> 150L, "2.5" -> 3L, "-2.5" -> -3L, "2.49" -> 2L).foreach { (d, n) =>
      ColumnType.Int8.coerce(dec(d)) shouldBe n
      ColumnType.Int4.coerce(dec(d)) shouldBe n.toInt
    }
    ColumnType.Int8.coerce(dec("9223372036854775807.4")) shouldBe Long.MaxValue
    ColumnType.Float8.coerce(dec("0.1")) shouldBe 0.1
    ColumnType.Text.coerce(dec("0.00000010")) shouldBe "0.00000010"
    Seq(ColumnType.Int8 -> "9223372036854775807.5", ColumnType.Int4 -> "2147483647.5").foreach {
      (t, d) =>
        intercept[TableError](t.coerce(dec(d))).state shouldBe SqlState.NumericValueOutOfRange
    }
    val e = intercept[TableError](ColumnType.Bool.coerce(dec("1.0")))
    e.getMessage shouldContain "numeric can't be assigned to type boolean"
  }

  test("should keep index entries in step with rows") {
    val store = OltpStore.inMemory()
    try
      val t = store.begin()
      accounts
        .table
        .upsert(t, accounts.encodeKey(Seq(1L)), accounts.encodeRow(Array(1L, "a", 1, 0.0, true)))
      accounts
        .table
        .upsert(t, accounts.encodeKey(Seq(2L)), accounts.encodeRow(Array(2L, "b", 1, 0.0, true)))
      accounts
        .table
        .upsert(t, accounts.encodeKey(Seq(1L)), accounts.encodeRow(Array(1L, "b", 1, 0.0, true)))
      t.commit()
      val r  = store.begin()
      val ix = accounts.indexOf(1)
      ix.lookup(r, TableCodec.indexValue(ColumnType.Text, "a")) shouldBe Seq.empty
      ix.lookup(r, TableCodec.indexValue(ColumnType.Text, "b")) shouldBe
        Seq(accounts.encodeKey(Seq(1L)), accounts.encodeKey(Seq(2L)))
      r.rollback()
    finally
      store.close()
  }

  test(
    "should keep keys of several columns distinct, ordered, and prefixed by their leading part"
  ) {
    val types = IndexedSeq(ColumnType.Text, ColumnType.Text, ColumnType.Int8)
    val keys  = Seq(
      Seq("", "", 0L),
      Seq("", "a", 0L),
      Seq("a", "", -1L),
      Seq("a", "", 1L),
      Seq("a", "bc", 0L),
      Seq("a\u0000", "", 0L),
      Seq("ab", "c", 0L),
      Seq("b", "", 0L)
    )
    val encoded = keys.map(TableCodec.compositeKey(types, _))
    encoded.distinct.size shouldBe keys.size
    encoded shouldBe encoded.sorted
    keys.zip(encoded).foreach((k, b) => TableCodec.decodeCompositeKey(types, b) shouldBe k)
    // The leading value "a", escaped as a key of several columns escapes it
    val prefix = SecondaryIndex.escape(TableCodec.key(ColumnType.Text, "a"))
    keys.zip(encoded).filter((_, b) => b.startsWith(prefix)).map(_._1) shouldBe
      Seq(Seq("a", "", -1L), Seq("a", "", 1L), Seq("a", "bc", 0L))
  }

  test("should store and read rows keyed by several columns") {
    val stock = OltpTable(
      "stock",
      Seq(
        OltpColumn("qty", ColumnType.Int4),
        OltpColumn("w_id", ColumnType.Int4),
        OltpColumn("i_id", ColumnType.Int8),
        OltpColumn("note", ColumnType.Text)
      ),
      primaryKey = Seq("w_id", "i_id"),
      indexes = Seq("note")
    )
    val row = Array[Any](5, 2, 7L, "x")
    val pk  = stock.keyOfRow(row)
    pk shouldBe stock.encodeKey(Seq[Any](2, 7L))
    stock.decodeRow(pk, stock.encodeRow(row)).toSeq shouldBe row.toSeq
  }

end TableCodecTest
