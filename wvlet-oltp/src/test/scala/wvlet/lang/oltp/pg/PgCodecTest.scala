package wvlet.lang.oltp.pg

import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.SecondaryIndex
import wvlet.uni.test.UniTest

class PgCodecTest extends UniTest:
  private val accounts = PgTable(
    "accounts",
    Seq(
      PgColumn("id", PgType.Int8),
      PgColumn("email", PgType.Text),
      PgColumn("balance", PgType.Int4),
      PgColumn("score", PgType.Float8),
      PgColumn("active", PgType.Bool)
    ),
    primaryKey = Seq("id"),
    indexes = Seq("email")
  )

  test("should order encoded keys as their values") {
    val longs = Seq(Long.MinValue, -5L, -1L, 0L, 1L, 42L, Long.MaxValue)
    longs.map(PgCodec.key(PgType.Int8, _)) shouldBe longs.map(PgCodec.key(PgType.Int8, _)).sorted
    longs.foreach(v => PgCodec.decodeKey(PgType.Int8, PgCodec.key(PgType.Int8, v)) shouldBe v)
    val doubles = Seq(Double.NegativeInfinity, -2.5, 0.0, 1e-10, 3.0, Double.PositiveInfinity)
    doubles.map(PgCodec.key(PgType.Float8, _)) shouldBe
      doubles.map(PgCodec.key(PgType.Float8, _)).sorted
    doubles.foreach(v => PgCodec.decodeKey(PgType.Float8, PgCodec.key(PgType.Float8, v)) shouldBe v)
    PgCodec.key(PgType.Float8, -0.0) shouldBe PgCodec.key(PgType.Float8, 0.0)
    val ints = Seq(Int.MinValue, -1, 0, 7, Int.MaxValue)
    ints.foreach(v => PgCodec.decodeKey(PgType.Int4, PgCodec.key(PgType.Int4, v)) shouldBe v)
  }

  test("should round-trip rows with NULLs") {
    val row     = Array[Any](7L, "a@x", null, 1.5, true)
    val encoded = accounts.encodeRow(row)
    accounts.decodeRow(accounts.encodeKey(Seq(7L)), encoded).toSeq shouldBe row.toSeq
  }

  test("should print values as PostgreSQL does") {
    PgType.formatDouble(1.0) shouldBe "1"
    PgType.formatDouble(-2.5) shouldBe "-2.5"
    PgType.formatDouble(0.1) shouldBe "0.1"
    PgType.formatDouble(1e300) shouldBe "1e+300"
    PgType.formatDouble(1.5e-7) shouldBe "1.5e-07"
    PgType.formatDouble(123456789012345.0) shouldBe "123456789012345"
    PgType.formatDouble(1e15) shouldBe "1e+15"
    PgType.formatDouble(Double.NaN) shouldBe "NaN"
    PgType.formatDouble(Double.NegativeInfinity) shouldBe "-Infinity"
    PgType.Bool.formatText(true) shouldBe "t"
  }

  test("should parse and coerce text values") {
    PgType.Int8.parseText(" 42 ") shouldBe 42L
    PgType.Bool.parseText("yes") shouldBe true
    PgType.Float8.parseText("-Infinity") shouldBe Double.NegativeInfinity
    PgType.Int4.coerce(2.5) shouldBe 2
    PgType.Int4.coerce(3.5) shouldBe 4
    PgType.Text.coerce(12L) shouldBe "12"
    intercept[PgError](PgType.Int8.parseText("x")).state shouldBe SqlState.InvalidTextRepresentation
    intercept[PgError](PgType.Int4.coerce(1L << 40)).state shouldBe SqlState.NumericValueOutOfRange
  }

  test("should compute md5 as RFC 1321 does") {
    Md5.hex(Array.emptyByteArray) shouldBe "d41d8cd98f00b204e9800998ecf8427e"
    Md5.hex("abc".getBytes("UTF-8")) shouldBe "900150983cd24fb0d6963f7d28e17f72"
    Md5.hex(("a" * 1000).getBytes("UTF-8")) shouldBe "cabe45dcc9ae5b66ba86600cca6b8ba8"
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
      ix.lookup(r, PgCodec.indexValue(PgType.Text, "a")) shouldBe Seq.empty
      ix.lookup(r, PgCodec.indexValue(PgType.Text, "b")) shouldBe
        Seq(accounts.encodeKey(Seq(1L)), accounts.encodeKey(Seq(2L)))
      r.rollback()
    finally
      store.close()
  }

  test(
    "should keep keys of several columns distinct, ordered, and prefixed by their leading part"
  ) {
    val types = IndexedSeq(PgType.Text, PgType.Text, PgType.Int8)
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
    val encoded = keys.map(PgCodec.compositeKey(types, _))
    encoded.distinct.size shouldBe keys.size
    encoded shouldBe encoded.sorted
    keys.zip(encoded).foreach((k, b) => PgCodec.decodeCompositeKey(types, b) shouldBe k)
    // The leading value "a", escaped as a key of several columns escapes it
    val prefix = SecondaryIndex.escape(PgCodec.key(PgType.Text, "a"))
    keys.zip(encoded).filter((_, b) => b.startsWith(prefix)).map(_._1) shouldBe
      Seq(Seq("a", "", -1L), Seq("a", "", 1L), Seq("a", "bc", 0L))
  }

  test("should store and read rows keyed by several columns") {
    val stock = PgTable(
      "stock",
      Seq(
        PgColumn("qty", PgType.Int4),
        PgColumn("w_id", PgType.Int4),
        PgColumn("i_id", PgType.Int8),
        PgColumn("note", PgType.Text)
      ),
      primaryKey = Seq("w_id", "i_id"),
      indexes = Seq("note")
    )
    val row = Array[Any](5, 2, 7L, "x")
    val pk  = stock.keyOfRow(row)
    pk shouldBe stock.encodeKey(Seq[Any](2, 7L))
    stock.decodeRow(pk, stock.encodeRow(row)).toSeq shouldBe row.toSeq
  }

end PgCodecTest
