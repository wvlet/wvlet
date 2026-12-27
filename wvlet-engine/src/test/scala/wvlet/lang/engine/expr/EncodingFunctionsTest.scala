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
package wvlet.lang.engine.expr

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

/**
  * Encoding functions on constants; results against DuckDB are checked in EngineStdlibEncodingTest
  */
class EncodingFunctionsTest extends UniTest:

  private def call(name: String, args: Any*): Any =
    val bound = args.map {
      case s: String =>
        Const(s, PType.Str)
      case l: Long =>
        Const(l, PType.Int64)
      case b: Blob =>
        Const(b, PType.BinaryT)
      case null =>
        Const(null, PType.Str)
      case other =>
        fail(s"Unexpected argument: ${other}")
    }
    ScalarFunctions.lookup(name, bound).get.eval(Batch.ofRows(1)).get(0)

  test("should compute SHA-1 and SHA-256 test vectors") {
    call("sha1", "abc") shouldBe "a9993e364706816aba3e25717850c26c9cd0d89d"
    call("sha1", "") shouldBe "da39a3ee5e6b4b0d3255bfef95601890afd80709"
    call("sha256", "abc") shouldBe
      "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    call("sha256", "") shouldBe "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    // Two 64-byte blocks after padding
    call("sha256", "abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq") shouldBe
      "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
  }

  test("should compute MD5 and SHA-1/SHA-256 vectors over a million bytes") {
    val million = Blob.wrap(Array.fill[Byte](1000000)('a'.toByte))
    call("md5", "") shouldBe "d41d8cd98f00b204e9800998ecf8427e"
    call("md5", million) shouldBe "7707d6ae4e027c70eea2a935c2296f21"
    call("sha1", million) shouldBe "34aa973cd4c4daa4f61eeb2bdbad27316534016f"
    call("sha256", million) shouldBe
      "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0"
  }

  test("should digest strings and binary values as the portable implementation does") {
    val rnd = scala.util.Random(42)
    // Lengths around the padding edges (55, 56, 64 bytes) and a few multi-block inputs
    val lengths = (0 to 130) ++ Seq(255, 256, 1000, 4097)
    for n <- lengths do
      val bytes = Array.fill[Byte](n)(rnd.nextInt(256).toByte)
      val blob  = Blob.wrap(bytes)
      call("sha256", blob) shouldBe PortableDigests.sha256(bytes)
      call("sha1", blob) shouldBe PortableDigests.sha1(bytes)
      call("md5", blob) shouldBe PortableDigests.md5(bytes)
      val text = rnd.nextString(n)
      val utf8 = text.getBytes("UTF-8")
      call("sha256", text) shouldBe PortableDigests.sha256(utf8)
      call("sha1", text) shouldBe PortableDigests.sha1(utf8)
      call("md5", text) shouldBe PortableDigests.md5(utf8)
  }

  test("should round-trip base64 and hex over UTF-8 bytes") {
    call("to_base64", "日本") shouldBe "5pel5pys"
    call("from_base64", "5pel5pys") shouldBe Blob.utf8("日本")
    call("hex", "wv") shouldBe "7776"
    call("unhex", "7776") shouldBe Blob.utf8("wv")
    call("unhex", "777") shouldBe Blob.utf8("\u0007w")
    call("decode", call("unhex", "7776")) shouldBe "wv"
  }

  test("should hash and encode binary values as DuckDB does") {
    val abc = Blob.utf8("abc")
    call("encode", "abc") shouldBe abc
    call("sha256", abc) shouldBe call("sha256", "abc")
    call("md5", abc) shouldBe "900150983cd24fb0d6963f7d28e17f72"
    call("sha1", abc) shouldBe "a9993e364706816aba3e25717850c26c9cd0d89d"
    call("hex", call("unhex", "0aff")) shouldBe "0AFF"
    call("to_hex", call("unhex", "0aff")) shouldBe "0AFF"
    call("to_base64", call("unhex", "fbff")) shouldBe "+/8="
    call("octet_length", Blob.utf8("é")) shouldBe 2L
    call("xor", 12L, 10L) shouldBe 6L
  }

  test("should return digests as bytes for the stdlib's binary methods") {
    for input <- Seq("", "abc", "1", "x" * 200) do
      val b = Blob.utf8(input)
      call("sha256_binary", b) shouldBe call("unhex", call("sha256", b))
      call("md5_binary", b) shouldBe call("unhex", call("md5", b))
    intercept[WvletLangException] {
      call("sha256_binary", "abc")
    }
  }

  test("should compute Trino's varbinary functions") {
    call("to_utf8", "é") shouldBe Blob.utf8("é")
    call("from_utf8", Blob.utf8("é")) shouldBe "é"
    call("from_utf8", call("unhex", "ff")) shouldBe "\ufffd"
    call("to_base64url", call("unhex", "fbff")) shouldBe "-_8="
    call("bitwise_xor", -5L, 3L) shouldBe -8L
    call("length", Blob.utf8("é")) shouldBe 2L
    val digest = call("unhex", call("sha256", "1"))
    call("from_big_endian_64", call("substr", digest, 1L, 8L)) shouldBe 7748076420210162913L
    call("from_big_endian_64", call("to_big_endian_64", -2L)) shouldBe -2L
    call("hex", call("to_big_endian_64", 255L)) shouldBe "00000000000000FF"
    intercept[WvletLangException] {
      call("from_big_endian_64", Blob.utf8("short"))
    }.getMessage shouldContain "8 bytes"
  }

  test("should take substrings of binary values as Trino does") {
    val b = Blob.utf8("Hello")
    call("substring", b, 2L, 3L) shouldBe Blob.utf8("ell")
    call("substr", b, 4L) shouldBe Blob.utf8("lo")
    call("substr", b, -2L, 5L) shouldBe Blob.utf8("lo")
    call("substr", b, 0L, 2L) shouldBe Blob.empty
    call("substr", b, 6L, 2L) shouldBe Blob.empty
    call("substr", b, 1L, 100L) shouldBe b
  }

  test("should render, cast, and order binary values as DuckDB does") {
    call("unhex", "41ff5c").toString shouldBe "A\\xFF\\x5C"
    ValueOps.cast("a\\xAB", PType.Str, PType.BinaryT) shouldBe call("unhex", "61ab")
    ValueOps.cast(call("unhex", "61ab"), PType.BinaryT, PType.Str) shouldBe "a\\xAB"
    intercept[WvletLangException] {
      ValueOps.cast("é", PType.Str, PType.BinaryT)
    }.getMessage shouldContain "non-ASCII"
    ValueOps.compare(call("unhex", "ff"), call("unhex", "01")) > 0 shouldBe true
    ValueOps.compare(Blob.utf8("a"), Blob.utf8("ab")) < 0 shouldBe true
    Blob.utf8("a").hashCode shouldBe Blob.utf8("a").hashCode
  }

  test("should fail on invalid base64 or hex input") {
    intercept[WvletLangException] {
      call("from_base64", "not base64!")
    }.getMessage shouldContain "Invalid base64"
    intercept[WvletLangException] {
      call("unhex", "zz")
    }.getMessage shouldContain "Invalid hex"
    intercept[WvletLangException] {
      call("unhex", "\uff21\uff11")
    }.getMessage shouldContain "Invalid hex"
  }

  test("should fail when the decoded bytes are not UTF-8") {
    intercept[WvletLangException] {
      call("decode", call("unhex", "ff"))
    }.getMessage shouldContain "not valid UTF-8"
  }

  test("should reject non-string arguments of encoding functions") {
    intercept[WvletLangException] {
      call("hex", 255L)
    }.getMessage shouldContain "pass a string"
  }

  test("should generate version-4 UUID strings") {
    val u = call("uuid").asInstanceOf[String]
    u shouldMatch {
      case s: String
          if s.matches("[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}") =>
    }
    call("uuid") shouldNotBe u
  }

  test("should generate version-7 UUID strings in order") {
    val ids = (1 to 1000).map(_ => call("uuidv7").asInstanceOf[String])
    ids.filterNot(
      _.matches("[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")
    ) shouldBe Nil
    ids.distinct.size shouldBe 1000
    ids.sorted shouldBe ids
    val short = ids.map(call("to_base62", _).asInstanceOf[String])
    short.sorted shouldBe short
    short.map(call("from_base62", _)) shouldBe ids
  }

  test("should encode any UUID in Base62") {
    for (uuid, text) <- Seq(
        "00000000-0000-0000-0000-000000000000" -> "0000000000000000000000",
        "00000000-0000-0000-0000-00000000003d" -> "000000000000000000000z",
        "ffffffff-ffff-ffff-ffff-ffffffffffff" -> "7n42DGM5Tflk9n8mt7Fhc7"
      )
    do
      call("to_base62", uuid) shouldBe text
      call("to_base62", uuid.toUpperCase) shouldBe text
      call("from_base62", text) shouldBe uuid
      call("to_uuid", uuid.toUpperCase) shouldBe uuid
    call("to_base62", null) shouldBe null
    call("from_base62", null) shouldBe null
  }

  test("should fail on invalid UUIDs and Base62 texts") {
    for s <- Seq("", "1-1-1-1-1", "0190", "g0000000-0000-0000-0000-000000000000") do
      for f <- Seq("to_base62", "to_uuid") do
        intercept[WvletLangException] {
          call(f, s)
        }.getMessage shouldContain "Invalid UUID"
    // Too short, not in the alphabet, not ASCII, and over 128 bits
    for s <- Seq("", "abc", "00000000000000000000-0", "00000000000000000000é0", "z" * 22) do
      intercept[WvletLangException] {
        call("from_base62", s)
      }.getMessage shouldContain "Invalid Base62 UUID"
  }

  test("should generate NanoIds") {
    call("nanoid").asInstanceOf[String].matches("[A-Za-z0-9_-]{21}") shouldBe true
    call("nanoid") shouldNotBe call("nanoid")
    call("nanoid", 10L).asInstanceOf[String].matches("[A-Za-z0-9_-]{10}") shouldBe true
    call("nanoid", 32L, "01").asInstanceOf[String].matches("[01]{32}") shouldBe true
    call("nanoid", 1024L).asInstanceOf[String].length shouldBe 1024
    call("nanoid", 10L, null) shouldBe null
    ScalarFunctions
      .lookup("nanoid", Seq(Const(10L, PType.AnyT)))
      .get
      .eval(Batch.ofRows(1))
      .get(0)
      .asInstanceOf[String]
      .length shouldBe 10
  }

  test("should reject invalid NanoId arguments") {
    for args <- Seq[Seq[Any]](
        Seq(0L),
        Seq(-1L),
        Seq(1025L),
        Seq(4294967297L),
        Seq("10"),
        Seq(10L, ""),
        Seq(10L, "aa"),
        Seq(10L, "😀"),
        Seq(10L, 5L)
      )
    do
      intercept[WvletLangException] {
        call("nanoid", args*)
      }.getMessage shouldContain "nanoid"
    intercept[WvletLangException] {
      ScalarFunctions
        .lookup("nanoid", Seq(Const(BigDecimal("1.5").bigDecimal, PType.AnyT)))
        .get
        .eval(Batch.ofRows(1))
    }.getMessage shouldContain "must be an integer"
  }

end EncodingFunctionsTest
