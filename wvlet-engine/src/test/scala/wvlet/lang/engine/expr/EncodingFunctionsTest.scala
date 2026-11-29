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

  test("should round-trip base64 and hex over UTF-8 bytes") {
    call("to_base64", "日本") shouldBe "5pel5pys"
    call("from_base64", "5pel5pys") shouldBe "日本"
    call("hex", "wv") shouldBe "7776"
    call("unhex", "7776") shouldBe "wv"
    call("unhex", "777") shouldBe "\u0007w"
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
      call("unhex", "ff")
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
