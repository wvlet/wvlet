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
package wvlet.lang.engine.distributed

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import scala.collection.immutable.ListMap

/** Exchange pages keep their key and rows, and a reader rejects any damaged or foreign page */
class ExchangePageTest extends UniTest:
  private val schema = Schema(
    IndexedSeq(Field("id", PType.Int64), Field("name", PType.Str), Field("tags", PType.AnyT))
  )

  private val batch = Batch(
    Array(
      LongVec(PType.Int64, Array(1L, 2L, 3L), null),
      StrVec(Array("a", null, "日本"), Array(false, true, false)),
      ObjVec(PType.AnyT, Array(Seq("x"), ListMap("k" -> 1), null), Array(false, false, true))
    ),
    3
  )

  private val key = PageKey("q-é", 2, 7, 1023, 42L)

  private def rowsOf(b: Batch): Seq[String] = (0 until b.size).map(i => b.row(i).toSeq.toString)

  private def expectCorrupted(bytes: Array[Byte]): String =
    val e = intercept[WvletLangException] {
      ExchangePage.read(bytes)
    }
    e.statusCode shouldBe StatusCode.CORRUPTED_EXCHANGE_PAGE
    e.getMessage

  test("should compute CRC32C check values") {
    Crc32c.of("123456789".getBytes(StandardCharsets.US_ASCII)) shouldBe 0xe3069283
    Crc32c.of(new Array[Byte](32)) shouldBe 0x8a9136aa
    Crc32c.of(Array.tabulate[Byte](32)(i => i.toByte)) shouldBe 0x46dd794e
    // Extending a checksum equals one pass over all bytes
    val bytes = Array.tabulate[Byte](1000)(i => (i * 31).toByte)
    Crc32cScala.update(Crc32cScala.of(bytes, 0, 333), bytes, 333, 667) shouldBe Crc32c.of(bytes)
    Crc32c.of(bytes, 0, 333, 333, 667) shouldBe Crc32c.of(bytes)
  }

  test("should compute the same CRC32C as plain Scala on every platform") {
    val rnd = scala.util.Random(7)
    (0 until 200).foreach { i =>
      val bytes = new Array[Byte](rnd.nextInt(3000))
      rnd.nextBytes(bytes)
      val off =
        if bytes.isEmpty then
          0
        else
          rnd.nextInt(bytes.length)
      val mid = off + rnd.nextInt(bytes.length - off + 1)
      Crc32c.of(bytes, off, bytes.length - off) shouldBe
        Crc32cScala.of(bytes, off, bytes.length - off)
      Crc32c.of(bytes, 0, off, mid, bytes.length - mid) shouldBe
        Crc32cScala.of(bytes, 0, off, mid, bytes.length - mid)
    }
  }

  test("should round-trip a page's key and rows") {
    val page = ExchangePage.encode(key, batch)
    val read = ExchangePage.read(page.bytes)
    read.key shouldBe key
    read.rows shouldBe 3
    read.size shouldBe page.size
    rowsOf(read.batch(schema)) shouldBe rowsOf(batch)
  }

  test("should encode an empty page and gather deferred columns") {
    val empty = ExchangePage.read(ExchangePage.encode(key, Batch.empty(schema)).bytes)
    empty.rows shouldBe 0
    empty.batch(schema).size shouldBe 0
    val deferred = batch.take(Array(2, 0), 2)
    val page     = ExchangePage.read(ExchangePage.encode(key, deferred).bytes)
    rowsOf(page.batch(schema)) shouldBe rowsOf(deferred)
  }

  test("should encode the same rows as the same bytes") {
    ExchangePage.encode(key, batch).bytes.toSeq shouldBe ExchangePage.encode(key, batch).bytes.toSeq
  }

  test("should reject a page whose key, row count, payload, or checksum changed") {
    val bytes   = ExchangePage.encode(key, batch).bytes
    val payload = headerLength(bytes)
    // The query, stage, task, bucket, seq, rows, checksum, and payload: all but the payload length
    (12 until bytes.length)
      .filterNot(i => i >= payload - 8 && i < payload - 4)
      .foreach { i =>
        val damaged = bytes.clone()
        damaged(i) = (damaged(i) ^ 0x10).toByte
        expectCorrupted(damaged) shouldContain "checksum"
      }
  }

  test("should reject another codec version, a missing header, and a truncated page") {
    val bytes   = ExchangePage.encode(key, batch).bytes
    val version = bytes.clone()
    ByteBuffer.wrap(version).putInt(4, ExchangePage.CodecVersion + 1)
    expectCorrupted(version) shouldContain "codec version"
    val magic = bytes.clone()
    magic(0) = 0
    expectCorrupted(magic) shouldContain "header"
    expectCorrupted(bytes.take(8)) shouldContain "header"
    expectCorrupted(bytes.take(20)) shouldContain "truncated"
    expectCorrupted(bytes.dropRight(1)) shouldContain "payload bytes"
    expectCorrupted(bytes :+ 0.toByte) shouldContain "payload bytes"
  }

  private def headerLength(bytes: Array[Byte]): Int =
    val queryLength = ByteBuffer.wrap(bytes).getInt(8)
    12 + queryLength + 4 * 3 + 8 + 4 * 3

end ExchangePageTest
