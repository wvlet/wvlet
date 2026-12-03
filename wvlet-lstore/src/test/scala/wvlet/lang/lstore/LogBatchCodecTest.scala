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
package wvlet.lang.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.lstore.LogValue.*
import wvlet.uni.test.UniTest

class LogBatchCodecTest extends UniTest:
  import LogBatchCodecTest.*

  test("should round-trip a batch with every value type") {
    LogBatchCodec.decode(LogBatchCodec.encode(sample)) shouldBe sample
  }

  test("should round-trip an empty batch") {
    val empty = LogBatch("b", "c", 0L, Seq.empty)
    LogBatchCodec.decode(LogBatchCodec.encode(empty)) shouldBe empty
  }

  test("should keep the golden bytes of the sample batch") {
    hex(LogBatchCodec.encode(sample)) shouldBe goldenHex
    LogBatchCodec.decode(unhex(goldenHex)) shouldBe sample
  }

  test("should keep the golden bytes of each operation") {
    for (op, expected) <- goldenOperations do
      val bytes = LogBatchCodec.encode(LogBatch("b", "c", 0L, Seq(tx(op))))
      hex(bytes) shouldBe expected
  }

  test("should encode reads in key order") {
    val a = LogTransaction("t", "a", Map("x" -> 1L, "y" -> 2L, "z" -> 3L), Seq.empty, Seq.empty)
    val b = a.copy(reads = Map("z" -> 3L, "x" -> 1L, "y" -> 2L))
    hex(LogBatchCodec.encode(LogBatch("b", "c", 0L, Seq(a)))) shouldBe
      hex(LogBatchCodec.encode(LogBatch("b", "c", 0L, Seq(b))))
  }

  test("should fail the checksum on every truncation") {
    val bytes = LogBatchCodec.encode(sample)
    for len <- 0 until bytes.length do
      val e = intercept[WvletLangException](LogBatchCodec.decode(bytes.take(len)))
      e.statusCode shouldBe StatusCode.CORRUPTED_LOG_RECORD
  }

  test("should fail the checksum on every flipped byte") {
    val bytes = LogBatchCodec.encode(sample)
    for i <- bytes.indices do
      val flipped = bytes.clone()
      flipped(i) = (flipped(i) ^ 0x5a).toByte
      val e = intercept[WvletLangException](LogBatchCodec.decode(flipped))
      e.statusCode shouldBe StatusCode.CORRUPTED_LOG_RECORD
  }

  test("should reject a newer format version") {
    val e = intercept[WvletLangException](LogBatchCodec.decode(withBody(Seq(0x02))))
    e.statusCode shouldBe StatusCode.UNSUPPORTED_LOG_FORMAT
  }

  test("should reject a file without the magic") {
    val bytes = LogBatchCodec.encode(sample)
    bytes(0) = 'X'.toByte
    val e = intercept[WvletLangException](LogBatchCodec.decode(fixCrc(bytes)))
    e.statusCode shouldBe StatusCode.UNSUPPORTED_LOG_FORMAT
  }

  test("should reject trailing bytes inside the checksum") {
    val bytes = LogBatchCodec.encode(LogBatch("b", "c", 0L, Seq.empty))
    val body  = bytes.slice(4, bytes.length - 4).toSeq.map(_ & 0xff) :+ 0xc0
    val e     = intercept[WvletLangException](LogBatchCodec.decode(withBody(body)))
    e.statusCode shouldBe StatusCode.CORRUPTED_LOG_RECORD
  }

end LogBatchCodecTest

object LogBatchCodecTest:
  def tx(ops: LogOperation*): LogTransaction = LogTransaction("t", "a", Map.empty, Seq.empty, ops)

  val sample: LogBatch = LogBatch(
    batchId = "8d3f0a52-6a3b-4b8e-9d0c-3c1f2e4a5b6c",
    committerId = "committer-1",
    timeMillis = 1764633600000L,
    transactions = Seq(
      LogTransaction(
        txId = "tx-1",
        author = "leo",
        reads = Map("other" -> 7L, "base" -> 41L),
        conditions = Seq(LogCondition(1, Seq(StringValue("t1"), LongValue(41L)))),
        operations = Seq(
          LogOperation(
            1,
            Seq(
              NullValue,
              BoolValue(true),
              BoolValue(false),
              LongValue(0L),
              LongValue(-1L),
              LongValue(Long.MaxValue),
              LongValue(Long.MinValue),
              DoubleValue(1.5),
              StringValue(""),
              StringValue("テーブル"),
              ArrayValue(Seq(LongValue(1L), ArrayValue(Seq.empty)))
            )
          ),
          LogOperation(2, Seq.empty)
        )
      ),
      LogTransaction("tx-2", "", Map.empty, Seq.empty, Seq(LogOperation(65536, Seq(LongValue(1)))))
    )
  )

  val goldenHex =
    "57564c4701d92438643366306135322d366133622d346238652d396430632d336331663265346135623663ab636f" +
      "6d6d69747465722d31cf0000019adc5be0009295a474782d31a36c656f82a46261736529a56f7468657207919301" +
      "a2743129929c01c0c3c200ffcf7fffffffffffffffd38000000000000000cb3ff8000000000000a0ace38386e383" +
      "bce38396e383ab920190910295a474782d32a080909192ce0001000001275a3c11"

  val goldenOperations: Seq[(LogOperation, String)] = Seq(
    LogOperation(1, Seq(StringValue("t"), LongValue(1L))) ->
      "57564c4701a162a163009195a174a1618090919301a174010e22eda4",
    LogOperation(2, Seq(ArrayValue(Seq(NullValue, BoolValue(true))))) ->
      "57564c4701a162a163009195a174a161809091920292c0c3f219f813",
    LogOperation(3, Seq(DoubleValue(-0.25))) ->
      "57564c4701a162a163009195a174a1618090919203cbbfd0000000000000c5e0ecdd"
  )

  def hex(bytes: Array[Byte]): String = bytes.map(b => f"${b & 0xff}%02x").mkString

  def unhex(s: String): Array[Byte] = s.grouped(2).map(Integer.parseInt(_, 16).toByte).toArray

  /** A record with the given MessagePack body and a valid checksum */
  def withBody(body: Seq[Int]): Array[Byte] = fixCrc(
    LogBatchCodec.magic ++ body.map(_.toByte).toArray ++ new Array[Byte](4)
  )

  def fixCrc(bytes: Array[Byte]): Array[Byte] =
    val pos = bytes.length - 4
    val crc = wvlet.uni.io.CRC32.compute(bytes, 0, pos)
    for i <- 0 until 4 do
      bytes(pos + i) = (crc >>> (24 - 8 * i)).toByte
    bytes

end LogBatchCodecTest
