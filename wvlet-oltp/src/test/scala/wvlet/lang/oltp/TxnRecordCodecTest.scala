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
package wvlet.lang.oltp

import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

class TxnRecordCodecTest extends UniTest:
  private val records = IndexedSeq(
    TxnRecord(1, IndexedSeq(Write(Bytes("a"), Some(Bytes("x"))), Write(Bytes("b"), None))),
    TxnRecord(2, IndexedSeq(Write(Bytes("c"), Some(Bytes.empty))))
  )

  test("should round-trip records") {
    TxnRecordCodec.decodeAll(TxnRecordCodec.encode(records)) shouldBe records
  }

  test("should report a cut record as incomplete") {
    val bytes = TxnRecordCodec.encode(records)
    val first = TxnRecordCodec.encodedSize(records(0)).toInt
    TxnRecordCodec.decode(bytes, first, bytes.length - 1) shouldBe TxnRecordCodec.Decoded.Incomplete
    TxnRecordCodec.decode(bytes, first, first + 3) shouldBe TxnRecordCodec.Decoded.Incomplete
  }

  test("should detect a damaged record") {
    val bytes = TxnRecordCodec.encode(records)
    bytes(bytes.length - 1) = (bytes(bytes.length - 1) ^ 1).toByte
    TxnRecordCodec.decode(
      bytes,
      TxnRecordCodec.encodedSize(records(0)).toInt,
      bytes.length
    ) shouldMatch { case TxnRecordCodec.Decoded.Corrupt(_) =>
    }
    intercept[WvletLangException] {
      TxnRecordCodec.decodeAll(bytes)
    }
  }

end TxnRecordCodecTest
