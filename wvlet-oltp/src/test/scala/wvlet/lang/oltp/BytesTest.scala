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

import wvlet.uni.test.UniTest

class BytesTest extends UniTest:
  test("should order as unsigned bytes") {
    val lo = Bytes(Array[Byte](0x01))
    val hi = Bytes(Array[Byte](0x80.toByte))
    (lo < hi) shouldBe true
    (Bytes("a") < Bytes("ab")) shouldBe true
    (Bytes.empty < Bytes("a")) shouldBe true
  }

  test("should order encoded longs like the longs") {
    val xs = Seq(0L, 1L, 255L, 256L, 1L << 40, Long.MaxValue)
    xs.map(Bytes.ofLong).sorted shouldBe xs.map(Bytes.ofLong)
    xs.map(x => Bytes.readLong(Bytes.ofLong(x), 0)) shouldBe xs
  }

  test("should find the end of a prefix") {
    Bytes.prefixEnd(Bytes("ab")) shouldBe Some(Bytes("ac"))
    Bytes.prefixEnd(Bytes(Array[Byte](1, 0xff.toByte))) shouldBe Some(Bytes(Array[Byte](2)))
    Bytes.prefixEnd(Bytes(Array[Byte](0xff.toByte))) shouldBe None
  }

  test("should not share arrays with callers") {
    val a = Array[Byte](1, 2)
    val b = Bytes(a)
    a(0) = 9
    b(0) shouldBe 1.toByte
    b.toArray(1) = 9
    b(1) shouldBe 2.toByte
  }
