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
package wvlet.lang.lstore.index

import wvlet.uni.test.UniTest

class ByteSinkTest extends UniTest:
  test("should read numbers in bulk from any position") {
    val ints   = Array(0, 1, -1, Int.MinValue, Int.MaxValue, 0x01020304)
    val floats = Array(0.0f, -0.0f, 1.5f, Float.MinPositiveValue, Float.NaN, Float.NegativeInfinity)
    val longs  = Array(0L, -1L, Long.MinValue, 0x0102030405060708L)
    for shift <- 0 to 8 do
      val out = ByteSink(1)
      (0 until shift).foreach(out.byte)
      ints.foreach(out.fixed(_, 4))
      floats.foreach(out.float)
      longs.foreach { x =>
        out.fixed(x.toInt, 4)
        out.fixed((x >>> 32).toInt, 4)
      }
      out.byte(42)
      val in = ByteReader(java.util.Arrays.copyOf(out.bytes, out.size), shift)
      in.ints(ints.length).toSeq shouldBe ints.toSeq
      in.floats(floats.length).toSeq.map(java.lang.Float.floatToIntBits) shouldBe
        floats.toSeq.map(java.lang.Float.floatToIntBits)
      in.longs(longs.length).toSeq shouldBe longs.toSeq
      in.fixed(1) shouldBe 42
  }

  test("should not read past the end") {
    def in = ByteReader(new Array[Byte](15), 1)
    in.longs(1) shouldBe Array(0L)
    in.ints(0) shouldBe Array.empty[Int]
    intercept[IndexOutOfBoundsException](in.longs(2))
    intercept[IndexOutOfBoundsException](in.ints(4))
    // Before it makes an array
    intercept[IndexOutOfBoundsException](in.floats(Int.MaxValue))
  }

end ByteSinkTest
