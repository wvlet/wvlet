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

import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets

/** String keys held as ASCII bytes, grouped by their bytes (`string_key_bytes`) */
class GroupTableByteKeysTest extends UniTest:
  /** An ASCII-bytes vector of `xs` (null for NULL) */
  private def bytes(xs: String*): StrVec =
    val encoded = xs.map(x => Option(x).map(_.getBytes(StandardCharsets.US_ASCII)))
    val offsets = encoded.scanLeft(0)((o, b) => o + b.map(_.length).getOrElse(0)).toArray
    val data    = encoded.flatMap(_.getOrElse(Array.emptyByteArray)).toArray
    val nulls   =
      if xs.contains(null) then
        xs.map(_ == null).toArray
      else
        null
    StrVec.ofBytes(data, offsets, nulls, xs.size, ascii = true)

  private def strs(xs: String*): StrVec = StrVec(
    xs.toArray,
    if xs.contains(null) then
      xs.map(_ == null).toArray
    else
      null
  )

  private val batches: Seq[Seq[String]] = Seq(
    Seq("10", "-3", null, "10", "", "abc"),
    Seq("日本", "-3", "10", null, "naïve", "abd", ""),
    Seq("abc", "日本", "7", "naïve", "7", "-3")
  )

  private def keys(t: GroupTable): Seq[Any] =
    val k = t.keyVectors()(0)
    (0 until t.numGroups).map(k.get)

  /** Group ids of each batch, as bytes where `asBytes` and every row is ASCII, else as Strings */
  private def run(t: GroupTable, asBytes: Int => Boolean): Seq[Seq[Int]] = batches
    .zipWithIndex
    .map { (xs, b) =>
      val ascii = xs.forall(x => x == null || x.forall(_ < 0x80))
      val v     =
        if asBytes(b) && ascii then
          bytes(xs*)
        else
          strs(xs*)
      t.groupIds(Array(v), xs.size).toSeq
    }

  test("should keep the keys that don't fit in the array of bytes as Strings") {
    val xs = (0 until 40).map(i =>
      if i == 7 then
        null
      else
        "k" * (i % 5) + i
    )
    def storeOf(maxArena: Int): GroupTable.StrStore =
      val s = GroupTable.StrStore(byteKeys = true, maxArena)
      val v = bytes(xs*)
      xs.indices.foreach(s.add(v, _))
      s
    val store = storeOf(50)
    val v     = bytes(xs*)
    // The store counts the bytes of the keys outside its array, which would all fit in 256 bytes
    val total                         = xs.filter(_ != null).map(_.length).sum
    def outsideArray(size: Int): Long = storeOf(size).bytes - size
    (total <= 256) shouldBe true
    (outsideArray(50) - outsideArray(256) >= total - 50) shouldBe true
    val k = store.result(xs.size)
    xs.indices.map(k.get) shouldBe xs
    for
      g <- xs.indices
      i <- xs.indices
    do
      store.equalsAt(g, v, i) shouldBe (g == i)
      store.equalsAt(g, strs(xs*), i) shouldBe (g == i)
  }

  test("give the same groups and keys to byte rows and String rows") {
    val plain    = GroupTable(IndexedSeq(PType.Str))
    val expected = run(plain, _ => false)
    // Every mix of byte and String batches meets the same groups
    for mask <- 0 until 8 do
      val t = GroupTable(IndexedSeq(PType.Str), byteKeys = true)
      run(t, b => (mask & (1 << b)) != 0) shouldBe expected
      keys(t) shouldBe keys(plain)
  }

  test("hash byte rows as their Strings") {
    val xs     = Seq("10", "-3", null, "", "abc", "9223372036854775807")
    val byKeys = GroupTable(IndexedSeq(PType.Str, PType.Int64), byteKeys = true)
    val plain  = GroupTable(IndexedSeq(PType.Str, PType.Int64))
    val ints   = LongVec(PType.Int64, xs.indices.map(_.toLong).toArray, null)
    byKeys.keyHashes(Array(bytes(xs*), ints), xs.size).toSeq shouldBe
      plain.keyHashes(Array(strs(xs*), ints), xs.size).toSeq
  }

  test("return the keys of byte rows as ASCII bytes") {
    val t = GroupTable(IndexedSeq(PType.Str), byteKeys = true)
    t.groupIds(Array(bytes("b", null, "a", "b")), 4).toSeq shouldBe Seq(0, 1, 2, 0)
    val k = t.keyVectors()(0)
    StrVec.asciiBytes(k) shouldNotBe null
    (0 until 3).map(k.get) shouldBe Seq("b", null, "a")
  }

  test("look up byte rows in a table of String keys and the other way around") {
    val strings = GroupTable(IndexedSeq(PType.Str), byteKeys = true)
    strings.groupIds(Array(strs("1", "22", "日本")), 3)
    strings.lookup(Array(bytes("22", "1", "3", null)), 4).toSeq shouldBe Seq(1, 0, -1, -1)
    val byBytes = GroupTable(IndexedSeq(PType.Str), byteKeys = true)
    byBytes.groupIds(Array(bytes("1", "22")), 2)
    byBytes.lookup(Array(strs("22", "日本", "1")), 3).toSeq shouldBe Seq(1, -1, 0)
  }

end GroupTableByteKeysTest
