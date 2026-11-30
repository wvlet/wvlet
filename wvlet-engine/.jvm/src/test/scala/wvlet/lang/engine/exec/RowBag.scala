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

import scala.util.hashing.MurmurHash3

/**
  * Rows as a multiset: two bags are equal if they hold the same rows in any order. Large results
  * are compared by the sums of two independent 64-bit hashes of each row, without building and
  * sorting a string per row. `first` (some rows, for the message of a failure) is no part of the
  * comparison
  */
final class RowBag private (val size: Long, sum1: Long, sum2: Long, first: Seq[String]):
  def nonEmpty: Boolean = size > 0

  override def equals(other: Any): Boolean =
    other match
      case b: RowBag =>
        (size, sum1, sum2) == b.key
      case _ =>
        false

  private def key = (size, sum1, sum2)

  override def hashCode: Int    = key.hashCode
  override def toString: String =
    s"RowBag(${size} rows, ${sum1.toHexString}${sum2.toHexString}, e.g. ${first.mkString(", ")})"

object RowBag:
  def apply(rows: Iterator[IndexedSeq[Any]]): RowBag =
    var n     = 0L
    var sum1  = 0L
    var sum2  = 0L
    val first = List.newBuilder[String]
    rows.foreach { r =>
      if n < 3 then
        first += r.mkString("|")
      sum1 += hash(r, 0x9e3779b97f4a7c15L)
      sum2 += hash(r, 0xc2b2ae3d27d4eb4fL)
      n += 1
    }
    new RowBag(n, sum1, sum2, first.result())

  private def hash(r: IndexedSeq[Any], seed: Long): Long =
    var h = seed
    var i = 0
    while i < r.size do
      h = mix(h * 31 + valueHash(r(i), seed) + i)
      i += 1
    mix(h + r.size)

  private def valueHash(v: Any, seed: Long): Long =
    v match
      case null =>
        mix(seed + 1)
      case n: (Byte | Short | Int | Long) =>
        mix(n.asInstanceOf[Number].longValue ^ seed)
      case other =>
        val s = other.toString
        val a = MurmurHash3.stringHash(s, seed.toInt)
        val b = MurmurHash3.stringHash(s, (seed >>> 32).toInt)
        mix(((a.toLong << 32) | (b & 0xffffffffL)) ^ ~seed)

  // SplitMix64's finalizer
  private def mix(x: Long): Long =
    val a = (x ^ (x >>> 30)) * 0xbf58476d1ce4e5b9L
    val b = (a ^ (a >>> 27)) * 0x94d049bb133111ebL
    b ^ (b >>> 31)

end RowBag
