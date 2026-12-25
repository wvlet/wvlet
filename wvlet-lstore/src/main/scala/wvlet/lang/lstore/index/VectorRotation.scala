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

/**
  * A fixed rotation of vectors of `dimension` numbers. It keeps every distance and spreads the
  * difference of two vectors evenly over the dimensions, which the signs of a [[VectorSegment]]'s
  * codes need. Stored vectors are rotated, so that any change to it needs a new
  * [[VectorSegment.FormatVersion]] (design/lstore-format.md, Index files)
  *
  * It is four rounds of random signs, a Walsh-Hadamard transform of the first or the last 2^n
  * numbers, and a mix of the two halves, in O(dimension log dimension) without a matrix
  */
private[index] class VectorRotation(dimension: Int):
  import VectorRotation.*

  // The largest power of two that isn't above the dimension
  private val block: Int           = Integer.highestOneBit(dimension)
  private val scale: Double        = 1 / math.sqrt(block)
  private val signs: Array[Double] =
    // SplitMix64, one number per sign
    var state = Seed
    Array.fill(Rounds * dimension) {
      state += 0x9e3779b97f4a7c15L
      var z = state
      z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L
      z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL
      if (z ^ (z >>> 31)) < 0 then
        -1.0
      else
        1.0
    }

  /** Rotates the first `dimension` numbers of `v` in place */
  def rotate(v: Array[Double]): Unit =
    var round = 0
    while round < Rounds do
      val first = round * dimension
      var i     = 0
      while i < dimension do
        v(i) *= signs(first + i)
        i += 1
      transform(
        v,
        if round % 2 == 0 then
          0
        else
          dimension - block
      )
      if block < dimension then
        mixHalves(v)
      round += 1

  private def transform(v: Array[Double], from: Int): Unit =
    val end  = from + block
    var half = 1
    while half < block do
      var i = from
      while i < end do
        var j = i
        while j < i + half do
          val x = v(j)
          val y = v(j + half)
          v(j) = x + y
          v(j + half) = x - y
          j += 1
        i += 2 * half
      half *= 2
    var i = from
    while i < end do
      v(i) *= scale
      i += 1

  // Leaves the middle number of an odd dimension as it is
  private def mixHalves(v: Array[Double]): Unit =
    val half  = dimension / 2
    val other = dimension - half
    var i     = 0
    while i < half do
      val x = v(i)
      val y = v(other + i)
      v(i) = (x + y) * HalfRoot
      v(other + i) = (x - y) * HalfRoot
      i += 1

end VectorRotation

private[index] object VectorRotation:
  private final val Rounds   = 4
  private final val Seed     = 0x5756_5649L
  private final val HalfRoot = 0.7071067811865476
