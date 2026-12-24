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
package wvlet.lang.engine.vector

import scala.collection.immutable.IndexedSeq

/**
  * A list value of doubles without NULLs, held as a range of a primitive array that the rows of a
  * Parquet row group share (`flat_float_lists`). It equals, hashes, and prints as any other `Seq`
  * of the same doubles, so operators need not know it; numeric kernels read the array instead of a
  * boxed Double per element. The array must not be modified
  */
sealed abstract class FlatDoubles extends IndexedSeq[Double]:
  /** These values in an array of their own, so that a few kept rows don't keep the shared array */
  def detached: FlatDoubles

  /** Prints as the boxed lists of a Parquet scan */
  override protected def className: String = "Vector"

/** 32-bit floats, read as doubles as the engine reads every FLOAT */
final class FlatFloatList(val data: Array[Float], val from: Int, val length: Int)
    extends FlatDoubles:
  def apply(i: Int): Double =
    if i < 0 || i >= length then
      throw IndexOutOfBoundsException(s"${i} is out of bounds (length ${length})")
    data(from + i).toDouble

  def detached: FlatDoubles =
    if length == data.length then
      this
    else
      FlatFloatList(java.util.Arrays.copyOfRange(data, from, from + length), 0, length)

final class FlatDoubleList(val data: Array[Double], val from: Int, val length: Int)
    extends FlatDoubles:
  def apply(i: Int): Double =
    if i < 0 || i >= length then
      throw IndexOutOfBoundsException(s"${i} is out of bounds (length ${length})")
    data(from + i)

  def detached: FlatDoubles =
    if length == data.length then
      this
    else
      FlatDoubleList(java.util.Arrays.copyOfRange(data, from, from + length), 0, length)
