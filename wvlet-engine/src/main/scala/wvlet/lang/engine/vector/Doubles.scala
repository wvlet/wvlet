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

import wvlet.lang.engine.expr.CmpOp

/**
  * The order and equality of doubles, which are SQL's: `-0.0` equals `0.0`, and NaN equals NaN and
  * is above every number. `Double.compare` and the bits of a double tell the zeros apart
  */
private[engine] object Doubles:
  /** x compared with y */
  inline def compare(x: Double, y: Double): Int =
    if x < y then
      -1
    else if x > y then
      1
    else if x == y then
      0
    else
      java.lang.Boolean.compare(x != x, y != y)

  /** Bits that are the same exactly for equal doubles, to hash and compare keys by */
  inline def keyBits(x: Double): Long = java.lang.Double.doubleToLongBits(x + 0.0)

  /**
    * A boxed key that `equals` and `hashCode` compare as doubles compare, and intervals as they
    * compare ([[Interval.key]]); other values as they are
    */
  def boxedKey(x: Any): AnyRef =
    x match
      case d: Double =>
        java.lang.Double.valueOf(d + 0.0)
      case i: Interval =>
        Interval.key(i)
      case other =>
        other.asInstanceOf[AnyRef]

  /** Whether `x(i) op y`, for each row into `o`. NaN is above every y that isn't NaN */
  def compareScalar(op: CmpOp, x: Array[Double], y: Double, n: Int, o: Array[Boolean]): Unit =
    if y != y then
      fill(n, o, i => op.test(compare(x(i), y)))
    else
      op match
        case CmpOp.Eq =>
          fill(n, o, i => x(i) == y)
        case CmpOp.Ne =>
          fill(n, o, i => x(i) != y)
        case CmpOp.Lt =>
          fill(n, o, i => x(i) < y)
        case CmpOp.Le =>
          fill(n, o, i => x(i) <= y)
        case CmpOp.Gt =>
          fill(n, o, i => !(x(i) <= y))
        case CmpOp.Ge =>
          fill(n, o, i => !(x(i) < y))

  /** Whether `x(i) op y(i)`, for each row into `o` */
  def compareAll(op: CmpOp, x: Array[Double], y: Array[Double], n: Int, o: Array[Boolean]): Unit =
    op match
      case CmpOp.Eq =>
        fill(n, o, i => compare(x(i), y(i)) == 0)
      case CmpOp.Ne =>
        fill(n, o, i => compare(x(i), y(i)) != 0)
      case CmpOp.Lt =>
        fill(n, o, i => compare(x(i), y(i)) < 0)
      case CmpOp.Le =>
        fill(n, o, i => compare(x(i), y(i)) <= 0)
      case CmpOp.Gt =>
        fill(n, o, i => compare(x(i), y(i)) > 0)
      case CmpOp.Ge =>
        fill(n, o, i => compare(x(i), y(i)) >= 0)

  private inline def fill(n: Int, o: Array[Boolean], inline test: Int => Boolean): Unit =
    var i = 0
    while i < n do
      o(i) = test(i)
      i += 1

end Doubles
