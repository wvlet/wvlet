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
package wvlet.lang.engine.expr

import wvlet.lang.engine.vector.ValueOps

import java.math.BigDecimal as JBigDecimal

/**
  * Equality of list elements and map keys. Scala's `==` takes a decimal for another value than an
  * integer, or a decimal of another scale, with the same value
  */
private[engine] object ElementEquality:

  /** A value that is `==` for two elements when they are equal: decimals lose their scale */
  def key(v: Any): Any =
    v match
      case d: JBigDecimal =>
        val s = d.stripTrailingZeros
        // No expansion of a huge exponent: a long has at most 19 digits
        if s.scale <= 0 && s.precision - s.scale <= 19 && s.toBigInteger.bitLength <= 63 then
          s.longValueExact
        else
          s
      case other =>
        other

  // NaN and infinities have no decimal to compare with, and equal no decimal
  private def isFinite(v: Any): Boolean =
    v match
      case d: Double =>
        !d.isNaN && !d.isInfinite
      case _: Number =>
        true
      case _ =>
        false

  /** The map's own key that is equal to `k` */
  private def find(m: Map[Any, Any], k: Any): Option[Any] =
    def decimal(v: Any) = v.isInstanceOf[JBigDecimal]
    if m.contains(k) then
      Some(k)
    else
      // Keys have one type, unless a list of several made them: look at all only for decimals
      m.headOption match
        case Some((h, _)) if isFinite(k) && (decimal(h) || decimal(k)) =>
          m.keysIterator.find(x => isFinite(x) && ValueOps.compare(x, k) == 0)
        case _ =>
          None

  /** Whether the map has a key equal to `k` */
  def contains(m: Map[Any, Any], k: Any): Boolean = find(m, k).isDefined

  /** The value of the key equal to `k`, or null */
  def get(m: Map[Any, Any], k: Any): Any = find(m, k).map(m(_)).orNull

end ElementEquality
