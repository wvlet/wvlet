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

import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.ValueOps

/** MEDIAN and QUANTILE_CONT of decimals */
object DecimalQuantile:

  /**
    * The result type for an argument of type `t`, if it is a decimal. Scale 0 is also how the
    * engine types UBIGINT and HUGEINT, whose quantiles are doubles
    */
  def resultType(name: String, t: Option[PType]): Option[PType] = t.collect {
    case d: PType.Decimal if d.scale > 0 && Set("quantile_cont", "median")(name.toLowerCase) =>
      d
  }

  /**
    * The value at position `pos` of `sorted`. As DuckDB, it interpolates the unscaled values in
    * doubles and cuts the fraction
    */
  def at(sorted: collection.IndexedSeq[Any], pos: Double, t: PType.Decimal): java.math.BigDecimal =
    def unscaled(i: Double): BigDecimal = BigDecimal(
      ValueOps.rescale(ValueOps.toBigDecimal(sorted(i.toInt)), t.scale).unscaledValue
    )
    val floor = math.floor(pos)
    val lo    = unscaled(floor)
    val width = unscaled(math.ceil(pos)) - lo
    val delta = width.toDouble * (pos - floor)
    val x     =
      if t.precision <= 18 then
        BigDecimal(lo.toDouble + delta)
      else
        lo + BigDecimal(delta).setScale(0, BigDecimal.RoundingMode.DOWN)
    val digits = x.setScale(0, BigDecimal.RoundingMode.DOWN).bigDecimal.toBigIntegerExact
    java.math.BigDecimal(digits, t.scale)

end DecimalQuantile
