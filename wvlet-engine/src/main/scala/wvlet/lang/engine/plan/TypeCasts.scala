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
package wvlet.lang.engine.plan

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.ValueOps
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.TimestampField

/** Casts to the SQL types that the engine holds in a wider physical type */
private[plan] object TypeCasts:
  /** An integer type narrower than the physical type holding its values */
  final case class IntegerRange(name: String, min: Long, max: Long, ptype: PType):
    /** The non-NULL value `v` of type `from`; a value out of the range is NULL for a try_cast */
    def cast(v: Any, from: PType, tryCast: Boolean): Any =
      try
        val l = ValueOps.cast(v, from, PType.Int64).asInstanceOf[Long]
        if l < min || l > max then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"${l} is out of the range of ${name}: ${min} to ${max}")
        ptype match
          case PType.Int32 =>
            l.toInt
          case _ =>
            l
      catch
        case _: WvletLangException if tryCast =>
          null

  private val ranges: Map[String, IntegerRange] =
    Seq(
      IntegerRange("tinyint", Byte.MinValue, Byte.MaxValue, PType.Int32),
      IntegerRange("smallint", Short.MinValue, Short.MaxValue, PType.Int32),
      IntegerRange("utinyint", 0, 255, PType.Int32),
      IntegerRange("usmallint", 0, 65535, PType.Int32),
      IntegerRange("uinteger", 0, 4294967295L, PType.Int64),
      // Values of the upper half of UBIGINT don't fit in the engine's long
      IntegerRange("ubigint", 0, Long.MaxValue, PType.Int64)
    ).map(r => r.name -> r).toMap

  def integerRange(t: DataType): Option[IntegerRange] =
    t match
      case DataType.ByteType =>
        ranges.get("tinyint")
      case DataType.ShortType =>
        ranges.get("smallint")
      case other =>
        ranges.get(other.typeName.name.toLowerCase)

  /** Report the types whose casts would keep a value of another type */
  def checkSupported(t: DataType): Unit =
    t match
      case ts: DataType.TimestampType if ts.field == TimestampField.TIME =>
        notSupported("TIME")
      case other if other.typeName.name.equalsIgnoreCase("time") =>
        notSupported("TIME")
      case _ =>

  private def notSupported(name: String): Nothing =
    throw StatusCode
      .NOT_IMPLEMENTED
      .newException(
        s"The wvlet engine does not support ${name} values yet. Run the query on a SQL engine " +
          "(e.g. -t duckdb)"
      )

end TypeCasts
