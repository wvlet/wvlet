/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.runner

import wvlet.lang.api.Span
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.expr.*

/**
  * Converts a query result cell to the literal bound to a for-loop variable. Engines return cells
  * either as native values (JDBC) or as strings (cross-platform connectors), so the column type
  * decides how a string cell is read back
  */
object LoopValue:

  /**
    * The value bound to a for-loop variable for one query result row: the cell of a single-column
    * row, or a struct of all columns so that the loop body can access them as p.<column>
    */
  def fromRow(row: IndexedSeq[Any], columns: List[NamedType], span: Span): Expression =
    columns match
      case List(column) =>
        toValue(row.headOption.orNull, column.dataType, span)
      case _ =>
        val fields = columns
          .zip(row)
          .map { (column, cell) =>
            StructField(column.name.name, toValue(cell, column.dataType, span), span)
          }
        StructValue(fields, span)

  private def toValue(value: Any, dataType: DataType, span: Span): Expression =
    (value, dataType) match
      case (xs: Seq[?], DataType.ArrayType(elementType)) =>
        val array = ArrayConstructor(xs.map(toValue(_, elementType, span)).toList, span)
        if xs.isEmpty then
          Cast(array, dataType, false, span)
        else
          array
      case (m: Map[?, ?], r: DataType.RecordType) =>
        StructValue(
          m.map { (name, v) =>
              val fieldType = r.fieldType(name.toString).getOrElse(DataType.UnknownType)
              StructField(name.toString, toValue(v, fieldType, span), span)
            }
            .toList,
          span
        )
      case (m: Map[?, ?], DataType.MapType(keyType, valueType)) =>
        MapValue(
          m.map((k, v) => MapEntry(toValue(k, keyType, span), toValue(v, valueType, span), span))
            .toList,
          span
        )
      case _ =>
        toLiteral(value, dataType, span) match
          // SQL reads a bare NaN or Infinity as the name of a column
          case d: DoubleLiteral if d.value.isNaN || d.value.isInfinite =>
            Cast(StringLiteral.fromString(d.value.toString, span), DataType.DoubleType, false, span)
          case l =>
            l

  def toLiteral(value: Any, dataType: DataType, span: Span): Literal =
    def bool(b: Boolean): Literal =
      if b then
        TrueLiteral(span)
      else
        FalseLiteral(span)

    value match
      case null =>
        NullLiteral(span)
      case b: Boolean =>
        bool(b)
      case n: (Byte | Short | Int | Long) =>
        val l = n.asInstanceOf[Number].longValue
        LongLiteral(l, l.toString, span)
      case n: (Float | Double) =>
        val d = n.asInstanceOf[Number].doubleValue
        DoubleLiteral(d, d.toString, span)
      case other =>
        val str = other.toString
        dataType match
          case DataType.ByteType | DataType.ShortType | DataType.IntType | DataType.LongType
              if str.toLongOption.isDefined =>
            LongLiteral(str.toLong, str, span)
          case DataType.RealType | DataType.FloatType | DataType.DoubleType
              if str.toDoubleOption.isDefined =>
            DoubleLiteral(str.toDouble, str, span)
          case _: DataType.DecimalType =>
            DecimalLiteral(str, str, span)
          case DataType.BooleanType if str.toBooleanOption.isDefined =>
            bool(str.toBoolean)
          case DataType.DateType | _: DataType.TimestampType =>
            GenericLiteral(dataType, StringLiteral.fromString(str, span), span)
          case _ =>
            StringLiteral.fromString(str, span)

  end toLiteral

end LoopValue
