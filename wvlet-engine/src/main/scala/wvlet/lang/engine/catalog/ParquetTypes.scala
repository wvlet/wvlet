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
package wvlet.lang.engine.catalog

import wvlet.lang.compiler.Name
import wvlet.lang.model.DataType
import wvlet.uni.cloud.parquet.ParquetField
import wvlet.uni.cloud.parquet.format.LogicalType

/**
  * The compile-time types of Parquet columns. The engine holds nested values as `any`
  * ([[ParquetSource.ptypeOf]]); the typer needs to know arrays and maps to resolve their methods.
  */
private[catalog] object ParquetTypes:

  /** The type of a field's values: an array of them when the field is repeated */
  def dataTypeOf(f: ParquetField): DataType =
    if f.isRepeated then
      DataType.ArrayType(nestedValueType(f, typed = false))
    else
      f match
        // The scan converts the values of a struct or map column by its type, and keeps those of
        // a list column, or of one that [[ParquetSource.untypedNested]] excludes, as the reader
        // gives them
        case ListOf(_) =>
          valueType(f, typed = false)
        case g if ParquetSource.untypedNested(g) =>
          valueType(f, typed = false)
        case _ =>
          valueType(f, typed = true)

  // The elements of nested values stay the signed longs that the reader gives
  private def nestedType(f: ParquetField, typed: Boolean): DataType =
    if f.isRepeated then
      DataType.ArrayType(nestedValueType(f, typed))
    else
      nestedValueType(f, typed)

  private def nestedValueType(f: ParquetField, typed: Boolean): DataType =
    if ParquetSource.isUnsignedLong(f) then
      DataType.LongType
    // INTERVAL values that the scan doesn't convert stay `any`
    else if ParquetSource.isInterval(f) && !typed then
      DataType.AnyType
    else
      valueType(f, typed)

  private def valueType(f: ParquetField, typed: Boolean): DataType =
    f match
      case ListOf(elem) =>
        DataType.ArrayType(elem(typed))
      case MapOf(key, value) =>
        DataType.MapType(key(typed), value(typed))
      case g: ParquetField.Group =>
        DataType.RecordType(
          g.children
            .map(c => DataType.NamedType(Name.termName(c.name), nestedType(c, typed)))
            .toList
        )
      case p =>
        ParquetSource.ptypeOf(p).toDataType

  /**
    * A LIST group's element type, also of files without the middle group of the three-level form
    * (the backward-compatibility rules of Parquet's LogicalTypes.md)
    */
  private object ListOf:
    // The element type, by whether the scan converts the values
    def unapply(f: ParquetField): Option[Boolean => DataType] =
      f match
        case g: ParquetField.Group if g.logicalType.contains(LogicalType.List) =>
          g.children match
            case Seq(r: ParquetField.Group) if r.isRepeated =>
              r.children match
                case Seq(elem) if r.name != "array" && r.name != s"${g.name}_tuple" =>
                  Some(nestedType(elem, _))
                case _ =>
                  Some(nestedValueType(r, _))
            case Seq(r) if r.isRepeated =>
              Some(nestedValueType(r, _))
            case _ =>
              None
        case _ =>
          None

  private object MapOf:
    def unapply(f: ParquetField): Option[(Boolean => DataType, Boolean => DataType)] =
      f match
        case g: ParquetField.Group if g.logicalType.contains(LogicalType.Map) =>
          g.children match
            case Seq(entry: ParquetField.Group) if entry.children.size == 2 =>
              Some((nestedType(entry.children(0), _), nestedType(entry.children(1), _)))
            case _ =>
              None
        case _ =>
          None

end ParquetTypes
