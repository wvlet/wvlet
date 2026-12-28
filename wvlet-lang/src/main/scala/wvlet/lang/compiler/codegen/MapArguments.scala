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
package wvlet.lang.compiler.codegen

import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.*
import wvlet.lang.model.expr.ArrayConstructor
import wvlet.lang.model.expr.Expression

/**
  * What the arguments of `map(...)` mean. Two are a list of keys and a list of values in DuckDB and
  * Trino, and a key and its value in Hive, whose keys can't be lists
  */
enum MapArguments:
  /** The keys and values are known one by one */
  case Entries(entries: List[(Expression, Expression)])

  /** A list of keys and a list of values */
  case Lists(keys: Expression, values: Expression)

  /**
    * Two arguments of unknown types. Only a call `map(a, b)` keeps the meaning: a database that
    * reads it in another way rejects the types
    */
  case Undecided(first: Expression, second: Expression)

  /** A key without a value */
  case Unpaired(size: Int)

end MapArguments

object MapArguments:

  def of(args: List[Expression]): MapArguments =
    args match
      case List(ArrayConstructor(keys, _), ArrayConstructor(values, _))
          if keys.size == values.size =>
        Entries(keys.zip(values))
      case List(k, v) =>
        if isList(k.dataType) then
          Lists(k, v)
        else if isScalar(k.dataType) || isScalar(v.dataType) then
          Entries(List(k -> v))
        else
          Undecided(k, v)
      case _ if args.size % 2 == 0 =>
        Entries(args.grouped(2).map(p => p.head -> p.last).toList)
      case _ =>
        Unpaired(args.size)

  private def isList(t: DataType): Boolean =
    t match
      case _: ArrayType | _: FixedSizeArrayType =>
        true
      case _ =>
        false

  /** Whether a value of the type is surely no list. NULL can be one */
  private def isScalar(t: DataType): Boolean =
    t match
      case UnknownType | AnyType | NullType =>
        false
      case _: PrimitiveType | _: CharType | _: VarcharType | _: DecimalType | _: TimestampType |
          _: MapType =>
        true
      case _ =>
        false

end MapArguments
