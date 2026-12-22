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
package wvlet.lang.compiler.typer

import wvlet.lang.compiler.Context
import wvlet.lang.compiler.SourceLocator
import wvlet.lang.model.DataType
import wvlet.lang.model.RelationType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.DefArg

import scala.util.Try

/**
  * Finds arguments of `apply f(...)` and `from m(...)` whose type can't be that of the declared
  * parameter. They are warnings, and errors with `--strict`.
  *
  * Types are compared by kind, as engines convert numbers to other numbers and dates to timestamps.
  * A string literal that reads as a value of the declared type (`'1'` for an int) is accepted, and
  * so is an argument or a parameter of any other or unknown type.
  */
private[compiler] object ArgumentTypeCheck:

  private enum Kind:
    case Number,
      Text,
      Bool,
      Time

  private def kindOf(t: DataType): Option[Kind] =
    t match
      case t if t.isNumeric =>
        Some(Kind.Number)
      case DataType.StringType | _: DataType.VarcharType | _: DataType.CharType =>
        Some(Kind.Text)
      case DataType.BooleanType =>
        Some(Kind.Bool)
      case DataType.DateType | _: DataType.TimestampType =>
        Some(Kind.Time)
      case _ =>
        None

  private def valueOf(arg: Expression): Expression =
    arg match
      case a: FunctionArg =>
        a.value
      case e =>
        e

  // The columns among the arguments of an `apply` aren't typed yet when its body is inlined
  private def typeOf(e: Expression, input: RelationType): DataType =
    e match
      case i: Identifier if !i.dataType.isResolved =>
        input.fields.filter(_.name.name.equalsIgnoreCase(i.leafName)) match
          case List(column) =>
            column.dataType
          case _ =>
            i.dataType
      case _ =>
        e.dataType

  private def readsAs(literal: StringLiteral, kind: Kind): Boolean =
    val text = literal.unquotedValue.trim
    kind match
      case Kind.Number =>
        Try(BigDecimal(text)).isSuccess
      case Kind.Bool =>
        Set("true", "false", "t", "f", "1", "0").contains(text.toLowerCase)
      case Kind.Time | Kind.Text =>
        true

  /**
    * Report the arguments of a wrong type
    *
    * @param target
    *   the name of the def or model
    * @param bound
    *   the parameters with their arguments
    * @param input
    *   the columns that the arguments can read
    */
  def report(
      target: String,
      bound: List[(DefArg, Expression)],
      input: RelationType = DataType.EmptyRelationType
  )(using ctx: Context): Unit =
    for
      (param, arg) <- bound
      value = valueOf(arg)
      expected <- kindOf(param.givenDataType)
      actual   <- kindOf(typeOf(value, input))
      if expected != actual
    do
      value match
        case s: StringLiteral if readsAs(s, expected) =>
        case _                                        =>
          val location = SourceLocator.locationOf(value)
          ctx.addTyperError(
            ArgumentTypeMismatch(
              target,
              param.name.name,
              param.givenDataType,
              typeOf(value, input),
              location,
              value.span,
              TyperError.severityByOption
            )
          )

end ArgumentTypeCheck
