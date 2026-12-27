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

import wvlet.lang.api.SourceLocation
import wvlet.lang.api.Span
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Name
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
      Time,
      Array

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
      case _: DataType.ArrayType =>
        Some(Kind.Array)
      case _ =>
        None

  private def valueOf(arg: Expression): Expression =
    arg match
      // The argument of an outer def, put in place of its parameter, is one, too
      case a: FunctionArg =>
        valueOf(a.value)
      case e =>
        e

  /**
    * The type of an argument, which isn't typed yet when the body of a def is inlined. Only forms
    * that tell their type by themselves have one: `d1 - d2` of two dates would read as a date
    */
  private def typeOf(e: Expression, input: RelationType)(using ctx: Context): DataType =
    valueOf(e) match
      case v @ (_: Literal | _: Cast) =>
        v.dataType
      case p: ParenthesizedExpression =>
        typeOf(p.child, input)
      case a: ArrayConstructor =>
        a.values.map(typeOf(_, input)).distinct match
          case List(t) =>
            DataType.ArrayType(t)
          case _ =>
            DataType.ArrayType(DataType.AnyType)
      // A val or a loop variable hides a column of its name
      case i: Identifier if ctx.findSymbolByName(Name.termName(i.leafName)).isEmpty =>
        input.fields.filter(_.name.name.equalsIgnoreCase(i.leafName)) match
          case List(column) =>
            column.dataType
          case _ =>
            DataType.UnknownType
      case _ =>
        DataType.UnknownType

  private def readsAs(literal: StringLiteral, kind: Kind): Boolean =
    val text = literal.unquotedValue.trim
    kind match
      case Kind.Number =>
        Try(BigDecimal(text.replace("_", ""))).isSuccess ||
        Set("nan", "inf", "infinity").contains(text.toLowerCase.stripPrefix("-").stripPrefix("+"))
      case Kind.Bool =>
        Set("true", "false", "t", "f", "1", "0").contains(text.toLowerCase)
      case Kind.Array =>
        text.startsWith("[")
      case Kind.Time | Kind.Text =>
        true

  /** Whether the types differ in kind, or are arrays whose elements do */
  private def differ(expected: DataType, actual: DataType): Boolean =
    (expected, actual) match
      case (DataType.ArrayType(e), DataType.ArrayType(a)) =>
        differ(e, a)
      case _ =>
        kindOf(expected).exists(e => kindOf(actual).exists(_ != e))

  /** Whether an argument can't be of the declared type. An array literal is checked by element */
  private def mismatches(expected: DataType, arg: Expression, input: RelationType)(using
      ctx: Context
  ): Boolean =
    (expected, valueOf(arg)) match
      case (e, p: ParenthesizedExpression) =>
        mismatches(e, p.child, input)
      case (DataType.ArrayType(elem), a: ArrayConstructor) =>
        a.values.exists(mismatches(elem, _, input))
      case (e, s: StringLiteral) if kindOf(e).exists(readsAs(s, _)) =>
        false
      case (e, value) =>
        differ(e, typeOf(value, input))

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
      if mismatches(param.givenDataType, arg, input)
    do
      val value    = valueOf(arg)
      val location = SourceLocator.locationOf(value)
      // Editors show the span in this file, which the argument may not be in
      val span =
        if location == SourceLocation.NoSourceLocation ||
          location.path == ctx.sourceLocationAt(value.span).path
        then
          value.span
        else
          Span.NoSpan
      ctx.addTyperError(
        ArgumentTypeMismatch(
          target,
          param.name.name,
          param.givenDataType,
          typeOf(value, input),
          location,
          span,
          TyperError.severityByOption
        )
      )

end ArgumentTypeCheck
