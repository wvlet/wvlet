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

import wvlet.lang.compiler.DBType
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*

/**
  * The expressions a remote part of a federated statement may carry to a connector, by its dialect:
  * those that [[GenSQL.generateFragmentSQL]] renders with the wvlet engine's meaning in DuckDB,
  * Trino, and Snowflake. Everything else, including every stdlib function call, stays on the
  * engine. A construct is added here for a dialect only together with its generation test
  * (`FragmentSqlTest`).
  */
object FragmentPortability:

  /** The dialects that remote parts may be generated for */
  val dialects: Set[DBType] = Set(DBType.DuckDB, DBType.Trino, DBType.Snowflake)

  /** Whether the dialect orders strings by code point, as the engine does */
  def binaryCollation(dbType: DBType): Boolean = dbType == DBType.DuckDB || dbType == DBType.Trino

  private def isFloat(t: DataType): Boolean =
    t match
      case DataType.FloatType | DataType.RealType | DataType.DoubleType =>
        true
      case _ =>
        false

  private def isExactNumeric(t: DataType): Boolean =
    t match
      case DataType.ByteType | DataType.ShortType | DataType.IntType | DataType.LongType |
          _: DataType.DecimalType =>
        true
      case _ =>
        false

  private def isString(t: DataType): Boolean =
    t match
      case DataType.StringType | _: DataType.VarcharType =>
        true
      case _ =>
        false

  private def isDateTime(t: DataType): Boolean =
    t match
      case DataType.DateType =>
        true
      case t: DataType.TimestampType =>
        !t.withTimeZone
      case _ =>
        false

  /** Types a pushed comparison may read: no floats (NaN), no `char` (padding), no timestamptz */
  private def comparable(t: DataType, ordering: Boolean, dbType: DBType): Boolean =
    isExactNumeric(t) || isDateTime(t) || t == DataType.NullType ||
      (t == DataType.BooleanType && !ordering) ||
      (isString(t) && (!ordering || binaryCollation(dbType)))

  private def compares(dbType: DBType, ordering: Boolean, typeOf: Typer, es: Expression*): Boolean =
    es.forall(e => expr(dbType, e, typeOf) && comparable(typeOf(e), ordering, dbType)) && {
      // Both sides have the same kind, so no dialect-specific implicit coercion applies
      val kinds =
        es.map(typeOf)
          .filterNot(_ == DataType.NullType)
          .map { t =>
            if isExactNumeric(t) then
              "number"
            else if isString(t) then
              "string"
            else
              t.typeName.name
          }
          .distinct
      kinds.size <= 1
    }

  /** A literal rendered the same way in every dialect */
  def literal(dbType: DBType, l: Expression): Boolean =
    l match
      case _: NullLiteral | _: TrueLiteral | _: FalseLiteral | _: LongLiteral | _: DecimalLiteral =>
        true
      case s: StringLiteral =>
        // Snowflake reads a backslash in a string literal as an escape
        !(dbType == DBType.Snowflake && s.unquotedValue.contains('\\'))
      case _ =>
        false

  // A date literal written as a cast. Casts between numeric types stay on the engine: `long` has no
  // Trino or Snowflake spelling, and rounding of narrowing casts may differ from the engine's
  private def simpleCast(from: Expression, to: DataType): Boolean =
    from.isInstanceOf[StringLiteral] && to == DataType.DateType

  /** The type of an expression, which may look up a column's type in the relation it reads */
  type Typer = Expression => DataType

  /**
    * Whether `e`, a filter conjunct, join condition, or projected expression, is portable. `typeOf`
    * gives the types of its parts, for column references that carry no type
    */
  def expr(dbType: DBType, e: Expression, typeOf: Typer = _.dataType): Boolean =
    dialects.contains(dbType) && {
      e match
        case ParenthesizedExpression(c, _) =>
          expr(dbType, c, typeOf)
        case _: Identifier =>
          !e.isInstanceOf[Wildcard]
        case DotRef(_: NameExpr, _, _, _) =>
          true
        case l: Literal =>
          literal(dbType, l)
        case And(l, r, _) =>
          expr(dbType, l, typeOf) && expr(dbType, r, typeOf)
        case Or(l, r, _) =>
          expr(dbType, l, typeOf) && expr(dbType, r, typeOf)
        case Not(c, _) =>
          expr(dbType, c, typeOf)
        case Eq(l, r, _) =>
          compares(dbType, false, typeOf, l, r)
        case NotEq(l, r, _) =>
          compares(dbType, false, typeOf, l, r)
        case LessThan(l, r, _) =>
          compares(dbType, true, typeOf, l, r)
        case LessThanOrEq(l, r, _) =>
          compares(dbType, true, typeOf, l, r)
        case GreaterThan(l, r, _) =>
          compares(dbType, true, typeOf, l, r)
        case GreaterThanOrEq(l, r, _) =>
          compares(dbType, true, typeOf, l, r)
        case Between(x, a, b, _) =>
          compares(dbType, true, typeOf, x, a, b)
        case IsNull(c, _) =>
          expr(dbType, c, typeOf)
        case IsNotNull(c, _) =>
          expr(dbType, c, typeOf)
        case In(a, list, _) =>
          list.forall(literal(dbType, _)) && compares(dbType, false, typeOf, (a :: list)*)
        // x not in (.., NULL) is never true; dialects agree only without NULLs in the list
        case NotIn(a, list, _) =>
          !list.exists(_.isInstanceOf[NullLiteral]) && list.forall(literal(dbType, _)) &&
          compares(dbType, false, typeOf, (a :: list)*)
        case Like(l, p: StringLiteral, None, _) =>
          likeOk(dbType, l, p, typeOf)
        case NotLike(l, p: StringLiteral, None, _) =>
          likeOk(dbType, l, p, typeOf)
        case ArithmeticBinaryExpr(op, l, r, _) =>
          (
            op match
              case BinaryExprType.Add | BinaryExprType.Subtract | BinaryExprType.Multiply =>
                true
              case _ =>
                false
          ) && List(l, r).forall(x => expr(dbType, x, typeOf) && isExactNumeric(typeOf(x)))
        case Cast(c, t, false, _) =>
          expr(dbType, c, typeOf) && simpleCast(c, t)
        case _ =>
          false
    }

  // The pattern's escapes differ between dialects, so a pattern with a backslash stays on the engine
  private def likeOk(dbType: DBType, l: Expression, p: StringLiteral, typeOf: Typer): Boolean =
    expr(dbType, l, typeOf) && isString(typeOf(l)) && !p.unquotedValue.contains('\\')

  /**
    * Whether an aggregate select item is portable: `count(*)`, `count(x)`, `count(distinct x)`,
    * `sum` of exact numbers, and `min`/`max` of comparable values, as the stdlib's sql templates
    * render them. `avg` stays on the engine: its result type differs between dialects
    */
  def aggregate(dbType: DBType, e: Expression, typeOf: Typer = _.dataType): Boolean =
    dialects.contains(dbType) && {
      e match
        case s: InterpolatedString =>
          s.parts
            .filterNot {
              case StringPart("", _) =>
                true
              case _ =>
                false
            } match
            case List(StringPart(f, _), arg, StringPart(")", _)) =>
              val t = typeOf(arg)
              f match
                case "count(" =>
                  arg match
                    case _: Wildcard | _: AllColumns | _: ContextInputRef =>
                      true
                    case _ =>
                      expr(dbType, arg, typeOf)
                case "count(distinct " =>
                  expr(dbType, arg, typeOf) && !isFloat(t)
                case "sum(" =>
                  expr(dbType, arg, typeOf) && isExactNumeric(t)
                case "min(" | "max(" =>
                  expr(dbType, arg, typeOf) && comparable(t, ordering = true, dbType) &&
                  t != DataType.NullType
                case _ =>
                  false
            case _ =>
              false
        case _ =>
          false
    }

end FragmentPortability
