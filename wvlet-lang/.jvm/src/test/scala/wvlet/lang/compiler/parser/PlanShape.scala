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
package wvlet.lang.compiler.parser

import wvlet.lang.api.SourceLocation
import wvlet.lang.api.Span
import wvlet.lang.api.Span.NoSpan
import wvlet.lang.compiler.Name
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

import scala.util.Try

/**
  * What a plan says, as text: its nodes with their names and values, without positions, comments,
  * quotes, and parentheses. Two texts of the same query have the same shape
  */
object PlanShape:
  def of(x: Any): String =
    val out = StringBuilder()
    write(x, out)
    out.result()

  private def write(x: Any, out: StringBuilder): Unit =
    x match
      case p: PackageDef =>
        p.statements
          .foreach { x =>
            write(x, out)
            out ++= "\n"
          }
      case q: Query =>
        write(q.body, out)
      case b: BracedRelation =>
        write(b.child, out)
      case p: ParenthesizedExpression =>
        write(p.child, out)
      case v: Values if v.rows.exists(isSingleValue) =>
        // `values 1` is `values (1)`
        val rows = v
          .rows
          .map {
            case r if isSingleValue(r) =>
              ArrayConstructor(List(r), NoSpan)
            case r =>
              r
          }
        write(v.copy(rows = rows), out)
      case And(l, And(a, b, _), _) =>
        write(And(And(l, a, NoSpan), b, NoSpan), out)
      case Union(l, unbraced(Union(a, b, false, _)), false, _) =>
        // `l union all (a union all b)`
        write(Union(Union(l, a, false, NoSpan), b, false, NoSpan), out)
      case h: PartitioningHint =>
        // Only Hive takes the hint, which doesn't change the rows
        write(h.child, out)
      case _: PartitionWriteOption                                                  =>
      case JsonObjectModifier.NULL_ON_NULL | JsonObjectModifier.WITHOUT_UNIQUE_KEYS =>
      // The defaults
      case n: NotRLike =>
        write(Not(RLike(n.left, n.right, NoSpan), NoSpan), out)
      case i: IntervalLiteral if i.end.isEmpty =>
        // Printed as the text that DuckDB reads, `interval '-1 day'`, which has whole days
        val sign =
          if i.sign == Sign.Negative then
            "-"
          else
            ""
        val text = s"${sign}${i.value} ${i.startField}"
        out ++= interval(DurationText.of(i).fold(text)(_.toString))
      case Cast(s: StringLiteral, DataType.DurationType, false, _) =>
        out ++= interval(s.unquotedValue)
      case j: JsonLiteral =>
        out ++= "json '" ++= j.value ++= "'"
      case Cast(s: StringLiteral, DataType.JsonType, false, _) =>
        out ++= "json '" ++= s.unquotedValue ++= "'"
      case g @ GenericLiteral(DataType.JsonType, _, _) =>
        out ++= "json '" ++= g.value.unquotedValue ++= "'"
      case r: RLike =>
        // DuckDB has only the function
        out ++= "regexp_matches("
        write(r.left, out)
        out ++= ","
        write(r.right, out)
        out ++= ")"
      case f: FunctionApply if isCallOf(f, "regexp_matches") && f.args.size == 2 =>
        out ++= "regexp_matches("
        write(f.args.head.value, out)
        out ++= ","
        write(f.args.last.value, out)
        out ++= ")"
      case l: LongLiteral =>
        out ++= l.value.toString
      case d: DoubleLiteral =>
        out ++= s"double ${d.value}"
      case f: FunctionApply if f.args.size == 2 && isCallOf(f, "trim") =>
        // `trim(x, chars)` is `trim(chars from x)`
        val from = f.args.head.copy(name = Some(Name.termName("from")))
        write(("trim", List((None, f.args.last.value), (from.name, from.value))), out)
      case f: FunctionApply if isTrim(f) =>
        val args = f
          .args
          .map(a =>
            a.value match
              case i: UnquotedIdentifier
                  if (a eq f.args.head) && trimSides.contains(i.unquotedValue.toLowerCase) =>
                (a.name, i.unquotedValue.toLowerCase)
              case e =>
                (a.name, e)
          )
        write(("trim", args), out)
      case i: IfExpr =>
        write((i.cond, i.onTrue, i.onFalse), out)
      case f: FunctionApply if f.args.size == 3 && isCallOf(f, "if") =>
        write((f.args(0).value, f.args(1).value, f.args(2).value), out)
      case Filter(Conditions(source, inner), cond, _) =>
        // `where a` on the result of `where b`, as after a semi join
        write(Filter(source, And(inner, cond, NoSpan), NoSpan), out)
      case CrossThenJoin(j) =>
        write(j, out)
      case Join(JoinType.ImplicitJoin | JoinType.CrossJoin, _, _, NoJoinCriteria, false, _) =>
        out ++= "CommaJoin("
        write(commaJoined(x.asInstanceOf[Relation]), out)
        out ++= ")"
      case d: DecimalLiteral =>
        out ++= Try(BigDecimal(d.value).toString).getOrElse(d.value)
      case g: UnresolvedGroupingKey =>
        write(g.child, out)
      case f: FunctionApply if isCallOf(f, "map") =>
        val args  = f.args.map(_.value)
        val pairs =
          args match
            case List(k: ArrayConstructor, v: ArrayConstructor) =>
              k.values.zip(v.values)
            case _ =>
              args.grouped(2).map(p => p.head -> p.last).toList
        write(MapValue(pairs.map((k, v) => MapEntry(k, v, NoSpan)), NoSpan), out)
      case g @ GenericLiteral(_: DataType.DecimalType, _, _) =>
        write(DecimalLiteral(g.value.unquotedValue, g.value.unquotedValue, NoSpan), out)
      case AliasedRelation(Renamed(inner), alias, None, _)
          if inner.alias.leafName == alias.leafName =>
        // `(select * from x as a) as a` is `x as a`
        write(inner, out)
      case AliasedRelation(FilteredTable(filter, table), alias, None, _)
          if table.name.leafName == alias.leafName =>
        // How a semi join is printed
        write(filter, out)
      case Project(child, List(SingleColumn(_, w: Wildcard, _)), _)
          if !child.isInstanceOf[EmptyRelation] =>
        // `select * from (x)` is x
        write(child, out)
      case i: Identifier =>
        out ++= "`" ++= i.unquotedValue ++= "`"
      case s: StringLiteral =>
        out ++= "'" ++= s.unquotedValue ++= "'"
      case t: DataType =>
        out ++= typeOf(t).replaceAll("\\s*([(),])\\s*", "$1")
      case _: Span | _: SourceLocation =>
      case o: Option[?]                =>
        out ++= "["
        o.foreach(write(_, out))
        out ++= "]"
      case xs: Iterable[?] =>
        out ++= "["
        xs.foreach { x =>
          val start = out.size
          write(x, out)
          if out.size > start then
            out ++= ";"
        }
        out ++= "]"
      case p: Product =>
        out ++= p.productPrefix ++= "("
        p.productIterator
          .foreach { x =>
            write(x, out)
            out ++= ","
          }
        out ++= ")"
      case other =>
        out ++= String.valueOf(other)

  private def interval(text: String): String =
    // `'01' day` prints as '1 day'
    val plain = text.toLowerCase.stripSuffix("s").trim.replaceAll("\\s+", " ")
    s"interval '${plain.replaceFirst("^(-?)0+(?=\\d)", "$1")}'"

  /** The inputs of a comma join, however they nest */
  private def commaJoined(r: Relation): List[Relation] =
    r match
      case Join(JoinType.ImplicitJoin | JoinType.CrossJoin, l, r, NoJoinCriteria, false, _) =>
        commaJoined(l) ++ commaJoined(r)
      case b: BracedRelation =>
        commaJoined(b.child)
      case Project(child, List(SingleColumn(_, _: Wildcard, _)), _)
          if !child.isInstanceOf[EmptyRelation] =>
        commaJoined(child)
      case _ =>
        List(r)

  private def isCallOf(f: FunctionApply, name: String): Boolean =
    f.window.isEmpty && f.filter.isEmpty && f.args.forall(_.isPlainArg) && (
      f.base match
        case i: Identifier =>
          i.unquotedValue.equalsIgnoreCase(name)
        case _ =>
          false
    )

  private def isSingleValue(row: Expression): Boolean =
    row match
      case _: ArrayConstructor | _: RowConstructor =>
        false
      case _ =>
        true

  private object unbraced:
    def unapply(r: Relation): Some[Relation] =
      r match
        case b: BracedRelation =>
          unapply(b.child)
        case q: Query =>
          unapply(q.body)
        case other =>
          Some(other)

  private object Conditions:
    @scala.annotation.tailrec
    def unapply(r: Relation): Option[(Relation, Expression)] =
      r match
        case b: BracedRelation =>
          unapply(b.child)
        case Project(child: BracedRelation, List(SingleColumn(_, _: Wildcard, _)), _) =>
          unapply(child)
        case Filter(source, cond, _) =>
          Some((source, cond))
        case _ =>
          None

  /** `a, (b left join c)` as `(a, b) left join c`, which has the same rows */
  private object CrossThenJoin:
    def unapply(r: Relation): Option[Relation] =
      r match
        case x @ Join(JoinType.ImplicitJoin | JoinType.CrossJoin, _, r: Join, NoJoinCriteria, _, _)
            if (r.joinType == JoinType.InnerJoin || r.joinType == JoinType.LeftOuterJoin) &&
              !r.cond.isInstanceOf[NaturalJoin] =>
          Some(r.copy(left = x.copy(right = r.left)))
        case _ =>
          None

  private object FilteredTable:
    def unapply(r: Relation): Option[(Filter, TableRef)] =
      r match
        case b: BracedRelation =>
          unapply(b.child)
        case Project(child, List(SingleColumn(_, _: Wildcard, _)), _) =>
          unapply(child)
        case f @ Filter(t: TableRef, _, _) =>
          Some((f, t))
        case _ =>
          None

  private val trimSides = Set("both", "leading", "trailing")

  private def isTrim(f: FunctionApply): Boolean =
    f.base match
      case i: Identifier =>
        i.unquotedValue.equalsIgnoreCase("trim") && f.window.isEmpty && f.filter.isEmpty
      case _ =>
        false

  private object Renamed:
    @scala.annotation.tailrec
    def unapply(r: Relation): Option[AliasedRelation] =
      r match
        case a: AliasedRelation =>
          Some(a)
        case b: BracedRelation =>
          unapply(b.child)
        case Project(child, List(SingleColumn(_, _: Wildcard, _)), _) =>
          unapply(child)
        case _ =>
          None

  private def typeOf(t: DataType): String =
    t match
      case p: DataType.UnresolvedTypeParameter =>
        DataTypeParser
          .parseWhole(p.typeName.name)
          .map(typeOf)
          .getOrElse(p.typeName.name.toLowerCase)
      case n: DataType.NamedType =>
        s"${n.name.name} ${typeOf(n.dataType)}"
      case t: DataType.TimestampType =>
        // DuckDB takes no precision with a time zone
        if t.withTimeZone then
          s"${t.field}tz"
        else
          t.toString
      case g: DataType.GenericType
          if g.typeParams.exists(_.isInstanceOf[DataType.UnresolvedTypeParameter]) =>
        // SqlParser keeps the fields of `row(a int)` as text
        val text = s"${g.typeName.name}(${g.typeParams.map(_.typeName.name).mkString(", ")})"
        DataTypeParser.parseWhole(text).filter(_ != g).map(typeOf).getOrElse(text)
      case t if t.typeParams.nonEmpty =>
        s"${t.typeName.name.toLowerCase.replace("struct", "row")}(${t
            .typeParams
            .map(typeOf)
            .mkString(",")})"
      case t =>
        t.typeName.name.toLowerCase

end PlanShape
