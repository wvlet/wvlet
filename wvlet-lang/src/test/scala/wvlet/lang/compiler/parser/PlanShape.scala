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

import wvlet.lang.compiler.codegen.MapArguments
import wvlet.lang.compiler.codegen.SqlGenerator
import wvlet.lang.compiler.fusion.ExprKey
import wvlet.lang.compiler.analyzer.GroupedRows
import wvlet.lang.api.SourceLocation
import wvlet.lang.api.Span
import wvlet.lang.api.Span.NoSpan
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.transform.RewriteExpr
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

import scala.util.Try

/**
  * What a plan says, as text: its nodes with their names and values, without positions, comments,
  * quotes, and parentheses. Two texts of the same query have the same shape
  */
object PlanShape:
  /** Whether `plan` prepares or explains a SHOW, which DuckDB does with a query of its catalog */
  def preparesShow(plan: LogicalPlan): Boolean =
    plan match
      case p: PackageDef =>
        p.statements.exists(preparesShow)
      case PrepareStatement(_, _: Show, _) =>
        true
      case e: ExplainPlan =>
        e.child.isInstanceOf[Show]
      case _ =>
        false

  def of(x: Any): String =
    val out = StringBuilder()
    PlanShape().write(x, out)
    out.result()

  private def interval(text: String): String =
    // `'01' day` prints as '1 day'
    val plain = text.toLowerCase.stripSuffix("s").trim.replaceAll("\\s+", " ")
    s"interval '${plain.replaceFirst("^(-?)0+(\\d)", "$1$2")}'"

  /** A join that takes no condition, or that has none */
  private object CrossJoined:
    def unapply(t: JoinType): Boolean =
      t == JoinType.ImplicitJoin || t == JoinType.CrossJoin || t == JoinType.InnerJoin

  /** The inputs of a comma join, however they nest */
  private def commaJoined(r: Relation): List[Relation] =
    r match
      case Join(CrossJoined(), l, r, NoJoinCriteria, false, _) =>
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

  /** `values 1` is `values (1)` */
  private def withRowsInParentheses(v: Values): Values = v.copy(rows =
    v.rows
      .map {
        case r if isSingleValue(r) =>
          ArrayConstructor(List(r), NoSpan)
        case r =>
          r
      }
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

  /** `a, (b left join c), d` as `((a, b) left join c), d`, which has the same rows */
  private def leftDeep(items: List[Relation]): List[Relation] =
    items.foldLeft(List.empty[Relation]) {
      case (before @ _ :: _, unbraced(j: Join))
          if (j.joinType == JoinType.InnerJoin || j.joinType == JoinType.LeftOuterJoin) &&
            !j.cond.isInstanceOf[NaturalJoin] =>
        val left = (before :+ j.left).reduceLeft((l, r) =>
          Join(JoinType.ImplicitJoin, l, r, NoJoinCriteria, false, NoSpan)
        )
        List(j.copy(left = left))
      case (before @ _ :: _, unbraced(v: LateralView)) =>
        val child = (before :+ v.child).reduceLeft((l, r) =>
          Join(JoinType.ImplicitJoin, l, r, NoJoinCriteria, false, NoSpan)
        )
        List(v.copy(child = child))
      case (before, item) =>
        before :+ item
    }

  /** `select * from t where c` and `select * from t as a where c`, with the name of the table */
  private object FilteredTable:
    def unapply(r: Relation): Option[(Filter, String)] =
      r match
        case b: BracedRelation =>
          unapply(b.child)
        case Project(child, List(SingleColumn(_, _: Wildcard, _)), _) =>
          unapply(child)
        case f: Filter =>
          filtered(f) match
            case t: TableRef =>
              Some((f, t.name.leafName))
            case a: AliasedRelation =>
              Some((f, a.alias.leafName))
            case _ =>
              None
        case _ =>
          None

  @scala.annotation.tailrec
  private def filtered(r: Relation): Relation =
    r match
      case f: Filter =>
        filtered(f.child)
      case b: BracedRelation =>
        filtered(b.child)
      case other =>
        other

  /** `select *, b ... group by a + 1` with the columns that `*` has. */
  private object StarOverGroups:
    def unapply(p: Project): Option[Project] =
      def isStar(item: Attribute): Boolean =
        item match
          case SingleColumn(_, _: Wildcard, _) =>
            true
          case _ =>
            false
      def isName(key: GroupingKey): Boolean =
        key match
          case k: UnresolvedGroupingKey =>
            k.child.isInstanceOf[Identifier | LongLiteral | DotRef]
          case _ =>
            false
      val groups =
        p.child match
          // `select *` alone keeps distinct rows
          case g: GroupBy
              if g.isSql && (p.selectItems.size > 1 || !g.groupingKeys.forall(isName)) =>
            Some(g)
          case Filter(g: GroupBy, _, _) if g.isSql =>
            Some(g)
          case _ =>
            None
      groups
        .filter(_ => p.selectItems.exists(isStar))
        .flatMap { g =>
          val input = g
            .child
            .transform { case v: Values =>
              withRowsInParentheses(v)
            }
          GroupedRows
            .namedColumns(input.asInstanceOf[Relation].relationType)
            .orElse {
              filtered(g.child) match
                case AliasedRelation(_, _, Some(columns), _) =>
                  Some(columns.map(_.name.name))
                case _ =>
                  None
            }
        }
        .map { names =>
          p.copy(selectItems =
            p.selectItems
              .flatMap {
                case item if isStar(item) =>
                  names.map(n =>
                    SingleColumn(NameExpr.fromString(n), NameExpr.fromString(n), item.span)
                  )
                case item =>
                  List(item)
              }
          )
        }

    end unapply

  end StarOverGroups

  /**
    * `x is true` and `coalesce(x = true, false)`: x, whether it has to be equal, to what, and NULL
    */
  private object TruthTest:
    def unapply(e: Expression): Option[(Expression, Boolean, Boolean, Boolean)] =
      e match
        case NotDistinctFrom(x, b: BooleanLiteral, _) =>
          Some((x, true, b.booleanValue, false))
        case DistinctFrom(x, b: BooleanLiteral, _) =>
          Some((x, false, b.booleanValue, true))
        case f: FunctionApply if f.args.size == 2 && isCallOf(f, "coalesce") =>
          (unwrapped(f.args(0).value), f.args(1).value) match
            case (Eq(x, b: BooleanLiteral, _), n: BooleanLiteral) =>
              Some((x, true, b.booleanValue, n.booleanValue))
            case (NotEq(x, b: BooleanLiteral, _), n: BooleanLiteral) =>
              Some((x, false, b.booleanValue, n.booleanValue))
            case _ =>
              None
        case _ =>
          None

  private def unwrapped(e: Expression): Expression =
    e match
      case p: ParenthesizedExpression =>
        unwrapped(p.child)
      case _ =>
        e

  /** `trim(leading chars from x)`, `ltrim(x, chars)`, and the like: the side, x, and chars */
  private object Trim:
    private val functions = Map("trim" -> "both", "ltrim" -> "leading", "rtrim" -> "trailing")

    def unapply(f: FunctionApply): Option[(String, Expression, List[Expression])] =
      f.base match
        case i: Identifier if f.window.isEmpty && f.filter.isEmpty && f.args.nonEmpty =>
          functions
            .get(i.unquotedValue.toLowerCase)
            .map { side =>
              if f.args.last.name.exists(_.name == "from") then
                f.args.init.map(_.value) match
                  case (s: UnquotedIdentifier) :: chars
                      if functions.values.exists(_ == s.unquotedValue.toLowerCase) =>
                    (s.unquotedValue.toLowerCase, f.args.last.value, chars)
                  case chars =>
                    (side, f.args.last.value, chars)
              else
                (side, f.args.head.value, f.args.tail.map(_.value))
            }
        case _ =>
          None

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

  /**
    * An expression in SQL's ORDER BY reads the input, where a flow's reads the selected columns. It
    * is the same key as the name of the column that computes it
    */
  private def sortKey(s: Sort, key: SortItem): Any =
    SqlGenerator.itemsRedefining(s, key.sortKey) match
      case Nil =>
        key
      case items =>
        val sortKey = ExprKey.of(key.sortKey)
        items
          .collectFirst {
            case SingleColumn(name, e, _)
                if !name.isEmpty && sortKey.isDefined && ExprKey.of(e) == sortKey =>
              key.copy(sortKey = name)
          }
          .getOrElse(("input", key))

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
      case DataType.DurationType =>
        // SQL has it as INTERVAL
        "interval"
      case t if t.typeParams.nonEmpty =>
        s"${t.typeName.name.toLowerCase.replace("struct", "row")}(${t
            .typeParams
            .map(typeOf)
            .mkString(",")})"
      case t =>
        // `$x` is x read as a type variable
        t.typeName.name.toLowerCase.stripPrefix("$")

end PlanShape

private class PlanShape:
  import PlanShape.*

  /** The values of the holes in the templates read so far, by the names that stand for them */
  private val holes = scala.collection.mutable.Map[String, Expression]()

  /** The SQL of a template `sql"..."`, with a name for each hole */
  private def sqlOf(s: InterpolatedString): String =
    s.parts
      .map {
        case p: StringPart =>
          p.value
        case e =>
          val name = s"hole_${holes.size}_"
          holes(name) = e
          name
      }
      .mkString

  private def parseSql(sql: String): Option[LogicalPlan] =
    Try(RewriteExpr.rewriteOnly(ParserPhase.parseOnly(CompilationUnit.fromSqlString(sql)))).toOption

  private object SqlExpr:
    def unapply(s: InterpolatedString): Option[Expression] =
      if s.prefix.leafName != "sql" then
        None
      else
        parseSql(s"select ${sqlOf(s)}").collect {
          case PackageDef(_, List(Query(Project(_, List(c: SingleColumn), _), _)), _, _) =>
            c.expr
        }

  private def statementOf(sql: Expression): Option[LogicalPlan] =
    sql match
      case s: InterpolatedString if s.prefix.leafName == "sql" =>
        parseSql(sqlOf(s)).collect { case PackageDef(_, List(statement), _, _) =>
          statement
        }
      case _ =>
        None

  private object SqlStatement:
    def unapply(e: ExecuteExpr): Option[LogicalPlan] = statementOf(e.expr)

  private def isEmptyPart(e: Expression): Boolean =
    e match
      case p: StringPart =>
        p.value.isEmpty
      case _ =>
        false

  private def write(x: Any, out: StringBuilder): Unit =
    x match
      case SqlExpr(e) =>
        write(e, out)
      case SqlStatement(statement) =>
        write(statement, out)
      case i: Identifier if holes.contains(i.unquotedValue) =>
        write(holes(i.unquotedValue), out)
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
      case FrameBound.Preceding(0) | FrameBound.Following(0) =>
        write(FrameBound.CurrentRow, out)
      case i: InterpolatedString if i.parts.exists(isEmptyPart) =>
        write(i.copy(parts = i.parts.filterNot(isEmptyPart)), out)
      case v: Values if v.rows.exists(isSingleValue) =>
        write(withRowsInParentheses(v), out)
      case GroupBy(child, keys, _, distinct, isPreview, _) =>
        // Whether it came from SQL
        out ++= s"GroupBy(${distinct},${isPreview},"
        write((child, keys), out)
        out ++= ")"
      case s @ Sort(child, keys, _, _) =>
        out ++= "Sort("
        write((child, keys.map(sortKey(s, _))), out)
        out ++= ")"
      case Values(List(ArrayConstructor(List(one: LongLiteral), _)), _, _) if one.value == 1 =>
        // How a query without a source starts when it has a `where`
        write(EmptyRelation(NoSpan), out)
      case Union(l, r, isDistinct, _) =>
        val all = Concat(l, r, NoSpan)
        write(
          if isDistinct then
            Dedup(all, NoSpan)
          else
            all
          ,
          out
        )
      case Concat(l, unbraced(Union(a, b, false, _)), span) =>
        write(Concat(l, Concat(a, b, NoSpan), span), out)
      case Concat(l, unbraced(Concat(a, b, _)), _) =>
        write(Concat(Concat(l, a, NoSpan), b, NoSpan), out)
      case StarOverGroups(p) =>
        write(p, out)
      case Project(g: GroupBy, List(SingleColumn(_, _: Wildcard, _)), _) if g.isSql =>
        // The keys determine each column
        write(Dedup(g.child, NoSpan), out)
      case v @ ValDef(name, DataType.StringType, _: StringLiteral, _) =>
        // Inferred from the value
        write(v.copy(dataType = DataType.UnknownType), out)
      case w: WithQuery if w.isRecursive && !w.readsItself =>
        write(w.copy(isRecursive = false), out)
      case WithQuery(false, defs, WithQuery(false, inner, body, _), _) =>
        write(WithQuery(false, defs ++ inner, body, NoSpan), out)
      case IsNotNull(e, _) =>
        write(NotEq(e, NullLiteral(NoSpan), NoSpan), out)
      case IsNull(e, _) =>
        write(Eq(e, NullLiteral(NoSpan), NoSpan), out)
      case r: Rollup =>
        write(("rollup", r.groupingKeys), out)
      case c: Cube =>
        write(("cube", c.groupingKeys), out)
      case f: FunctionApply if isCallOf(f, "rollup") =>
        write(("rollup", f.args.map(_.value)), out)
      case f: FunctionApply if isCallOf(f, "cube") =>
        write(("cube", f.args.map(_.value)), out)
      case WindowApply(m: MapValue, w, None, _) =>
        write((m, w), out)
      case AliasedRelation(unbraced(w: WithQuery), alias: NameExpr, None, _)
          if alias.leafName == "t" =>
        // The printer names a query in FROM
        write(w, out)
      case WindowApply(f: FunctionApply, w, None, _) if f.window.isEmpty =>
        write(f.copy(window = Some(w)), out)
      case AtTimeZone(e, zone, _) =>
        write(("atTimeZone", e, zone), out)
      case Extract(field, e, _) =>
        write(("extract", e, field.toString.toLowerCase), out)
      case FunctionApply(DotRef(e, name, _, _), List(arg), None, None, None, _)
          if Set("atTimeZone", "extract").contains(name.leafName) =>
        val value =
          arg.value match
            case s: StringLiteral if name.leafName == "extract" =>
              s.unquotedValue
            case v =>
              v
        write((name.leafName, e, value), out)
      case FunctionApply(DotRef(e, name, _, _), List(arg), None, None, None, _)
          if name.leafName == "div" && arg.isPlainArg =>
        write(ArithmeticBinaryExpr(BinaryExprType.DivideInt, e, arg.value, NoSpan), out)
      case a: ArithmeticBinaryExpr if a.exprType == BinaryExprType.DivideWhole =>
        // Flow has one division of integers. The printer refuses DIV of fractions
        write(a.copy(exprType = BinaryExprType.DivideInt), out)
      case GenericLiteral(DataType.DurationType, s, _) =>
        out ++= interval(s.unquotedValue)
      case MapEntry(k: DoubleQuotedIdentifier, v, _) =>
        // `map {"a": 1}` of Wvlet, whose key is a string
        write(("entry", "string", k.unquotedValue, v), out)
      case MapEntry(k: StringLiteral, v, _) =>
        write(("entry", "string", k.unquotedValue, v), out)
      case MapEntry(k: Identifier, v, _) =>
        write(("entry", "column", k.unquotedValue, v), out)
      case c: CreateTableAs if c.createMode == CreateMode.Replace && c.properties.isEmpty =>
        write(SaveTo(c.child, c.target, Nil, NoSpan), out)
      case b: BinaryLiteral =>
        out ++= s"from_hex('${b.hex}')"
      case f: FunctionApply if f.args.size == 1 && isCallOf(f, "from_hex") =>
        out ++= "from_hex("
        write(f.args.head.value, out)
        out ++= ")"
      case s: Show if s.likePattern.nonEmpty =>
        val column =
          if s.showType == ShowType.columns then
            "column_name"
          else
            "name"
        write(
          Filter(
            s.copy(likePattern = None),
            Like(NameExpr.fromString(column), s.likePattern.get, None, NoSpan),
            NoSpan
          ),
          out
        )
      // How Hive writes the rows doesn't change them
      case i: InsertInto =>
        write(AppendTo(i.child, i.target, i.columns, NoSpan), out)
      case Unnest(columns, false, _) =>
        write(("unnest", columns.toList), out)
      case t: TableFunctionCall if t.name.leafName == "unnest" =>
        write(("unnest", t.args.map(_.value)), out)
      case s: Show if s.showType == ShowType.grants =>
        write(("grants", s.inExpr), out)
      case s: ShowGrants if s.grantee.isEmpty =>
        write(("grants", s.objectName), out)
      case r: RawSQL if statementOf(r.sqlExpr).isDefined =>
        statementOf(r.sqlExpr).foreach(write(_, out))
      case And(l, And(a, b, _), _) =>
        write(And(And(l, a, NoSpan), b, NoSpan), out)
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
        // The value of 1.2f is rounded to a float
        out ++= s"double ${d.sqlExpr.toDouble}"
      case NotBetween(e, a, b, _) =>
        write(Not(Between(e, a, b, NoSpan), NoSpan), out)
      case f @ FunctionApply(_, _, Some(w), _, _, _)
          if Trim.unapply(f.copy(window = None)).isDefined ||
            isCallOf(f.copy(window = None), "map") =>
        write((f.copy(window = None), w), out)
      case Trim(side, text, chars) =>
        write(("trim", side, text, chars), out)
      case i: IfExpr =>
        write((i.cond, i.onTrue, i.onFalse), out)
      case f: FunctionApply if f.args.size == 2 && isCallOf(f, "if") =>
        write((f.args(0).value, f.args(1).value, NullLiteral(NoSpan)), out)
      case TruthTest(e, isEqual, value, whenNull) =>
        write(("truth", e, isEqual, value, whenNull), out)
      case f: FunctionApply if f.args.size == 3 && isCallOf(f, "if") =>
        write((f.args(0).value, f.args(1).value, f.args(2).value), out)
      case Filter(Conditions(source, inner), cond, _) =>
        // `where a` on the result of `where b`, as after a semi join
        write(Filter(source, And(inner, cond, NoSpan), NoSpan), out)
      case Join(CrossJoined(), _, _, NoJoinCriteria, false, _) =>
        leftDeep(commaJoined(x.asInstanceOf[Relation])) match
          case List(one) =>
            write(one, out)
          case items =>
            out ++= "CommaJoin("
            write(items, out)
            out ++= ")"
      case d: DecimalLiteral =>
        out ++= Try(BigDecimal(d.value).toString).getOrElse(d.value)
      case g: UnresolvedGroupingKey =>
        write(g.child, out)
      case f: FunctionApply if isCallOf(f, "map") =>
        MapArguments.of(f.args.map(_.value)) match
          case MapArguments.Entries(entries) =>
            val columns = entries.map {
              case (k: DoubleQuotedIdentifier, v) =>
                MapEntry(UnquotedIdentifier(k.unquotedValue, NoSpan), v, NoSpan)
              case (k, v) =>
                MapEntry(k, v, NoSpan)
            }
            write(MapValue(columns, NoSpan), out)
          case _ =>
            // `map(a, b)` can be a map of two lists, which `map {a: b}` isn't
            write(("map", f.args.map(_.value)), out)
      case g @ GenericLiteral(_: DataType.DecimalType, _, _) =>
        write(DecimalLiteral(g.value.unquotedValue, g.value.unquotedValue, NoSpan), out)
      case AliasedRelation(Renamed(inner), alias, None, _)
          if inner.alias.leafName == alias.leafName =>
        // `(select * from x as a) as a` is `x as a`
        write(inner, out)
      case AliasedRelation(FilteredTable(filter, name), alias, None, _) if name == alias.leafName =>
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

end PlanShape
