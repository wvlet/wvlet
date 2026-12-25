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
package wvlet.lang.compiler.pipeline

import wvlet.lang.api.Span.NoSpan
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

/**
  * Context functions in incremental models: `current_date`, `current_timestamp`, `localtimestamp`,
  * and `now()` read the build's time, which a build binds to one value and records in the model's
  * state. In the condition of one filter, they are a time window (`where ts > current_date - 7
  * days`): when the time moves, rows entering the window are inserts and rows leaving it are
  * deletes, read from the sources' old version. The Lean model is
  * `formal/WvletFormal/Incremental/Window.lean`
  */
object ContextWindow:

  // SQL text reading the build's time, as stdlib's `current_date` does on the engine
  private val contextSql =
    "(?i)\\b(?:now\\s*\\(\\s*\\)|sysdate\\s*\\(\\s*\\)|current_date\\b|current_timestamp\\b|localtimestamp\\b)"
      .r

  // Other functions whose result changes between builds, in SQL text
  private lazy val otherVolatileSql =
    val names =
      IncrementalSources.volatileFunctions --
        Set("now", "sysdate", "current_date", "current_timestamp", "localtimestamp")
    s"(?i)\\b(?:${names.toList.sorted.mkString("|")})\\b".r

  /** Whether `e` itself reads the build's time */
  def isContext(e: Expression): Boolean =
    e match
      case _: CurrentDate | _: CurrentTimestamp | _: CurrentLocalTimeStamp =>
        true
      // A SQL template without arguments of a date or timestamp, such as stdlib's `current_date`
      case s: InterpolatedString if s.prefix.leafName == "sql" && isTime(s.dataType) =>
        s.parts.forall(_.isInstanceOf[StringPart]) && {
          val text =
            s.parts
              .collect { case p: StringPart =>
                p.value
              }
              .mkString
          contextSql.findFirstIn(text).nonEmpty && otherVolatileSql.findFirstIn(text).isEmpty
        }
      case f: FunctionApply if f.args.isEmpty && f.window.isEmpty =>
        f.base match
          case n: NameExpr =>
            n.leafName.equalsIgnoreCase("now")
          case _ =>
            false
      case _ =>
        false

  private def isTime(t: DataType): Boolean =
    t match
      case DataType.DateType =>
        true
      case t: DataType.TimestampType =>
        t.field == DataType.TimestampField.TIMESTAMP
      case _ =>
        false

  /** The name of a context function, for a reason */
  def nameOf(e: Expression): String =
    e match
      case _: CurrentDate =>
        "current_date"
      case _: CurrentTimestamp =>
        "current_timestamp"
      case _: CurrentLocalTimeStamp =>
        "localtimestamp"
      // stdlib's current_date and current_timestamp, by the type they return
      case s: InterpolatedString if s.dataType == DataType.DateType =>
        "current_date"
      case s: InterpolatedString if s.dataType.typeName.name.startsWith("timestamp") =>
        "current_timestamp"
      case _ =>
        "now()"

  /** The context functions `e` calls */
  def calls(e: Expression): List[Expression] =
    if isContext(e) then
      List(e)
    else
      e.children.toList.flatMap(calls)

  /**
    * The one filter whose condition reads the build's time, None when the query doesn't read it, or
    * the reason the model is rebuilt fully: the time is read outside a filter, in more than one
    * filter, in a filter over an aggregation, or in the right side of a left join, whose change
    * isn't its rows' change
    */
  def of(body: Relation): Either[String, Option[Filter]] =
    val filters = List.newBuilder[Filter]
    val outside = List.newBuilder[Expression]
    body.traverse { case p: LogicalPlan =>
      p match
        case f: Filter if calls(f.filterExpr).nonEmpty =>
          filters += f
        case other =>
          outside ++= other.childExpressions.flatMap(calls)
    }
    // Plans inside expressions (subqueries) read the time too
    body.traverseExpressions { case e: Expression =>
      e.traversePlan { case p: LogicalPlan =>
        outside ++= p.childExpressions.flatMap(calls)
      }
    }
    (filters.result(), outside.result()) match
      case (_, first :: _) =>
        Left(s"calls ${nameOf(first)} outside a filter")
      case (Nil, Nil) =>
        Right(None)
      case (f :: Nil, Nil) =>
        KeyedDelta.of(body) match
          case Some(Right(k)) if !contains(k.input, f) =>
            Left(s"filters an aggregation by ${nameOf(calls(f.filterExpr).head)}")
          case _ if inLeftJoinRight(body, f) =>
            Left(s"filters the right side of a left join by ${nameOf(calls(f.filterExpr).head)}")
          case _ =>
            Right(Some(f))
      case (f :: _, Nil) =>
        Left(s"calls ${nameOf(calls(f.filterExpr).head)} in more than one filter")

  end of

  private def inLeftJoinRight(body: Relation, f: Filter): Boolean =
    var found = false
    body.traverse {
      case j: Join if j.joinType == JoinType.LeftOuterJoin && contains(j.right, f) =>
        found = true
    }
    found

  private def contains(r: Relation, f: Filter): Boolean =
    var found = false
    r.traverse { case p: LogicalPlan =>
      if p eq f then
        found = true
    }
    found

  /** `e` with each context function replaced by `literal` of it: its value at another time */
  def bindAt(e: Expression, literal: Expression => Expression): Expression = e.transformExpression {
    case x if isContext(x) =>
      literal(x)
  }

  private def isTrue(e: Expression): Expression = FunctionApply(
    UnquotedIdentifier("coalesce", NoSpan),
    List(
      FunctionArg(None, e, span = NoSpan),
      FunctionArg(None, FalseLiteral(NoSpan), span = NoSpan)
    ),
    None,
    span = NoSpan
  )

  /**
    * The conditions of the rows entering the window of filter `f` (true at the new time and not at
    * the old one) and of the rows leaving it, with `old` giving a context function's value at the
    * old time
    */
  def flips(f: Filter, old: Expression => Expression): (Expression, Expression) =
    val now    = isTrue(f.filterExpr)
    val before = isTrue(bindAt(f.filterExpr, old))
    (And(now, Not(before, NoSpan), NoSpan), And(before, Not(now, NoSpan), NoSpan))

  /**
    * The term of the change of `query` when the time of its window moves: the rows entering the
    * window (`plus`) or leaving it, through the rest of the query (`window_terms` in the Lean
    * model, whose placeholder source is the filter, scanned once). `old` gives a context function's
    * value at the old time. The term reads each source at its old version, the table `oldOf` gives
    * (None reads the source itself, which no source change moved), and the empty table `emptyOf`
    * gives on the other side of each `union all`
    */
  def terms(
      query: Relation,
      old: Expression => Expression,
      plus: Boolean,
      oldOf: String => Option[String],
      emptyOf: String => Option[String]
  ): List[Relation] =
    def atOld(r: Relation): Relation  = IncrementalDelta.substitute(r, oldOf)
    def noRows(r: Relation): Relation = IncrementalDelta.noRows(r, emptyOf)
    // `r` with its filter `f` reading the window's change, or None when it doesn't hold `f`
    def through(r: Relation, f: Filter, change: Filter): Option[Relation] =
      def in(child: Relation): Option[Relation] = through(child, f, change)
      r match
        case x if x eq f =>
          Some(change)
        case j: Join =>
          in(j.left)
            .map(l => j.copy(left = l, right = atOld(j.right)))
            .orElse(in(j.right).map(x => j.copy(left = atOld(j.left), right = x)))
        case u: Union =>
          in(u.left)
            .map(l => u.copy(left = l, right = noRows(u.right)))
            .orElse(in(u.right).map(x => u.copy(left = noRows(u.left), right = x)))
        case c: Concat =>
          in(c.left)
            .map(l => c.copy(left = l, right = noRows(c.right)))
            .orElse(in(c.right).map(x => c.copy(left = noRows(c.left), right = x)))
        case u: UnaryRelation =>
          in(u.child).map(IncrementalDelta.withChild(u, _))
        case _ =>
          None
    of(query) match
      case Right(Some(f)) =>
        val (entering, leaving) = flips(f, old)
        val cond                =
          if plus then
            entering
          else
            leaving
        through(query, f, Filter(atOld(f.child), cond, f.span)).toList
      case _ =>
        Nil

  end terms

end ContextWindow
