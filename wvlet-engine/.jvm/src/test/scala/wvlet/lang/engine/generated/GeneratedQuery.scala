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
package wvlet.lang.engine.generated

/**
  * A typed query over the tables of [[EdgeTables]]. No class here is one of Wvlet's plans or
  * expressions, so that the printers ([[OracleSql]], [[PlainSql]], [[WvletFlow]]) share nothing
  * with the code under test but the meaning of these nodes
  */
enum T(val sql: String, val flow: String, val typeClass: String):
  case Bool    extends T("boolean", "boolean", "boolean")
  case Int32   extends T("integer", "int", "integer")
  case Int64   extends T("bigint", "long", "integer")
  case Float64 extends T("double", "double", "double")
  case Dec9    extends T("decimal(9,2)", "decimal[9,2]", "decimal")
  case Dec18   extends T("decimal(18,4)", "decimal[18,4]", "decimal")
  case Dec38   extends T("decimal(38,10)", "decimal[38,10]", "decimal")
  // DuckDB's types of the sums of Dec9 and Dec18. Kept apart from Dec38: with a scale of its own,
  // DuckDB would round a mix of both
  case SumDec9   extends T("decimal(38,2)", "decimal[38,2]", "decimal")
  case SumDec18  extends T("decimal(38,4)", "decimal[38,4]", "decimal")
  case Str       extends T("varchar", "string", "string")
  case Date      extends T("date", "date", "date")
  case Timestamp extends T("timestamp", "timestamp", "timestamp")

  def isDecimal: Boolean = typeClass == "decimal"

  /** The type under which the report counts features */
  def counted: T =
    this match
      case SumDec9 =>
        Dec9
      case SumDec18 =>
        Dec18
      case t =>
        t

  def isInteger: Boolean = typeClass == "integer"

/** How the values of a column may be used */
enum Use:
  /** Compared, grouped, sorted */
  case Any

  /** Only returned: a known difference covers its comparisons, or its value is inexact */
  case ReturnOnly

  /** Only returned, and its last digits may differ */
  case Approximate

/** A value as text, or NULL */
case class Lit(text: Option[String], t: T)

enum E(val t: T):
  case Const(lit: Lit)                                                    extends E(lit.t)
  case Col(rel: String, name: String, ct: T, use: Use)                    extends E(ct)
  case Cmp(op: String, l: E, r: E)                                        extends E(T.Bool)
  case And(l: E, r: E)                                                    extends E(T.Bool)
  case Or(l: E, r: E)                                                     extends E(T.Bool)
  case Not(e: E)                                                          extends E(T.Bool)
  case IsNull(e: E, negate: Boolean)                                      extends E(T.Bool)
  case Between(e: E, lo: E, hi: E)                                        extends E(T.Bool)
  case In(e: E, values: List[Lit], negate: Boolean)                       extends E(T.Bool)
  case Like(e: E, pattern: String, negate: Boolean)                       extends E(T.Bool)
  case LikeEscape(e: E, pattern: String, escape: String, negate: Boolean) extends E(T.Bool)

  /** IS DISTINCT FROM, or IS NOT DISTINCT FROM when `same` */
  case Distinct(l: E, r: E, same: Boolean)      extends E(T.Bool)
  case InQuery(e: E, q: Query, negate: Boolean) extends E(T.Bool)
  case Exists(q: Query, negate: Boolean)        extends E(T.Bool)

  /** A subquery of one column and at most one row */
  case Scalar(q: Query, st: T) extends E(st)
  case TryCast(e: E, to: T)    extends E(to)
  case Window(
      fn: String,
      args: List[E],
      partition: List[E],
      order: List[WindowKey],
      frame: Frame,
      wt: T,
      ignoreNulls: Boolean = false
  ) extends E(wt)

  case Arith(op: String, l: E, r: E, at: T)   extends E(at)
  case If(c: E, a: E, b: E)                   extends E(a.t)
  case Call(fn: String, args: List[E], ft: T) extends E(ft)
  case Cast(e: E, to: T)                      extends E(to)

  /** An aggregate call in an expression of the only select item of a subquery without GROUP BY */
  case Aggregated(a: Agg) extends E(a.t)

  /** An expression that flow writes by a name or a method; SQL writes out its value */
  case Named(form: Form, value: E) extends E(value.t)

  def children: List[E] =
    this match
      case InQuery(e, _, _) =>
        List(e)
      case TryCast(e, _) =>
        List(e)
      case Window(_, args, partition, order, _, _, _) =>
        args ++ partition ++ order.map(_.e)
      case Const(_) | Col(_, _, _, _) | Exists(_, _) | Scalar(_, _) =>
        Nil
      case Aggregated(a) =>
        a.exprs
      case Named(_, e) =>
        List(e)
      case Cmp(_, l, r) =>
        List(l, r)
      case And(l, r) =>
        List(l, r)
      case Or(l, r) =>
        List(l, r)
      case Not(e) =>
        List(e)
      case IsNull(e, _) =>
        List(e)
      case Between(e, lo, hi) =>
        List(e, lo, hi)
      case In(e, _, _) =>
        List(e)
      case Like(e, _, _) =>
        List(e)
      case LikeEscape(e, _, _, _) =>
        List(e)
      case Distinct(l, r, _) =>
        List(l, r)
      case Arith(_, l, r, _) =>
        List(l, r)
      case If(c, a, b) =>
        List(c, a, b)
      case Call(_, args, _) =>
        args
      case Cast(e, _) =>
        List(e)

  def withChildren(cs: List[E]): E =
    (this, cs) match
      case (InQuery(_, q, n), List(e)) =>
        InQuery(e, q, n)
      case (TryCast(_, to), List(e)) =>
        TryCast(e, to)
      case (Named(form, _), List(e)) =>
        Named(form, e)
      case (Aggregated(a), cs) =>
        Aggregated(a.copy(arg = a.arg.map(_ => cs.head), filter = a.filter.map(_ => cs.last)))
      case (Window(f, args, partition, order, frame, wt, ignore), cs) =>
        val (a, rest) = cs.splitAt(args.size)
        val (p, o)    = rest.splitAt(partition.size)
        Window(f, a, p, order.zip(o).map((k, e) => k.copy(e = e)), frame, wt, ignore)
      case (Cmp(op, _, _), List(l, r)) =>
        Cmp(op, l, r)
      case (And(_, _), List(l, r)) =>
        And(l, r)
      case (Or(_, _), List(l, r)) =>
        Or(l, r)
      case (Not(_), List(e)) =>
        Not(e)
      case (IsNull(_, n), List(e)) =>
        IsNull(e, n)
      case (Between(_, _, _), List(e, lo, hi)) =>
        Between(e, lo, hi)
      case (In(_, vs, n), List(e)) =>
        In(e, vs, n)
      case (Like(_, p, n), List(e)) =>
        Like(e, p, n)
      case (LikeEscape(_, p, x, n), List(e)) =>
        LikeEscape(e, p, x, n)
      case (Distinct(_, _, s), List(l, r)) =>
        Distinct(l, r, s)
      case (Arith(op, _, _, at), List(l, r)) =>
        Arith(op, l, r, at)
      case (If(_, _, _), List(c, a, b)) =>
        If(c, a, b)
      case (Call(f, _, ft), args) =>
        Call(f, args, ft)
      case (Cast(_, to), List(e)) =>
        Cast(e, to)
      case _ =>
        this

  /** The subqueries of this expression, at any depth of its nodes */
  def subqueries: List[Query] =
    val mine =
      this match
        case InQuery(_, q, _) =>
          List(q)
        case Exists(q, _) =>
          List(q)
        case Scalar(q, _) =>
          List(q)
        case _ =>
          Nil
    mine ++ children.flatMap(_.subqueries)

  /** Whether every column is read by an aggregate call, and there is one */
  def isAggregated: Boolean =
    def outside(e: E): Boolean =
      e match
        case Col(_, _, _, _) =>
          true
        case Aggregated(_) =>
          false
        case _ =>
          e.children.exists(outside)
    var found = false
    foreach {
      case Aggregated(_) =>
        found = true
      case _ =>
    }
    found && !outside(this)

  /** A column of a relation other than `alias` */
  def isOuterColumn(alias: String): Boolean =
    this match
      case Col(rel, _, _, _) =>
        rel != alias
      case _ =>
        false

  def foreach(f: E => Unit): Unit =
    f(this)
    children.foreach(_.foreach(f))

  def transform(f: PartialFunction[E, E]): E = f.applyOrElse(
    this,
    (e: E) => e.withChildren(e.children.map(_.transform(f)))
  )

  /** The name of this node in the report's feature counts */
  def feature: String =
    this match
      case InQuery(_, _, n) =>
        if n then
          "not in subquery"
        else
          "in subquery"
      case Exists(_, n) =>
        if n then
          "not exists"
        else
          "exists"
      case Scalar(q, _) =>
        q.body match
          case Body.Select(_, _) =>
            "scalar subquery of a row"
          case _ =>
            "scalar subquery"
      case Aggregated(_) =>
        "aggregate in an expression"
      case TryCast(_, _) =>
        "try_cast"
      case Named(form, _) =>
        form.feature
      case Window(f, _, _, _, frame, _, ignore) =>
        s"${f}${
            if ignore then
              " ignore nulls"
            else
              ""
          } over ${frame.label}"
      case Const(_) =>
        "constant"
      case Col(_, _, t, _) =>
        s"column ${t}"
      case Cmp(op, l, _) =>
        s"${op} ${l.t.counted}"
      case And(_, _) =>
        "and"
      case Or(_, _) =>
        "or"
      case Not(_) =>
        "not"
      case IsNull(_, n) =>
        if n then
          "is not null"
        else
          "is null"
      case Between(_, _, _) =>
        "between"
      case In(_, _, n) =>
        if n then
          "not in list"
        else
          "in list"
      case Like(_, _, n) =>
        if n then
          "not like"
        else
          "like"
      case LikeEscape(_, _, _, _) =>
        "like escape"
      case Distinct(_, _, same) =>
        if same then
          "is not distinct from"
        else
          "is distinct from"
      case Arith(op, _, _, t) =>
        s"${op} ${t}"
      case If(_, _, _) =>
        "if"
      case Call(f, _, _) =>
        f
      case Cast(e, to) =>
        s"cast ${e.t} to ${to}"

end E

case class WindowKey(e: E, desc: Boolean, nullsFirst: Boolean)

enum Frame(val label: String):
  /** RANGE UNBOUNDED PRECEDING AND CURRENT ROW, or everything without an order */
  case Default extends Frame("default frame")

  /** Bounds as offsets from the current row; None is unbounded. Only under a total order */
  case Rows(from: Option[Int], to: Option[Int]) extends Frame("rows")

/** An aggregate of one argument, or of none for count(*) */
case class Agg(fn: String, arg: Option[E], distinct: Boolean, t: T, filter: Option[E] = None):
  def exprs: List[E] = arg.toList ++ filter

  def mapExprs(f: E => E): Agg = copy(arg = arg.map(f), filter = filter.map(f))

  def feature: String =
    s"${fn}${
        if distinct then
          " distinct"
        else
          ""
      }"

enum JoinType(val sql: String):
  case Inner extends JoinType("join")
  case Left  extends JoinType("left join")
  case Right extends JoinType("right join")
  case Full  extends JoinType("full join")
  case Cross extends JoinType("cross join")

enum Source:
  /** The source of a set operation */
  case Empty
  case Table(name: String, alias: String)
  case Derived(q: Query, alias: String)

  /** A CTE. Every source of the name has the same query */
  case Shared(name: String, q: Query, alias: String)
  case Join(kind: JoinType, l: Source, r: Source, on: Option[E])

  /** Every column a query over this source can read */
  def columns: List[E.Col] =
    this match
      case Empty =>
        Nil
      case Table(name, alias) =>
        EdgeTables.columns.map(c => E.Col(alias, c.name, c.t, c.use))
      case Derived(q, alias) =>
        q.outputs.map(o => E.Col(alias, o.name, o.t, o.use))
      case Shared(_, q, alias) =>
        q.outputs.map(o => E.Col(alias, o.name, o.t, o.use))
      case Join(_, l, r, _) =>
        l.columns ++ r.columns

/** A column of a query's result */
case class Output(name: String, t: T, use: Use, approximate: Boolean)

enum Body:
  case Select(items: List[(String, E)], distinct: Boolean)

  /** Both sides have columns of the same types. The result's names are those of `l` */
  case SetOp(op: String, all: Boolean, l: Query, r: Query)

  /** `having` refers to the output columns (with no relation name) */
  case Aggregate(keys: List[(String, E)], aggs: List[(String, Agg)], having: Option[E])

  def withoutHaving: Body =
    this match
      case Aggregate(keys, aggs, _) =>
        Aggregate(keys, aggs, None)
      case s =>
        s

case class SortKey(column: String, desc: Boolean, nullsFirst: Boolean)

case class Query(
    from: Source,
    where: Option[E],
    body: Body,
    order: List[SortKey] = Nil,
    limit: Option[Int] = None,
    // Flow writes the left operand of the set operation without braces
    piped: Boolean = false
):
  import Query.*

  /** One item over one table, without a filter (see [[QueryGenerator]]): only these may fail */
  def mayFail: Boolean =
    (from, where, body) match
      case (
            Source.Table(_, _),
            None,
            Body.Select((_, E.Cast(_, _) | E.Arith(_, _, _, _)) :: rest, false)
          ) =>
        order.isEmpty && rest.forall((_, e) => e.isInstanceOf[E.TryCast])
      case (Source.Table(_, _), None, Body.Aggregate(Nil, aggs, None)) =>
        // Every row is read: no key or filter decides which rows the cast runs on
        order.isEmpty && limit.isEmpty &&
        aggs.forall {
          case (
                _,
                Agg(
                  "min" | "max",
                  Some(E.Cast(_: E.Col, _) | E.TryCast(_: E.Col, _)),
                  false,
                  _,
                  None
                )
              ) =>
            true
          case _ =>
            false
        }
      case _ =>
        false

  def outputs: List[Output] =
    body match
      case Body.SetOp(_, _, l, _) =>
        l.outputs
      case Body.Select(items, _) =>
        items.map((n, e) => Output(n, e.t, useOf(e), isApproximate(e)))
      case Body.Aggregate(keys, aggs, _) =>
        keys.map((n, e) => Output(n, e.t, useOf(e), isApproximate(e))) ++
          aggs.map { (n, a) =>
            val inexact = a.fn == "avg"
            Output(
              n,
              a.t,
              if inexact then
                Use.Approximate
              else
                Use.Any
              ,
              inexact
            )
          }

  /** Every expression of this block, without those of derived tables */
  def exprs: List[E] =
    val b =
      body match
        case Body.SetOp(_, _, _, _) =>
          Nil
        case Body.Select(items, _) =>
          items.map(_._2)
        case Body.Aggregate(keys, aggs, having) =>
          keys.map(_._2) ++ aggs.flatMap(_._2.exprs) ++ having
    ons(from) ++ where ++ b

  /** Every expression of the query, with those of derived tables */
  def allExprs: List[E] =
    def derived(s: Source): List[E] =
      s match
        case Source.Empty | Source.Table(_, _) =>
          Nil
        case Source.Derived(q, _) =>
          q.allExprs
        case Source.Shared(_, q, _) =>
          q.allExprs
        case Source.Join(_, l, r, _) =>
          derived(l) ++ derived(r)
    exprs ++ exprs.flatMap(_.subqueries).flatMap(_.allExprs) ++ derived(from) ++
      operands.flatMap(_.allExprs)

  /** An aggregation without keys, which returns one row */
  def isSingleRow: Boolean =
    body match
      case Body.Aggregate(Nil, List(_), _) =>
        true
      case _ =>
        false

  /**
    * Whether the WHERE reads columns of an enclosing query, in equalities alone: the correlations
    * the engine supports in a scalar subquery
    */
  def isCorrelatedByEquality: Boolean =
    val own                      = from.columns.map(_.rel).toSet
    def conjuncts(e: E): List[E] =
      e match
        case E.And(l, r) =>
          conjuncts(l) ++ conjuncts(r)
        case _ =>
          List(e)
    def readsOuter(e: E): Boolean =
      var outer = false
      e.foreach {
        case E.Col(rel, _, _, _) if !own(rel) =>
          outer = true
        case _ =>
      }
      outer
    val correlated = where.toList.flatMap(conjuncts).filter(readsOuter)
    correlated.nonEmpty &&
    correlated.forall {
      case E.Cmp("=", _, _) =>
        true
      case _ =>
        false
    }

  def isUnsorted: Boolean = order.isEmpty && limit.isEmpty

  /**
    * An aggregation without keys, or one table filtered by its unique column: at most one row, so
    * it can be a scalar subquery
    */
  def isAtMostOneRow: Boolean =
    def equalsId(alias: String, e: E): Boolean =
      e match
        case E.And(l, r) =>
          equalsId(alias, l) || equalsId(alias, r)
        case E.Cmp("=", E.Col(rel, "id", _, _), other) =>
          rel == alias && other.isOuterColumn(alias)
        case _ =>
          false
    (from, body) match
      case (_, Body.Select(List((_, e)), _)) if e.isAggregated =>
        true
      case (Source.Table(_, a), Body.Select(List(_), _)) =>
        where.exists(equalsId(a, _))
      case _ =>
        isSingleRow

  def operands: List[Query] =
    body match
      case Body.SetOp(_, _, l, r) =>
        List(l, r)
      case _ =>
        Nil

  def features: Set[String] =
    val out                     = Set.newBuilder[String]
    def source(s: Source): Unit =
      s match
        case Source.Empty | Source.Table(_, _) =>
        case Source.Derived(q, _)              =>
          out += "derived table"
          out ++= q.features
        case Source.Shared(_, q, _) =>
          out += "cte"
          out ++= q.features
        case Source.Join(k, l, r, _) =>
          out += k.sql
          source(l)
          source(r)
    source(from)
    if where.nonEmpty then
      out += "where"
    body match
      case Body.SetOp(op, all, l, r) =>
        out +=
          s"${op}${
              if all then
                " all"
              else
                ""
            }"
        out ++= l.features ++= r.features
        if piped then
          out += "piped set operation"
      case Body.Select(_, d) =>
        if d then
          out += "select distinct"
      case Body.Aggregate(keys, aggs, having) =>
        out += (
          if keys.isEmpty then
            "aggregate"
          else
            "group by"
        )
        out ++= aggs.map(_._2.feature)
        if aggs.exists(_._2.filter.nonEmpty) then
          out += "filter"
        if having.nonEmpty then
          out += "having"
    if order.nonEmpty then
      out += "order by"
    if limit.nonEmpty then
      out += "limit"
    exprs.foreach(
      _.foreach { e =>
        out += e.feature
        e match
          case E.InQuery(_, q, _) =>
            out ++= q.features
          case E.Exists(q, _) =>
            out ++= q.features
          case E.Scalar(q, _) =>
            out ++= q.features
          case _ =>
        out ++= Query.nanShape(e)
      }
    )
    body match
      case Body.Aggregate(_, aggs, _) =>
        out ++= aggs.flatMap((_, a) => Query.nanShape(a))
      case _ =>
    out.result()

  end features

  /**
    * True if every column is in scope and each block can be printed: candidates of the reducer may
    * not
    */
  def isValid: Boolean =
    isValidIn(Set.empty) && shared.groupMap(_._1)(_._2).values.forall(_.distinct.size == 1)

  /** The CTEs, those a CTE reads before it. A name occurs once per reader */
  def shared: List[(String, Query)] =
    def go(s: Source): List[(String, Query)] =
      s match
        case Source.Empty | Source.Table(_, _) =>
          Nil
        case Source.Derived(q, _) =>
          q.shared
        case Source.Shared(n, q, _) =>
          q.shared :+ (n -> q)
        case Source.Join(_, l, r, _) =>
          go(l) ++ go(r)
    go(from) ++ operands.flatMap(_.shared) ++ exprs.flatMap(_.subqueries).flatMap(_.shared)

  /** The query with every source changed, also in subqueries */
  def mapSources(f: Source => Source): Query =
    def go(s: Source): Source =
      f(s) match
        case Source.Derived(q, a) =>
          Source.Derived(q.mapSources(f), a)
        case Source.Shared(n, q, a) =>
          Source.Shared(n, q.mapSources(f), a)
        case Source.Join(k, l, r, on) =>
          Source.Join(k, go(l), go(r), on.map(expr))
        case other =>
          other
    def expr(e: E): E = e.transform {
      case E.InQuery(x, q, n) =>
        E.InQuery(expr(x), q.mapSources(f), n)
      case E.Exists(q, n) =>
        E.Exists(q.mapSources(f), n)
      case E.Scalar(q, t) =>
        E.Scalar(q.mapSources(f), t)
    }
    val b =
      body match
        case Body.Select(items, d) =>
          Body.Select(items.map((n, e) => n -> expr(e)), d)
        case Body.SetOp(op, all, l, r) =>
          Body.SetOp(op, all, l.mapSources(f), r.mapSources(f))
        case Body.Aggregate(keys, aggs, having) =>
          Body.Aggregate(
            keys.map((n, e) => n -> expr(e)),
            aggs.map((n, a) => n -> a.mapExprs(expr)),
            having.map(expr)
          )
    copy(from = go(from), where = where.map(expr), body = b)

  end mapSources

  private def isValidIn(outer: Set[E.Col]): Boolean =
    val scope                  = outer ++ from.columns
    val outs                   = outputs.map(_.name)
    def inScope(e: E): Boolean =
      var ok = true
      e.foreach {
        case c: E.Col if !scope(c) =>
          ok = false
        case _ =>
      }
      ok && e.subqueries.forall(_.isValidIn(scope))
    def validSource(s: Source): Boolean =
      s match
        case Source.Empty | Source.Table(_, _) =>
          true
        case Source.Derived(q, _) =>
          q.isValid
        case Source.Shared(_, q, _) =>
          q.isValid
        case Source.Join(k, l, r, on) =>
          val cols = s.columns.toSet
          validSource(l) && validSource(r) &&
          on.forall { e =>
            var ok = true
            e.foreach {
              case c: E.Col if !cols(c) =>
                ok = false
              case _ =>
            }
            ok && e.subqueries.forall(_.isValidIn(cols))
          }
    val validBody =
      body match
        case Body.SetOp(_, _, l, r) =>
          from == Source.Empty && where.isEmpty && l.isValidIn(outer) && r.isValidIn(outer) &&
          l.outputs.map(_.t) == r.outputs.map(_.t)
        case Body.Select(items, _) =>
          items.nonEmpty && items.forall((_, e) => inScope(e))
        case Body.Aggregate(keys, aggs, having) =>
          keys.size + aggs.size > 0 && aggs.nonEmpty && keys.forall((_, e) => inScope(e)) &&
          aggs.forall(_._2.exprs.forall(inScope)) &&
          having.forall { h =>
            var ok = true
            h.foreach {
              case E.Col(_, name, _, _) if !outs.contains(name) =>
                ok = false
              case _ =>
            }
            ok
          }
    // LIMIT picks the same rows on both engines only under an order of every column
    val validLimit = limit.isEmpty || order.map(_.column).toSet == outs.toSet
    validSource(from) && where.forall(inScope) && validBody && validLimit &&
    order.forall(k => outs.contains(k.column))

  end isValidIn

end Query

object Query:
  /**
    * The NaN shapes that only [[QueryGenerator.NaNBuilder]] makes, as features of their own, so
    * that their floors don't move the others'
    */
  def nanShape(e: E): Option[String] =
    e match
      case E.In(_, vs, _) if vs.exists(KnownDifferences.inListAvoids) =>
        Some("NaN in list")
      case E.InQuery(c: E.Col, _, _) if holdsNaN(c) =>
        Some("in subquery of doubles")
      case E.Window(f @ ("min" | "max"), List(c: E.Col), _, _, _, _, _) if holdsNaN(c) =>
        Some(s"${f} window over doubles")
      case _ =>
        None

  /** As [[nanShape]], for an aggregate */
  def nanShape(a: Agg): Option[String] =
    (a.fn, a.arg) match
      case ("min" | "max", Some(c: E.Col)) if holdsNaN(c) =>
        Some(s"${a.fn} over doubles")
      case ("count", Some(c: E.Col)) if a.distinct && holdsNaN(c) =>
        Some("count distinct over doubles")
      case _ =>
        None

  /** The column of the edge tables with NaN: a derived column of another name may not hold it */
  def holdsNaN(c: E.Col): Boolean = c.name == "d" && c.t == T.Float64

  def ons(s: Source): List[E] =
    s match
      case Source.Join(_, l, r, on) =>
        ons(l) ++ ons(r) ++ on
      case _ =>
        Nil

  def useOf(e: E): Use =
    e match
      case E.Col(_, _, _, use) =>
        use
      case _ if isApproximate(e) =>
        Use.Approximate
      case _ =>
        Use.Any

  /** Results of these may differ in the last digits: the named exceptions to exact doubles */
  def isApproximate(e: E): Boolean =
    var found = false
    e.foreach {
      case E.Arith("/", _, _, _) =>
        found = true
      case E.Col(_, _, _, Use.Approximate) =>
        found = true
      case _ =>
    }
    found

end Query
