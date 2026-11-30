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

/** Faults in the query Wvlet runs, which the comparison with the unchanged query must notice */
object SeededFaults:
  private def mapExprs(q: Query)(f: PartialFunction[E, E]): Query =
    val body =
      q.body match
        case s: Body.SetOp =>
          s
        case Body.Select(items, d) =>
          Body.Select(items.map((n, e) => n -> e.transform(f)), d)
        case Body.Aggregate(keys, aggs, having) =>
          Body.Aggregate(
            keys.map((n, e) => n -> e.transform(f)),
            aggs.map((n, a) => n -> a.mapExprs(_.transform(f))),
            having.map(_.transform(f))
          )
    q.copy(where = q.where.map(_.transform(f)), body = body)

  private def mapJoins(q: Query)(f: JoinType => JoinType): Query =
    def go(s: Source): Source =
      s match
        case Source.Join(k, l, r, on) =>
          Source.Join(f(k), go(l), go(r), on)
        case other =>
          other
    q.copy(from = go(q.from))

  def dropWhere(q: Query): Query   = q.copy(where = None)
  def leftToInner(q: Query): Query =
    mapJoins(q) {
      case JoinType.Left =>
        JoinType.Inner
      case k =>
        k
    }

  def fullToLeft(q: Query): Query =
    mapJoins(q) {
      case JoinType.Full =>
        JoinType.Left
      case k =>
        k
    }

  def dropDistinct(q: Query): Query =
    q.body match
      case Body.Select(items, true) =>
        q.copy(body = Body.Select(items, false))
      case _ =>
        q

  def dropHaving(q: Query): Query   = q.copy(body = q.body.withoutHaving)
  def nullsLast(q: Query): Query    = q.copy(order = q.order.map(_.copy(nullsFirst = false)))
  def ascending(q: Query): Query    = q.copy(order = q.order.map(_.copy(desc = false)))
  def smallerLimit(q: Query): Query = q.copy(limit = q.limit.map(n => math.max(0, n - 1)))

  def lessOrEqual(q: Query): Query =
    mapExprs(q) { case E.Cmp("<", l, r) =>
      E.Cmp("<=", l, r)
    }

  def notEqual(q: Query): Query =
    mapExprs(q) { case E.Cmp("=", l, r) =>
      E.Cmp("<>", l, r)
    }

  def notIn(q: Query): Query =
    mapExprs(q) { case E.In(e, vs, true) =>
      E.In(e, vs, false)
    }

  def nullConstant(q: Query): Query =
    mapExprs(q) { case E.Const(Lit(None, t)) =>
      E.Const(Lit(EdgeTables.valuesOf(t).head, t))
    }

  def countStar(q: Query): Query =
    q.body match
      case Body.Aggregate(keys, aggs, having) =>
        q.copy(body =
          Body.Aggregate(
            keys,
            aggs.map {
              case (n, a) if a.fn == "count" && !a.distinct =>
                n -> a.copy(arg = None)
              case other =>
                other
            },
            having
          )
        )
      case _ =>
        q

  def integersAsText(q: Query): Query =
    q.body match
      case Body.Select(items, d) if q.order.isEmpty =>
        q.copy(body =
          Body.Select(
            items.map {
              case (n, e) if e.t.isInteger =>
                n -> E.Cast(e, T.Str)
              case other =>
                other
            },
            d
          )
        )
      case _ =>
        q

  def dropAll(q: Query): Query =
    q.body match
      case Body.SetOp(op, true, l, r) =>
        q.copy(body = Body.SetOp(op, false, l, r))
      case _ =>
        q

  /** (a op b) op c as a op (b op c), the precedence mistake of set operations */
  def regroupSetOps(q: Query): Query =
    q.body match
      case Body.SetOp(op, all, Query(_, _, Body.SetOp(op2, all2, a, b), Nil, None, _), c) =>
        q.copy(body =
          Body.SetOp(op2, all2, a, Query(Source.Empty, None, Body.SetOp(op, all, b, c)))
        )
      case _ =>
        q

  def windowNulls(q: Query): Query =
    mapExprs(q) {
      case E.Window(f, args, p, o, frame, t, i) if o.nonEmpty =>
        E.Window(f, args, p, o.map(k => k.copy(nullsFirst = !k.nullsFirst)), frame, t, i)
    }

  def windowPartition(q: Query): Query =
    mapExprs(q) {
      case E.Window(f, args, p, o, frame, t, i) if p.nonEmpty =>
        E.Window(f, args, Nil, o, frame, t, i)
    }

  def windowFrame(q: Query): Query =
    mapExprs(q) { case E.Window(f, args, p, o, Frame.Rows(a, b), t, i) =>
      E.Window(f, args, p, o, Frame.Rows(a, b.map(_ + 1)), t, i)
    }

  def notExists(q: Query): Query =
    mapExprs(q) { case E.Exists(s, n) =>
      E.Exists(s, !n)
    }

  /** A subquery without the conjuncts that read a column of the outer query */
  private def uncorrelated(s: Query): Query =
    val own                      = s.from.columns.map(c => c.rel -> c.name).toSet
    def conjuncts(e: E): List[E] =
      e match
        case E.And(l, r) =>
          conjuncts(l) ++ conjuncts(r)
        case x =>
          List(x)
    def readsOuter(e: E): Boolean =
      var found = false
      e.foreach {
        case E.Col(rel, n, _, _) if !own((rel, n)) =>
          found = true
        case _ =>
      }
      found
    s.copy(where =
      s.where.flatMap(w => conjuncts(w).filterNot(readsOuter).reduceOption(E.And(_, _)))
    )

  def dropCorrelation(q: Query): Query =
    mapExprs(q) {
      case E.InQuery(e, s, n) =>
        E.InQuery(e, uncorrelated(s), n)
      case E.Exists(s, n) =>
        E.Exists(uncorrelated(s), n)
      case E.Scalar(s, t) =>
        E.Scalar(uncorrelated(s), t)
    }

  /** The second of a near-miss pair evaluated as the first, as when their identities collide */
  def sharedPair(q: Query): Query =
    q.body match
      case Body.Select(items, d) =>
        val calls = items.collect { case (_, c: E.Call) =>
          c
        }
        q.copy(body =
          Body.Select(
            items.map {
              case (n, E.Call(f, args, t)) =>
                n ->
                  calls
                    .find(c => c.fn == f && c.args.headOption == args.headOption)
                    .getOrElse(E.Call(f, args, t))
              case other =>
                other
            },
            d
          )
        )
      case _ =>
        q

  def distinctFrom(q: Query): Query =
    mapExprs(q) {
      case E.Distinct(l, r, true) =>
        E.Cmp("=", l, r)
      case E.Distinct(l, r, false) =>
        E.Cmp("<>", l, r)
    }

  def likeEscape(q: Query): Query =
    mapExprs(q) { case E.LikeEscape(e, p, _, n) =>
      E.Like(e, p, n)
    }

  def respectNulls(q: Query): Query =
    mapExprs(q) { case E.Window(f, args, p, o, frame, t, true) =>
      E.Window(f, args, p, o, frame, t)
    }

  private def mapAggs(q: Query)(f: List[Agg] => List[Agg]): Query =
    q.body match
      case Body.Aggregate(keys, aggs, having) =>
        q.copy(body = Body.Aggregate(keys, aggs.map(_._1).zip(f(aggs.map(_._2))), having))
      case _ =>
        q

  def dropAggFilter(q: Query): Query = mapAggs(q)(_.map(_.copy(filter = None)))

  /** An aggregate evaluated as an earlier one that differs only in its argument's parts */
  def sharedAggregate(q: Query): Query =
    mapAggs(q)(as =>
      as.map(a => as.find(b => b.fn == a.fn && b.t == a.t && b.filter == a.filter).getOrElse(a))
    )

  /** A FILTER evaluated as an earlier one */
  def sharedAggFilter(q: Query): Query =
    mapAggs(q)(as =>
      val first = as.find(_.filter.nonEmpty).flatMap(_.filter)
      as.map(a => a.copy(filter = a.filter.flatMap(_ => first)))
    )

  /** The second reader of a CTE reads the filter of the first: that of WHERE's first conjunct */
  def ctePushdown(q: Query): Query =
    (q.from, q.where) match
      case (Source.Join(_, Source.Shared(n, body, _), _, _), Some(E.And(first, _))) =>
        // Both readers get the rows that the first one's filter keeps
        val items =
          body.body match
            case Body.Select(items, _) =>
              items.toMap
            case _ =>
              Map.empty
        var valid  = body.where.isEmpty
        val pushed = first.transform {
          case E.Col(_, name, _, _) if items.contains(name) =>
            items(name)
        }
        pushed.foreach {
          case E.Col(rel, name, _, _)
              if !body.from.columns.exists(c => c.rel == rel && c.name == name) =>
            valid = false
          case _ =>
        }
        if valid then
          q.mapSources {
            case Source.Shared(`n`, _, alias) =>
              Source.Shared(n, body.copy(where = Some(pushed)), alias)
            case s =>
              s
          }
        else
          q
      case _ =>
        q

  /** The parts of an OR's branches that they don't share, dropped */
  def dropBranches(q: Query): Query =
    def conjuncts(e: E): List[E] =
      e match
        case E.And(l, r) =>
          conjuncts(l) ++ conjuncts(r)
        case x =>
          List(x)
    q.copy(where =
      q.where
        .map(
          _.transform { case or @ E.Or(l, r) =>
            conjuncts(l).intersect(conjuncts(r)).reduceOption(E.And(_, _)).getOrElse(or)
          }
        )
    )

  def dropListNulls(q: Query): Query =
    mapExprs(q) {
      case E.In(e, vs, n) if vs.exists(_.text.nonEmpty) =>
        E.In(e, vs.filter(_.text.nonEmpty), n)
    }

  /** A call with the unit or option of the first call of the function */
  def sharedOption(q: Query): Query =
    def at(f: String) =
      if f.startsWith("date_") then
        0
      else if f == "regexp_replace" then
        3
      else
        2
    val functions = Set("date_part", "date_trunc", "regexp_matches", "regexp_replace")
    val calls     = q
      .exprs
      .flatMap { e =>
        val found = List.newBuilder[E.Call]
        e.foreach {
          case c: E.Call if functions(c.fn) =>
            found += c
          case _ =>
        }
        found.result()
      }
    def args(f: String, as: List[E]) = as.patch(at(f), Nil, 1)
    mapExprs(q) {
      case E.Call(f, as, t) if functions(f) && as.size > at(f) =>
        calls
          .find(c => c.fn == f && c.args.size == as.size && args(f, c.args) == args(f, as))
          .getOrElse(E.Call(f, as, t))
    }

  /** The operators of one flow pipeline by SQL's precedence, where INTERSECT binds first */
  def pipedByPrecedence(q: Query): Query =
    q.body match
      case Body.SetOp(
            "intersect",
            all,
            Query(_, _, Body.SetOp(op @ ("union" | "except"), all2, a, b), Nil, None, _),
            c
          ) if q.piped =>
        q.copy(
          piped = false,
          body = Body.SetOp(
            op,
            all2,
            a,
            Query(Source.Empty, None, Body.SetOp("intersect", all, b, c))
          )
        )
      case _ =>
        q

end SeededFaults
