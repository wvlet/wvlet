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
            aggs.map((n, a) => n -> a.copy(arg = a.arg.map(_.transform(f)))),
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

end SeededFaults
