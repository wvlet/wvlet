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

import wvlet.uni.test.check.Shrink

/** Smaller candidates of a failing query. Some are invalid (see [[Query.isValid]]) */
object QueryShrink:
  private def drops[A](xs: List[A]): LazyList[List[A]] =
    LazyList.tabulate(xs.size)(i => xs.patch(i, Nil, 1))

  val query: Shrink[Query] = Shrink(q => sharedBodies(q) #::: queries(q))

  /** The query with the body of one CTE smaller, for all its readers */
  private def sharedBodies(q: Query): LazyList[Query] = LazyList
    .from(q.shared.distinctBy(_._1))
    .flatMap { (name, body) =>
      queries(body).map(smaller =>
        q.mapSources {
          case Source.Shared(`name`, _, a) =>
            Source.Shared(name, smaller, a)
          case s =>
            s
        }
      )
    }

  private def queries(q: Query): LazyList[Query] =
    // An output of the query is a column of no other: a query inside is a candidate by itself
    nested(q.from) #::: sources(q.from).map(s => q.copy(from = s)) #:::
      LazyList.from(q.where.map(_ => q.copy(where = None))) #:::
      LazyList.from(q.limit.map(_ => q.copy(limit = None))) #::: (
        if q.order.nonEmpty then
          LazyList(q.copy(order = Nil, limit = None))
        else
          LazyList.empty
      ) #::: bodies(q) #::: drops(q.order).map(o => q.copy(order = o)) #:::
      LazyList.from(q.where).flatMap(w => exprs(w)).map(w => q.copy(where = Some(w)))

  private def nested(s: Source): LazyList[Query] =
    s match
      case Source.Derived(q, _) =>
        LazyList(q)
      case Source.Shared(_, q, _) =>
        LazyList(q)
      case Source.Join(_, l, r, _) =>
        nested(l) #::: nested(r)
      case _ =>
        LazyList.empty

  private def sources(s: Source): LazyList[Source] =
    s match
      case Source.Empty | Source.Table(_, _) =>
        LazyList.empty
      case Source.Derived(q, a) =>
        queries(q).filter(_.outputs.nonEmpty).map(Source.Derived(_, a))
      case Source.Shared(_, q, a) =>
        // One reader with a copy of its own. The body shrinks for every reader at once, below
        LazyList(Source.Derived(q, a))
      case Source.Join(k, l, r, on) =>
        LazyList(l, r) #::: sources(l).map(Source.Join(k, _, r, on)) #:::
          sources(r).map(Source.Join(k, l, _, on)) #:::
          LazyList.from(on).flatMap(exprs).map(e => Source.Join(k, l, r, Some(e)))

  private def bodies(q: Query): LazyList[Query] =
    def withBody(b: Body): Query =
      // Dropped columns leave the sort keys
      val x    = q.copy(body = b)
      val outs = x.outputs.map(_.name).toSet
      x.copy(order = x.order.filter(k => outs(k.column)))
    q.body match
      case Body.SetOp(op, all, l, r) =>
        LazyList(l, r) #::: queries(l).map(x => withBody(Body.SetOp(op, all, x, r))) #:::
          queries(r).map(x => withBody(Body.SetOp(op, all, l, x)))
      case Body.Select(items, distinct) =>
        (
          if distinct then
            LazyList(withBody(Body.Select(items, false)))
          else
            LazyList.empty
        ) #::: drops(items).map(is => withBody(Body.Select(is, distinct))) #:::
          LazyList
            .tabulate(items.size) { i =>
              exprs(items(i)._2).map(e =>
                withBody(Body.Select(items.updated(i, (items(i)._1, e)), distinct))
              )
            }
            .flatten
      case Body.Aggregate(keys, aggs, having) =>
        LazyList.from(having.map(_ => withBody(Body.Aggregate(keys, aggs, None)))) #:::
          drops(keys).map(k => withBody(Body.Aggregate(k, aggs, having))) #:::
          LazyList
            .from(aggs.indices)
            .filter(i => aggs(i)._2.filter.nonEmpty)
            .map(i =>
              val (n, a) = aggs(i)
              withBody(Body.Aggregate(keys, aggs.updated(i, n -> a.copy(filter = None)), having))
            ) #::: drops(aggs).map(a => withBody(Body.Aggregate(keys, a, having))) #:::
          LazyList
            .from(having)
            .flatMap(exprs)
            .map(h => withBody(Body.Aggregate(keys, aggs, Some(h)))) #:::
          LazyList
            .tabulate(keys.size) { i =>
              exprs(keys(i)._2).map(e =>
                withBody(Body.Aggregate(keys.updated(i, (keys(i)._1, e)), aggs, having))
              )
            }
            .flatten
    end match

  end bodies

  /** Smaller expressions of the same type */
  private def exprs(e: E): LazyList[E] =
    def descendants(x: E): LazyList[E] = LazyList
      .from(x.children)
      .flatMap(c => c #:: descendants(c))
    descendants(e).filter(_.t == e.t) #::: locals(e) #:::
      LazyList
        .tabulate(e.children.size) { i =>
          exprs(e.children(i)).map(c => e.withChildren(e.children.updated(i, c)))
        }
        .flatten

  private def locals(e: E): LazyList[E] =
    e match
      case E.InQuery(x, q, n) =>
        queries(q).filter(_.outputs.map(_.t) == q.outputs.map(_.t)).map(E.InQuery(x, _, n))
      case E.Exists(q, n) =>
        queries(q).map(E.Exists(_, n))
      case E.Scalar(q, t) =>
        queries(q)
          .filter(x => x.isAtMostOneRow && x.outputs.map(_.t) == List(t))
          .map(E.Scalar(_, t))
      case E.Window(f, args, partition, order, Frame.Default, t, ignore) if partition.nonEmpty =>
        LazyList(E.Window(f, args, Nil, order, Frame.Default, t, ignore))
      case E.In(x, vs, n) if vs.size > 1 =>
        drops(vs).map(E.In(x, _, n))
      case _ =>
        LazyList.empty

end QueryShrink
