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

/** Prints a query as Wvlet flow, or None when the language has no form for it */
class WvletFlow(table: (String, String) => Option[String]):
  def print(q: Query): Option[String] =
    for
      from <- source(q.from)
      rest <- operators(q)
    yield s"from ${from} ${rest}"

  private def operators(q: Query): Option[String] =
    val lines = List.newBuilder[Option[String]]
    q.where.foreach(w => lines += Some(s"where ${expr(w)}"))
    q.body match
      case Body.Select(items, distinct) =>
        val d =
          if distinct then
            "distinct "
          else
            ""
        lines += Some(s"select ${d}${items.map((n, e) => s"${expr(e)} as ${n}").mkString(", ")}")
      case Body.Aggregate(keys, aggs, having) =>
        if keys.nonEmpty then
          // `name = expression` names a grouping key
          lines += Some(s"group by ${keys.map((n, e) => s"${n} = ${expr(e)}").mkString(", ")}")
        lines += Some(s"agg ${aggs.map((n, a) => s"${agg(a)} as ${n}").mkString(", ")}")
        having.foreach(h => lines += Some(s"where ${expr(h)}"))
    if q.order.nonEmpty then
      val keys = q
        .order
        .map { k =>
          s"${k.column} ${
              if k.desc then
                "desc"
              else
                "asc"
            } ${
              if k.nullsFirst then
                "nulls first"
              else
                "nulls last"
            }"
        }
      lines += Some(s"order by ${keys.mkString(", ")}")
    q.limit.foreach(n => lines += Some(s"limit ${n}"))
    val all = lines.result()
    Option.when(all.forall(_.nonEmpty))(all.flatten.mkString("\n"))

  end operators

  private def source(s: Source): Option[String] =
    s match
      case Source.Table(name, alias) =>
        table(name, alias)
      case Source.Derived(q, alias) =>
        print(q).map(x => s"{ ${x} } as ${alias}")
      case Source.Join(_, _, _: Source.Join, _) =>
        None
      case Source.Join(k, l, r, on) =>
        for
          a <- source(l)
          b <- source(r)
        yield s"${a}\n${k.sql} ${b}${on.map(e => s" on ${expr(e)}").getOrElse("")}"

  private def agg(a: Agg): String =
    (a.fn, a.arg) match
      case ("count", None) =>
        "_.count"
      case ("count", Some(e)) if a.distinct =>
        s"${dotted(e)}.count_distinct"
      // `x.count` is count(*) in the stdlib, whatever x is
      case ("count", Some(e)) =>
        s"count(${expr(e)})"
      case (fn, Some(e)) if !a.distinct =>
        s"${dotted(e)}.${fn}"
      case (fn, e) =>
        s"${fn}(distinct ${e.map(expr).getOrElse("*")})"

  private def dotted(e: E): String =
    e match
      case E.Col(_, _, _, _) =>
        expr(e)
      case _ =>
        s"(${expr(e)})"

  def literal(l: Lit): String =
    l match
      case Lit(None, t) =>
        s"null::${t.flow}"
      case Lit(Some(v), T.Int64) if v == Long.MinValue.toString =>
        // As a bare literal, this is the negation of a number that isn't a bigint
        s"'${v}'::long"
      case Lit(
            Some(v),
            T.Bool | T.Int32 | T.Int64 | T.Dec9 | T.Dec18 | T.Dec38 | T.SumDec9 | T.SumDec18
          ) =>
        if v.startsWith("-") then
          s"(${v})"
        else
          v
      case Lit(Some(v), T.Str) =>
        quote(v)
      case Lit(Some(v), t) =>
        s"'${v}'::${t.flow}"

  /** A typed cell of an inline table */
  def cell(l: Lit): String =
    l match
      case Lit(None, _) =>
        literal(l)
      case Lit(Some(v), t) =>
        s"${quote(v)}::${t.flow}"

  private def quote(s: String): String =
    if s.contains("'") then
      s"\"${s}\""
    else
      s"'${s}'"

  private def expr(e: E): String =
    e match
      case E.Const(l) =>
        literal(l)
      case E.Col("", n, _, _) =>
        n
      case E.Col(r, n, _, _) =>
        s"${r}.${n}"
      case E.Cmp("<>", l, r) =>
        s"(${expr(l)} != ${expr(r)})"
      case E.Cmp(op, l, r) =>
        s"(${expr(l)} ${op} ${expr(r)})"
      case E.And(l, r) =>
        s"(${expr(l)} and ${expr(r)})"
      case E.Or(l, r) =>
        s"(${expr(l)} or ${expr(r)})"
      case E.Not(x) =>
        s"(not ${expr(x)})"
      case E.IsNull(x, neg) =>
        s"(${expr(x)} is ${
            if neg then
              "not "
            else
              ""
          }null)"
      case E.Between(x, lo, hi) =>
        s"(${expr(x)} between ${expr(lo)} and ${expr(hi)})"
      case E.In(x, vs, neg) =>
        s"(${expr(x)} ${
            if neg then
              "not "
            else
              ""
          }in (${vs.map(literal).mkString(", ")}))"
      case E.Like(x, p, neg) =>
        s"(${expr(x)} ${
            if neg then
              "not "
            else
              ""
          }like ${quote(p)})"
      case E.Arith(op, l, r, _) =>
        s"(${expr(l)} ${op} ${expr(r)})"
      case E.If(c, a, b) =>
        s"(if ${expr(c)} then ${expr(a)} else ${expr(b)})"
      case E.Call(f, args, _) =>
        s"${f}(${args.map(expr).mkString(", ")})"
      case E.Cast(x, to) =>
        s"((${expr(x)})::${to.flow})"

end WvletFlow
