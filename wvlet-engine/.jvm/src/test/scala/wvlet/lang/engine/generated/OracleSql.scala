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
  * Prints a query as the DuckDB SQL whose rows are expected. Every operator is parenthesized, every
  * constant is cast from a string, and every default is written out, so that nothing depends on
  * precedence, literal types, or DuckDB's settings
  */
object OracleSql:
  def print(q: Query): String =
    val block =
      q.body match
        case Body.Select(items, distinct) =>
          val d =
            if distinct then
              "distinct "
            else
              ""
          s"select ${d}${items.map((n, e) => s"${expr(e)} as ${n}").mkString(", ")} ${tail(q)}"
        case Body.SetOp(op, all, l, r) =>
          s"(${print(l)}) ${op} ${
              if all then
                "all"
              else
                "distinct"
            } (${print(r)})"
        case Body.Aggregate(keys, aggs, having) =>
          val items =
            keys.map((n, e) => s"${expr(e)} as ${n}") ++ aggs.map((n, a) => s"${agg(a)} as ${n}")
          val groups =
            if keys.isEmpty then
              ""
            else
              s" group by ${keys.map((_, e) => expr(e)).mkString(", ")}"
          val grouped = s"select ${items.mkString(", ")} ${tail(q)}${groups}"
          having match
            case Some(h) =>
              s"select * from (${grouped}) as h where ${expr(h)}"
            case None =>
              grouped
    val sorted =
      if q.order.isEmpty then
        block
      else
        val keys = q
          .order
          .map { k =>
            val dir =
              if k.desc then
                "desc"
              else
                "asc"
            val nulls =
              if k.nullsFirst then
                "nulls first"
              else
                "nulls last"
            s"${k.column} ${dir} ${nulls}"
          }
        s"select * from (${block}) as o order by ${keys.mkString(", ")}"
    s"${sorted}${q.limit.map(n => s" limit ${n}").getOrElse("")}"

  end print

  private def tail(q: Query): String =
    s"from ${source(q.from)}${q.where.map(w => s" where ${expr(w)}").getOrElse("")}"

  private def source(s: Source): String =
    s match
      case Source.Empty =>
        ""
      case Source.Table(name, alias) =>
        s"${name} as ${alias}"
      case Source.Derived(q, alias) =>
        s"(${print(q)}) as ${alias}"
      case Source.Shared(_, q, alias) =>
        // A reader of a CTE reads the rows of its query
        s"(${print(q)}) as ${alias}"
      case Source.Join(k, l, r, on) =>
        s"(${source(l)} ${k.sql} ${source(r)}${on.map(e => s" on ${expr(e)}").getOrElse("")})"

  private def agg(a: Agg): String =
    val arg = a.arg.map(expr).getOrElse("*")
    val d   =
      if a.distinct then
        "distinct "
      else
        ""
    val where = a.filter.map(f => s" filter (where ${expr(f)})").getOrElse("")
    a.fn match
      case "sum" if a.t.isInteger =>
        // Widened by hand: an integer sum's value doesn't depend on the type DuckDB picks for it
        s"cast(sum(${d}cast(${arg} as hugeint))${where} as hugeint)"
      case "sum" if a.t.isDecimal =>
        s"cast(sum(${d}${arg})${where} as ${a.t.sql})"
      case fn =>
        s"${fn}(${d}${arg})${where}"

  def literal(l: Lit): String =
    l.text match
      case None =>
        s"cast(null as ${l.t.sql})"
      case Some(v) =>
        s"cast('${v.replace("'", "''")}' as ${l.t.sql})"

  def expr(e: E): String =
    e match
      case E.Const(l) =>
        literal(l)
      case E.Col("", n, _, _) =>
        n
      case E.Col(r, n, _, _) =>
        s"${r}.${n}"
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
        s"((${expr(x)} >= ${expr(lo)}) and (${expr(x)} <= ${expr(hi)}))"
      case E.In(x, vs, neg) =>
        // An OR of equalities, the definition of IN
        val any = vs.map(v => s"(${expr(x)} = ${literal(v)})").mkString("(", " or ", ")")
        if neg then
          s"(not ${any})"
        else
          any
      case E.Like(x, p, neg) =>
        s"(${expr(x)} ${
            if neg then
              "not "
            else
              ""
          }like '${p.replace("'", "''")}')"
      case E.LikeEscape(x, p, esc, neg) =>
        s"(${expr(x)} ${
            if neg then
              "not "
            else
              ""
          }like '${p.replace("'", "''")}' escape '${esc}')"
      case E.Distinct(l, r, same) =>
        s"(${expr(l)} is ${
            if same then
              "not "
            else
              ""
          }distinct from ${expr(r)})"
      case E.Arith(op, l, r, t) if t.isDecimal =>
        // DuckDB would pick a type, and round values of CASE or a set operation to it
        s"cast((${expr(l)} ${op} ${expr(r)}) as ${t.sql})"
      case E.Arith(op, l, r, _) =>
        s"(${expr(l)} ${op} ${expr(r)})"
      case E.If(c, a, b) =>
        s"(case when ${expr(c)} then ${expr(a)} else ${expr(b)} end)"
      case E.Call(f, args, _) =>
        s"${f}(${args.map(expr).mkString(", ")})"
      case E.InQuery(x, q, neg) =>
        val in = s"(${expr(x)} in (${print(q)}))"
        if neg then
          s"(not ${in})"
        else
          in
      case E.Exists(q, neg) =>
        val ex = s"(exists (${print(q)}))"
        if neg then
          s"(not ${ex})"
        else
          ex
      case E.Scalar(q, _) =>
        s"(${print(q)})"
      case E.Aggregated(a) =>
        agg(a)
      case E.Named(_, value) =>
        expr(value)
      case E.TryCast(x, to) =>
        s"try_cast(${expr(x)} as ${to.sql})"
      case E.Window(f, args, partition, order, frame, t, ignore) =>
        val p =
          if partition.isEmpty then
            ""
          else
            s"partition by ${partition.map(expr).mkString(", ")} "
        val o =
          if order.isEmpty then
            ""
          else
            s"order by ${order
                .map(k =>
                  s"${expr(k.e)} ${
                      if k.desc then
                        "desc"
                      else
                        "asc"
                    } nulls ${
                      if k.nullsFirst then
                        "first"
                      else
                        "last"
                    }"
                )
                .mkString(", ")} "
        val fr =
          (frame, order) match
            case (Frame.Rows(a, b), _) =>
              s"rows between ${bound(a, "preceding")} and ${bound(b, "following")}"
            case (Frame.Default, Nil) =>
              "range between unbounded preceding and unbounded following"
            case (Frame.Default, _) =>
              "range between unbounded preceding and current row"
        val ranks = Set("rank", "dense_rank", "row_number", "lag", "lead")
        val over  =
          s"over (${p}${o}${
              if ranks(f) then
                ""
              else
                fr
            })"
        val call =
          s"${f}(${
              if args.isEmpty && f == "count" then
                "*"
              else
                args.map(expr).mkString(", ")
            }${
              if ignore then
                " ignore nulls"
              else
                ""
            }) ${over}"
        if f == "sum" && (t.isInteger || t.isDecimal) then
          s"cast(${call} as ${
              if t.isInteger then
                "hugeint"
              else
                t.sql
            })"
        else
          call
      case E.Cast(x, to) =>
        s"cast(${expr(x)} as ${to.sql})"

  private def bound(n: Option[Int], unbounded: String): String =
    n match
      case None =>
        s"unbounded ${unbounded}"
      case Some(0) =>
        "current row"
      case Some(k) if k < 0 =>
        s"${-k} preceding"
      case Some(k) =>
        s"${k} following"

end OracleSql
