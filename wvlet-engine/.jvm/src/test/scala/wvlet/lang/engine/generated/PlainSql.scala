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
  * Prints a query as SQL a person would write, for SqlParser: parentheses only where precedence
  * needs them, bare literals where the type allows, HAVING, and defaults left out where they are
  * the SQL default of both engines (NULLS LAST)
  */
class PlainSql(table: (String, String) => String):
  // or < and < not < comparison < additive < multiplicative < unary < primary
  private val OrP, AndP, NotP, CmpP, AddP, MulP, UnaryP, PrimaryP = PlainSql.next()

  def print(q: Query): String =
    q.shared.distinctBy(_._1) match
      case Nil =>
        query(q)
      case ctes =>
        s"with ${ctes.map((n, c) => s"${n} as (${query(c)})").mkString(", ")} ${query(q)}"

  private def query(q: Query): String =
    q.body match
      case Body.SetOp(op, all, l, r) =>
        val strength = PlainSql.strength(op)
        // Set operations are left-associative, and INTERSECT binds tighter
        def operand(x: Query, min: Int): String =
          x.body match
            case Body.SetOp(o, _, _, _)
                if x.order.isEmpty && x.limit.isEmpty && PlainSql.strength(o) >= min =>
              query(x)
            case Body.SetOp(_, _, _, _) =>
              s"(${query(x)})"
            case _
                if x.order.nonEmpty || x.limit.nonEmpty || KnownDifferences.printsAsSelectStar(x) =>
              s"(${query(x)})"
            case _ =>
              query(x)
        val parts = List(
          operand(l, strength),
          s"${op}${
              if all then
                " all"
              else
                ""
            }",
          operand(r, strength + 1)
        )
        (parts ++ sorted(q)).mkString(" ")
      case _ =>
        printBlock(q)

  private def printBlock(q: Query): String =
    val from =
      q.from match
        case s =>
          source(s)
    val lines = List.newBuilder[String]
    q.body match
      case Body.SetOp(_, _, _, _)       =>
      case Body.Select(items, distinct) =>
        val d =
          if distinct then
            "distinct "
          else
            ""
        lines += s"select ${d}${items.map((n, e) => s"${expr(e)} as ${n}").mkString(", ")}"
      case Body.Aggregate(keys, aggs, _) =>
        val items =
          keys.map((n, e) => s"${expr(e)} as ${n}") ++ aggs.map((n, a) => s"${agg(a)} as ${n}")
        lines += s"select ${items.mkString(", ")}"
    lines += s"from ${from}"
    q.where.foreach(w => lines += s"where ${expr(w)}")
    q.body match
      case Body.Aggregate(keys, aggs, having) =>
        if keys.nonEmpty then
          lines +=
            s"group by ${keys
                .map((_, e) =>
                  if KnownDifferences.parenthesizesGroupKey(e) then
                    s"(${expr(e)})"
                  else
                    expr(e)
                )
                .mkString(", ")}"
        having
          .filterNot(h => KnownDifferences.printsHavingAsFilter(keys, h))
          .foreach { h =>
            // HAVING repeats the expressions behind the output names
            val ks = keys.toMap
            val as = aggs.toMap
            lines +=
              s"having ${printer(n =>
                  ks.get(n).map(go(_)).orElse(as.get(n).map(a => (agg(a), PrimaryP)))
                )(h)}"
          }
      case _ =>
    q.body match
      case Body.Aggregate(keys, _, Some(h)) if KnownDifferences.printsHavingAsFilter(keys, h) =>
        val grouped = query(q.copy(body = q.body.withoutHaving, order = Nil, limit = None))
        (s"select * from (${grouped}) as h where ${expr(h)}" +: sorted(q)).mkString(" ")
      case _ =>
        (lines.result() ++ sorted(q)).mkString(" ")

  end printBlock

  private def sorted(q: Query): List[String] =
    val lines = List.newBuilder[String]
    if q.order.nonEmpty then
      val keys = q
        .order
        .map { k =>
          s"${k.column}${
              if k.desc then
                " desc"
              else
                ""
            }${
              if k.nullsFirst then
                " nulls first"
              else
                " nulls last"
            }"
        }
      lines += s"order by ${keys.mkString(", ")}"
    q.limit.foreach(n => lines += s"limit ${n}")
    lines.result()

  private def source(s: Source): String =
    s match
      case Source.Empty =>
        ""
      case Source.Table(name, alias) =>
        table(name, alias)
      case Source.Derived(q, alias) =>
        s"(${query(q)}) as ${alias}"
      case Source.Shared(name, _, alias) =>
        s"${name} as ${alias}"
      case Source.Join(k, l, r, on) =>
        // Joins nest to the left, which needs no parentheses
        val right =
          r match
            case _: Source.Join =>
              s"(${source(r)})"
            case _ =>
              source(r)
        s"${source(l)} ${k.sql} ${right}${on.map(e => s" on ${expr(e)}").getOrElse("")}"

  private def agg(a: Agg): String =
    s"${a.fn}(${
        if a.distinct then
          "distinct "
        else
          ""
      }${a.arg.map(expr).getOrElse("*")})${a
        .filter
        .map(f => s" filter (where ${expr(f)})")
        .getOrElse("")}"

  def literal(l: Lit): String = lit(l)._1

  private def lit(l: Lit): (String, Int) =
    l match
      case Lit(None, t) =>
        (s"cast(null as ${t.sql})", PrimaryP)
      case Lit(Some(v), T.Int64) if v == Long.MinValue.toString =>
        // As a bare literal, this is the negation of a number that isn't a bigint
        (s"cast('${v}' as bigint)", PrimaryP)
      case Lit(
            Some(v),
            T.Bool | T.Int32 | T.Int64 | T.Dec9 | T.Dec18 | T.Dec38 | T.SumDec9 | T.SumDec18
          ) =>
        (
          v,
          if v.startsWith("-") then
            UnaryP
          else
            PrimaryP
        )
      case Lit(Some(v), T.Str) =>
        (PlainSql.quote(v), PrimaryP)
      case Lit(Some(v), T.Date) =>
        (s"date '${v}'", PrimaryP)
      case Lit(Some(v), T.Timestamp) =>
        (KnownDifferences.timestampLiteral(v), PrimaryP)
      case Lit(Some(v), t) =>
        (s"cast('${v}' as ${t.sql})", PrimaryP)

  private def expr(e: E): String = go(e)._1

  private def go(e: E): (String, Int) = goWith(_ => None)(e)

  private def printer(named: String => Option[(String, Int)])(e: E): String = goWith(named)(e)._1

  private def goWith(named: String => Option[(String, Int)])(e: E): (String, Int) =
    // Print at a precedence of at least p
    def at(x: E, p: Int): String =
      val (s, sp) = goWith(named)(x)
      if sp < p then
        s"(${s})"
      else
        s
    e match
      case E.Const(l) =>
        lit(l)
      case E.Col("", n, _, _) =>
        named(n).getOrElse((n, PrimaryP))
      case E.Col(r, n, _, _) =>
        (s"${r}.${n}", PrimaryP)
      case E.Cmp(op, l, r) =>
        (s"${at(l, AddP)} ${op} ${at(r, AddP)}", CmpP)
      case E.And(l, r) =>
        (s"${at(l, AndP)} and ${at(r, AndP + 1)}", AndP)
      case E.Or(l, r) =>
        (s"${at(l, OrP)} or ${at(r, OrP + 1)}", OrP)
      case E.Not(x) =>
        (s"not ${at(x, KnownDifferences.notOperandPrecedence(NotP))}", NotP)
      case E.IsNull(x, neg) =>
        (
          s"${at(x, AddP)} is ${
              if neg then
                "not "
              else
                ""
            }null",
          CmpP
        )
      case E.Between(x, lo, hi) =>
        (s"${at(x, AddP)} between ${at(lo, AddP)} and ${at(hi, AddP)}", CmpP)
      case E.In(x, vs, neg) =>
        (
          s"${at(x, AddP)} ${
              if neg then
                "not "
              else
                ""
            }in (${vs.map(literal).mkString(", ")})",
          CmpP
        )
      case E.Like(x, p, neg) =>
        (
          s"${at(x, AddP)} ${
              if neg then
                "not "
              else
                ""
            }like ${PlainSql.quote(p)}",
          CmpP
        )
      case E.LikeEscape(x, p, esc, neg) =>
        (
          s"${at(x, AddP)} ${
              if neg then
                "not "
              else
                ""
            }like ${PlainSql.quote(p)} escape ${PlainSql.quote(esc)}",
          CmpP
        )
      case E.Distinct(l, r, same) =>
        (
          s"${at(l, AddP)} is ${
              if same then
                "not "
              else
                ""
            }distinct from ${at(r, AddP)}",
          CmpP
        )
      case E.Arith(op @ ("+" | "-"), l, r, _) =>
        (s"${at(l, AddP)} ${op} ${at(r, AddP + 1)}", AddP)
      case E.Arith(op, l, r, _) =>
        (s"${at(l, MulP)} ${op} ${at(r, MulP + 1)}", MulP)
      case E.If(c, a, b) =>
        (s"case when ${at(c, OrP)} then ${at(a, OrP)} else ${at(b, OrP)} end", PrimaryP)
      case E.Call(f, args, _) =>
        (s"${f}(${args.map(a => at(a, OrP)).mkString(", ")})", PrimaryP)
      case E.InQuery(x, q, neg) =>
        (
          s"${at(x, AddP)} ${
              if neg then
                "not "
              else
                ""
            }in (${query(q)})",
          CmpP
        )
      case E.Exists(q, neg) =>
        if neg then
          (s"not exists (${query(q)})", NotP)
        else
          (s"exists (${query(q)})", PrimaryP)
      case E.Scalar(q, _) =>
        (s"(${query(q)})", PrimaryP)
      case E.Aggregated(a) =>
        (agg(a), PrimaryP)
      case E.TryCast(x, to) =>
        (s"try_cast(${at(x, OrP)} as ${to.sql})", PrimaryP)
      case E.Window(f, args, partition, order, frame, _, ignore) =>
        val p =
          Option.when(partition.nonEmpty)(
            s"partition by ${partition.map(at(_, OrP)).mkString(", ")}"
          )
        val o =
          Option.when(order.nonEmpty)(
            s"order by ${order
                .map(k =>
                  s"${at(k.e, OrP)}${
                      if k.desc then
                        " desc"
                      else
                        ""
                    } nulls ${
                      if k.nullsFirst then
                        "first"
                      else
                        "last"
                    }"
                )
                .mkString(", ")}"
          )
        def bound(n: Option[Int], unbounded: String) =
          n match
            case None =>
              s"unbounded ${unbounded}"
            case Some(0) =>
              "current row"
            case Some(k) =>
              s"${k.abs} ${
                  if k < 0 then
                    "preceding"
                  else
                    "following"
                }"
        val fr =
          frame match
            case Frame.Rows(a, b) =>
              Some(s"rows between ${bound(a, "preceding")} and ${bound(b, "following")}")
            case Frame.Default =>
              None
        val a =
          if args.isEmpty && f == "count" then
            "*"
          else
            args.map(at(_, OrP)).mkString(", ")
        val nulls =
          if ignore then
            KnownDifferences.IgnoreNulls
          else
            ""
        (s"${f}(${a})${nulls} over (${List(p, o, fr).flatten.mkString(" ")})", PrimaryP)
      case E.Cast(x, to) =>
        (s"cast(${at(x, OrP)} as ${to.sql})", PrimaryP)
    end match

  end goWith

end PlainSql

object PlainSql:
  private def strength(op: String): Int =
    if op == "intersect" then
      2
    else
      1

  private var last        = 0
  private def next(): Int =
    last += 1
    last

  private def quote(s: String): String = s"'${s.replace("'", "''")}'"
