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
  protected object NoForm extends RuntimeException("Flow has no form for this", null, false, false)

  def print(q: Query): Option[String] =
    try
      val ctes = q.shared.distinctBy(_._1).map((n, c) => s"with ${n} as { ${subquery(c)} }\n")
      printQuery(q).map(x => s"${ctes.mkString}${x}")
    catch
      case NoForm =>
        None

  private def printQuery(q: Query): Option[String] =
    q.body match
      case Body.SetOp(op, all, l, r) =>
        for
          a <- printQuery(l)
          b <- printQuery(r)
        yield
          // Braces keep the operand's order and limit inside
          val left =
            if q.piped then
              // Operators apply to everything above them
              a
            else
              s"from { ${a} } as ${alias(l)}"
          val right = s"{ ${b} }"
          val set   =
            op match
              case "union" =>
                s"concat ${right}${
                    if all then
                      ""
                    else
                      "\ndedup"
                  }"
              case o =>
                s"${o}${
                    if all then
                      " all"
                    else
                      ""
                  } from ${right}"
          (s"${left}\n${set}" +: sorted(q)).mkString("\n")
      case _ =>
        printBlock(q)

  private var aliases                 = 0
  private def alias(q: Query): String =
    aliases += 1
    s"u${aliases}"

  private def subquery(q: Query): String = printQuery(q).getOrElse(throw NoForm)

  private def printBlock(q: Query): Option[String] =
    for
      from <- source(q.from)
      rest <- operators(q)
    yield s"from ${from} ${rest}"

  private def operators(q: Query): Option[String] =
    val lines = List.newBuilder[Option[String]]
    q.where.foreach(w => lines += Some(s"where ${expr(w)}"))
    q.body match
      case Body.SetOp(_, _, _, _) =>
        throw NoForm
      case Body.Select(items, distinct) =>
        val d =
          if distinct then
            "distinct "
          else
            ""
        lines += Some(s"select ${d}${items.map((n, e) => s"${item(q, e)} as ${n}").mkString(", ")}")
      case Body.Aggregate(keys, aggs, having) =>
        if keys.nonEmpty then
          // `name = expression` names a grouping key
          lines += Some(s"group by ${keys.map((n, e) => s"${n} = ${expr(e)}").mkString(", ")}")
        lines += Some(s"agg ${aggs.map((n, a) => s"${agg(a)} as ${n}").mkString(", ")}")
        having.foreach(h => lines += Some(s"where ${expr(h)}"))
    lines ++= sorted(q).map(Some(_))
    val all = lines.result()
    Option.when(all.forall(_.nonEmpty))(all.flatten.mkString("\n"))

  end operators

  /** A select item: over one table, a NULL test of a column by its bare name, as people write it */
  private def item(q: Query, e: E): String =
    (q.from, e) match
      case (Source.Table(_, alias), E.IsNull(E.Col(rel, n, _, _), neg)) if rel == alias =>
        s"${n} is ${
            if neg then
              "not "
            else
              ""
          }null"
      case _ =>
        expr(e)

  protected def sorted(q: Query): List[String] =
    val lines = List.newBuilder[String]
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
      lines += (s"order by ${keys.mkString(", ")}")
    q.limit.foreach(n => lines += (s"limit ${n}"))
    lines.result()

  private def source(s: Source): Option[String] =
    s match
      case Source.Empty =>
        None
      case Source.Table(name, alias) =>
        table(name, alias)
      case Source.Derived(q, alias) =>
        printQuery(q).map(x => s"{ ${x} } as ${alias}")
      case Source.Shared(name, _, alias) =>
        Some(s"${name} as ${alias}")
      case Source.Join(_, _, _: Source.Join, _) =>
        None
      case Source.Join(k, l, r, on) =>
        for
          a <- source(l)
          b <- source(r)
        yield s"${a}\n${k.sql} ${b}${on.map(e => s" on ${expr(e)}").getOrElse("")}"

  /** An expression written by its form. Only [[FlowPrinter]] prints the definitions it needs */
  protected def named(form: Form, value: E): String = throw NoForm

  protected def agg(a: Agg): String =
    if a.filter.nonEmpty then
      throw NoForm
    (a.fn, a.arg) match
      case ("count", None) =>
        "_.count"
      case ("count", Some(e)) if a.distinct =>
        s"${dotted(e)}.count_distinct"
      case ("count", Some(e)) =>
        s"${dotted(e)}.count"
      case (fn, Some(e)) if !a.distinct =>
        s"${dotted(e)}.${fn}"
      case (fn, e) =>
        s"${fn}(distinct ${e.map(expr).getOrElse("*")})"

  protected def dotted(e: E): String =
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

  protected def expr(e: E): String =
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
      case E.InQuery(x, q, neg) =>
        s"(${expr(x)} ${
            if neg then
              "not "
            else
              ""
          }in (${subquery(q)}))"
      case E.Exists(q, neg) =>
        if neg then
          s"(not exists { ${subquery(q)} })"
        else
          s"(exists { ${subquery(q)} })"
      case E.Scalar(q, _) =>
        q.body match
          // The engine has no correlated `agg` (the listed gap of conditions), but aggregates in a
          // correlated `select`
          case Body.Aggregate(Nil, List((n, a)), None)
              if q.isCorrelatedByEquality && q.isUnsorted =>
            val from = source(q.from).getOrElse(throw NoForm)
            s"(from ${from} where ${expr(q.where.get)}\nselect ${agg(a)} as ${n})"
          case _ =>
            s"(${subquery(q)})"
      case E.Aggregated(a) =>
        agg(a)
      case E.Named(form, value) =>
        named(form, value)
      case E.TryCast(_, _) =>
        throw NoForm
      case E.LikeEscape(x, p, esc, neg) =>
        s"(${expr(x)} ${
            if neg then
              "not "
            else
              ""
          }like ${quote(p)} escape ${quote(esc)})"
      case E.Distinct(_, _, _) =>
        throw NoForm
      case E.Window(_, _, _, _, _, _, true) =>
        throw NoForm
      case E.Window(f, args, partition, order, frame, _, _) =>
        val p =
          Option.when(partition.nonEmpty)(s"partition by ${partition.map(expr).mkString(", ")}")
        val o =
          Option.when(order.nonEmpty)(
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
                .mkString(", ")}"
          )
        val fr =
          frame match
            case Frame.Rows(a, b) =>
              Some(s"rows[${a.map(_.toString).getOrElse("")}, ${b.map(_.toString).getOrElse("")}]")
            case Frame.Default =>
              None
        val a =
          if args.isEmpty && f == "count" then
            "*"
          else
            args.map(expr).mkString(", ")
        s"(${f}(${a}) over (${List(p, o, fr).flatten.mkString(" ")}))"
      case E.Cast(x, to) =>
        s"((${expr(x)})::${to.flow})"

end WvletFlow
