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
  * Shapes the generator avoids, because the engine and DuckDB are known to differ there. Each has a
  * fixed query in [[KnownDifferences.all]], which must still differ the same way: when it doesn't,
  * the entry and its rule go. Entries are added only with the maintainer's approval
  */
object KnownDifferences:
  /**
    * One known difference: the results of `query` (on the engine, as `language`) and of `oracle`
    * (on DuckDB), as text, or `error`. `item` names the work item that fixes it
    */
  case class Entry(
      name: String,
      item: String,
      language: Language,
      query: String,
      duckdb: String,
      engine: String,
      oracle: Option[String] = None
  ):
    def oracleSql: String = oracle.getOrElse(query)

  enum Language:
    case Sql,
      Flow

  import Language.*

  /**
    * The engine drops or rejects a HAVING without GROUP BY, and doesn't find a group key inside a
    * CASE of HAVING
    */
  def printsHavingAsFilter(keys: List[(String, E)], having: E): Boolean =
    var conditional = false
    having.foreach {
      case E.If(_, _, _) =>
        conditional = true
      case _ =>
    }
    keys.isEmpty || conditional

  /** True if PlainSql prints the query's HAVING as a filter above a derived table */
  def printsAsSelectStar(q: Query): Boolean =
    q.body match
      case Body.Aggregate(keys, _, Some(h)) =>
        printsHavingAsFilter(keys, h)
      case _ =>
        false

  /** SqlParser rejects GROUP BY `not x` */
  def parenthesizesGroupKey(e: E): Boolean =
    e match
      case E.Not(_) =>
        true
      case _ =>
        false

  /** SqlParser rejects `not not x` */
  def notOperandPrecedence(not: Int): Int = not + 1

  /** SqlParser types `timestamp '...'` as a TIMESTAMP WITH TIME ZONE */
  def timestampLiteral(v: String): String = s"cast('${v}' as timestamp)"

  /** The engine pads to a number of UTF-16 units: 😀 counts as two */
  def padAvoids(e: E): Boolean =
    var avoids = false
    e.foreach {
      case c: E.Col =>
        avoids ||=
          EdgeTables
            .columns
            .exists(x => x.name == c.name && x.values.flatten.exists(_.exists(_.isSurrogate)))
      case _ =>
    }
    avoids

  /** SqlParser drops IGNORE NULLS inside the parentheses, where DuckDB reads it */
  val IgnoreNulls: String = " ignore nulls"

  /** As [[inListAvoids]], for the values of a subquery */
  def inQueryAvoids(c: E.Col): Boolean = c.t == T.Float64 && c.name != "f"

  /** The engine counts each NaN as distinct */
  def countDistinctAvoids(c: E.Col): Boolean = c.t == T.Float64 && c.name != "f"

  /** The engine finds no NaN in a list */
  def inListAvoids(l: Lit): Boolean = l.text.contains("NaN")

  /** The engine's MIN and MAX take the first value of NaN and others */
  def minMaxAvoids(c: E.Col): Boolean = c.t == T.Float64 && c.name != "f"

  /** An expression that fails for some rows on both engines, or on none */
  def failingItems(cols: List[E.Col], pick: Seq[E] => E, chance: Int => Boolean): E =
    val l                 = cols.find(_.name == "l").get
    def lit(v: String): E = E.Const(Lit(Some(v), T.Int64))
    val sums              =
      for
        op <- Seq("+", "-", "*")
        v  <- Seq("0", "1", "-1", "2")
      yield E.Arith(op, l, lit(v), T.Int64): E
    val casts = Seq[E](
      E.Cast(l, T.Int32),
      E.Cast(cols.find(_.name == "i").get, T.Int64),
      E.Cast(l, T.Float64),
      E.Cast(cols.find(_.name == "s").get, T.Int32),
      E.Cast(cols.find(_.name == "k").get, T.Bool),
      E.Cast(cols.find(_.name == "t").get, T.Timestamp),
      E.Cast(cols.find(_.name == "u").get, T.Date),
      E.Cast(cols.find(_.name == "l").get, T.Str),
      E.Cast(cols.find(_.name == "t").get, T.Str),
      E.Cast(cols.find(_.name == "u").get, T.Str),
      E.Cast(cols.find(_.name == "b").get, T.Str),
      E.Cast(cols.find(_.name == "b").get, T.Int32),
      E.Cast(cols.find(_.name == "m").get, T.Int64),
      E.Cast(cols.find(_.name == "p").get, T.Int32),
      E.Cast(cols.find(_.name == "f").get, T.Int32)
    )
    if chance(40) then
      pick(sums)
    else
      pick(casts)

  end failingItems

  val all: List[Entry] = List(
    Entry(
      "HAVING false without GROUP BY",
      "2026-11-29-wvlet-correctness-having-without-group-by",
      Sql,
      """select count(*) as n from (values (1), (2)) as t(a) having 1 = 0""",
      duckdb = "integer: ",
      engine = "integer: (0)"
    ),
    Entry(
      "HAVING without GROUP BY over an aggregate",
      "2026-11-29-wvlet-correctness-having-without-group-by",
      Sql,
      """select max(a) as m from (values (1), (2)) as t(a) having max(a) > 1""",
      duckdb = "integer: (2)",
      engine = "error: Aggregate function max is not allowed here"
    ),
    Entry(
      "HAVING with a group key inside CASE",
      "2026-11-29-wvlet-correctness-having-group-key-in-case",
      Sql,
      """select t.a as g, count(*) as n from (values (1), (2)) as t(a) group by t.a having case when count(*) > 5 then 0 else t.a end > 1""",
      duckdb = "integer, integer: (2, 1)",
      engine = "error: Column not found: t.a"
    ),
    Entry(
      "a timestamp literal is a timestamp",
      "2026-11-29-wvlet-correctness-sql-timestamp-literal-type",
      Sql,
      """select timestamp '2024-02-29 12:00:00' as u""",
      duckdb = "timestamp: (2024-02-29 12:00:00)",
      engine = "timestamptz: (2024-02-29 12:00:00+00)"
    ),
    Entry(
      "NOT of NOT",
      "2026-11-29-wvlet-correctness-sql-parser-rejects-not-not",
      Sql,
      """select a from (values (true), (false)) as t(a) where not not a""",
      duckdb = "boolean: (boolean true)",
      engine = "error: [SYNTAX_ERROR] Unexpected token: <NOT> 'not'"
    ),
    Entry(
      "GROUP BY NOT",
      "2026-11-29-wvlet-correctness-sql-parser-rejects-not-not",
      Sql,
      """select not a as b, count(*) as n from (values (true), (false)) as t(a) group by not a""",
      duckdb = "boolean, integer: (boolean false, 1) (boolean true, 1)",
      engine = "error: [SYNTAX_ERROR] Unexpected token: <NOT> 'not'"
    ),
    Entry(
      "-0.0 equals 0.0",
      "2026-11-29-wvlet-correctness-negative-zero-equality",
      Sql,
      """select i, z = cast('0.0' as double) as b from (values (cast('-0.0' as double), 1), (cast('0.0' as double), 2)) as t(z, i)""",
      duckdb = "integer, boolean: (1, boolean true) (2, boolean true)",
      engine = "integer, boolean: (1, boolean false) (2, boolean true)"
    ),
    Entry(
      "-0.0 and 0.0 are one group",
      "2026-11-29-wvlet-correctness-negative-zero-equality",
      Sql,
      """select count(*) as n from (select z from (values (cast('-0.0' as double), 1), (cast('0.0' as double), 2)) as t(z, i) group by z) as g""",
      duckdb = "integer: (1)",
      engine = "integer: (2)"
    ),
    Entry(
      "-0.0 and 0.0 are one value to DISTINCT",
      "2026-11-29-wvlet-correctness-negative-zero-equality",
      Sql,
      """select count(*) as n from (select distinct z from (values (cast('-0.0' as double), 1), (cast('0.0' as double), 2)) as t(z, i)) as g""",
      duckdb = "integer: (1)",
      engine = "integer: (2)"
    ),
    Entry(
      "-0.0 and 0.0 join",
      "2026-11-29-wvlet-correctness-negative-zero-equality",
      Sql,
      """select count(*) as n from (values (cast('-0.0' as double), 1), (cast('0.0' as double), 2)) as t(z, i) join (select z as y from (values (cast('-0.0' as double), 1), (cast('0.0' as double), 2)) as s(z, i)) as u on t.z = u.y""",
      duckdb = "integer: (4)",
      engine = "integer: (2)"
    ),
    Entry(
      "-0.0 and 0.0 rank alike",
      "2026-11-29-wvlet-correctness-negative-zero-equality",
      Sql,
      """select i, rank() over (order by z) as r from (values (cast('-0.0' as double), 1), (cast('0.0' as double), 2)) as t(z, i)""",
      duckdb = "integer, integer: (1, 1) (2, 1)",
      engine = "integer, integer: (1, 1) (2, 2)"
    ),
    Entry(
      "MIN of NaN and others",
      "2026-11-29-wvlet-correctness-nan-min-max",
      Sql,
      """select min(d) as m from (values (cast('NaN' as double)), (cast('-Infinity' as double)), (cast('1' as double))) as t(d)""",
      duckdb = "double: (-Infinity)",
      engine = "double: (NaN)"
    ),
    Entry(
      "MAX of others and NaN",
      "2026-11-29-wvlet-correctness-nan-min-max",
      Sql,
      """select max(d) as m from (values (cast('1' as double)), (cast('NaN' as double))) as t(d)""",
      duckdb = "double: (NaN)",
      engine = "double: (1.0)"
    ),
    Entry(
      "NaN in a list",
      "2026-11-29-wvlet-correctness-nan-in-list",
      Sql,
      """select d in (cast('NaN' as double), 5) as b from (values (cast('NaN' as double)), (cast('-Infinity' as double)), (cast('1' as double))) as t(d) where d = cast('NaN' as double)""",
      duckdb = "boolean: (boolean true)",
      engine = "boolean: (boolean false)"
    ),
    Entry(
      "COUNT DISTINCT of NaN",
      "2026-11-29-wvlet-correctness-count-distinct-nan",
      Sql,
      """select count(distinct d) as n from (values (cast('NaN' as double)), (cast('NaN' as double))) as t(d)""",
      duckdb = "integer: (1)",
      engine = "integer: (2)"
    ),
    Entry(
      "division by zero",
      "2026-11-29-wvlet-correctness-division-by-zero",
      Sql,
      """select 1 / a as x from (values (0)) as t(a)""",
      duckdb = "double: (Infinity)",
      engine = "double: (NULL)"
    ),
    Entry(
      "modulo by zero",
      "2026-11-29-wvlet-correctness-division-by-zero",
      Sql,
      """select 1 % a as x from (values (0)) as t(a)""",
      duckdb = "error: Invalid Input Error: Division by zero in expression",
      engine = "integer: (NULL)"
    ),
    Entry(
      "double modulo by zero",
      "2026-11-29-wvlet-correctness-division-by-zero",
      Sql,
      """select cast('1' as double) % a as x from (values (cast('0' as double))) as t(a)""",
      duckdb = "double: (NaN)",
      engine = "double: (NULL)"
    ),
    Entry(
      "integer addition past 32 bits",
      "2026-11-29-wvlet-correctness-int32-overflow",
      Sql,
      """select a + 1 as x from (values (2147483647)) as t(a)""",
      duckdb = "error: Out of Range Error: Overflow in addition of INT32",
      engine = "integer: (2147483648)"
    ),
    Entry(
      "decimal past 38 digits",
      "2026-11-29-wvlet-correctness-decimal-past-38-digits",
      Sql,
      """select a + 1 as x from (values (cast('9999999999999999999999999999.9999999999' as decimal(38,10)))) as t(a)""",
      duckdb = "error: Out of Range Error: Overflow in addition of DECIMAL",
      engine = "decimal: (10000000000000000000000000000.9999999999)"
    ),
    Entry(
      "cast to a decimal that is too small",
      "2026-11-29-wvlet-correctness-cast-to-narrow-decimal",
      Sql,
      """select cast(a as decimal(10,2)) as x from (values (cast('9007199254740993' as bigint))) as t(a)""",
      duckdb = "error: Conversion Error: Could not cast value 9007199254740993 to D",
      engine = "decimal: (9007199254740993)"
    ),
    Entry(
      "SUM of bigint past 64 bits",
      "2026-11-29-wvlet-correctness-sum-bigint-past-64-bits",
      Sql,
      """select sum(a) as x from (values (cast('9223372036854775807' as bigint)), (cast('1' as bigint))) as t(a)""",
      duckdb = "hugeint: (9223372036854775808)",
      engine = "error: A number is out of the range of its type: long overflow"
    ),
    Entry(
      "SUM of dates",
      "2026-11-29-wvlet-correctness-sum-of-dates",
      Sql,
      """select sum(a) as x from (values (date '2024-02-29')) as t(a)""",
      duckdb = "error: Binder Error: No function matches the given name and argumen",
      engine = "double: (19782.0)"
    ),
    Entry(
      "AVG of timestamps",
      "2026-11-29-wvlet-correctness-avg-of-timestamps",
      Sql,
      """select avg(a) as x from (values (cast('2024-02-29 12:00:00' as timestamp))) as t(a)""",
      duckdb = "timestamp: (2024-02-29 12:00:00)",
      engine = "double: (1.709208E15)"
    ),
    Entry(
      "x.count counts NULLs",
      "2026-11-29-wvlet-correctness-flow-column-count",
      Flow,
      """from [[1], [null]] as t(a) agg a.count as n""",
      duckdb = "integer: (1)",
      engine = "integer: (2)",
      oracle = Some("""select count(a) as n from (values (1), (null)) as t(a)""")
    ),
    Entry(
      "negative zero as text",
      "2026-11-29-wvlet-correctness-negative-zero-as-text",
      Sql,
      """select cast(a as varchar) as x from (values (cast('-0.0' as double))) as t(a)""",
      duckdb = "string: (-0.0)",
      engine = "string: (0.0)"
    ),
    Entry(
      "decimal of two scales in CASE",
      "2026-11-29-wvlet-correctness-decimal-common-type",
      Sql,
      """select case when a = 1 then b else c end as x from (values (1, cast('0.0000000001' as decimal(38,10)), cast('1.00' as decimal(38,2)))) as t(a, b, c)""",
      duckdb = "decimal: (0)",
      engine = "decimal: (0.0000000001)"
    ),
    Entry(
      "a cast to an unknown type",
      "2026-11-29-wvlet-correctness-unknown-type-accepted",
      Sql,
      """select cast('1' as intege) as x""",
      duckdb = "error: Catalog Error: Type with name intege does not exist!",
      engine = "untyped: (1)"
    ),
    Entry(
      "a literal of an unknown type",
      "2026-11-29-wvlet-correctness-unknown-type-accepted",
      Sql,
      """select dat '1970-01-01' as x""",
      duckdb = "error: Catalog Error: Type with name dat does not exist!",
      engine = "untyped: (1970-01-01)"
    ),
    Entry(
      "NULLS without FIRST or LAST",
      "2026-11-29-wvlet-correctness-nulls-without-first-or-last",
      Sql,
      """select a from (values (1), (2)) as t(a) order by a nulls limit 1""",
      duckdb = "error: Parser Error: syntax error at or near \"limit\"",
      engine = "integer: (1)"
    ),
    Entry(
      "an IN list without a comma",
      "2026-11-29-wvlet-correctness-in-list-without-comma",
      Sql,
      """select a from (values (1), (2)) as t(a) where a in (1 2)""",
      duckdb = "error: Parser Error: syntax error at or near \"2\"",
      engine = "integer: (1) (2)"
    ),
    Entry(
      "a column beside an aggregate without GROUP BY",
      "2026-11-29-wvlet-correctness-column-beside-aggregate",
      Sql,
      """select a, count(*) as n from (values (1), (2)) as t(a)""",
      duckdb = "error: Binder Error: column \"a\" must appear in the GROUP BY clause ",
      engine = "integer, integer: (1, 2)"
    ),
    Entry(
      "a SELECT without items",
      "2026-11-29-wvlet-correctness-select-without-items",
      Sql,
      """select from (values (1), (2)) as t(a)""",
      duckdb = "error: Parser Error: SELECT clause without selection list",
      engine = ": () ()"
    ),
    Entry(
      "a SELECT as an argument without parentheses",
      "2026-11-29-wvlet-correctness-select-as-argument",
      Sql,
      """select coalesce(a, select 1) as x from (values (1), (2)) as t(a)""",
      duckdb = "error: Parser Error: syntax error at or near \"select\"",
      engine = "integer: (1) (2)"
    ),
    Entry(
      "a keyword as an alias",
      "2026-11-29-wvlet-correctness-keyword-as-alias",
      Sql,
      """select a from (values (1), (2)) as from """,
      duckdb = "error: Parser Error: syntax error at or near \"from\"",
      engine = "error: Column not found: a"
    ),
    Entry(
      "LEFT as a function",
      "2026-11-29-wvlet-correctness-left-and-right-functions",
      Sql,
      """select left('abc', 2) as x""",
      duckdb = "string: (ab)",
      engine = "error: [SYNTAX_ERROR] Unexpected token: <LEFT> 'left'"
    ),
    Entry(
      "RIGHT as a function",
      "2026-11-29-wvlet-correctness-left-and-right-functions",
      Sql,
      """select right('abc', 2) as x""",
      duckdb = "string: (bc)",
      engine = "error: [SYNTAX_ERROR] Unexpected token: <RIGHT> 'right'"
    ),
    Entry(
      "IS with a value",
      "2026-11-29-wvlet-correctness-is-with-a-value",
      Sql,
      """select a from (values (1), (2)) as t(a) where a is not a""",
      duckdb = "error: Parser Error: syntax error at or near \"a\"",
      engine = "integer: "
    ),
    Entry(
      "an IN list with an empty item",
      "2026-11-29-wvlet-correctness-in-list-without-comma",
      Sql,
      """select a from (values (1), (2)) as t(a) where a in (1, , 2)""",
      duckdb = "error: Parser Error: syntax error at or near \",\"",
      engine = "integer: (1) (2)"
    ),
    Entry(
      "a column of a grouped expression",
      "2026-11-29-wvlet-correctness-column-beside-aggregate",
      Sql,
      """select a + 1 as b, count(*) as n from (values (1), (2)) as t(a) group by a * 2""",
      duckdb = "error: Binder Error: column \"a\" must appear in the GROUP BY clause ",
      engine = "integer, integer: (2, 1) (3, 1)"
    ),
    Entry(
      "IGNORE NULLS inside a call",
      "2026-11-29-wvlet-correctness-ignore-nulls-inside-a-call",
      Sql,
      """select first_value(a ignore nulls) over (order by i) as x from (values (1, null), (2, 3)) as t(i, a)""",
      duckdb = "integer: (3) (NULL)",
      engine = "integer: (NULL) (NULL)"
    ),
    Entry(
      "lpad of a 4-byte character",
      "2026-11-29-wvlet-correctness-lpad-counts-utf16",
      Sql,
      """select lpad(a, 3, 'x') as x, rpad(a, 3, 'x') as y from (values ('😀')) as t(a)""",
      duckdb = "string, string: (xx😀, 😀xx)",
      engine = "string, string: (x😀, 😀x)"
    ),
    Entry(
      "an unknown column in EXISTS",
      "2026-11-29-wvlet-correctness-unknown-column-in-exists",
      Sql,
      """with s as (select 1 as c) select a from (values (1)) as t(a) where exists (select b from s where s.c = t.a)""",
      duckdb = "error: Binder Error: Referenced column \"b\" not found in FROM clause",
      engine = "integer: (1)"
    )
  )

end KnownDifferences
