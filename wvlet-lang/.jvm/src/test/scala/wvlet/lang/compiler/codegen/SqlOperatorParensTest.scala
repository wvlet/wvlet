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
package wvlet.lang.compiler.codegen

import wvlet.lang.compiler.*
import wvlet.uni.test.UniTest

import java.sql.DriverManager
import scala.util.Using

/**
  * An expression substituted into another one keeps its own operands. The expected SQL is written
  * by hand and runs on DuckDB
  */
class SqlOperatorParensTest extends UniTest:
  // The driver isn't registered by itself in sbt's JVM, where these tests run
  Class.forName("org.duckdb.DuckDBDriver")
  private val duckdb = DriverManager.getConnection("jdbc:duckdb:")

  override def afterAll: Unit = duckdb.close()

  private def rows(sql: String): List[String] =
    Using.resource(duckdb.createStatement()) { st =>
      Using.resource(st.executeQuery(sql)) { rs =>
        Iterator.continually(rs.next()).takeWhile(identity).map(_ => rs.getString(1)).toList
      }
    }

  private def generate(name: String, text: String, dbType: DBType = DBType.DuckDB): String =
    val unit   = CompilationUnit(SourceFile.fromString(name, text))
    val result = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("target"), dbType = dbType)
    ).compileSingleUnit(unit)
    result.reportAllErrors
    GenSQL
      .generateSQL(unit)(using result.context)
      .linesIterator
      .filterNot(_.startsWith("--"))
      .mkString(" ")
      .replaceAll("\\s+", " ")

  private val defs =
    """def t_add(x: long, y: long): long = x + y
      |def t_mul(x: long, y: long): long = x * y
      |def t_sub(x: long, y: long): long = x - y
      |def t_neg(x: long): long = -x
      |def t_eq(x: any, y: any): boolean = x = y
      |def t_not(x: boolean): boolean = not x
      |def t_and(x: boolean, y: boolean): boolean = x and y
      |def t_or(x: boolean, y: boolean): boolean = x or y
      |def t_btw(x: long, l: long, r: long): boolean = x between l and r
      |def t_isnull(x: any): boolean = x is null
      |def t_in(x: long): boolean = x in (1, 3)
      |def s_add(x: long, y: long): long = sql"${x} + ${y}"
      |def s_mul(x: long, y: long): long = sql"${x} * ${y}"
      |def s_sub(x: long, y: long): long = sql"${x} - ${y}"
      |def s_eq(x: any, y: any): boolean = sql"${x} = ${y}"
      |def s_or(x: boolean, y: boolean): boolean = sql"${x} or ${y}"
      |def s_not(x: boolean): boolean = sql"not ${x}"
      |def s_max(x: long): long = sql"greatest(${x}, 0)"
      |def s_neg(x: long): long = sql"-${x}"
      |def s_id(x: long): long = sql"${x}"
      |def s_df(x: any, y: any): boolean = sql"${x} is distinct from ${y}"
      |def s_m(x: long): boolean = sql"${x}=-1"
      |def s_case(x: boolean): long = sql"case when ${x} then 1 else 0 end"
      |def s_cast(x: any): string = sql"${x}::varchar"
      |""".stripMargin

  // a = 1, b = 2, c = 3, p = true, q = false, n = null
  test("read the precedence of SQL text") {
    for (sql, level) <- List(
        "f(a + b)"                      -> SqlPrecedence.Atom,
        "'a or b'"                      -> SqlPrecedence.Atom,
        "a + b"                         -> SqlPrecedence.Additive,
        "a * (b + c)"                   -> SqlPrecedence.Multiplicative,
        "-a"                            -> SqlPrecedence.Unary,
        "a between 1 and 2"             -> SqlPrecedence.Comparison,
        "a between 1 and 2 and b"       -> SqlPrecedence.And,
        "a between 1 and 2 or b"        -> SqlPrecedence.Or,
        "a not in (1)"                  -> SqlPrecedence.Comparison,
        "not a"                         -> SqlPrecedence.Not,
        "a || b"                        -> SqlPrecedence.Other,
        "a = 1 and b = 2"               -> SqlPrecedence.And,
        "case when a or b then 1 end"   -> SqlPrecedence.Atom,
        "case when a then 1 end + 1"    -> SqlPrecedence.Additive,
        "count(*) filter (where a = 1)" -> SqlPrecedence.Atom,
        "select a + b from t"           -> SqlPrecedence.Atom,
        "distinct a + b"                -> SqlPrecedence.Atom,
        "a, b + c"                      -> SqlPrecedence.Atom,
        "a and b between 1 and 2"       -> SqlPrecedence.And,
        "*"                             -> SqlPrecedence.Atom,
        "t.*"                           -> SqlPrecedence.Atom,
        "a + b as s"                    -> SqlPrecedence.Atom,
        "= 1"                           -> SqlPrecedence.Atom,
        "and b = 2"                     -> SqlPrecedence.Atom,
        "a is not null"                 -> SqlPrecedence.Comparison,
        "a is distinct from b"          -> SqlPrecedence.Comparison,
        "a is not distinct from b + 1"  -> SqlPrecedence.Comparison,
        "a=-1"                          -> SqlPrecedence.Comparison,
        "a <=> b"                       -> SqlPrecedence.Comparison,
        "a div b"                       -> SqlPrecedence.Multiplicative,
        "mod(a, b)"                     -> SqlPrecedence.Atom,
        "a::varchar"                    -> SqlPrecedence.Atom,
        "'it''s or'"                    -> SqlPrecedence.Atom,
        "not a and b"                   -> SqlPrecedence.And,
        "a not between 1 and 2"         -> SqlPrecedence.Comparison,
        "it's"                          -> SqlPrecedence.Atom,
        "1e-3"                          -> SqlPrecedence.Additive
      )
    do
      (sql, SqlPrecedence.ofText(sql)) shouldBe (sql, level)
  }

  private val values = "(values (1, 2, 3, true, false, null)) t(a, b, c, p, q, n)"
  private val wv     = "from [[1, 2, 3, true, false, null]] as t(a, b, c, p, q, n)"

  for (call, expected) <- List(
      "t_mul(a + b, c)"              -> "(a + b) * c",
      "t_mul(c, a + b)"              -> "c * (a + b)",
      "t_sub(a, b - c)"              -> "a - (b - c)",
      "t_sub(a, b + c)"              -> "a - (b + c)",
      "t_sub(a - b, c)"              -> "(a - b) - c",
      "t_mul(a, t_add(b, c))"        -> "a * (b + c)",
      "t_add(a, b) * c"              -> "(a + b) * c",
      "t_neg(a + b)"                 -> "-(a + b)",
      "t_neg(-a)"                    -> "-(-a)",
      "t_neg(t_neg(a))"              -> "-(-a)",
      "t_eq((a = 1), p)"             -> "(a = 1) = p",
      "t_eq(p, a = 1)"               -> "p = (a = 1)",
      "t_eq(p, a = 2)"               -> "p = (a = 2)",
      "t_eq(a < b, p)"               -> "(a < b) = p",
      "t_eq(p and q, q)"             -> "(p and q) = q",
      "t_and(p or q, q)"             -> "(p or q) and q",
      "t_and(q, p or q)"             -> "q and (p or q)",
      "t_or(p and q, p)"             -> "(p and q) or p",
      "t_not(p or q)"                -> "not (p or q)",
      "t_not(q and q)"               -> "not (q and q)",
      "t_not(p) = p"                 -> "(not p) = p",
      "t_isnull(a = n)"              -> "(a = n) is null",
      "t_isnull(p and q)"            -> "(p and q) is null",
      "t_btw(a + b, 1, c)"           -> "(a + b) between 1 and c",
      "t_in(a + b)"                  -> "(a + b) in (1, 3)",
      "s_mul(a + b, c)"              -> "(a + b) * c",
      "s_mul(c, a + b)"              -> "c * (a + b)",
      "s_sub(a, b - c)"              -> "a - (b - c)",
      "s_mul(s_add(a, b), c)"        -> "(a + b) * c",
      "s_add(a, b) * c"              -> "(a + b) * c",
      "c * s_add(a, b)"              -> "c * (a + b)",
      "a - s_sub(b, c)"              -> "a - (b - c)",
      "-s_add(a, b)"                 -> "-(a + b)",
      "t_mul(s_add(a, b), c)"        -> "(a + b) * c",
      "s_mul(t_add(a, b), c)"        -> "(a + b) * c",
      "s_eq(p, a = 1)"               -> "p = (a = 1)",
      "s_not(p or q)"                -> "not (p or q)",
      "s_or(p, q) and q"             -> "(p or q) and q",
      "not s_or(p, q)"               -> "not (p or q)",
      "s_cast(a + b)"                -> "(a + b)::varchar",
      "s_cast(-a)"                   -> "(-a)::varchar",
      "s_neg(-a)"                    -> "-(-a)",
      "s_neg(-1)"                    -> "-(-1)",
      "s_mul(-1, -a)"                -> "(-1) * (-a)",
      "s_id(a + b) * c"              -> "(a + b) * c",
      "s_id(s_id(a + b)) * c"        -> "(a + b) * c",
      "s_df(p, a = 1)"               -> "p is distinct from (a = 1)",
      "(p) = s_df(a, b)"             -> "p = (a is distinct from b)",
      "(p) = s_m(a)"                 -> "p = (a = -1)",
      "sql\"${s_add(a, b)} * ${c}\"" -> "(a + b) * c",
      "s_max(a + b) * c"             -> "greatest(a + b, 0) * c",
      "s_case(p or q)"               -> "case when p or q then 1 else 0 end",
      "s_case(q) + a"                -> "(case when q then 1 else 0 end) + a",
      "s_add(a, b) between a and c"  -> "(a + b) between a and c",
      "s_add(a, b) in (3)"           -> "(a + b) in (3)",
      "s_or(p, q) is null"           -> "(p or q) is null",
      "'x'.concat('y').like('xy')"   -> "('x' || 'y') like 'xy'",
      "a + b * c"                    -> "a + b * c",
      "(a + b) * c"                  -> "(a + b) * c",
      "a - b - c"                    -> "a - b - c",
      "not a = b and p"              -> "not a = b and p"
    )
  do
    test(s"keep the operands of ${call}") {
      val sql = generate("q.wv", s"${defs}${wv}\nselect ${call} as r")
      val exp = rows(s"select ${expected} as r from ${values}")
      (sql, rows(sql)) shouldBe (sql, exp)
    }

  end for

  for (body, arg, expected) <- List(
      ("k * m", "1 + 2", "k * (1 + 2)"),
      ("k - m", "1 - 2", "k - (1 - 2)")
    )
  do
    test(s"keep the operands of ${body} with m = ${arg} in a model, a partial query, and a val") {
      val exp = rows(s"select ${expected} as r from (values (5)) t(k)")
      for q <- List(
          s"model mm(m: int) = {\n  from [[5]] as t(k)\n  select ${body} as r\n}\nfrom mm(${arg})",
          s"def pq(m: int) = select ${body} as r\nfrom [[5]] as t(k)\n| pq(${arg})",
          s"val m = ${arg}\nfrom [[5]] as t(k)\nselect ${body} as r"
        )
      do
        val sql = generate("q.wv", q)
        (sql, rows(sql)) shouldBe (sql, exp)
    }

  test("leave the fragments of a template as they are") {
    for (outer, fragment, expected) <- List(
        ("count(@)", "*", "count(*)"),
        ("a @", "= 1", "a = 1"),
        ("a = 1 @", "and b = 2", "a = 1 and b = 2"),
        ("array_agg(a order by @)", "b desc", "array_agg(a order by b desc)")
      )
    do
      val parts = outer.split("@", -1).toList
      val e     = wvlet
        .lang
        .model
        .expr
        .InterpolatedString(
          wvlet.lang.model.expr.NameExpr.fromString("sql"),
          List(
            part(parts.head),
            wvlet
              .lang
              .model
              .expr
              .InterpolatedString(
                wvlet.lang.model.expr.NameExpr.fromString("sql"),
                List(part(fragment)),
                wvlet.lang.model.DataType.AnyType,
                false,
                wvlet.lang.api.Span.NoSpan
              ),
            part(parts.last)
          ),
          wvlet.lang.model.DataType.AnyType,
          false,
          wvlet.lang.api.Span.NoSpan
        )
      SqlGenerator(CodeFormatterConfig(sqlDBType = DBType.DuckDB)).print(e) shouldBe expected
  }

  private def part(s: String) = wvlet.lang.model.expr.StringPart(s, wvlet.lang.api.Span.NoSpan)

end SqlOperatorParensTest
