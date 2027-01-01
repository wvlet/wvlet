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

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.uni.test.UniTest

import java.io.File
import java.nio.file.Files
import java.sql.DriverManager
import scala.util.Using

/**
  * `f(x = 1)` is a comparison unless x is a parameter. The engine's conformance tests run the
  * generated SQL as their oracle, so the results are compared with SQL that DuckDB reads as written
  */
class SqlArgumentComparisonTest extends UniTest:
  // The driver isn't registered by itself in sbt's JVM, where these tests run
  Class.forName("org.duckdb.DuckDBDriver")
  private val duckdb = DriverManager.getConnection("jdbc:duckdb:")

  override def afterAll: Unit = duckdb.close()

  private def rows(sql: String): List[List[Any]] =
    Using.resource(duckdb.createStatement()) { st =>
      Using.resource(st.executeQuery(sql)) { rs =>
        val n = rs.getMetaData.getColumnCount
        Iterator
          .continually(rs.next())
          .takeWhile(identity)
          .map(_ => (1 to n).map(i => rs.getString(i)).toList)
          .toList
      }
    }

  private def compile(name: String, text: String, dbType: DBType): String =
    val unit     = CompilationUnit(SourceFile.fromString(name, text))
    val compiler = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("target"), dbType = dbType)
    )
    val result = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    GenSQL.generateSQL(unit)(using result.context)

  private def fromSql(text: String, dbType: DBType = DBType.DuckDB): String = compile(
    "q.sql",
    text,
    dbType
  )

  private def fromWv(text: String, dbType: DBType = DBType.DuckDB): String = compile(
    "q.wv",
    text,
    dbType
  )

  // (3, 1), (NULL, 2), ... tell x = v apart from v
  private val data = "(values (1, 'F', 10), (2, 'O', 20), (3, 'F', 30), (4, null, 40)) t"

  private def normalized(sql: String): String = sql
    .linesIterator
    .filterNot(_.startsWith("--"))
    .mkString(" ")
    .replaceAll("\\s+", " ")

  private val calls = List(
    "count_if(x = 'F')",
    "count_if(k = 1)",
    """count_if("x" = 'F')""",
    "coalesce(x = 'O', false)",
    "coalesce(null, x = 'F')",
    "count(distinct x = 'F')",
    "sum(distinct k = 1)",
    "max(x = 'F')",
    "bool_and(x = 'F')",
    "count_if(x is null)",
    "greatest(k = 1, k = 2)",
    "list_sort(list(x = 'F'))",
    "count_if(coalesce(x = 'F', false))",
    "count_if(x = 'F' and k = 1)",
    "count_if(k = v / 10)"
  )

  private val perRow = Set("coalesce", "greatest")

  for c <- calls do
    val aggregated = !perRow.contains(c.takeWhile(_ != '('))
    test(s"keep the comparison of ${c} in .sql") {
      val q   = s"select ${c} as r from ${data}(k, x, v)"
      val sql = fromSql(q)
      (sql, rows(sql)) shouldBe (sql, rows(q))
    }
    test(s"keep the comparison of ${c} in .wv") {
      val q    = s"select ${c} as r from ${data}(k, x, v)"
      val call = c.replace("\"", "`")
      val op   =
        if aggregated then
          "agg"
        else
          "select"
      val sql = fromWv(
        s"from [[1, 'F', 10], [2, 'O', 20], [3, 'F', 30], [4, null, 40]] as t(k, x, v)\n${op} ${call} as r"
      )
      (sql, rows(sql)) shouldBe (sql, rows(q))
    }
  end for

  test("keep the comparison in every dialect") {
    for db <- List(DBType.DuckDB, DBType.Trino, DBType.Snowflake, DBType.Hive) do
      val sql = normalized(
        fromSql("select count_if(x = 'F'), max(coalesce(a = 1, false)) from t", db)
      )
      sql shouldContain "count_if(x = 'F')"
      sql shouldContain "coalesce(a = 1, false)"
      val wv = normalized(
        fromWv("from t\nagg count_if(x = 'F') as a, count(distinct x = 'F') as b", db)
      )
      wv shouldContain (
        if db == DBType.DuckDB || db == DBType.Hive then
          "count(case when x = 'F' then 1 end)"
        else
          "count_if(x = 'F')"
      )
      wv.replace("(distinct ", "( distinct ") shouldContain "distinct x = 'F'"
  }

  test("name the aggregates of conditions as Hive does") {
    val sql = normalized(
      fromWv(
        "from t\nagg bool_and(x) as a, every(x = 1) as b, BOOL_OR(x) as c, mydb.every(x) as d",
        DBType.Hive
      )
    )
    sql shouldContain "min(x) as a"
    sql shouldContain "min(x = 1) as b"
    sql shouldContain "max(x) as c"
    sql shouldContain "every(x) as d"
  }

  test("keep the comparison in window arguments") {
    val q   = s"select k, max(x = 'F') over (order by k) as r from ${data}(k, x, v) order by k"
    val sql = fromSql(q)
    rows(sql) shouldBe rows(q)
    val lag  = s"select k, lag(x = 'F') over (order by k) as r from ${data}(k, x, v) order by k"
    val sql2 = fromSql(lag)
    rows(sql2) shouldBe rows(lag)
  }

  test("keep the comparison of if(...)") {
    val q   = s"select if(x = 'F', 'f', 'other') as r from ${data}(k, x, v)"
    val sql = fromSql(q)
    (sql, rows(sql)) shouldBe (sql, rows(q))
  }

  test("keep the order by and filter of a compared argument") {
    val q =
      s"select list(x = 'F' order by k desc) filter (where k = 1 or k > 2) as r from ${data}(k, x, v)"
    rows(fromSql(q)) shouldBe rows(q)
  }

  test("substitute a parameter on the left of a comparison") {
    val sql = normalized(fromWv("""model m(c: string) = {
          |  from [[1, 'F']] as t(k, x)
          |  select coalesce(c = 'F', false) as r
          |}
          |from m('F')
          |""".stripMargin))
    rows(sql) shouldBe List(List("true"))
  }

  for
    sides <- List("", "leading ", "trailing ", "both ")
    chars <- List("", "'x' ")
    if sides.nonEmpty || chars.nonEmpty
  do
    test(s"print trim(${sides}${chars}from s)") {
      val q =
        s"select '[' || trim(${sides}${chars}from s) || ']' as r from (values ('xx a x'), ('  a ')) t(s)"
      val sql = fromSql(q.replace("'[' || ", "").replace(" || ']'", ""))
      rows(sql) shouldBe
        rows(q).map(
          _.map {
            case s: String =>
              s.substring(1, s.length - 1);
            case o =>
              o
          }
        )
    }

  test("print trim with a compared or a second argument") {
    for q <- List(
        "select trim((a = 'b')::varchar) as r from (values ('b')) t(a)",
        "select trim(both 't' from (a = 'b')::varchar) as r from (values ('b')) t(a)",
        "select trim(leading x from s) as r from (values ('a', 'aab')) t(x, s)"
      )
    do
      val sql = fromSql(q)
      (sql, rows(sql)) shouldBe (sql, rows(q))
    // DuckDB has no trim of a boolean
    fromSql("select trim(a = 'b') as r from t") shouldContain "trim(a = 'b')"
    fromSql("select trim(both 'x' from (a = 'b')) as r from t") shouldContain "a = 'b'"
  }

  test("keep the option names of a table function") {
    val f = File("target", "sql-argument-names.csv").getAbsoluteFile
    Files.createDirectories(f.getParentFile.toPath)
    Files.writeString(f.toPath, "a|b\n1|2\n")
    val path = f.getPath
    val q    = s"select * from read_csv('${path}', header = false, sep = '|', all_varchar = true)"
    val sql  = fromSql(q)
    (sql, rows(sql)) shouldBe (sql, rows(q))
    val wv = fromWv(s"from read_csv('${path}', header = false, sep = '|', all_varchar = true)")
    (wv, rows(wv)) shouldBe (wv, rows(q))
    for db <- List(DBType.Trino, DBType.Snowflake) do
      normalized(fromWv("from f(a = 1, b = 'x')", db)) shouldContain "f(a => 1, b => 'x')"
  }

  private val defs =
    """def add2(a: int, b: int): int = a + 10 * b
      |def pick(a: boolean, b: int): int = sql"if(${a}, ${b}, 0)"
      |def both(a: int, b: int): int = add2(b = b, a = a)
      |""".stripMargin

  test("bind the names of declared parameters") {
    for (call, expected) <- List(
        "add2(1, 2)"            -> "21",
        "add2(b = 2, a = 1)"    -> "21",
        "add2(1, b = 2)"        -> "21",
        "both(b = 2, a = 1)"    -> "21",
        "pick(a = true, b = 5)" -> "5",
        // k is not a parameter
        "pick(k = 1, 5)"           -> "5",
        "pick(b = 5, a = (v > 1))" -> "5",
        "pick(k = 2, 5)"           -> "0",
        "pick((k = 1), 5)"         -> "5",
        "pick(k = 2, b = 5)"       -> "0"
      )
    do
      val sql = fromWv(s"${defs}\nfrom [[1, 2]] as t(k, v)\nselect ${call} as r")
      (sql, rows(sql)) shouldBe (sql, List(List(expected)))
  }

  test("bind the names of partial query parameters") {
    val q =
      """def q(lo: int, hi: int) = where k >= lo and k <= hi
        |
        |from [[1], [2], [3], [4]] as t(k)
        |""".stripMargin
    for call <- List(
        "q(2, 3)",
        "q(lo = 2, hi = 3)",
        "q(hi = 3, lo = 2)",
        "q(lo = 2, 3)",
        "q(hi = 3, 2)"
      )
    do
      val sql = fromWv(s"${q}| ${call}\norder by k")
      (sql, rows(sql)) shouldBe (sql, List(List("2"), List("3")))
  }

  test("compare a column named like a parameter in parentheses") {
    val sql = fromWv(s"${defs}\nfrom [[1, 2]] as t(a, b)\nselect pick((a = 2), 5) as r")
    (sql, rows(sql)) shouldBe (sql, List(List("0")))
  }

  test("reject a parameter bound twice") {
    intercept[WvletLangException] {
      fromWv(
        "def q(lo: int, hi: int) = where k >= lo and k <= hi\nfrom [[1]] as t(k) | q(lo = 1, lo = 2)"
      )
    }.getMessage shouldContain "Duplicate argument for parameter 'lo'"
  }

  test("print a named variable-length argument by its values") {
    val sql = normalized(fromWv("from [[1]] as t(k)\nselect k.in(v = 1, 2) as r"))
    sql shouldContain "in (1, 2)"
  }

  test("read the placeholder names of an engine's functions as columns") {
    // The catalog declares count_if(a1: boolean) in duckdb
    val sql = fromWv("from [[true, 1], [false, 2]] as t(a1, k)\nagg count_if(a1 = false) as r")
    (sql, rows(sql)) shouldBe (sql, List(List("1")))
  }

  test("keep the comparison of a template argument") {
    val sql = fromWv("""def n_of(v: int, w: int): int = sql"count_if(${v} = ${w})"
        |from [[1], [2], [2]] as t(k)
        |agg n_of(k, 2) as r
        |""".stripMargin)
    (sql, rows(sql)) shouldBe (sql, List(List("2")))
  }

  test("keep the comparison in the body of a def or a lambda") {
    val sql = fromWv("""def n_of(v: int): int = count_if(v = 2)
        |from [[1], [2], [2]] as t(k)
        |agg n_of(k) as r
        |""".stripMargin)
    (sql, rows(sql)) shouldBe (sql, List(List("2")))
  }

  test("bind the names of model parameters") {
    val sql = fromWv("""model m(lo: int) = {
        |  from [[1], [2], [3]] as t(k)
        |  where k >= lo
        |}
        |from m(lo = 3)
        |""".stripMargin)
    rows(sql) shouldBe List(List("3"))
  }

  test("keep SQL comparisons with NULL unknown") {
    for e <- List(
        "x = null",
        "x <> null",
        "null = x",
        "x = (null)",
        "x is null",
        "x is not null",
        "count_if(x = null) over ()",
        "case when x = null then 1 else 2 end",
        "coalesce(x != null, false)"
      )
    do
      val q   = s"select ${e} as r from ${data}(k, x, v) order by k"
      val sql = fromSql(q)
      (sql, rows(sql)) shouldBe (sql, rows(q))
    for c <- List("x = null", "x <> null", "not (x = null)") do
      val q   = s"select count(*) as r from ${data}(k, x, v) where ${c}"
      val sql = fromSql(q)
      (sql, rows(sql)) shouldBe (sql, rows(q))
    // Wvlet's = null is a null check
    val wv = fromWv("from [['a'], [null]] as t(x)\nwhere x = null\nagg _.count as r")
    rows(wv) shouldBe List(List("1"))
  }

  test("bind positional arguments around named ones") {
    for call <- List("add2(a = 1, 2)", "add2(b = 2, 1)", "add2(1, b = 2)", "add2(b => 2, a := 1)")
    do
      val sql = fromWv(s"${defs}\nfrom [[1, 2]] as t(k, v)\nselect ${call} as r")
      (sql, rows(sql)) shouldBe (sql, List(List("21")))
    for (call, message) <- List(
        "add2(1, a = 2)"     -> "Duplicate argument for parameter 'a'",
        "add2(a = 1, a = 2)" -> "Duplicate argument for parameter 'a'",
        "add2(1, c => 2)"    -> "Unknown argument name: c",
        "add2(1, 2, 3)"      -> "Too many arguments"
      )
    do
      intercept[WvletLangException] {
        fromWv(s"${defs}\nfrom [[1, 2]] as t(k, v)\nselect ${call} as r")
      }.getMessage shouldContain message
  }

  test("keep a comparison when converting SQL to Wvlet") {
    def toWv(q: String, name: String = "q.sql"): String =
      val unit = CompilationUnit(SourceFile.fromString(name, q))
      WvletGenerator().print(wvlet.lang.compiler.parser.ParserPhase.parseOnly(unit))
    toWv("select pick(a = 1, 5) from t") shouldContain "pick((a = 1), 5)"
    toWv("select f(a => 1, b := 2) from t") shouldContain "f(a => 1, b => 2)"
    toWv("select x = null, f(x = null) from t") shouldContain "f((x = (null)))"
    toWv(
      "select trim(s, 'x'), trim('x' from s), trim(leading 'x' from s), trim(both from s) from t"
    ) shouldContain "`trim`(s, 'x'), `trim`(s, 'x'), ltrim(s, 'x'), `trim`(s)"
    val trims =
      "select trim(s, 'x') as a, trim('x' from s) as b, trim(leading 'x' from s) as c, trim(trailing from s) as d from (values ('xax'), (' x ')) t(s)"
    rows(fromWv(toWv(trims))) shouldBe rows(trims)
    toWv("select f(\"my col\" := 1) from t") shouldContain "f(`my col` => 1)"
    toWv("select f(\"from\" := 1) from t") shouldContain "f(`from` => 1)"
    val named = toWv("from t\nselect pick(a = 1, (b = 2), x is null)", "q.wv")
    named shouldContain "pick(a = 1, (b = 2), x is null)"
    toWv(named, "q.wv") shouldBe named
  }

  test("pass arguments named with => and :=") {
    val st = duckdb.createStatement()
    st.execute("create or replace macro named_args(a, b := 1) as a + 10 * b")
    st.execute("create or replace macro named_rows(n, m := 1) as table select n + m as r")
    st.close()
    for q <- List(
        "select named_args(1, b => 5) as r",
        "select named_args(1, b := 5) as r",
        "select struct_pack(a := 1, b := 'x') as r",
        "select * from named_rows(1, m => 5)",
        "select * from named_rows(1, m := 5)",
        "select struct_pack(a := k = 1) as r from (values (1)) t(k)"
      )
    do
      val sql = fromSql(q)
      (sql, rows(sql)) shouldBe (sql, rows(q))
    for wv <- List(
        "from named_rows(1, m => 5)",
        "from named_rows(1, m := 5)",
        "from named_rows(1, m = 5)"
      )
    do
      rows(fromWv(wv)) shouldBe List(List("6"))
    val sql = fromWv("from [[1]] as t(k)\nselect named_args(k, b => 5) as r")
    (sql, rows(sql)) shouldBe (sql, List(List("51")))
    for db <- List(DBType.Trino, DBType.Snowflake) do
      normalized(fromSql("select f(a => 1, b := g(c => 2)) from t", db)) shouldContain
        "f(a => 1, b => g(c => 2))"
  }

  test("trim the characters of a second argument") {
    for (db, expected) <- List(
        DBType.Trino     -> "trim('x' from s)",
        DBType.Snowflake -> "trim(s, 'x')",
        DBType.BigQuery  -> "trim(s, 'x')",
        DBType.DuckDB    -> "trim(s, 'x')"
      )
    do
      normalized(fromSql("select trim(s, 'x') from t", db)) shouldContain expected
    for q <- List(
        "select trim('xaxx', 'x') as r",
        "select trim(s, c) as r from (values ('abca', 'a'), (null, 'a'), ('a', null)) t(s, c)",
        "select trim(concat('x', s), 'xy') as r from (values ('yay')) t(s)"
      )
    do
      val sql = fromSql(q)
      (sql, rows(sql)) shouldBe (sql, rows(q))
  }

end SqlArgumentComparisonTest
