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

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.uni.test.UniTest

/** The types of a flow query say what the arguments of a map are */
class MapArgumentsTest extends UniTest:

  private def sql(wv: String, dbType: DBType): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val unit     = CompilationUnit.fromWvletString(wv)
    val result   = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    GenSQL.generateSQL(unit)(using result.context).replaceAll("\\s+", " ")

  test("should read columns of lists as the keys and the values") {
    val q = "from [[[1, 2], ['a', 'b']]] as t(ks, vs) select `map`(ks, vs) as m"
    sql(q, DBType.DuckDB) shouldContain "map(ks, vs)"
    sql(q, DBType.Trino) shouldContain "map(ks, vs)"
  }

  test("should read columns of single values as a key and its value") {
    val q = "from [[1, 'a']] as t(k, v) select `map`(k, v) as m"
    sql(q, DBType.DuckDB) shouldContain "MAP {k: v}"
    sql(q, DBType.Trino) shouldContain "MAP(ARRAY[k], ARRAY[v])"
    sql(q, DBType.Hive) shouldContain "map(k, v)"
  }

  test("should read numbers and truth values as the keys of a map, and names as columns") {
    for (keys, duckdb, trino) <- Seq(
        ("1: 'x', 1_000: 'y'", "MAP {1: 'x', 1000: 'y'}", "MAP(ARRAY[1, 1000], ARRAY['x', 'y'])"),
        ("true: 1, false: 2", "MAP {true: 1, false: 2}", "MAP(ARRAY[true, false], ARRAY[1, 2])"),
        ("k: 1", "MAP {k: 1}", "MAP(ARRAY[k], ARRAY[1])"),
        ("`1`: 2", "MAP {\"1\": 2}", "MAP(ARRAY[\"1\"], ARRAY[2])")
      )
    do
      val q = s"from [['a', 'b']] as t(k, `1`) select map {${keys}} as m"
      sql(q, DBType.DuckDB) shouldContain duckdb
      sql(q, DBType.Trino) shouldContain trino
  }

  test("should format the keys of a map as they were written") {
    for keys <- Seq("1: 'x', 2: 'y'", "true: 1, null: 2", "99999999999999999999: 1", "k: 1") do
      val unit = CompilationUnit.fromWvletString(s"select map {${keys}} as m")
      WvletGenerator().print(ParserPhase.parseOnly(unit)) shouldContain s"map {${keys}}"
  }

  test("should keep a map of lists that a function or an operator makes") {
    for (keys, values) <- Seq(
        "concat(ks, [3])"          -> "concat(vs, ['c'])",
        "reverse(ks)"              -> "reverse(vs)",
        "concat(ks, 3)"            -> "concat(vs, 'c')",
        "max(n, 2)"                -> "max(n, 2)",
        "concat(max(n, 2), ks)"    -> "concat(vs, vs)",
        "coalesce(ks, [3])"        -> "coalesce(vs, ['c'])",
        "ks + ks"                  -> "vs + vs",
        "if n > 0 then ks else ks" -> "if n > 0 then vs else vs",
        "sql\"list_sort(${ks})\""  -> "sql\"list_sort(${vs})\"",
        "array_agg(n)"             -> "array_agg(n)",
        "max(ks)"                  -> "max(vs)"
      )
    do
      val q =
        s"from [[[1, 2], ['a', 'b'], 7]] as t(ks, vs, n) select `map`(${keys}, ${values}) as m"
      val s = sql(q, DBType.DuckDB)
      (keys, s, s.contains("MAP {")) shouldBe (keys, s, false)
  }

  test("should read the columns of a group as lists") {
    val q = "from [['g', 1, 2]] as t(k, v, w) group by k select k, `map`(v, w) as m"
    // Outside an aggregation, a column of the group is the list of its values
    sql(q, DBType.DuckDB) shouldContain "map(list(v), list(w))"
    sql(q, DBType.Trino) shouldContain "map(array_agg(v), array_agg(w))"
  }

  test("should read text as a key when a function also takes lists") {
    val q = "from [['a', 'b']] as t(k, v) select `map`(concat(k, v), reverse(v)) as m"
    sql(q, DBType.DuckDB) shouldContain "MAP {concat(k, v): reverse(v)}"
  }

  test("should decide on a key of many parts without reading each of them again and again") {
    val key = List.fill(40)("k").mkString(" + ")
    sql(s"from [['a', 'b']] as t(k, v) select `map`(${key}, v) as m", DBType.DuckDB) shouldContain
      "MAP {"
  }

end MapArgumentsTest
