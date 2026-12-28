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
package wvlet.lang.runner.connector

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.CodeFormatterConfig
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.codegen.SqlGenerator
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.compiler.parser.ParserPhase

/** The texts that a query of `map(...)` becomes, which must return the rows of the query */
object MapQueries:
  private val lists  = "(select array[1, 2] as ks, array['a', 'b'] as vs, 7 as n) as t"
  private val nested = "(select array[1, 2] as ks, array[array[3], array[4, 5]] as vs) as t"

  /** Queries that DuckDB and Trino read in the same way */
  val queries: List[String] = List(
    s"select map(ks, vs) as m from ${lists}",
    s"select map(t.ks, t.vs) as m from ${lists}",
    s"select map(\"ks\", \"vs\") as m from ${lists}",
    s"select map(ks, array['x', 'y']) as m from ${lists}",
    s"select map(array[5, 6], vs) as m from ${lists}",
    s"select map(array[n], array[n + 1]) as m from ${lists}",
    s"select map(ks, vs) as m from ${nested}",
    s"select map(cast(ks as array(bigint)), vs) as m from ${lists}",
    s"select map(coalesce(ks, ks), coalesce(vs, vs)) as m from ${lists}",
    s"select map(case when n = 7 then ks end, vs) as m from ${lists}",
    s"select map(concat(ks, array[3]), concat(vs, array['c'])) as m from ${lists}",
    s"select map(coalesce(concat(ks, array[3]), ks), concat(vs, array['c'])) as m from ${lists}",
    "select map(max(k, 2), max(v, 2)) as m from (values (1, 'a'), (2, 'b')) as t(k, v)",
    s"select map(max(n, 2), array['x']) as m from ${lists}",
    s"select map(array_agg(n), array_agg(n)) as m from ${lists}",
    s"select map(ks, vs)[2] as m from ${lists}",
    s"select map(ks, null) as m from ${lists}",
    "select map(array[1, 2], array['a', 'b']) as m",
    "select map() as m"
  )

  /** Lists that only Trino joins with an element */
  val trinoQueries: List[String] = List(
    s"select map(concat(ks, 3), concat(vs, 'c')) as m from ${lists}",
    s"select map(reverse(ks), reverse(vs)) as m from ${lists}"
  )

  /** Pairs of a key and a value, as Hive reads them, and a query of the same rows */
  val pairs: List[(String, String)] = List(
    "select map('k', n) as m from (select 7 as n) as t" -> "select map(array['k'], array[7]) as m",
    "select map(n, 'v') as m from (select 7 as n) as t" -> "select map(array[7], array['v']) as m",
    "select map(cast(n as varchar), n) as m from (select 7 as n) as t" ->
      "select map(array['7'], array[7]) as m",
    "select map('k', array[1, 2]) as m" -> "select map(array['k'], array[array[1, 2]]) as m",
    "select map(a, b, c, d) as m from (select 1 as a, 2 as b, 3 as c, 4 as d) as t" ->
      "select map(array[1, 3], array[2, 4]) as m"
  )

  /** Lists of different lengths, and columns that are no lists */
  val rejected: List[String] = List(
    "select map(array[1, 2], array['a']) as m",
    "select map(k, v) as m from (select 1 as k, 2 as v) as t"
  )

  def printed(sql: String, dbType: DBType): String = SqlGenerator(
    CodeFormatterConfig(sqlDBType = dbType)
  ).print(ParserPhase.parseOnly(CompilationUnit.fromSqlString(sql)))

  /** The SQL of the flow query that `sql` converts to */
  def throughWvlet(sql: String, dbType: DBType): String =
    val flow     = WvletGenerator().print(ParserPhase.parseOnly(CompilationUnit.fromSqlString(sql)))
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val unit     = CompilationUnit.fromWvletString(flow)
    val result   = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    GenSQL.generateSQL(unit)(using result.context)

end MapQueries
