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

end MapArgumentsTest
