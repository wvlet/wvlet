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
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.test.UniTest

/** The options of `save to` as table properties in Trino SQL */
class TrinoTablePropertiesTest extends UniTest:

  test("should write the bucketing of a saved table") {
    val unit     = CompilationUnit(SourceFile.fromFile("spec/td-trino/create-table-with.wv"))
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.Trino))
    val result   = compiler.compileSingleUnit(unit)
    val sql = GenSQL.generateSQL(unit)(using result.context).replaceAll("\\s+", " ").toLowerCase
    sql shouldContain "with (bucketed_on=array['id'], bucket_count=512)"
  }

end TrinoTablePropertiesTest
