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
package wvlet.lang.compiler.analyzer

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.MemoryFile
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.uni.test.UniTest

/**
  * Tests for detecting top-level definitions with the same name in multiple compilation units,
  * which resolve nondeterministically through the shared global namespace (issue #93)
  */
class DuplicateDefinitionTest extends UniTest:

  test("warn once when a model name is defined in multiple files") {
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv(".")))
    val unit1    = CompilationUnit.fromWvletString("model dup_m = { from [[1]] as t1(id) }")
    val unit2    = CompilationUnit.fromWvletString("model dup_m = { from [[2]] as t2(id) }")
    val ref      = CompilationUnit.fromWvletString("from dup_m")
    val result   = compiler.compileMultipleUnits(List(unit1, unit2), contextUnit = ref)
    val dups     = result.context.global.duplicateDefinitions
    dups.exists(_._1.name == "dup_m") shouldBe true
  }

  test("not warn for a name defined in a single file") {
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv(".")))
    val unit     = CompilationUnit.fromWvletString("model single_m = { from [[1]] as t1(id) }")
    val ref      = CompilationUnit.fromWvletString("from single_m")
    val result   = compiler.compileMultipleUnits(List(unit), contextUnit = ref)
    result.context.global.duplicateDefinitions.exists(_._1.name == "single_m") shouldBe false
  }

  private def unitOf(path: String, text: String): CompilationUnit = CompilationUnit(
    SourceFile(MemoryFile(path, text))
  )

  test("take the same definition of files with one name in any order, and warn") {
    val a = unitOf("a/orders.wv", "model dup_m = { from [[1]] as t1(id) }")
    val b = unitOf("b/orders.wv", "model dup_m = { from [[2]] as t2(id) }")
    for units <- List(List(a, b), List(b, a)) do
      val compiler = Compiler(CompilerOptions(workEnv = WorkEnv(".")))
      val ref      = CompilationUnit.fromWvletString("from dup_m")
      val result   = compiler.compileMultipleUnits(units, contextUnit = ref)
      result.context.global.duplicateDefinitions shouldBe
        List(Name.termName("dup_m") -> List("a/orders.wv", "b/orders.wv"))
      GenSQL.generateSQL(ref)(using result.context) shouldContain "(1)"
  }

  test("read a query file by its path, and not one of several files of that name") {
    val files                       = List("a/daily.wv", "b/daily.wv", "b/weekly.wv")
    def sqlOf(path: String): String =
      val compiler = Compiler(CompilerOptions(workEnv = WorkEnv(".")))
      val ref      = CompilationUnit.fromWvletString(s"from '${path}'")
      val result   = compiler.compileMultipleUnits(
        files.zipWithIndex.map((f, i) => unitOf(f, s"from [[${i + 1}]] as t(id)")),
        contextUnit = ref
      )
      if result.hasFailures then
        throw result.failureException
      GenSQL.generateSQL(ref)(using result.context)
    sqlOf("a/daily.wv") shouldContain "(1)"
    sqlOf("./b/daily.wv") shouldContain "(2)"
    sqlOf("weekly.wv") shouldContain "(3)"
    intercept[WvletLangException](sqlOf("daily.wv")).getMessage shouldContain
      "a/daily.wv, b/daily.wv"
    intercept[WvletLangException](sqlOf("c/weekly.wv")).statusCode shouldBe
      StatusCode.FILE_NOT_FOUND
  }

  test("not warn about a file that is given with two forms of its path") {
    val text     = "model dup_m = { from [[1]] as t1(id) }"
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv(".")))
    val ref      = CompilationUnit.fromWvletString("from dup_m")
    val units    = List(unitOf("a/orders.wv", text), unitOf("./a/orders.wv", text))
    val result   = compiler.compileMultipleUnits(units, contextUnit = ref)
    result.context.global.duplicateDefinitions shouldBe Nil
  }

  test("keep the order of the standard library's files of one name") {
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv(".")))
    val ref      = CompilationUnit.fromWvletString("select sha1('a') as s")
    val result   = compiler.compileSingleUnit(ref)
    val files    = result
      .context
      .global
      .symbolIndex
      .visibleEntries(Name.termName("sha1"), "", Nil)
      .map(_.path)
    files.size shouldBe 2
    files shouldBe files.sorted.reverse
  }

  test("use the variant of a partial query for the target, whichever file defines it") {
    def sqlFor(dbType: DBType, definitions: String*): String =
      val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
      val ref      = CompilationUnit.fromWvletString("from [[1], [25]] as t(age) | pq_v")
      val result   = compiler.compileMultipleUnits(
        definitions.map(CompilationUnit.fromWvletString(_)).toList,
        contextUnit = ref
      )
      result.reportAllErrors
      result.context.global.duplicateDefinitions.exists(_._1.name == "pq_v") shouldBe false
      GenSQL.generateSQL(ref)(using result.context)
    val duckdb = "def pq_v in duckdb = where age > 10"
    val trino  = "def pq_v in trino = where age > 20"
    val any    = "def pq_v = where age > 30"
    for files <- List(duckdb, trino, any).permutations do
      sqlFor(DBType.DuckDB, files*) shouldContain "age > 10"
      sqlFor(DBType.Trino, files*) shouldContain "age > 20"
      sqlFor(DBType.Snowflake, files*) shouldContain "age > 30"
  }

  test("not type a model that has the name of a partial query") {
    val defs = CompilationUnit.fromWvletString("""def pq_w = where age > 10
        |model m_w = { from [[1], [25]] as t(age) | pq_w }""".stripMargin)
    val model  = CompilationUnit.fromWvletString("model pq_w = { from m_w }")
    val ref    = CompilationUnit.fromWvletString("from m_w")
    val result = Compiler(CompilerOptions(workEnv = WorkEnv("."))).compileMultipleUnits(
      List(defs, model),
      contextUnit = ref
    )
    result.reportAllErrors
    GenSQL.generateSQL(ref)(using result.context) shouldContain "age > 10"
  }

end DuplicateDefinitionTest
