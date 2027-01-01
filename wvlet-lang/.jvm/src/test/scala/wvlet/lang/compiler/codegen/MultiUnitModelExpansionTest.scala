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

import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest
import wvlet.lang.compiler.{CompilationUnit, Compiler, CompilerOptions, WorkEnv}

import java.io.File
import java.nio.file.Files
import java.nio.file.attribute.FileTime

/**
  * Regression test for nested model expansion in a multi-unit compilation (the REPL scenario with a
  * working folder). The referenced model's unit may not be fully typed when SQL generation runs, so
  * nested model references can appear only after the body is resolved; a missed nested reference
  * previously sent the SQL printer into unbounded recursion (StackOverflowError, flaky on CI)
  */
class MultiUnitModelExpansionTest extends UniTest:

  test("expand nested model references compiled together with their defining units") {
    val dir      = File("spec/basic/model")
    val files    = dir.listFiles().filter(_.getName.endsWith(".wv")).map(_.getPath).toList.sorted
    val compiler = Compiler(
      CompilerOptions(sourceFolders = List(dir.getPath), workEnv = WorkEnv(dir.getPath))
    )
    val units = files.map(p => CompilationUnit.fromFile(p))
    val ref   = CompilationUnit.fromWvletString("from person_filter(2)")
    val res   = compiler.compileMultipleUnits(units, contextUnit = ref)
    val sql   = GenSQL.generateSQL(ref)(using res.context)
    sql shouldContain "person.json"
    sql shouldContain "age_group"
    // The nested models are fully expanded; their names remain only as aliases
    sql shouldContain ") as person_filter"
    sql shouldNotContain "from person_filter"
    sql shouldNotContain "from person_with_age_group"
  }

  test("should read a changed file in the rows of a val of an unchanged file") {
    val dir                                     = Files.createTempDirectory("wvlet-val-rows")
    def write(name: String, text: String): Unit = Files.writeString(dir.resolve(name), text)
    val compiler                                = Compiler(
      CompilerOptions(sourceFolders = List(dir.toString), workEnv = WorkEnv(dir.toString))
    )
    def sql: String =
      val unit   = CompilationUnit.fromWvletString("from counts")
      val result = compiler.compileSingleUnit(unit)
      result.failureReport.values.foreach(e => throw e)
      GenSQL.generateSQL(unit)(using result.context)
    try
      write("base.wv", "val base(x) = [[111]]")
      write("counts.wv", "val counts(n) = [[(from base select x)]]")
      sql shouldContain "111"
      write("base.wv", "val base(x) = [[22222]]")
      Files.setLastModifiedTime(
        dir.resolve("base.wv"),
        FileTime.fromMillis(System.currentTimeMillis() + 5000)
      )
      sql shouldContain "22222"
    finally
      FileSystem.deleteRecursively(IOPath.parse(dir.toString))
  }

end MultiUnitModelExpansionTest
