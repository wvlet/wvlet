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
package wvlet.lang.compiler

import wvlet.lang.compiler.codegen.GenSQL
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime

class SourceIOTest extends UniTest:
  private def newFolder(): Path =
    Files.createDirectories(Path.of("target"))
    Files.createTempDirectory(Path.of("target"), "source-io-test")

  test("should read the last-modified time of a file, and 0 for a missing one") {
    val dir  = newFolder()
    val file = dir.resolve("a.wv")
    SourceIO.lastUpdatedAt(file.toString) shouldBe 0L
    Files.writeString(file, "select 1")
    Files.setLastModifiedTime(file, FileTime.fromMillis(1_700_000_000_000L))
    SourceIO.lastUpdatedAt(file.toString) shouldBe 1_700_000_000_000L
  }

  test("should list source files in natural order, numbers compared as numbers") {
    val dir = newFolder()
    List("q10.wv", "q2.wv", "q1.wv", "notes.txt").foreach(f =>
      Files.writeString(dir.resolve(f), "select 1")
    )
    CompilationUnit.fromPath(dir.toString).map(_.sourceFile.fileName) shouldBe
      List("q1.wv", "q2.wv", "q10.wv")
  }

  test("should recompile a source file edited after the last compile") {
    val dir  = newFolder()
    val file = dir.resolve("m.wv")
    Files.writeString(file, "model m = { select 1 as a }")
    Files.setLastModifiedTime(file, FileTime.fromMillis(1_700_000_000_000L))
    val compiler = Compiler(
      CompilerOptions(sourceFolders = List(dir.toString), workEnv = WorkEnv(dir.toString))
    )
    def sqlOfM: String =
      val unit = CompilationUnit.fromWvletString("from m")
      try
        val result = compiler.compileSingleUnit(unit)
        GenSQL.generateSQL(unit)(using result.context)
      finally
        compiler.releaseUnit(unit)

    sqlOfM shouldContain "1 as a"
    Files.writeString(file, "model m = { select 1 as b }")
    Files.setLastModifiedTime(file, FileTime.fromMillis(System.currentTimeMillis() + 60_000L))
    sqlOfM shouldContain "1 as b"
  }

end SourceIOTest
