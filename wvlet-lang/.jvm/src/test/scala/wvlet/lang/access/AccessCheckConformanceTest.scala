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
package wvlet.lang.access

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/**
  * An admin under an access policy runs the access check and the catalog filtering, and must get
  * exactly the SQL compiled without a policy: the check never changes plans
  */
class AccessCheckConformanceTest extends UniTest:

  private def sqlOf(file: String, policy: Option[AccessControl]): String =
    // Compile each spec alone: spec/basic files compiled together can see each other's vals
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.DuckDB))
    policy.foreach(compiler.setAccessControl(Principal.admin, _))
    val unit = CompilationUnit.fromFile(file)
    try
      val result = compiler.compileSingleUnit(unit)
      if result.hasFailures then
        s"error: ${result.failureException.getMessage}"
      else
        GenSQL
          .generateSQL(unit)(using result.context)
          .linesIterator
          .filterNot(_.startsWith("-- wvlet version="))
          .mkString("\n")
    catch
      case NonFatal(e) =>
        s"error: ${e.getMessage}"
      case e: StackOverflowError =>
        // Some flow specs overflow GenSQL without a policy too
        "error: stack overflow"

  test("should compile spec/basic for an admin under a policy as without one") {
    val files =
      Files
        .walk(Paths.get("spec/basic"))
        .iterator()
        .asScala
        .map(_.toString)
        .filter(_.endsWith(".wv"))
        .toSeq
        .sorted
    files.size shouldMatch {
      case n: Int if n > 100 =>
    }
    val policy = InMemoryAccessControl(AccessPolicy())
    val diffs  = files.filter { f =>
      val plain = sqlOf(f, None)
      // Skip specs whose SQL changes between runs (ulid_string)
      plain == sqlOf(f, None) && plain != sqlOf(f, Some(policy))
    }
    diffs shouldBe Nil
  }

end AccessCheckConformanceTest
