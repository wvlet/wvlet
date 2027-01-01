/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.compiler.parser

import wvlet.lang.compiler.CompilationUnit
import wvlet.uni.test.UniTest

import scala.util.Try

/**
  * The stack that nested expressions take. A thread has 1 MB by default, and the caller of the
  * parser has used some of it
  */
class SqlParserStackTest extends UniTest:
  private val stackSize = 640 * 1024

  private def parseOnSmallStack(sql: String): Unit =
    var result: Option[Try[Any]] = None
    val thread                   = Thread(
      null,
      () => result = Some(Try(SqlParser(CompilationUnit.fromSqlString(sql)).parse())),
      "nested-expression",
      stackSize
    )
    thread.start()
    thread.join()
    result.foreach(_.get)
    result.isDefined shouldBe true

  for (open, close) <- Seq("(" -> ")", "abs(" -> ")", "[" -> "]") do
    test(s"should parse 200 nested ${open}${close} on a stack of 640 KB") {
      parseOnSmallStack(s"select ${open * 200}1${close * 200} as x")
    }

  for link <- Seq("[1]", ".a", ".abs()", "::int") do
    test(s"should parse a chain of 5000 ${link} on a stack of 640 KB") {
      parseOnSmallStack(s"select x${link * 5000} as x")
    }

end SqlParserStackTest
