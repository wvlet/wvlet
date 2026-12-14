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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

class PhaseStackOverflowTest extends UniTest:
  test("should fail a unit whose phase overflows the stack with a depth error") {
    val overflowing =
      new Phase("overflowing"):
        def run(unit: CompilationUnit, context: Context): CompilationUnit =
          throw StackOverflowError()
    val unit    = CompilationUnit.fromSqlString("select 1")
    val context = Context.testGlobalContext(".").getContextOf(unit)
    overflowing.runOn(List(unit), context)
    unit.lastError match
      case Some(e: WvletLangException) =>
        e.statusCode shouldBe StatusCode.EXPRESSION_DEPTH_LIMIT_EXCEEDED
        e.getMessage shouldContain "Max expression depth limit exceeded"
      case other =>
        fail(s"Expected a depth error, but got ${other}")
  }
