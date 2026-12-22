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
package wvlet.lang.engine

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

class QueryErrorsTest extends UniTest:

  private def codeOf(e: Throwable): StatusCode =
    QueryErrors.of(null, e) match
      case w: WvletLangException =>
        w.statusCode
      case other =>
        fail(s"No status code: ${other}")

  test("should give the engine's exceptions a status code") {
    codeOf(ArithmeticException("long overflow")) shouldBe StatusCode.INVALID_ARGUMENT
    codeOf(InterruptedException()) shouldBe StatusCode.QUERY_CANCELLED
    codeOf(java.io.IOException("reset")) shouldBe StatusCode.QUERY_EXECUTION_FAILURE
    codeOf(RuntimeException(java.io.IOException("reset"))) shouldBe
      StatusCode.QUERY_EXECUTION_FAILURE
    codeOf(wvlet.uni.io.NoSuchFileException("a.csv")) shouldBe StatusCode.FILE_NOT_FOUND
    codeOf(StackOverflowError()) shouldBe StatusCode.EXPRESSION_DEPTH_LIMIT_EXCEEDED
  }

  test("should report a bug in the engine as an internal error that keeps its cause") {
    val cause = IllegalStateException("no such state")
    val e     = QueryErrors.of(null, cause)
    codeOf(cause) shouldBe StatusCode.INTERNAL_ERROR
    e.getMessage shouldContain "no such state"
    e.getMessage shouldContain "please report it"
    e.getCause shouldBeTheSameInstanceAs cause
  }

  test("should keep errors that have a status code") {
    val e = StatusCode.TABLE_NOT_FOUND.newException("t")
    QueryErrors.of(null, e) shouldBeTheSameInstanceAs e
  }

end QueryErrorsTest
