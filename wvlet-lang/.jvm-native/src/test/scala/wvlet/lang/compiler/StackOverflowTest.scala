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

import java.util.regex.PatternSyntaxException

class StackOverflowTest extends UniTest:
  test("should report an overflow in compiling a regular expression as a query that is too deep") {
    val e = intercept[WvletLangException] {
      QueryLimits.withinStack("print") {
        throw PatternSyntaxException("Stack overflow during pattern compilation", "[0-9]+", -1)
      }
    }
    e.statusCode shouldBe StatusCode.EXPRESSION_DEPTH_LIMIT_EXCEEDED
  }

  test("should leave a wrong regular expression as it is") {
    intercept[PatternSyntaxException] {
      QueryLimits.withinStack("print")("a".matches("("))
    }
  }
