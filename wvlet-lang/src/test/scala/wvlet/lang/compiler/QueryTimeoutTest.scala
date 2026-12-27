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

class QueryTimeoutTest extends UniTest:

  test("should read timeouts and print them back") {
    Seq("500ms" -> 500L, "30" -> 30000L, "30s" -> 30000L, "5 m" -> 300000L, "1H" -> 3600000L)
      .foreach { (text, millis) =>
        QueryTimeout.parseMillis(text) shouldBe millis
        QueryTimeout.parseMillis(QueryTimeout.format(millis)) shouldBe millis
      }
    QueryTimeout.format(90000) shouldBe "90s"
  }

  test("should reject timeouts that aren't a positive time") {
    Seq("0s", "-1s", "soon", "", "1.5s", "99999999999999999999h").foreach { text =>
      intercept[WvletLangException](QueryTimeout.parseMillis(text)).statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
    }
  }

  test("should not affect a query that ends in time or has no timeout") {
    QueryCancel.withTimeout(Some(60000))(1) shouldBe 1
    QueryCancel.withTimeout(None)(2) shouldBe 2
    // Nothing is left to stop later work
    QueryCancel.check()
  }

  test("should keep the error of a query that fails in time") {
    intercept[IllegalStateException] {
      QueryCancel.withTimeout(Some(60000))(throw IllegalStateException("failed"))
    }
  }

end QueryTimeoutTest
