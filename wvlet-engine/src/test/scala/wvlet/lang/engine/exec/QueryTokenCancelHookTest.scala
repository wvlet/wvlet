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
package wvlet.lang.engine.exec

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

/** Hooks run when a query is cancelled, e.g. to stop a remote query a scan waits on */
class QueryTokenCancelHookTest extends UniTest:

  test("should run a hook of an inner query when the outer query is cancelled") {
    var stopped = 0
    val e       = intercept[WvletLangException] {
      CancelledQuery.run { outer =>
        QueryToken.asQuery { _ =>
          QueryToken.current.onCancel(() => stopped += 1)
          outer.cancel()
          QueryToken.check()
        }
      }
    }
    e.statusCode shouldBe StatusCode.QUERY_CANCELLED
    stopped shouldBe 1
  }

  test("should not run a hook removed before the cancellation") {
    var stopped = 0
    intercept[WvletLangException] {
      CancelledQuery.run { t =>
        QueryToken.current.onCancel(() => stopped += 1).close()
        t.cancel()
        QueryToken.check()
      }
    }
    stopped shouldBe 0
  }

  test("should run a hook at once on a query already cancelled") {
    var stopped = 0
    intercept[WvletLangException] {
      CancelledQuery.run { t =>
        t.cancel()
        t.onCancel(() => stopped += 1)
        QueryToken.check()
      }
    }
    stopped shouldBe 1
  }

  test("should run a hook at once on a query already failed") {
    var stopped = 0
    intercept[WvletLangException] {
      QueryToken.asQuery { t =>
        t.abandon()
        t.onCancel(() => stopped += 1)
        // asQuery runs the hooks again when it ends
        stopped shouldBe 1
        QueryToken.check()
      }
    }
    stopped shouldBe 1
  }

end QueryTokenCancelHookTest
