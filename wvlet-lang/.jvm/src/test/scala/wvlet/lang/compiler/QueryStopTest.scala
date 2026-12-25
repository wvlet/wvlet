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

import wvlet.uni.test.UniTest

import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicInteger

class QueryStopTest extends UniTest:

  // A statement that ignores interrupts, and its first cancel as if it hadn't started yet
  private def statement(cancels: AtomicInteger, done: CountDownLatch): Unit =
    QueryCancel.onStop { () =>
      if cancels.incrementAndGet() >= 2 then
        done.countDown()
    } {
      var interrupted = false
      while done.getCount > 0 do
        try
          done.await()
        catch
          case _: InterruptedException =>
            interrupted = true
      if interrupted then
        Thread.currentThread().interrupt()
      throw IllegalStateException("cancelled statement")
    }

  test("should cancel a statement again until it ends") {
    val cancels = AtomicInteger()
    val e       = intercept[wvlet.lang.api.WvletLangException] {
      QueryCancel.withTimeout(Some(50L))(statement(cancels, CountDownLatch(1)))
    }
    e.getMessage shouldContain "timeout of 50ms"
    cancels.get() shouldBe 2
    Thread.interrupted() shouldBe false
  }

  test("should run cleanup statements after a stop, and no other statement") {
    var cleaned = false
    var next    = false
    intercept[wvlet.lang.api.WvletLangException] {
      QueryCancel.withTimeout(Some(50L)) {
        try
          statement(AtomicInteger(), CountDownLatch(1))
        catch
          case _: IllegalStateException =>
        QueryCancel.runCleanup {
          QueryCancel.onStop(() => throw IllegalStateException("cancelled the cleanup")) {
            Thread.sleep(300)
            cleaned = true
          }
        }
        QueryCancel.onStop(() => ()) {
          next = true
        }
      }
    }
    cleaned shouldBe true
    next shouldBe false
  }

end QueryStopTest
