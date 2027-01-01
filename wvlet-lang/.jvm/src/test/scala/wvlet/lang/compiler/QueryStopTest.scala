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

import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicInteger

class QueryStopTest extends UniTest:

  // Runs `query` and stops it once `isWaiting` has counted down
  private def stopped(isWaiting: CountDownLatch)(query: => Any): Unit =
    try QueryCancel.runStoppable { stop =>
        val queryThread = Thread.currentThread()
        Thread
          .ofPlatform()
          .daemon()
          .start { () =>
            isWaiting.await()
            queryThread.interrupt()
            stop()
          }
        query
      }
    finally Thread.interrupted()

  // A statement that ignores interrupts, and its first cancel as if it hadn't started yet
  private def statement(cancels: AtomicInteger, isWaiting: CountDownLatch): Unit =
    val done = CountDownLatch(1)
    QueryCancel.onStop { () =>
      if cancels.incrementAndGet() >= 2 then
        done.countDown()
    } {
      isWaiting.countDown()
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
    val cancels   = AtomicInteger()
    val isWaiting = CountDownLatch(1)
    intercept[IllegalStateException](stopped(isWaiting)(statement(cancels, isWaiting)))
    cancels.get() >= 2 shouldBe true
  }

  test("should run cleanup statements after a stop, and no other statement") {
    var cleaned   = false
    var next      = false
    val isWaiting = CountDownLatch(1)
    val e         = intercept[WvletLangException] {
      stopped(isWaiting) {
        try
          statement(AtomicInteger(), isWaiting)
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
    e.statusCode shouldBe StatusCode.QUERY_CANCELLED
    cleaned shouldBe true
    next shouldBe false
  }

end QueryStopTest
