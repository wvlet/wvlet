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
package wvlet.lang.cli

import wvlet.uni.rx.OnCompletion
import wvlet.uni.rx.OnFailure
import wvlet.uni.rx.OnNext
import wvlet.uni.rx.Rx
import wvlet.uni.rx.RxRunner

import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicReference

/** Waits for sign-in steps on the JVM and Native, which can block the calling thread */
private[cli] trait LoginCompatImpl:
  /** The first value of `rx`, waiting until it arrives */
  def await[A](rx: Rx[A]): A =
    val latch                                 = CountDownLatch(1)
    val result                                = AtomicReference[Either[Throwable, A]]()
    def finish(r: Either[Throwable, A]): Unit =
      if result.compareAndSet(null, r) then
        latch.countDown()
    RxRunner.runOnce(rx) {
      case OnNext(v) =>
        finish(Right(v.asInstanceOf[A]))
      case OnFailure(e) =>
        finish(Left(e))
      case OnCompletion =>
        finish(Left(IllegalStateException("No result")))
    }
    latch.await()
    result.get().fold(e => throw e, identity)

  /** Whether this CLI can wait for the browser approval of `wvlet server login` */
  def canLogin: Boolean = true
