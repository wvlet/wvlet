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
package wvlet.lang.lstore

import java.util.concurrent.CountDownLatch

private[lstore] object CommitterCompat:
  def newSignal(): CommitSignal =
    val latch = CountDownLatch(1)
    new CommitSignal:
      override def fire(): Unit  = latch.countDown()
      override def await(): Unit = latch.await()

  def sleep(millis: Long): Unit = Thread.sleep(millis)

  /** Whether this thread was interrupted, which it no longer is */
  def clearInterrupt(): Boolean = Thread.interrupted()
  def interrupt(): Unit         = Thread.currentThread().interrupt()
