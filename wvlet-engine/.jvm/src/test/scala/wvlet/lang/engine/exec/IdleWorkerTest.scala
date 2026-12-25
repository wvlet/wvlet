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

import wvlet.uni.test.UniTest

import java.lang.ref.WeakReference

class IdleWorkerTest extends UniTest:
  // Not a local of the test, whose frame could keep the result alive
  private def submitted(runner: TaskRunner): WeakReference[AnyRef] = WeakReference(
    runner.submit(() => new Array[Byte](1 << 20)).get()
  )

  private def isFreed(r: WeakReference[AnyRef]): Boolean =
    val deadline = System.nanoTime() + 5000000000L
    while r.get() != null && System.nanoTime() < deadline do
      System.gc()
      Thread.sleep(20)
    r.get() == null

  test("should not keep the result of the last task while waiting for the next one") {
    val runner = ThreadPoolRunner(2)
    try
      val result = TaskGroup.asQuery()(submitted(runner))
      isFreed(result) shouldBe true
    finally
      runner.shutdown()
  }

end IdleWorkerTest
