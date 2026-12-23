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
package wvlet.lang.server

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.exec.MemoryPool
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.util.concurrent.Callable
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors

class NativeResultTest extends UniTest:
  private val root = IOPath.parse("target/native-result-test")

  test("should drop a result while a batch is written, and leave no files") {
    val pool = Executors.newSingleThreadExecutor()
    try (0 until 300).foreach { i =>
        val folder  = root / s"r${i}"
        val result  = NativeResult(NativeResult.newSlug(), folder, 0L, MemoryPool())
        val started = CountDownLatch(1)
        // Appends until the drop refuses a batch
        val writer = pool.submit(
          (
              () =>
                try
                  while true do
                    try result.append(Array.fill[Byte](16)(1), 1L)
                    finally started.countDown()
                  None
                catch
                  case e: WvletLangException =>
                    Some(e.statusCode)
          ): Callable[Option[StatusCode]]
        )
        started.await()
        result.drop()
        writer.get() shouldBe Some(StatusCode.QUERY_CANCELLED)
        FileSystem.exists(folder) shouldBe false
      }
    finally pool.shutdown()
  }

end NativeResultTest
