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

import wvlet.uni.test.UniTest

import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/** [[LocalLogStorage]] under threads, on the JVM and Native */
class LocalLogStorageThreadTest extends UniTest:
  import LocalLogStorageTest.withStorage

  test("should let one of many threads take each path") {
    withStorage { (_, s) =>
      val pool = Executors.newFixedThreadPool(8)
      try
        val tasks = (0 until 8).map { t =>
          pool.submit(() =>
            (0 until 50).count(seq => s.putIfAbsent(LogStorage.logPath(seq), Array(t.toByte)))
          )
        }
        tasks.map(_.get(60, TimeUnit.SECONDS)).sum shouldBe 50
        s.list("log/").size shouldBe 50
      finally
        pool.shutdownNow()
    }
  }

end LocalLogStorageThreadTest
