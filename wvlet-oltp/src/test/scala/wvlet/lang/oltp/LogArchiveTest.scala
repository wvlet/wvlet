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
package wvlet.lang.oltp

import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.test.UniTest

class LogArchiveTest extends UniTest:
  private def records(vs: Range): IndexedSeq[TxnRecord] = vs.map(v =>
    TxnRecord(v.toLong, IndexedSeq(Write(Bytes(s"k${v}"), Some(Bytes("v")))))
  )

  test("should continue from the archive's end when a writer starts behind it") {
    val a = LogArchive(MemoryObjectStore(), ObjectUri("test", "archive"))
    a.write(0, records(1 to 10)) shouldBe 10L
    // A writer that recovered from a node truncated only through 5
    a.write(5, records(6 to 12)) shouldBe 10L
    a.write(10, records(11 to 12)) shouldBe 12L
    a.lastVersion shouldBe 12L
    a.read(1, 12).map(_.version) shouldBe (1L to 12L)
  }

  test("should read versions across segments") {
    val a = LogArchive(MemoryObjectStore(), ObjectUri("test", "archive"))
    a.write(0, records(1 to 4)) shouldBe 4L
    a.write(4, records(5 to 6)) shouldBe 6L
    a.read(3, 6).map(_.version) shouldBe (3L to 6L)
  }

end LogArchiveTest
