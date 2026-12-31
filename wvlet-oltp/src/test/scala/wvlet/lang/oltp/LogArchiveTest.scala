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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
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
    a.read(1, 12).map(_.version).toSeq shouldBe (1L to 12L)
  }

  test("should read versions across segments") {
    val a = LogArchive(MemoryObjectStore(), ObjectUri("test", "archive"))
    a.write(0, records(1 to 4)) shouldBe 4L
    a.write(4, records(5 to 6)) shouldBe 6L
    a.read(3, 6).map(_.version).toSeq shouldBe (3L to 6L)
  }

  // Segments of versions 1-2, 3-4, and 5-6
  private def threeSegments(objects: MemoryObjectStore): LogArchive =
    val a = LogArchive(objects, ObjectUri("test", "archive"))
    a.write(0, records(1 to 2))
    a.write(2, records(3 to 4))
    a.write(4, records(5 to 6))
    a

  private def segment(first: Long): ObjectUri = ObjectUri("test", f"archive/segments/${first}%020d")

  private def statusOf(body: => Unit): StatusCode =
    try
      body
      fail("Expected a failure")
    catch
      case e: WvletLangException =>
        e.statusCode

  test("should decode only the segments a read reaches") {
    val objects = MemoryObjectStore()
    val a       = threeSegments(objects)
    objects.resetRequests()
    val it = a.read(2, 3)
    objects.requests.get("get") shouldBe None
    it.map(_.version).toSeq shouldBe Seq(2L, 3L)
    objects.requests("get") shouldBe 2L
  }

  test("should expire a read when the archive starts after its first version") {
    val objects = MemoryObjectStore()
    val a       = threeSegments(objects)
    objects.delete(segment(1))
    statusOf(a.read(2, 6)) shouldBe StatusCode.VERSION_EXPIRED
    a.read(3, 6).map(_.version).toSeq shouldBe (3L to 6L)
    objects.delete(segment(3))
    objects.delete(segment(5))
    statusOf(a.read(5, 6)) shouldBe StatusCode.VERSION_EXPIRED
  }

  test("should fail a read at a missing segment or past the archive's end") {
    val objects = MemoryObjectStore()
    val a       = threeSegments(objects)
    objects.delete(segment(3))
    statusOf(a.read(1, 6).toSeq) shouldBe StatusCode.CORRUPTED_LOG_RECORD
    a.read(1, 2).map(_.version).toSeq shouldBe Seq(1L, 2L)
    statusOf(a.read(5, 7).toSeq) shouldBe StatusCode.CORRUPTED_LOG_RECORD
  }

  test("should archive a long log in several segments") {
    val a  = LogArchive(MemoryObjectStore(), ObjectUri("test", "archive"), segmentBytes = 100)
    val rs = records(1 to 10)
    // At least one record, even when it is larger
    LogArchive(MemoryObjectStore(), ObjectUri("test", "archive"), 1).write(0, rs) shouldBe 1L
    val size = TxnRecordCodec.encodedSize(rs.head)
    val n    = 100L / size
    a.write(0, rs) shouldBe n
    a.write(n, rs.drop(n.toInt)) shouldBe 2 * n
    a.read(1, 2 * n).toList shouldBe rs.take(2 * n.toInt).toList
  }

  test("should not download the newest segment again to learn where it ends") {
    val objects = MemoryObjectStore()
    val a       = LogArchive(objects, ObjectUri("test", "archive"))
    a.write(0, records(1 to 4))
    a.write(4, records(5 to 6))
    a.write(6, records(7 to 8))
    a.lastVersion shouldBe 8L
    objects.requests.get("get") shouldBe None
    // Another writer's segment is read once
    val b = LogArchive(objects, ObjectUri("test", "archive"))
    b.write(8, records(9 to 9)) shouldBe 9L
    a.write(8, records(9 to 12)) shouldBe 9L
    objects.requests("get") shouldBe 2L
    a.write(9, records(10 to 12)) shouldBe 12L
    objects.requests("get") shouldBe 2L
  }

end LogArchiveTest
