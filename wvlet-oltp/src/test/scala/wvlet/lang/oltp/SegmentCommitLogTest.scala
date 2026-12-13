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

import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.StandardOpenOption

class SegmentCommitLogTest extends UniTest:
  private def record(v: Long): TxnRecord = TxnRecord(
    v,
    IndexedSeq(Write(Bytes(s"k${v}"), Some(Bytes("v" * 100))))
  )

  test("should read appended records after reopening") {
    val dir = OltpTestDirs.newDir("log")
    val log = SegmentCommitLog(dir)
    log.append((1L to 3L).map(record))
    log.append(IndexedSeq(record(4)))
    log.close()
    val reopened = SegmentCommitLog(dir)
    reopened.lastVersion shouldBe 4L
    reopened.readFrom(2).map(_.version).toList shouldBe List(2L, 3L, 4L)
    reopened.append(IndexedSeq(record(5)))
    reopened.readFrom(1).map(_.version).toList shouldBe List(1L, 2L, 3L, 4L, 5L)
    reopened.close()
  }

  test("should roll segments and drop those below a version") {
    val dir = OltpTestDirs.newDir("roll")
    val log = SegmentCommitLog(dir, segmentBytes = 300)
    (1L to 10L).foreach(v => log.append(IndexedSeq(record(v))))
    (log.segmentPaths.size > 3) shouldBe true
    log.truncateBefore(6)
    log.readFrom(1).map(_.version).toList.head <= 6L shouldBe true
    log.readFrom(6).map(_.version).toList shouldBe (6L to 10L).toList
    log.close()
    SegmentCommitLog(dir).readFrom(6).map(_.version).toList shouldBe (6L to 10L).toList
  }

  test("should cut a torn tail on open") {
    val dir = OltpTestDirs.newDir("torn")
    val log = SegmentCommitLog(dir)
    log.append((1L to 2L).map(record))
    log.close()
    val seg   = log.segmentPaths.last
    val third = TxnRecordCodec.encode(Seq(record(3)))
    Files.write(seg, third.take(third.length - 5), StandardOpenOption.APPEND)
    val reopened = SegmentCommitLog(dir)
    reopened.lastVersion shouldBe 2L
    reopened.append(IndexedSeq(record(3)))
    reopened.close()
    SegmentCommitLog(dir).readFrom(1).map(_.version).toList shouldBe List(1L, 2L, 3L)
  }

  test("should refuse to open a segment damaged before its last record") {
    val dir = OltpTestDirs.newDir("damaged")
    val log = SegmentCommitLog(dir)
    log.append((1L to 3L).map(record))
    log.close()
    val seg   = log.segmentPaths.last
    val bytes = Files.readAllBytes(seg)
    // A byte in the first record's body
    bytes(20) = (bytes(20) ^ 1).toByte
    Files.write(seg, bytes)
    intercept[wvlet.lang.api.WvletLangException] {
      SegmentCommitLog(dir)
    }
  }

end SegmentCommitLogTest
