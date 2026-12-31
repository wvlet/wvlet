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
import wvlet.uni.test.UniTest

import wvlet.uni.io.FileSystem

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

  // Writes `bytes` at `pos` of `seg` without changing anything else
  private def overwrite(seg: wvlet.uni.io.IOPath, pos: Int, bytes: Array[Byte]): Unit =
    val content = FileSystem.readBytes(seg)
    System.arraycopy(bytes, 0, content, pos, bytes.length)
    FileSystem.writeBytes(seg, content)

  test("should write into a zero-filled region and reopen at the end of the records") {
    val dir = OltpTestDirs.newDir("zeros")
    val log = SegmentCommitLog(dir, preallocateBytes = 4096)
    log.append((1L to 3L).map(record))
    log.close()
    val seg  = log.segmentPaths.last
    val used = TxnRecordCodec.encode((1L to 3L).map(record)).length
    (FileSystem.readBytes(seg).length >= used + 4096) shouldBe true
    val reopened = SegmentCommitLog(dir, preallocateBytes = 4096)
    reopened.lastVersion shouldBe 3L
    reopened.append(IndexedSeq(record(4)))
    reopened.close()
    FileSystem.readBytes(seg).length shouldBe used + 4096
    SegmentCommitLog(dir).readFrom(1).map(_.version).toList shouldBe (1L to 4L).toList
  }

  test("should zero-fill past a group larger than one step") {
    val dir = OltpTestDirs.newDir("big")
    val log = SegmentCommitLog(dir, preallocateBytes = 64)
    log.append((1L to 20L).map(record))
    log.append(IndexedSeq(record(21)))
    log.close()
    SegmentCommitLog(dir, preallocateBytes = 64).readFrom(1).map(_.version).toList shouldBe
      (1L to 21L).toList
  }

  test("should cut a torn tail on open") {
    val dir = OltpTestDirs.newDir("torn")
    val log = SegmentCommitLog(dir)
    log.append((1L to 2L).map(record))
    log.close()
    val seg   = log.segmentPaths.last
    val end   = TxnRecordCodec.encode((1L to 2L).map(record)).length
    val third = TxnRecordCodec.encode(Seq(record(3)))
    overwrite(seg, end, third.take(third.length - 5))
    val reopened = SegmentCommitLog(dir)
    reopened.lastVersion shouldBe 2L
    reopened.append(IndexedSeq(record(3)))
    reopened.close()
    SegmentCommitLog(dir).readFrom(1).map(_.version).toList shouldBe List(1L, 2L, 3L)
  }

  test("should cut a torn group whose later record reached the disk") {
    val dir = OltpTestDirs.newDir("torn-later")
    val log = SegmentCommitLog(dir)
    log.append((1L to 2L).map(record))
    log.close()
    val seg   = log.segmentPaths.last
    val end   = TxnRecordCodec.encode((1L to 2L).map(record)).length
    val group = TxnRecordCodec.encode((3L to 4L).map(record))
    val first = TxnRecordCodec.encode(Seq(record(3))).length
    // The page holding version 3 was lost; version 4 after it was saved
    overwrite(seg, end + first, group.drop(first))
    val reopened = SegmentCommitLog(dir)
    reopened.lastVersion shouldBe 2L
    reopened.append(IndexedSeq(record(3)))
    reopened.close()
    SegmentCommitLog(dir).readFrom(1).map(_.version).toList shouldBe List(1L, 2L, 3L)
  }

  test("should accept zeros after a rolled segment's records but nothing else") {
    val dir = OltpTestDirs.newDir("rolled")
    val log = SegmentCommitLog(dir, segmentBytes = 300)
    (1L to 6L).foreach(v => log.append(IndexedSeq(record(v))))
    log.close()
    (log.segmentPaths.size > 1) shouldBe true
    val first = log.segmentPaths.head
    FileSystem.appendBytes(first, new Array[Byte](100))
    SegmentCommitLog(dir).readFrom(1).map(_.version).toList shouldBe (1L to 6L).toList
    FileSystem.appendBytes(first, Array[Byte](1))
    intercept[WvletLangException](SegmentCommitLog(dir)).statusCode shouldBe
      StatusCode.CORRUPTED_LOG_RECORD
  }

  test("should refuse to open a log whose earlier segment is damaged") {
    val dir = OltpTestDirs.newDir("damaged")
    val log = SegmentCommitLog(dir, segmentBytes = 300)
    (1L to 6L).foreach(v => log.append(IndexedSeq(record(v))))
    log.close()
    (log.segmentPaths.size > 1) shouldBe true
    val seg   = log.segmentPaths.head
    val bytes = FileSystem.readBytes(seg)
    // A byte in the first record's body
    bytes(20) = (bytes(20) ^ 1).toByte
    FileSystem.writeBytes(seg, bytes)
    intercept[WvletLangException](SegmentCommitLog(dir)).statusCode shouldBe
      StatusCode.CORRUPTED_LOG_RECORD
  }

  test("should refuse an append after close") {
    val dir = OltpTestDirs.newDir("closed")
    val log = SegmentCommitLog(dir)
    log.append(IndexedSeq(record(1)))
    log.close()
    val e = intercept[WvletLangException] {
      log.append(IndexedSeq(record(2)))
    }
    e.statusCode shouldBe StatusCode.UNEXPECTED_STATE
    e.getMessage shouldContain "closed"
    // The refused append wrote no segment
    log.segmentPaths.size shouldBe 1
    SegmentCommitLog(dir).lastVersion shouldBe 1L
  }

  test("should close the segment it opened when opening fails") {
    val fs  = sim.SimFileSystem(scala.util.Random(0), crashRate = 0.0, keepUnsynced = 0.0)
    val dir = wvlet.uni.io.IOPath.parse("/store/log")
    val log = SegmentCommitLog(dir, fs = fs)
    log.append((1L to 2L).map(record))
    log.close()
    val seg = log.segmentPaths.last
    val end = TxnRecordCodec.encode((1L to 2L).map(record)).length
    // A torn tail, which opening zeroes through the segment's handle
    val bytes = fs.readBytes(seg)
    bytes(end) = 1
    fs.writeBytes(seg, bytes)
    fs.failWrites = true
    intercept[wvlet.uni.io.IOOperationException] {
      SegmentCommitLog(dir, fs = fs)
    }
    fs.openHandles shouldBe 0
  }

end SegmentCommitLogTest
