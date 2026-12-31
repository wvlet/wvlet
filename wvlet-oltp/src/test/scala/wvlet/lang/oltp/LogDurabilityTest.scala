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
import wvlet.lang.oltp.sim.SimCrash
import wvlet.lang.oltp.sim.SimFileSystem
import wvlet.uni.io.FileHandle
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.OpenOptions
import wvlet.uni.io.WriteOptions
import wvlet.uni.test.UniTest

import scala.util.Random

/** What a [[LogNode]] and a [[SegmentCommitLog]] keep through a power loss */
class LogDurabilityTest extends UniTest:
  private def records(vs: Range): IndexedSeq[TxnRecord] = vs.map(v =>
    TxnRecord(v.toLong, IndexedSeq(Write(Bytes(s"k${v}"), Some(Bytes("v")))))
  )

  // A power loss keeps only what was synced
  private def disk(): SimFileSystem = SimFileSystem(Random(0), crashRate = 0.0, keepUnsynced = 0.0)

  test("should keep a log node's first log through a power loss") {
    val fs  = disk()
    val dir = IOPath.parse("/nodes/node-0")
    val n   = LogNode(0, dir, fs = fs)
    deliver(n, 0, 0, records(1 to 3)) shouldBe Delivery.Taken(3)
    fs.crash()
    val reopened = LogNode(0, dir, fs = fs)
    reopened.length shouldBe 3L
    reopened.readFrom(1).map(_.version) shouldBe (1L to 3L)
  }

  private def deliver(n: LogNode, epoch: Long, start: Long, rs: IndexedSeq[TxnRecord]): Delivery =
    n.deliver(LogEpoch("log", epoch), LogPart(start, start == 0, 0, rs)).delivery

  private def codeOf(body: => Any): StatusCode =
    intercept[WvletLangException] {
      body
    }.statusCode

  private val nodeDir = IOPath.parse("/nodes/node-0")

  test("should not take a log node that lost its promises for a new one") {
    val fs = disk()
    val n  = LogNode(0, nodeDir, fs = fs)
    deliver(n, 1, 0, records(1 to 3)) shouldBe Delivery.Taken(3)
    n.close()
    val meta  = nodeDir / "node.meta"
    val bytes = fs.readBytes(meta)
    val names = fs.list(nodeDir).map(_.fileName).toSet

    fs.deleteIfExists(meta)
    codeOf(LogNode(0, nodeDir, fs = fs)) shouldBe StatusCode.CORRUPTED_LOG_RECORD
    // Neither damaged bytes nor a file of another version
    Seq(
      "1 1 0 1\n".getBytes,
      bytes.dropRight(3),
      String(bytes, "UTF-8").replace(" 1 1 0 1", " 0 1 0 1").getBytes,
      String(bytes, "UTF-8").replace("log-node 1", "log-node 2").getBytes
    ).foreach { b =>
      fs.writeBytes(meta, b)
      codeOf(LogNode(0, nodeDir, fs = fs)) shouldBe StatusCode.CORRUPTED_LOG_RECORD
    }
    // And its log is still there
    fs.writeBytes(meta, bytes)
    fs.list(nodeDir).map(_.fileName).toSet shouldBe names
    LogNode(0, nodeDir, fs = fs).length shouldBe 3L
  }

  test("should not take a log node whose disk fails for a new one") {
    val dir = OltpTestDirs.newDir("node") / "node-0"
    val n   = LogNode(0, dir)
    deliver(n, 1, 0, records(1 to 3)) shouldBe Delivery.Taken(3)
    n.close()
    // Can't be read, also as root
    val meta = dir / "node.meta"
    FileSystem.atomicReplace(meta, dir / "aside")
    FileSystem.createDirectory(meta)
    val e = intercept[Exception](LogNode(0, dir))
    e.isInstanceOf[WvletLangException] shouldBe false
    FileSystem.deleteRecursively(meta)
    FileSystem.atomicReplace(dir / "aside", meta)
    val back = LogNode(0, dir)
    back.length shouldBe 3L
    back.close()
  }

  test("should keep the disk of a log node, and draw another one for an empty folder") {
    val fs = disk()
    val a  = LogNode(0, nodeDir, fs = fs)
    fs.crash()
    LogNode(0, nodeDir, fs = fs).disk shouldBe a.disk
    LogNode(0, IOPath.parse("/nodes/node-1"), fs = fs).disk shouldNotBe a.disk
  }

  test("should let a log node take records again after a failed sync or write") {
    // The group that fails is in the last segment, or in a new one of its own
    for
      segmentBytes <- Seq(64L << 20, 1L)
      failWrites   <- Seq(false, true)
    do
      val fs = disk()
      val n  = LogNode(0, nodeDir, segmentBytes = segmentBytes, fs = fs)
      deliver(n, 1, 0, records(1 to 2)) shouldBe Delivery.Taken(2)
      if failWrites then
        fs.failWrites = true
      else
        fs.failSyncs = true
      intercept[Exception](deliver(n, 1, 2, records(3 to 3)))
      intercept[Exception](deliver(n, 1, 2, records(3 to 3)))
      fs.failWrites = false
      fs.failSyncs = false
      // The writer doesn't know whether the node has it, and sends it again
      Set[Delivery](Delivery.Taken(3), Delivery.Stale(1, 3)) shouldContain
        deliver(n, 1, 2, records(3 to 3))
      deliver(n, 1, 3, records(4 to 4)) shouldBe Delivery.Taken(4)
      fs.crash()
      LogNode(0, nodeDir, fs = fs).readFrom(1).toList shouldBe records(1 to 4).toList
  }

  test("should keep a log node's memory as its disk is when a replacement fails at any step") {
    (0 until 40).foreach { failAt =>
      val fs = FailingFileSystem()
      val n  = LogNode(0, nodeDir, fs = fs)
      deliver(n, 1, 0, records(1 to 2)) shouldBe Delivery.Taken(2)
      fs.failAfter(failAt)
      val failed =
        try
          deliver(n, 2, 0, records(1 to 3))
          false
        catch
          case _: java.io.IOException =>
            true
      fs.failAfter(-1)
      // Whatever the failed one left, the node takes the log, and has it after a restart
      if failed then
        deliver(n, 2, 0, records(1 to 3))
      deliver(n, 2, 3, records(4 to 4)) shouldBe Delivery.Taken(4)
      n.truncateBefore(LogEpoch("log", 2), 3)
      fs.crash()
      val back = LogNode(0, nodeDir, fs = fs)
      (back.epoch, back.length) shouldBe (2L, 4L)
      back.readFrom(3).toList shouldBe records(3 to 4).toList
    }
  }

  test("should keep a log node's older log until it has the base of the new one") {
    val fs                                           = disk()
    val n                                            = LogNode(0, nodeDir, fs = fs)
    val to                                           = LogEpoch("log", 2)
    def part(start: Long, vs: Range, first: Boolean) =
      n.deliver(to, LogPart(start, first, 4, records(vs))).delivery
    deliver(n, 1, 0, records(1 to 2)) shouldBe Delivery.Taken(2)
    // Nothing says that the archive has what comes before
    part(2, 3 to 4, first = false) shouldBe Delivery.Missing
    part(0, 1 to 3, first = true) shouldBe Delivery.Staged(3)
    (n.epoch, n.length) shouldBe (1L, 2L)
    part(4, 5 to 5, first = false) shouldBe Delivery.Missing
    // A restart drops the parts
    fs.crash()
    val back = LogNode(0, nodeDir, fs = fs)
    (back.epoch, back.length) shouldBe (1L, 2L)
    back.deliver(to, LogPart(3, false, 4, records(4 to 4))).delivery shouldBe Delivery.Missing
    back.deliver(to, LogPart(0, true, 4, records(1 to 3))).delivery shouldBe Delivery.Staged(3)
    back.deliver(to, LogPart(3, false, 4, records(4 to 4))).delivery shouldBe Delivery.Taken(4)
    back.readFrom(1).toList shouldBe records(1 to 4).toList
  }

  test("should refuse requests of another log") {
    val n = LogNode(0, nodeDir, fs = disk())
    deliver(n, 1, 0, records(1 to 2)) shouldBe Delivery.Taken(2)
    val other = LogEpoch("another", 9)
    codeOf(n.seal(other)) shouldBe StatusCode.INVALID_ARGUMENT
    codeOf(n.deliver(other, LogPart(0, true, 0, records(1 to 5)))) shouldBe
      StatusCode.INVALID_ARGUMENT
    codeOf(n.truncateBefore(other, 2)) shouldBe StatusCode.INVALID_ARGUMENT
    (n.promised, n.length, n.readFrom(1).size) shouldBe (1L, 2L, 2)
  }

  test("should keep a new segment log through a power loss") {
    val fs  = disk()
    val dir = IOPath.parse("/store/log")
    SegmentCommitLog(dir, fs = fs).append(records(1 to 5))
    fs.crash()
    SegmentCommitLog(dir, fs = fs).lastVersion shouldBe 5L
  }

  /** What a reopened log shows, and what is committed after it, survives a power loss */
  private def checkReopened(forgetFailedSyncs: Boolean): Unit =
    // The dead process left the group in the last segment, or in a new one of its own
    Seq(64L << 20, 1L).foreach { segmentBytes =>
      Seq(0, 2).foreach { acknowledged =>
        val fs = disk()
        fs.forgetFailedSyncs = forgetFailedSyncs
        def open() = SegmentCommitLog(
          IOPath.parse("/store/log"),
          segmentBytes = segmentBytes,
          fs = fs
        )
        val log = open()
        log.append(records(1 to acknowledged))
        fs.failSyncs = true
        intercept[Exception](log.append(records(acknowledged + 1 to acknowledged + 1)))
        fs.failSyncs = false

        val shown = open().lastVersion
        shown shouldBe acknowledged + 1L
        fs.crash()
        open().lastVersion shouldBe shown

        // Commits after it aren't lost with the name of their segment either
        val next = open()
        next.append(records(acknowledged + 2 to acknowledged + 2))
        fs.crash()
        open().readFrom(1).map(_.version).toList shouldBe (1L to acknowledged + 2L).toList
      }
    }

  test("should keep what a reopened log shows through a power loss, after a kill before the sync") {
    // The OS still has the group to write, as after a kill between its write and its sync
    checkReopened(forgetFailedSyncs = false)
  }

  test("should keep what a reopened log shows through a power loss, after a failed sync") {
    checkReopened(forgetFailedSyncs = true)
  }

  test("should keep commits acknowledged after a restart that followed a failed sync") {
    val fs = disk()
    fs.forgetFailedSyncs = true
    def open() = OltpStore(
      OltpConfig(),
      SegmentCommitLog(IOPath.parse("/store/log"), fs = fs),
      LsmStore.open(IOPath.parse("/store/runs"), fs = fs)
    )
    def commit(s: OltpStore, key: String): Unit =
      val t = s.begin()
      t.put(Bytes(key), Bytes("v"))
      t.commit()
    val failed = open()
    commit(failed, "a")
    fs.failSyncs = true
    intercept[Exception](commit(failed, "b"))
    fs.failSyncs = false
    failed.close()

    // A new process knows nothing of the failure
    val restarted = open()
    commit(restarted, "c")
    restarted.close()
    fs.crash()

    val s = open()
    s.get(Bytes("a"), s.currentVersion) shouldBe Some(Bytes("v"))
    s.get(Bytes("c"), s.currentVersion) shouldBe Some(Bytes("v"))
    s.close()
  }

  test("should cut a group whose sync failed, and keep later ones through a power loss") {
    // The failed group is in the last segment, or in a new one of its own
    Seq(64L << 20, 1L).foreach { segmentBytes =>
      val fs                           = disk()
      def open(cutAfter: Option[Long]) = SegmentCommitLog(
        IOPath.parse("/store/log"),
        segmentBytes = segmentBytes,
        fs = fs,
        cutAfter = cutAfter
      )
      val log = open(None)
      log.append(records(1 to 2))
      fs.failSyncs = true
      intercept[Exception](log.append(records(3 to 4)))
      log.close()
      // A cut that can't be synced fails the open
      intercept[Exception](open(Some(2L)))
      fs.failSyncs = false

      // Never cuts below what was acknowledged
      intercept[WvletLangException](open(Some(5L))).statusCode shouldBe
        StatusCode.CORRUPTED_LOG_RECORD

      val reopened = open(Some(2L))
      reopened.lastVersion shouldBe 2L
      reopened.append(records(3 to 3))
      reopened.close()
      fs.crash()
      open(None).readFrom(1).toList shouldBe records(1 to 3).toList
    }
  }

  test("should leave a log that opens when a crash interrupts a cut of several segments") {
    (0 until 200).foreach { seed =>
      val fs = SimFileSystem(Random(seed), crashRate = 0.2, keepUnsynced = 0.5)
      def open(cutAfter: Option[Long]) = SegmentCommitLog(
        IOPath.parse("/store/log"),
        segmentBytes = 1,
        fs = fs,
        cutAfter = cutAfter
      )
      val log = open(None)
      (1 to 6).foreach(v => log.append(records(v to v)))
      log.close()
      fs.armed = true
      try
        open(Some(2L)).close()
      catch
        case _: SimCrash =>
      fs.armed = false
      fs.crash()
      val versions = open(None).readFrom(1).map(_.version).toList
      versions shouldBe (1L to versions.size.toLong).toList
      (versions.size >= 2) shouldBe true
    }
  }

  test("should keep every acknowledged group of a segment log through crashes in any write") {
    (0 until 300).foreach { seed =>
      val rng                      = Random(seed)
      val fs                       = SimFileSystem(rng, crashRate = 0.05, keepUnsynced = 0.5)
      val dir                      = IOPath.parse("/store/log")
      def open(): SegmentCommitLog = SegmentCommitLog(
        dir,
        segmentBytes = 512,
        fs = fs,
        preallocateBytes = 64
      )
      var acked = 0L
      // Several runs, each ending in a power loss
      (0 until 3).foreach { _ =>
        val log = open()
        (log.lastVersion >= acked) shouldBe true
        log.readFrom(1).map(_.version).toList shouldBe (1L to log.lastVersion).toList
        acked = log.lastVersion
        fs.armed = true
        try
          while true do
            val from = log.lastVersion + 1
            log.append(records(from.toInt until from.toInt + 1 + rng.nextInt(4)))
            acked = log.lastVersion
        catch
          case _: SimCrash =>
        fs.armed = false
        fs.crash()
      }
      val log = open()
      (log.lastVersion >= acked) shouldBe true
      log.readFrom(1).toList shouldBe records(1 to log.lastVersion.toInt).toList
    }
  }

end LogDurabilityTest

/** A disk whose changes of names and whole files fail from the n-th one on, before they happen */
private class FailingFileSystem extends SimFileSystem(Random(0), 0.0, 0.0):
  private var left                  = -1
  def failAfter(changes: Int): Unit = left = changes

  private def change[A](body: => A): A =
    if left == 0 then
      throw java.io.IOException("simulated I/O error")
    if left > 0 then
      left -= 1
    body

  override def writeBytes(path: IOPath, content: Array[Byte], options: WriteOptions): Unit = change(
    super.writeBytes(path, content, options)
  )

  override def openFile(path: IOPath, options: OpenOptions): FileHandle = change(
    super.openFile(path, options)
  )

  override def createDirectory(path: IOPath): Unit      = change(super.createDirectory(path))
  override def deleteRecursively(path: IOPath): Boolean = change(super.deleteRecursively(path))
  override def atomicReplace(source: IOPath, target: IOPath): Unit = change(
    super.atomicReplace(source, target)
  )

  override def syncDirectory(path: IOPath): Unit = change(super.syncDirectory(path))

end FailingFileSystem
