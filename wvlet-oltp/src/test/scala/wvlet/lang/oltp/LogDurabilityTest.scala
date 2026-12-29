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
import wvlet.uni.io.IOPath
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
    n.deliver(0, 0, records(1 to 3)) shouldBe Delivery.Taken(3)
    fs.crash()
    val reopened = LogNode(0, dir, fs = fs)
    reopened.length shouldBe 3L
    reopened.readFrom(1).map(_.version) shouldBe (1L to 3L)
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
