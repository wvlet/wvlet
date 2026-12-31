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
import wvlet.uni.io.FileSystem
import wvlet.uni.test.UniTest

class ClaimedCheckpointsTest extends UniTest:
  private val key = Bytes("k")

  private class Shared:
    val objects = MemoryObjectStore()
    val archive = LogArchive(objects, ObjectUri("test", "archive"))

    /** A writer that takes over, with its claims */
    def writer(name: String): (ClaimedCheckpoints, OwnClaims) =
      val (e, c) = archive.claimNext(name)(IndexedSeq("a"))
      val claims = OwnClaims(archive, e, c)
      (ClaimedCheckpoints(objects, ObjectUri("test", "store"), claims), claims)

  private def upload(cs: CheckpointStore, v: Long): Checkpoint = Checkpoint(
    v,
    v,
    IndexedSeq(cs.publishRun(Iterator(Versioned(key, v, Some(Bytes(s"v${v}")))), v))
  )

  private def publish(cs: CheckpointStore, v: Long): Checkpoint =
    val c = upload(cs, v)
    cs.publish(c)
    c

  /** Reads the row of every kept checkpoint from its run */
  private def rows(cs: CheckpointStore): IndexedSeq[String] = cs
    .versions
    .map { v =>
      ClientReplica(cs, cs.read(v)).get(key, v).fold("none")(b => String(b.unsafeArray, "UTF-8"))
    }

  private def fenced(body: => Any): Unit =
    intercept[WvletLangException](body).statusCode shouldBe StatusCode.LOG_FENCED

  test("should keep the files of a large transaction until a checkpoint has it") {
    val s   = Shared()
    val dir = OltpTestDirs.newDir("txn-files")
    try
      def file(): RunFile =
        RunFile
          .write(
            Iterator(Versioned(key, 0, Some(Bytes("large")))),
            0,
            dir,
            BlockCache(),
            suffix = RunFile.txnSuffix
          )
          .head
      val (a, _)    = s.writer("a")
      val files     = Seq(file(), file())
      val committed = a.publishTxnFiles(files.take(1))
      val failed    = a.publishTxnFiles(files.drop(1))
      publish(a, 3)
      // The log may have both, as far as the writer knows
      a.collect(3).runs shouldBe Nil
      a.keepTxnFiles(committed, 4)
      a.dropTxnFiles(failed)
      a.collect(3).runs shouldBe failed

      // The next writer finds it in the log
      val (b, _) = s.writer("b")
      b.keepTxnFiles(committed, 4)
      b.collect(3).runs shouldBe Nil
      publish(b, 4)
      b.collect(4).runs.contains(committed.head) shouldBe true
      files.foreach(_.close())
    finally
      FileSystem.deleteRecursively(dir)
    end try
  }

  test("should hand the kept checkpoints to the next writer") {
    val s      = Shared()
    val (a, _) = s.writer("a")
    a.latest shouldBe None
    publish(a, 3)
    val c      = publish(a, 7)
    val (b, _) = s.writer("b")
    b.latest shouldBe Some(c)
    b.versions shouldBe IndexedSeq(3L, 7L)
    // The new writer deletes what the older one made, once no checkpoint needs it
    b.collect(7).checkpoints shouldBe Seq(3L)
    b.runNames shouldBe c.runs.map(_.name)
    rows(b) shouldBe IndexedSeq("v7")
  }

  test("should keep a replaced writer in the middle of a publish from changing anything") {
    val s      = Shared()
    val (a, _) = s.writer("a")
    publish(a, 3)
    val late   = upload(a, 5)
    val (b, _) = s.writer("b")
    publish(b, 6)
    fenced(a.publish(late))
    b.versions shouldBe IndexedSeq(3L, 6L)
    rows(b) shouldBe IndexedSeq("v3", "v6")
    // What it left is swept
    b.collect(0)
    b.runNames.size shouldBe 2
    rows(b) shouldBe IndexedSeq("v3", "v6")
  }

  test("should delete nothing of the new writer in a collection that began before it") {
    val s      = Shared()
    val (a, _) = s.writer("a")
    publish(a, 3)
    publish(a, 5)
    // Another writer takes over and publishes after a's claim, just before a deletes
    var next    = Option.empty[ClaimedCheckpoints]
    val claimed = s.archive.latestEpoch + 1
    s.objects.afterWrite =
      (_, _) =>
        if next.isEmpty && s.archive.latestEpoch == claimed then
          s.objects.afterWrite = (_, _) => ()
          val (b, _) = s.writer("b")
          next = Some(b)
          publish(b, 8)
    a.collect(5).checkpoints shouldBe Seq(3L)
    val b = next.get
    b.versions shouldBe IndexedSeq(5L, 8L)
    rows(b) shouldBe IndexedSeq("v5", "v8")
    // Later ones delete nothing of it either, and a publish finds out
    val before = b.runNames.toSet
    a.collect(8).runs shouldBe Nil
    b.runNames.toSet shouldBe before
    fenced(publish(a, 9))
    rows(b) shouldBe IndexedSeq("v5", "v8")
  }

  test("should keep the runs of a checkpoint whose claim lost its answer") {
    val s           = Shared()
    val (a, claims) = s.writer("a")
    publish(a, 3)
    val c = upload(a, 5)
    s.objects.afterWrite =
      (_, u) =>
        if u.key.contains("epochs/") then
          throw java.io.IOException("lost")
    intercept[java.io.IOException](a.publish(c))
    s.objects.afterWrite = (_, _) => ()
    claims.last.checkpoints.size shouldBe 1
    a.collect(0).runs shouldBe Nil
    rows(a) shouldBe IndexedSeq("v3", "v5")
    val (b, _) = s.writer("b")
    rows(b) shouldBe IndexedSeq("v3", "v5")
  }

end ClaimedCheckpointsTest
