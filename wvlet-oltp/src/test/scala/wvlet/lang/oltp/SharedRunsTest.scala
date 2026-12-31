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
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

class SharedRunsTest extends UniTest:
  private def k(i: Int): Bytes = Bytes(f"key-${i}%05d")

  private class Shared:
    val objects = MemoryObjectStore()
    val archive = LogArchive(objects, ObjectUri("test", "archive"))

    def writer(name: String): ClaimedCheckpoints =
      val (e, c) = archive.claimNext(name)(IndexedSeq("a"))
      ClaimedCheckpoints(objects, ObjectUri("test", "store"), OwnClaims(archive, e, c))

  private def withFolders(body: (IOPath, IOPath) => Unit): Unit =
    val dir = OltpTestDirs.newDir("shared-runs")
    try body(dir / "a", dir / "b")
    finally FileSystem.deleteRecursively(dir)

  private def rows(lsm: LsmStore, v: Long): Vector[(String, String)] =
    def text(b: Bytes) = String(b.unsafeArray, "UTF-8")
    lsm.scan(Bytes(""), None, v).map((a, b) => text(a) -> text(b)).toVector

  /** Adds a run at version `v` with rows of `keys`, in files of a few rows */
  private def add(lsm: LsmStore, v: Long, keys: Range): Unit = lsm.addRun(
    keys.iterator.map(i => Versioned(k(i), v, Some(Bytes(s"v${v}-${i}")))),
    v
  )

  private def publish(lsm: LsmStore, cs: CheckpointStore): Checkpoint = CheckpointPublisher(cs)
    .publish(lsm.current, lsm.flushedVersion)

  private def open(dir: IOPath, cs: CheckpointStore): LsmStore = LsmStore.open(
    dir,
    // Each read fetches its blocks again
    BlockCache(0),
    maxFileBytes = 200,
    shared = cs.latest.map(c => (cs, c))
  )

  test("should open an empty folder from a checkpoint, before and after its files are copied") {
    withFolders { (a, b) =>
      val s   = Shared()
      val cs  = s.writer("a")
      val lsm = open(a, cs)
      add(lsm, 1, 0 until 100)
      add(lsm, 2, 50 until 70)
      publish(lsm, cs)
      val expected = rows(lsm, 2)
      val shape    = lsm.current.runs.map(_.files.size)
      lsm.close()
      shape.last > 1 shouldBe true

      val next   = s.writer("b")
      val opened = open(b, next)
      opened.flushedVersion shouldBe 2L
      opened.current.runs.map(_.files.size) shouldBe shape
      rows(opened, 2) shouldBe expected
      opened.current.runs.flatMap(_.files).exists(_.isInFolder) shouldBe false
      // A stopped copy leaves nothing behind
      opened.copyShared(isStopped = true) shouldBe false
      FileSystem.list(b).map(_.fileName) shouldBe Seq("MANIFEST")
      opened.copyShared(isStopped = false) shouldBe true
      s.objects.resetRequests()
      rows(opened, 2) shouldBe expected
      s.objects.requests shouldBe Map.empty
      // The files that another writer published aren't uploaded again
      add(opened, 3, 0 until 1)
      publish(opened, next).runs.size shouldBe shape.sum + 1
      s.objects.requests.getOrElse("putIfAbsent", 0L) shouldBe 3L
      opened.close()

      // Without the shared storage from now on
      val alone = LsmStore.open(b)
      rows(alone, 2) shouldBe expected
      alone.close()
    }
  }

  test("should go on from a copy that a stop cut short") {
    withFolders { (a, b) =>
      val s   = Shared()
      val cs  = s.writer("a")
      val lsm = open(a, cs)
      add(lsm, 1, 0 until 100)
      publish(lsm, cs)
      val expected = rows(lsm, 1)
      lsm.close()
      val opened = open(b, cs)
      val files  = opened.current.runs.flatMap(_.files)
      files.head.copyToFolder(isStopped = false)
      opened.close()
      val again = open(b, cs)
      again.current.runs.flatMap(_.files).count(_.isInFolder) shouldBe 1
      rows(again, 1) shouldBe expected
      again.close()
      // A store that doesn't share its runs has lost them
      intercept[WvletLangException](LsmStore.open(b)).statusCode shouldBe
        StatusCode.CORRUPTED_DATA_FILE
    }
  }

  test("should keep a folder that is ahead of the checkpoint, and replace one that is behind") {
    withFolders { (a, b) =>
      val s   = Shared()
      val cs  = s.writer("a")
      val lsm = open(a, cs)
      add(lsm, 1, 0 until 10)
      publish(lsm, cs)
      open(b, cs).close()
      add(lsm, 2, 5 until 15)
      val ahead = rows(lsm, 2)
      lsm.close()
      val again = open(a, cs)
      again.flushedVersion shouldBe 2L
      again.current.runs.flatMap(_.files).forall(_.isInFolder) shouldBe true
      rows(again, 2) shouldBe ahead
      publish(again, cs)
      again.close()
      val behind = open(b, cs)
      behind.flushedVersion shouldBe 2L
      rows(behind, 2) shouldBe ahead
      behind.close()
    }
  }

end SharedRunsTest
