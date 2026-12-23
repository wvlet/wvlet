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
package wvlet.lang.oltp.mirror

import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.oltp.OltpStore
import wvlet.uni.test.UniTest

import java.io.IOException
import java.util.concurrent.atomic.AtomicInteger

/** A mirror whose L-Store database is on an object store, where a commit is a conditional create */
class MirrorObjectStoreTest extends UniTest:
  import MirrorFixture.*

  // A bucket per test: a store is registered for its whole bucket
  private def withMirror(bucket: String)(
      body: (OltpStore, MemoryObjectStore, LogWarehouse) => Unit
  ): Unit =
    val objects = MemoryObjectStore()
    LogDatabases.setStore(s"s3://${bucket}", objects)
    val root  = s"s3://${bucket}/jobs"
    val store = OltpStore.inMemory()
    try body(store, objects, new LogWarehouse(root, LogWarehouse.openOrCreate(root)))
    finally store.close()

  private def isLog(key: String): Boolean = key.startsWith("jobs/log/")

  test("should mirror into an object store, and resume there") {
    withMirror("oltp-mirror-cut") { (store, _, w) =>
      commit(store, Seq(1L -> Some(10L), 2L -> Some(20L)))
      MirrorSubscriber(store, w, config).cut() shouldBe Some(1L)
      commit(store, Seq(1L -> None, 2L -> Some(21L), 3L -> Some(30L)))
      val again = MirrorSubscriber(
        store,
        new LogWarehouse(w.root, LogWarehouse.open(w.root)),
        config
      )
      again.resume() shouldBe Some(1L)
      again.cut() shouldBe Some(2L)
      rows(w) shouldBe storeRows(store, 2)
    }
  }

  test("should apply a cut once when the answer to its commit is lost") {
    withMirror("oltp-mirror-lost") { (store, objects, w) =>
      val sub = MirrorSubscriber(store, w, config.noCompactAt())
      commit(store, Seq(1L -> Some(10L)))
      sub.cut() shouldBe Some(1L)
      commit(store, Seq(1L -> Some(11L), 2L -> Some(20L)))
      val head = w.catalog.head
      var lost = 0
      objects.afterWrite =
        (call, uri) =>
          if call == "putIfAbsent" && isLog(uri.key) && lost == 0 then
            lost += 1
            throw IOException("lost answer")
      sub.cut() shouldBe Some(2L)
      lost shouldBe 1
      w.catalog.head shouldBe head + 1
      rows(w) shouldBe storeRows(store, 2)
      store.pinned shouldBe Map(sub.pinName -> 2L)
    }
  }

  // Makes the next commit land without its answer, and then the next `reads` log requests fail
  private def loseCommit(objects: MemoryObjectStore, reads: Int): AtomicInteger =
    val left = AtomicInteger(-1)
    objects.afterWrite =
      (call, uri) =>
        if call == "putIfAbsent" && isLog(uri.key) && left.compareAndSet(-1, reads) then
          throw IOException("lost answer")
    objects.beforeRequest =
      (_, uri) =>
        if isLog(uri.key) && left.get() > 0 then
          left.decrementAndGet()
          throw IOException("unreachable")
    left

  test("should find that a cut landed when its commit's result is unknown") {
    withMirror("oltp-mirror-unknown") { (store, objects, w) =>
      val sub = MirrorSubscriber(store, w, config.noCompactAt())
      commit(store, Seq(1L -> Some(10L)))
      sub.cut() shouldBe Some(1L)
      commit(store, Seq(1L -> Some(11L), 2L -> Some(20L)))
      val head = w.catalog.head
      // The put and 9 reads are the committer's 10 tries, after which the result is unknown
      val left = loseCommit(objects, 9)
      sub.cut() shouldBe Some(2L)
      left.get() shouldBe 0
      w.catalog.head shouldBe head + 1
      rows(w) shouldBe storeRows(store, 2)
      store.pinned shouldBe Map(sub.pinName -> 2L)
    }
  }

  test("should go on after a cut that landed but failed in an outage") {
    withMirror("oltp-mirror-outage") { (store, objects, w) =>
      val sub = MirrorSubscriber(store, w, config.noCompactAt())
      commit(store, Seq(1L -> Some(10L)))
      sub.cut() shouldBe Some(1L)
      commit(store, Seq(1L -> Some(11L), 2L -> Some(20L)))
      val head = w.catalog.head
      val left = loseCommit(objects, Int.MaxValue)
      intercept[IOException](sub.cut())
      // The log still holds the changes of the cut whose result nobody saw
      store.pinned shouldBe Map(sub.pinName -> 1L)
      left.set(0)
      commit(store, Seq(2L -> None, 3L -> Some(30L)))
      sub.cut() shouldBe Some(3L)
      w.catalog.head shouldBe head + 2
      rows(w) shouldBe storeRows(store, 3)
      store.pinned shouldBe Map(sub.pinName -> 3L)
    }
  }

end MirrorObjectStoreTest
