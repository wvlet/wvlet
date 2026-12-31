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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.OltpTestDirs
import wvlet.uni.test.UniTest

class MirrorCatchUpTest extends UniTest:
  import MirrorFixture.*

  // A mirror at version 2 whose pin was dropped, and a store at version 9 that archived through 8
  private def lagging(name: String)(body: (ArchivedStore, MirrorSubscriber) => Unit): Unit =
    val s   = ArchivedStore(name)
    val w   = newWarehouse(name)
    val sub = MirrorSubscriber(s.store, w, config.withMaxCatchUpVersions(2))
    try
      commit(s.store, Seq(1L -> Some(10L), 2L -> Some(20L)))
      commit(s.store, Seq(3L -> Some(30L)))
      sub.cut() shouldBe Some(2L)
      s.store.dropPin(sub.pinName)
      (4L to 10L).foreach(k => commit(s.store, Seq(k -> Some(k * 10), (k - 3) -> None)))
      s.archiveThrough(8)
      body(s, sub)
      rows(w) shouldBe storeRows(s.store, 9)
    finally
      s.close()

  test("should catch up from the archive in steps, moving the pin at each") {
    lagging("catch-up") { (s, sub) =>
      // Version 7's segment is gone: the steps to 4 and 6 land, the one to 8 fails
      s.keepArchived(_ != 7)
      val e = intercept[WvletLangException](sub.cut())
      e.statusCode shouldBe StatusCode.CORRUPTED_LOG_RECORD
      sub.version shouldBe Some(6L)
      s.store.pinned.get(sub.pinName) shouldBe Some(6L)
      // A restart resumes from the last step
      s.keepArchived(_ => true)
      sub.cut() shouldBe Some(9L)
      s.store.pinned.get(sub.pinName) shouldBe Some(9L)
      sub.version shouldBe Some(9L)
    }
  }

  test("should re-seed when the archive starts after the mirror's version") {
    lagging("catch-up-expired") { (s, sub) =>
      s.keepArchived(_ > 4)
      sub.cut() shouldBe Some(9L)
      sub.version shouldBe Some(9L)
      s.store.pinned.get(sub.pinName) shouldBe Some(9L)
    }
  }

  test("should copy the tables again after a transaction whose writes are in files") {
    val store = OltpStore.open(OltpTestDirs.newDir("mirror-large"))
    store.memory.spillBytes = 4000
    val w   = newWarehouse("mirror-large")
    val sub = MirrorSubscriber(store, w, config)
    try
      commit(store, (0L until 10L).map(k => k -> Some(k)))
      sub.cut() shouldBe Some(1L)
      commit(store, (5L until 300L).map(k => k -> Option.when(k % 7 > 0)(k * 10)))
      sub.cut() shouldBe Some(2L)
      rows(w) shouldBe storeRows(store, 2)
      // The next cuts take the changes again
      commit(store, Seq(8L -> None, 9L -> Some(1L)))
      sub.cut() shouldBe Some(3L)
      rows(w) shouldBe storeRows(store, 3)
    finally
      store.close()
  }

end MirrorCatchUpTest
