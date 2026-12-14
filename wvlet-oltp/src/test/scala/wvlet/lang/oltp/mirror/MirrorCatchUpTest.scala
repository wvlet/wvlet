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

  test("should stream a step's records and fail at a gap part-way, before committing it") {
    lagging("catch-up-gap") { (s, sub) =>
      // Version 8 is the second record of the step from 6 to 8
      s.keepArchived(_ != 8)
      val feed = s.store.changeFeed(6, 8)
      feed.next().version shouldBe 7L
      intercept[WvletLangException](feed.next()).statusCode shouldBe StatusCode.CORRUPTED_LOG_RECORD
      intercept[WvletLangException](sub.cut()).statusCode shouldBe StatusCode.CORRUPTED_LOG_RECORD
      sub.version shouldBe Some(6L)
      s.store.pinned.get(sub.pinName) shouldBe Some(6L)
      s.keepArchived(_ => true)
      s.store.changeFeed(2, 9).map(_.version).toSeq shouldBe (3L to 9L)
      sub.cut() shouldBe Some(9L)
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

end MirrorCatchUpTest
