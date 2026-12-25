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

/** The change feed and the log's pins, which keep the records a subscriber still needs */
class LogPinsTest extends UniTest:
  private def put(store: OltpStore, k: Long): Long =
    val tx = store.begin()
    tx.put(Bytes.ofLong(k), Bytes.ofLong(k * 10))
    tx.commit()

  private def expired(store: OltpStore, from: Long): Boolean =
    try
      store.changes(from, store.currentVersion)
      false
    catch
      case e: WvletLangException if e.statusCode == StatusCode.VERSION_EXPIRED =>
        true

  // Flushes and truncation run in the background
  private def eventually(cond: => Boolean): Boolean =
    var tries = 0
    while !cond && tries < 200 do
      Thread.sleep(20)
      tries += 1
    cond

  // One log segment per append and a sorted run per commit, so flushes truncate the log at once
  private def openSmall(dir: wvlet.uni.io.IOPath): OltpStore = OltpStore(
    OltpConfig().withMemtableBytes(1),
    SegmentCommitLog(dir.resolve("log"), segmentBytes = 1),
    LsmStore.open(dir.resolve("runs")),
    pins = LogPins.open(dir.resolve("pins"))
  )

  test("should return the transactions between two versions") {
    val store = OltpStore.inMemory()
    try
      (1L to 5L).foreach(put(store, _))
      store.changes(1, 4).map(_.version) shouldBe Seq(2L, 3L, 4L)
      store.changes(3, 3) shouldBe Seq.empty
      store.changes(4, 5).head.writes.head.key shouldBe Bytes.ofLong(5)
      intercept[WvletLangException](store.changes(2, 9)).statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
    finally
      store.close()
  }

  test("should keep the log after a pin across flushes and restarts, until it is dropped") {
    val dir   = OltpTestDirs.newDir("pins")
    val store = openSmall(dir)
    store.pin("sub", 1)
    (1L to 30L).foreach(put(store, _))
    // Without the pin, the flushes would truncate the log
    eventually(store.stats.runs > 0 || store.stats.lsm.flushedVersion > 1)
    store.changes(1, 30).size shouldBe 29
    store.close()

    val reopened = openSmall(dir)
    try
      reopened.pinned shouldBe Map("sub" -> 1L)
      (31L to 40L).foreach(put(reopened, _))
      reopened.changes(1, 40).size shouldBe 39
      reopened.pin("sub", 35)
      reopened.changes(35, 40).size shouldBe 5
      reopened.dropPin("sub")
      reopened.pinned shouldBe Map.empty
      (41L to 60L).foreach(put(reopened, _))
      eventually(expired(reopened, 35)) shouldBe true
    finally
      reopened.close()
  }

  test("should reject an invalid pin name") {
    val store = OltpStore.inMemory()
    try
      intercept[WvletLangException](store.pin("a b", 1)).statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
    finally store.close()
  }

end LogPinsTest
