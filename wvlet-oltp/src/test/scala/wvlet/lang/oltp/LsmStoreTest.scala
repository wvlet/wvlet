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

class LsmStoreTest extends UniTest:
  private def put(v: Long, kvs: (String, Option[String])*): TxnRecord = TxnRecord(
    v,
    kvs.map((k, x) => Write(Bytes(k), x.map(Bytes(_)))).toIndexedSeq
  )

  private def history = Seq(
    put(1, "a" -> Some("a1"), "b" -> Some("b1")),
    put(2, "a" -> Some("a2"), "c" -> Some("c2")),
    put(3, "b" -> None),
    put(4, "a" -> Some("a4"), "d" -> Some("d4"))
  )

  private def checkReads(lsm: LsmStore): Unit =
    lsm.get(Bytes("a"), 1).map(_.utf8) shouldBe Some("a1")
    lsm.get(Bytes("a"), 3).map(_.utf8) shouldBe Some("a2")
    lsm.get(Bytes("a"), 4).map(_.utf8) shouldBe Some("a4")
    lsm.get(Bytes("b"), 2).map(_.utf8) shouldBe Some("b1")
    lsm.get(Bytes("b"), 3) shouldBe None
    lsm.get(Bytes("c"), 1) shouldBe None
    def scan(v: Long) = lsm.scan(Bytes.empty, None, v).map((k, x) => s"${k.utf8}=${x.utf8}").toList
    scan(2) shouldBe List("a=a2", "b=b1", "c=c2")
    scan(4) shouldBe List("a=a4", "c=c2", "d=d4")
    lsm.scan(Bytes("b"), Some(Bytes("d")), 4).map(_._1.utf8).toList shouldBe List("c")

  test("should read at a version from the memtable") {
    val lsm = LsmStore.inMemory()
    lsm.apply(history)
    checkReads(lsm)
  }

  test("should read at a version across frozen memtables and runs") {
    val lsm = LsmStore.inMemory()
    history.foreach { r =>
      lsm.apply(Seq(r))
      lsm.freezeIfAbove(0) shouldBe true
      if r.version % 2 == 0 then
        lsm.flushOldest()
    }
    lsm.current.runs.size shouldBe 2
    lsm.current.frozen.size shouldBe 2
    checkReads(lsm)
    while lsm.flushOldest().nonEmpty do
      (
    )
    lsm.flushedVersion shouldBe 4L
    checkReads(lsm)
  }

  test("should keep what readers at the oldest snapshot see when compacting") {
    val lsm = LsmStore.inMemory()
    history.foreach { r =>
      lsm.apply(Seq(r))
      lsm.freezeIfAbove(0)
      lsm.flushOldest()
    }
    lsm.compact(minVersion = 2)
    lsm.current.runs.size shouldBe 1
    // Versions at or after 2 read the same; a1 (shadowed at 2) is gone
    lsm.get(Bytes("a"), 2).map(_.utf8) shouldBe Some("a2")
    lsm.get(Bytes("b"), 2).map(_.utf8) shouldBe Some("b1")
    lsm.get(Bytes("a"), 1) shouldBe None
    lsm.apply(Seq(put(5, "e" -> Some("e5"))))
    lsm.freezeIfAbove(0)
    lsm.flushOldest()
    lsm.compact(minVersion = 5)
    // The tombstone of b and the old versions of a are dropped
    lsm.current.runs.head.size shouldBe 4
    lsm.scan(Bytes.empty, None, 5).map(_._1.utf8).toList shouldBe List("a", "c", "d", "e")
  }

  test("should reopen the runs a manifest lists") {
    val dir = OltpTestDirs.newDir("lsm")
    val lsm = LsmStore.open(dir)
    lsm.apply(history.take(2))
    lsm.freezeIfAbove(0)
    lsm.flushOldest()
    lsm.apply(history.drop(2))
    lsm.freezeIfAbove(0)
    lsm.flushOldest()
    lsm.compact(minVersion = 0)
    val reopened = LsmStore.open(dir)
    reopened.flushedVersion shouldBe 4L
    reopened.current.runs.size shouldBe 1
    checkReads(reopened)
  }

end LsmStoreTest
