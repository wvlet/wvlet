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
import wvlet.uni.test.UniTest

import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class LogArchiveTest extends UniTest:
  private def records(vs: Range): IndexedSeq[TxnRecord] = vs.map(v =>
    TxnRecord(v.toLong, IndexedSeq(Write(Bytes(s"k${v}"), Some(Bytes("v")))))
  )

  test("should continue from the archive's end when a writer starts behind it") {
    val a = LogArchive(MemoryObjectStore(), ObjectUri("test", "archive"))
    a.write(0, records(1 to 10)) shouldBe 10L
    // A writer that recovered from a node truncated only through 5
    a.write(5, records(6 to 12)) shouldBe 10L
    a.write(10, records(11 to 12)) shouldBe 12L
    a.lastVersion shouldBe 12L
    a.read(1, 12).map(_.version).toSeq shouldBe (1L to 12L)
  }

  test("should read versions across segments") {
    val a = LogArchive(MemoryObjectStore(), ObjectUri("test", "archive"))
    a.write(0, records(1 to 4)) shouldBe 4L
    a.write(4, records(5 to 6)) shouldBe 6L
    a.read(3, 6).map(_.version).toSeq shouldBe (3L to 6L)
  }

  // Segments of versions 1-2, 3-4, and 5-6
  private def threeSegments(objects: MemoryObjectStore): LogArchive =
    val a = LogArchive(objects, ObjectUri("test", "archive"))
    a.write(0, records(1 to 2))
    a.write(2, records(3 to 4))
    a.write(4, records(5 to 6))
    a

  private def segment(first: Long): ObjectUri = ObjectUri("test", f"archive/segments/${first}%020d")

  private def statusOf(body: => Unit): StatusCode =
    try
      body
      fail("Expected a failure")
    catch
      case e: WvletLangException =>
        e.statusCode

  test("should decode only the segments a read reaches") {
    val objects = MemoryObjectStore()
    val a       = threeSegments(objects)
    objects.resetRequests()
    val it = a.read(2, 3)
    objects.requests.get("get") shouldBe None
    it.map(_.version).toSeq shouldBe Seq(2L, 3L)
    objects.requests("get") shouldBe 2L
  }

  test("should expire a read when the archive starts after its first version") {
    val objects = MemoryObjectStore()
    val a       = threeSegments(objects)
    objects.delete(segment(1))
    statusOf(a.read(2, 6)) shouldBe StatusCode.VERSION_EXPIRED
    a.read(3, 6).map(_.version).toSeq shouldBe (3L to 6L)
    objects.delete(segment(3))
    objects.delete(segment(5))
    statusOf(a.read(5, 6)) shouldBe StatusCode.VERSION_EXPIRED
  }

  test("should fail a read at a missing segment or past the archive's end") {
    val objects = MemoryObjectStore()
    val a       = threeSegments(objects)
    objects.delete(segment(3))
    statusOf(a.read(1, 6).toSeq) shouldBe StatusCode.CORRUPTED_LOG_RECORD
    a.read(1, 2).map(_.version).toSeq shouldBe Seq(1L, 2L)
    statusOf(a.read(5, 7).toSeq) shouldBe StatusCode.CORRUPTED_LOG_RECORD
  }

  test("should archive a long log in several segments") {
    val a  = LogArchive(MemoryObjectStore(), ObjectUri("test", "archive"), segmentBytes = 100)
    val rs = records(1 to 10)
    // At least one record, even when it is larger
    LogArchive(MemoryObjectStore(), ObjectUri("test", "archive"), 1).write(0, rs) shouldBe 1L
    val size = TxnRecordCodec.encodedSize(rs.head)
    val n    = 100L / size
    a.write(0, rs) shouldBe n
    a.write(n, rs.drop(n.toInt)) shouldBe 2 * n
    a.read(1, 2 * n).toList shouldBe rs.take(2 * n.toInt).toList
  }

  test("should not download the newest segment again to learn where it ends") {
    val objects = MemoryObjectStore()
    val a       = LogArchive(objects, ObjectUri("test", "archive"))
    a.write(0, records(1 to 4))
    a.write(4, records(5 to 6))
    a.write(6, records(7 to 8))
    a.lastVersion shouldBe 8L
    objects.requests.get("get") shouldBe None
    // Another writer's segment is read once
    val b = LogArchive(objects, ObjectUri("test", "archive"))
    b.write(8, records(9 to 9)) shouldBe 9L
    a.write(8, records(9 to 12)) shouldBe 9L
    objects.requests("get") shouldBe 2L
    a.write(9, records(10 to 12)) shouldBe 12L
    objects.requests("get") shouldBe 2L
  }

  private val claim = EpochClaim("log", "w", "1", IndexedSeq("a", "b", "c"))

  test("should keep the changes that several threads make to a writer's claims") {
    val a    = LogArchive(MemoryObjectStore(), ObjectUri("test", "archive"))
    val c    = claim.withCheckpoints(IndexedSeq("x"))
    val next = c.withMembers(IndexedSeq("a", "b", "d")).withCheckpoints(IndexedSeq("x", "y"))
    a.claim(1, c) shouldBe true
    val own = OwnClaims(a, 1, c)
    own.take(_.withMembers(next.members)) shouldBe true
    own.take(_.withCheckpoints(next.checkpoints)) shouldBe true
    // Nothing to change
    own.take(_.withMembers(next.members)) shouldBe true
    a.latestEpoch shouldBe 3L
    a.claimOf(3) shouldBe next
    // The next writer starts from both
    val (e, taken) = a.claimNext("v")(IndexedSeq.empty)
    (e, taken.members, taken.checkpoints) shouldBe (4L, next.members, next.checkpoints)
    own.isReplaced shouldBe false
    own.take(_.withCheckpoints(IndexedSeq.empty)) shouldBe false
    own.isReplaced shouldBe true
    own.last shouldBe next
    a.claimOf(4) shouldBe taken
  }

  test("should find out whether a claim was made before the next change") {
    val objects = MemoryObjectStore()
    val a       = LogArchive(objects, ObjectUri("test", "archive"))
    a.claim(1, claim) shouldBe true
    val own     = OwnClaims(a, 1, claim)
    val members = IndexedSeq("a", "b", "d")
    // The claim is made, and its answer is lost
    objects.afterWrite = (_, _) => throw java.io.IOException("lost")
    intercept[java.io.IOException](own.take(_.withMembers(members)))
    objects.afterWrite = (_, _) => ()
    own.last shouldBe claim
    // Another writer comes after it, and another thread's change is the one that notices
    a.claimNext("v")(IndexedSeq.empty)._1 shouldBe 3L
    own.take(_.withCheckpoints(IndexedSeq("x"))) shouldBe false
    own.last.members shouldBe members

    // The claim isn't made, and another writer takes its number
    val b = LogArchive(objects, ObjectUri("test", "other"))
    b.claim(1, claim) shouldBe true
    val late = OwnClaims(b, 1, claim)
    objects.beforeRequest = (_, _) => throw java.io.IOException("unreachable")
    intercept[java.io.IOException](late.take(_.withMembers(members)))
    objects.beforeRequest = (_, _) => ()
    b.claimNext("v")(IndexedSeq.empty)._1 shouldBe 2L
    late.take(_.withMembers(members)) shouldBe false
    late.last.members shouldBe claim.members
  }

  test("should delete the oldest segments, and keep the last one") {
    val a = threeSegments(MemoryObjectStore())
    a.deleteThrough(3)
    statusOf(a.read(2, 6)) shouldBe StatusCode.VERSION_EXPIRED
    a.read(3, 6).map(_.version).toSeq shouldBe (3L to 6L)
    a.deleteThrough(100)
    a.read(5, 6).map(_.version).toSeq shouldBe Seq(5L, 6L)
    a.lastVersion shouldBe 6L
  }

  test("should expire a read whose next segment was deleted meanwhile") {
    val a  = threeSegments(MemoryObjectStore())
    val it = a.read(1, 6)
    it.next().version shouldBe 1L
    a.deleteThrough(4)
    statusOf(it.toSeq) shouldBe StatusCode.VERSION_EXPIRED
  }

  private def claimBy(writer: String) = EpochClaim("g", writer, s"t-${writer}", IndexedSeq("d"))

  test("should keep the pins and the checkpoints of a claim") {
    val a = LogArchive(MemoryObjectStore(), ObjectUri("test", "archive"))
    val c = claimBy("a").withPins(Map("m:1" -> 5L, "n" -> 0L)).withCheckpoints(IndexedSeq("c"))
    a.claim(1, c) shouldBe true
    a.claimOf(1) shouldBe c
    // The next writer starts from them
    a.claimNext("b")(Vector.empty)._2.pins shouldBe c.pins
  }

  test("should not let a writer that slept take a number whose claim was deleted") {
    val a     = LogArchive(MemoryObjectStore(), ObjectUri("test", "archive"))
    val slept = (1 to 2).map { e =>
      val c = claimBy(s"w${e}")
      a.claim(e, c) shouldBe true
      OwnClaims(a, e, c)
    }
    (3 to 9).foreach(e => a.claim(e, claimBy(s"w${e}")) shouldBe true)
    a.deleteClaimsBefore(8)
    // Its own claim is gone
    slept(1).take(_.withPins(Map("p" -> 1L))) shouldBe false
    slept(1).isReplaced shouldBe true
    // The first claim of a log can't be made again either
    a.claim(1, claimBy("late")) shouldBe false
    a.latestEpoch shouldBe 9L
  }

  test("should not take a deleted number that a writer checked before the deletion") {
    val objects = MemoryObjectStore()
    val a       = LogArchive(objects, ObjectUri("test", "archive"))
    val first   = claimBy("w1")
    a.claim(1, first) shouldBe true
    val slept = OwnClaims(a, 1, first)
    // The others claim and clean up after it found its own claim, and before it puts the next one
    var isHeld = true
    objects.beforeRequest =
      (name, uri) =>
        if isHeld && name == "putIfAbsent" then
          isHeld = false
          (2 to 9).foreach(e => a.claim(e, claimBy(s"w${e}")) shouldBe true)
          a.deleteClaimsBefore(8)
    slept.take(_.withPins(Map("p" -> 1L))) shouldBe false
    slept.isReplaced shouldBe true
  }

  test("should not take a claim that another late writer left for its own") {
    val a     = LogArchive(MemoryObjectStore(), ObjectUri("test", "archive"))
    val first = claimBy("w1")
    a.claim(1, first) shouldBe true
    val second = claimBy("w2")
    a.claim(2, second) shouldBe true
    (3 to 9).foreach(e => a.claim(e, claimBy(s"w${e}")) shouldBe true)
    a.deleteClaimsBefore(8)
    // What the first writer puts when it wakes up right after the deletion
    a.store.putIfAbsent(ObjectUri("test", f"archive/epochs/${2}%020d"), "late".getBytes)
    OwnClaims(a, 2, second).take(_.withPins(Map("p" -> 1L))) shouldBe false
  }

  test("should keep the archived records after the lowest pin, and the newest claims") {
    val a = threeSegments(MemoryObjectStore())
    val c = claimBy("w1")
    a.claim(1, c) shouldBe true
    val claims = OwnClaims(a, 1, c, keptClaims = 2)
    claims.take(_.withPins(Map("low" -> 2L, "high" -> 5L))) shouldBe true
    claims.deleteOld(6)
    a.read(3, 6).map(_.version).toSeq shouldBe (3L to 6L)
    statusOf(a.read(2, 6)) shouldBe StatusCode.VERSION_EXPIRED
    (3 to 5).foreach(v => claims.take(_.withPins(Map("low" -> v.toLong))) shouldBe true)
    claims.deleteOld(6)
    statusOf(a.read(3, 6)) shouldBe StatusCode.VERSION_EXPIRED
    a.read(5, 6).map(_.version).toSeq shouldBe Seq(5L, 6L)
    // Claims 3 to 5 are left, and the writer goes on
    a.store.list(ObjectUri("test", "archive/epochs/")).size shouldBe 3
    claims.take(_.withPins(Map.empty)) shouldBe true
  }

  test("should say whether a writer was replaced while another thread takes a claim") {
    val objects = MemoryObjectStore()
    val a       = LogArchive(objects, ObjectUri("test", "archive"))
    val c       = claimBy("w1")
    a.claim(1, c) shouldBe true
    val claims  = OwnClaims(a, 1, c)
    val held    = CountDownLatch(1)
    val release = CountDownLatch(1)
    objects.beforeRequest =
      (name, _) =>
        if name == "putIfAbsent" then
          held.countDown()
          release.await()
    val taker = Thread { () =>
      claims.take(_.withPins(Map("p" -> 1L)))
      ()
    }
    taker.start()
    try
      held.await(10, TimeUnit.SECONDS) shouldBe true
      val answer = CompletableFuture[Boolean]()
      Thread { () =>
        answer.complete(claims.isReplaced)
        ()
      }.start()
      answer.get(10, TimeUnit.SECONDS) shouldBe false
    finally
      release.countDown()
      taker.join()
  }

end LogArchiveTest
