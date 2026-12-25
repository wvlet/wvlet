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
package wvlet.lang.lstore

import wvlet.lang.lstore.CommitResult.*
import wvlet.lang.lstore.KeyValueLog.*
import wvlet.uni.test.UniTest

import scala.collection.mutable

/** A committer waits a jittered time only while other committers' batches keep showing up */
class CommitBackoffTest extends UniTest:
  private class Recorded:
    val waits                 = mutable.ArrayBuffer.empty[Long]
    def sleep(ms: Long): Unit = waits += ms
    def node(s: LogStorage, id: String, backoff: CommitBackoff = CommitBackoff()): Node = Node(
      s,
      id,
      backoff = backoff,
      sleep = sleep
    )

  test("should never wait without another committer") {
    val r = Recorded()
    val a = r.node(MemoryLogStorage(), "a")
    (1 to 5).foreach(i => a.committer.submit(tx(s"t${i}", Seq(put("x", i)))) shouldBe Committed(i))
    r.waits.size shouldBe 0
  }

  test("should wait less than the jitter after another committer's batch") {
    val s  = MemoryLogStorage()
    val ra = Recorded()
    // A long window, so a slow machine still counts the next try as contended
    val a = ra.node(s, "a", CommitBackoff(windowMillis = 60000))
    val b = Recorded().node(s, "b")
    a.committer.submit(tx("t1", Seq(put("x", 1)))) shouldBe Committed(1)
    b.committer.submit(tx("t2", Seq(put("x", 2)))) shouldBe Committed(2)
    ra.waits.size shouldBe 0
    // a's catch-up applies b's batch, so its next try waits
    a.committer.submit(tx("t3", Seq(put("x", 3)))) shouldBe Committed(3)
    a.committer.submit(tx("t4", Seq(put("x", 4)))) shouldBe Committed(4)
    ra.waits.size shouldBe 1
    ra.waits.forall(w => w >= 0 && w < CommitBackoff().jitterMillis) shouldBe true
  }

  test("should wait after a lost race") {
    val s      = MemoryLogStorage()
    val racing = RacingStorage(s)
    val ra     = Recorded()
    val a      = ra.node(racing, "a", CommitBackoff(jitterMillis = 10))
    val b      = Recorded().node(s, "b")
    racing.beforeLogPuts.enqueue(() => b.committer.submit(tx("b1", Seq(put("y", 1)))))
    a.committer.submit(tx("a1", Seq(put("x", 1)))) shouldBe Committed(2)
    a.committer.lostRaces shouldBe 1
    ra.waits.size shouldBe 1
  }

  test("should never wait with CommitBackoff.none") {
    val s  = MemoryLogStorage()
    val ra = Recorded()
    val a  = ra.node(s, "a", CommitBackoff.none)
    val b  = Recorded().node(s, "b")
    a.committer.submit(tx("t1", Seq(put("x", 1))))
    b.committer.submit(tx("t2", Seq(put("x", 2))))
    a.committer.submit(tx("t3", Seq(put("x", 3)))) shouldBe Committed(3)
    ra.waits.size shouldBe 0
  }

  test("should keep committing after a transaction whose conditions can't be checked") {
    val a       = Recorded().node(MemoryLogStorage(), "a")
    val unknown = tx("t1", Seq(put("x", 1)), Seq(LogCondition(99, Nil)))
    val results = a.committer.submitAll(Seq(unknown, tx("t2", Seq(put("x", 2)))))
    results.head shouldMatch { case Conflict(_) =>
    }
    results.last shouldBe Committed(1)
    a.committer.stoppedBy shouldBe None
    // After an accepted one, the error may be of that one
    val b = Recorded().node(MemoryLogStorage(), "b")
    b.committer
      .submitAll(Seq(tx("t2", Seq(put("x", 2))), unknown))
      .collect { case Committed(_) =>
        1
      } shouldBe Nil
    b.committer.stoppedBy.isDefined shouldBe true
  }

end CommitBackoffTest
