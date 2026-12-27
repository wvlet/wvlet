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
package wvlet.lang.engine.distributed

import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets

/** Journal behavior outside the model's traces: superseded tasks, other queries, purge */
class QueryJournalTest extends UniTest:
  private val root = ObjectUri("bucket", "exchange")

  private def bytes(s: String): Array[Byte] = s.getBytes(StandardCharsets.UTF_8)

  private def put(store: MemoryObjectStore, task: ProducerTask, attempt: Int): Unit = store.put(
    ExchangePaths.under(root, s"${ExchangePaths.attemptPath(task, attempt)}/seg-000000"),
    bytes("x")
  )

  private def has(store: MemoryObjectStore, task: ProducerTask, attempt: Int): Boolean = store
    .keys
    .exists(_.contains(s"/${ExchangePaths.attemptPath(task, attempt)}/"))

  test("should keep the first record and give it back to a restarted coordinator") {
    val store = MemoryObjectStore()
    val j1    = QueryJournal(store, root, "q1")
    String(j1.record("decision/3", bytes("a")), StandardCharsets.UTF_8) shouldBe "a"
    val j2 = QueryJournal(store, root, "q1")
    String(j2.record("decision/3", bytes("b")), StandardCharsets.UTF_8) shouldBe "a"
    j2.recorded("decision/4") shouldBe None
  }

  test("should number attempts of later epochs above every attempt of earlier ones") {
    val store = MemoryObjectStore()
    val j     = QueryJournal(store, root, "q1")
    j.claimEpoch() shouldBe Some(0)
    j.claimEpoch() shouldBe Some(1)
    j.epochs shouldBe 2
    j.attempt(0, 5) shouldBe 5
    (j.attempt(1, 0) > j.attempt(0, QueryJournal.AttemptsPerEpoch - 1)) shouldBe true
    intercept[IllegalArgumentException](j.attempt(0, QueryJournal.AttemptsPerEpoch))
  }

  test("should sweep every attempt of a superseded task and leave other queries alone") {
    val store = MemoryObjectStore()
    val j     = QueryJournal(store, root, "q1")
    val t0    = ProducerTask("q1", 0, 0)
    val t1    = ProducerTask("q1", 0, 1)
    val other = ProducerTask("q10", 0, 0)
    Seq(1, 2).foreach(a => put(store, t0, a))
    Seq(1, 2).foreach(a => put(store, t1, a))
    put(store, other, 1)
    j.markers.supersede(t0)
    j.markers.commit(t1, 2)
    j.sweep() shouldBe 3
    has(store, t0, 1) shouldBe false
    has(store, t0, 2) shouldBe false
    has(store, t1, 1) shouldBe false
    has(store, t1, 2) shouldBe true
    has(store, other, 1) shouldBe true
  }

  test("should purge only its own query") {
    val store = MemoryObjectStore()
    val j     = QueryJournal(store, root, "q1")
    j.claimEpoch()
    j.record("plan", bytes("p"))
    put(store, ProducerTask("q1", 0, 0), 1)
    put(store, ProducerTask("q10", 0, 0), 1)
    j.purge() shouldBe 2
    // The epochs, so that no coordinator starts on it again
    j.objects().size shouldBe 1
    store.keys.size shouldBe 2
  }

  test("should let only the last coordinator end a query, and none start on it afterwards") {
    val store = MemoryObjectStore()
    val j1    = QueryJournal(store, root, "q1")
    val j2    = QueryJournal(store, root, "q1")
    j1.claimEpoch() shouldBe Some(0)
    j1.isReplaced(0) shouldBe false
    j2.claimEpoch() shouldBe Some(1)
    j1.isReplaced(0) shouldBe true
    j1.claimEnd(0) shouldBe false
    j2.isEnded shouldBe false
    j2.claimEnd(1) shouldBe true
    j2.claimEnd(1) shouldBe false
    j1.isEnded shouldBe true
    j1.claimEpoch() shouldBe None
    j2.purge()
    j1.claimEpoch() shouldBe None
  }

  test("should not end or resume a query whose epochs were deleted") {
    val store           = MemoryObjectStore()
    val Seq(j1, j2, j3) = Seq.fill(3)(QueryJournal(store, root, "q1"))
    j1.claimEpoch() shouldBe Some(0)
    j2.claimEpoch(resuming = true) shouldBe Some(1)
    j2.claimEnd(1) shouldBe true
    j2.purge()
    val deleted = List.newBuilder[String]
    store.beforeRequest =
      (op, uri) =>
        if op == "delete" then
          deleted += uri.key.split('/').last
    j2.deleteEpochs()
    deleted.result() shouldBe List("0", "1", "2")
    // The first coordinator stalled all the while
    j1.isReplaced(0) shouldBe true
    j3.claimEpoch(resuming = true) shouldBe None
    j1.claimEnd(0) shouldBe false
  }

  test("should end a query whose claim landed without an answer") {
    val store =
      new MemoryObjectStore():
        override def putIfAbsent(
            uri: ObjectUri,
            data: Array[Byte],
            contentType: String
        ): Option[String] =
          val v = super.putIfAbsent(uri, data, contentType)
          if data.isEmpty then
            v
          else
            None
    val j1 = QueryJournal(store, root, "q1")
    val j2 = QueryJournal(store, root, "q1")
    j1.claimEpoch() shouldBe Some(0)
    j1.claimEnd(0) shouldBe true
    j2.claimEnd(0) shouldBe false
  }

  test("should reject ids that aren't one path segment") {
    intercept[IllegalArgumentException](QueryJournal(MemoryObjectStore(), root, "a/b"))
    intercept[IllegalArgumentException](
      QueryJournal(MemoryObjectStore(), root, "q1").record("../x", bytes("x"))
    )
  }

end QueryJournalTest
