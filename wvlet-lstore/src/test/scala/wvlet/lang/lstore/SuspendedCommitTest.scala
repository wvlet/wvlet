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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.lstore.CommitResult.*
import wvlet.lang.lstore.KeyValueLog.*
import wvlet.uni.test.UniTest

/** A process suspended in a commit while others truncate the log acknowledges nothing */
class SuspendedCommitTest extends UniTest:
  private val fiveDays = 5L * 24 * 3600 * 1000

  /**
    * Submits a transaction in a process that is suspended at its `at`th clock read or log request;
    * returns the result, or None when the commit took fewer steps
    */
  private def submitSuspended(at: Int, truncate: Boolean): Option[(CommitResult, LogStorage)] =
    val mem    = MemoryLogStorage()
    var steps  = -1
    var offset = 0L
    def step() =
      if steps >= 0 then
        steps += 1
        if steps == at then
          offset = fiveDays
          if truncate then
            val other = Node(mem, "other")
            (2 to 6).foreach(i => other.committer.submit(tx(s"o${i}", Seq(put("x", i)))))
            LogTruncationMarks.put(mem, 6)
            (1L to 5L).foreach(seq => mem.delete(LogStorage.logPath(seq)))
    val storage =
      new LogStorage:
        export mem.{read as _, putIfAbsent as _, *}
        override def read(path: String): Option[Array[Byte]] =
          step()
          mem.read(path)
        override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
          step()
          mem.putIfAbsent(path, bytes)
    def clock(): Long =
      step()
      System.currentTimeMillis() + offset
    val state     = LogState((_, _) => ())
    val follower  = Follower(storage, state, clock = () => clock())
    val committer = Committer(
      storage,
      follower,
      (_, _, _) => None,
      clock = () => clock(),
      backoff = CommitBackoff.none
    )
    committer.submit(tx("first", Seq(put("x", 1)))) shouldBe Committed(1)
    steps = 0
    val result = committer.submit(tx("late", Seq(put("x", 100))))
    Option.when(steps >= at)(result -> mem)

  end submitSuspended

  test("should not acknowledge a commit whose name was deleted, wherever it was suspended") {
    val runs =
      Iterator.from(1).map(submitSuspended(_, truncate = true)).takeWhile(_.isDefined).flatten
    val n =
      runs
        .map { (result, storage) =>
          result shouldMatch { case Unknown("late", Some(_)) =>
          }
          storage.read(LogStorage.logPath(2)) shouldBe None
        }
        .size
    (n >= 5) shouldBe true
  }

  test("should commit after a suspension when nothing was truncated") {
    (1 to 5).foreach { at =>
      submitSuspended(at, truncate = false).map(_._1) shouldBe Some(Committed(2))
    }
  }

  test("should not follow a batch that was put under a deleted name") {
    val mem    = MemoryLogStorage()
    var offset = 0L
    val state  = LogState((_, _) => ())
    val idle   = Follower(mem, state, clock = () => System.currentTimeMillis() + offset)
    val other  = Node(mem, "other")
    other.committer.submit(tx("o1", Seq(put("x", 1)))) shouldBe Committed(1)
    idle.catchUp() shouldBe 1L
    val second = LogStorage.logPath(2)
    (2 to 6).foreach(i => other.committer.submit(tx(s"o${i}", Seq(put("x", i)))))
    LogTruncationMarks.put(mem, 6)
    (1L to 5L).foreach(seq => mem.delete(LogStorage.logPath(seq)))
    offset = fiveDays
    val late = LogBatch("late", "late", System.currentTimeMillis() + offset, Nil)
    mem.putIfAbsent(second, LogBatchCodec.encode(late)) shouldBe true
    val e = intercept[WvletLangException](idle.catchUp())
    e.statusCode shouldBe StatusCode.UNEXPECTED_STATE
    state.appliedSeq shouldBe 1L
  }

  test("should delete a batch of its own on a branch, but none of its parent") {
    val mem    = MemoryLogStorage()
    val branch = BranchLogStorage(mem, "branches/b/1/", 3, mem)
    val paths  = Seq(LogStorage.logPath(4), LogStorage.rootPath(4))
    paths.foreach { p =>
      // The parent has a version 4 of its own
      mem.putIfAbsent(p, Array[Byte](1)) shouldBe true
      branch.putIfAbsent(p, Array[Byte](1)) shouldBe true
      branch.delete(p)
    }
    mem.list("branches/") shouldBe Nil
    paths.forall(p => mem.read(p).isDefined) shouldBe true
    // A root up to the fork is the parent's, wherever it was written
    branch.putIfAbsent(LogStorage.rootPath(3), Array[Byte](1)) shouldBe true
    branch.delete(LogStorage.rootPath(3))
    mem.read(LogStorage.rootPath(3)) shouldBe None
    mem.putIfAbsent(LogStorage.logPath(3), Array[Byte](1)) shouldBe true
    intercept[WvletLangException](branch.delete(LogStorage.logPath(3))).statusCode shouldBe
      StatusCode.INVALID_ARGUMENT
  }

end SuspendedCommitTest
