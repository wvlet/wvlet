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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.engine.catalog.lstore.CatalogCondition.NoPathChangeSince
import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*

class LazyWorkspaceChunksTest extends UniTest:
  /** Records the paths read */
  private class RecordingStorage extends MemoryLogStorage:
    val reads = ConcurrentLinkedQueue[String]()

    override def read(path: String): Option[Array[Byte]] =
      reads.add(path)
      super.read(path)

  // A catalog with workspace `docs` of paths p00 to p11, in a root of 4 chunks of 3 paths
  private def written(): (RecordingStorage, LogCatalog, LogId, Seq[WorkspaceChunk]) =
    val storage = RecordingStorage()
    val c       = LogCatalog.create(storage)
    c.rootChunkPaths = 3
    c.commit(Seq(CreateWorkspace("docs", Map.empty)))
    val w = c.latest.tableId("docs").get
    put(c, w, 1, (0 until 12).map(i => f"p${i}%02d")*)
    (storage, c, w, c.compact().get.state.workspaces(w))

  private def put(c: LogCatalog, w: LogId, n: Int, paths: String*): Unit = put(c, w, n, Nil, paths*)

  private def put(
      c: LogCatalog,
      w: LogId,
      n: Int,
      conditions: Seq[CatalogCondition],
      paths: String*
  ): Unit = c.commitAll(
    Seq(
      c.transaction(
        Seq(
          PutFiles(
            w,
            paths.map(p => p -> WorkspaceEntry(s"workspaces/w/t${n}-${p}", 1, 1, "0" * 64))
          )
        ),
        conditions,
        txId = s"t${n}"
      )
    )
  )

  private def unloaded(c: LogCatalog): Seq[String] =
    c.relations.workspaceFiles.unloadedRanges.map(_.first._2).toSeq

  private def reads(c: LogCatalog, w: LogId) =
    val v = c.latest
    (v.entries(w).toSeq, v.pathChanges(w, "").toSeq)

  test("should read a chunk only when a read or write reaches its paths") {
    val (storage, c, w, _) = written()
    val opened             = LogCatalog.open(storage)
    unloaded(opened) shouldBe Seq("p00", "p03", "p06", "p09")
    opened.latest.entry(w, "p04").map(_.objectPath) shouldBe Some("workspaces/w/t1-p04")
    unloaded(opened) shouldBe Seq("p00", "p06", "p09")
    // A folder listing reads only the chunks the prefix reaches
    opened.latest.entriesUnder(w, "p1").size shouldBe 2
    unloaded(opened) shouldBe Seq("p00", "p06")
    // Applying another writer's put reads the chunk that holds its path
    put(c, w, 2, "p07")
    opened.head
    unloaded(opened) shouldBe Seq("p00")
    reads(opened, w) shouldBe reads(LogCatalog.open(storage, maxRootSeq = 0), w)
  }

  test("should not read a chunk for a condition of another writer's transaction") {
    val (storage, c, w, _) = written()
    val opened             = LogCatalog.open(storage)
    put(c, w, 2, Seq(NoPathChangeSince(w, c.head, Seq("/"))), "p00")
    opened.head shouldBe c.head
    unloaded(opened) shouldBe Seq("p03", "p06", "p09")
  }

  test("should write a root that reuses the chunks nothing loaded, without reading them") {
    val (storage, _, w, first) = written()
    val opened                 = LogCatalog.open(storage)
    put(opened, w, 2, "p04")
    val second = opened.compact().get.state.workspaces(w)
    second.map(_.segment) shouldBe Seq(first(0), second(1), first(2), first(3)).map(_.segment)
    second(1).segment == first(1).segment shouldBe false
    unloaded(opened) shouldBe Seq("p00", "p06", "p09")
    reads(LogCatalog.open(storage), w) shouldBe reads(LogCatalog.open(storage, maxRootSeq = 0), w)
  }

  test("should apply a batch again once a chunk it needs can be read") {
    val (storage, c, w, chunks) = written()
    val opened                  = LogCatalog.open(storage)
    val path                    = chunks(1).segment.path
    val bytes                   = storage.read(path).get
    storage.delete(path)
    // Other chunks read as before
    opened.latest.entry(w, "p00").isDefined shouldBe true
    intercept[Exception](opened.latest.entry(w, "p04"))
    // Another writer's put into the missing chunk can't be applied yet, and leaves the state as it was
    put(c, w, 2, "p04")
    val before = opened.appliedSeq
    intercept[Exception](opened.head)
    opened.appliedSeq shouldBe before
    storage.putIfAbsent(path, bytes)
    opened.head shouldBe c.head
    opened.latest.entry(w, "p04").map(_.objectPath) shouldBe Some("workspaces/w/t2-p04")
    reads(opened, w) shouldBe reads(LogCatalog.open(storage, maxRootSeq = 0), w)
  }

  test("should read the chunks a root it didn't write no longer names") {
    val (storage, _, w, _) = written()
    val opened             = LogCatalog.open(storage)
    val r                  = opened.root.get
    // A root at the same seq naming other chunks, as another process's
    val other = r.copy(state = r.state.copy(workspaces = Map.empty))
    opened.relations.adopt(other, 0L)
    unloaded(opened) shouldBe Nil
    reads(opened, w) shouldBe reads(LogCatalog.open(storage, maxRootSeq = 0), w)
  }

  test("should follow another process's root that names other chunks") {
    val (storage, c, w, _) = written()
    val follower           = LogCatalog.open(storage)
    unloaded(follower).size shouldBe 4
    // A path between two chunks makes the writer write the first one again
    put(c, w, 2, "p02x")
    c.compact()
    follower.head
    unloaded(follower).size shouldBe 4
    follower.followRootIfDue(0L, Long.MaxValue) shouldBe true
    follower.inlineBytes shouldBe 0L
    // The chunk still named stays unread
    unloaded(follower) shouldBe Seq("p03", "p06", "p09")
    reads(follower, w) shouldBe reads(LogCatalog.open(storage, maxRootSeq = 0), w)
  }

  test(
    "should name the chunks again that a moved horizon takes nothing from, without loading them"
  ) {
    val (storage, c, w, first) = written()
    // Two versions of `p04`: the horizon takes the first
    put(c, w, 2, "p04")
    val second   = c.compact().get.state.workspaces(w)
    val writer   = LogCatalog.open(storage)
    val follower = LogCatalog.open(storage)
    writer.rootChunkPaths = 3
    writer.commit(Seq(SetHorizon(writer.head)))
    storage.reads.clear()
    val third = writer.compact().get.state.workspaces(w)
    // Each chunk that stays unread is read once
    val reads = storage.reads.asScala.toSeq
    Seq(0, 2, 3).map(i => reads.count(_ == second(i).segment.path)) shouldBe Seq(1, 1, 1)
    third.map(_.segment.path).zip(second.map(_.segment.path)).map(_ == _) shouldBe
      Seq(true, false, true, true)
    unloaded(writer) shouldBe Seq("p00", "p06", "p09")
    val pruned = LogCatalog.open(storage).relations
    pruned.workspaceFiles.versions((w, "p04")).size shouldBe 1
    pruned.pathChanges.versions((w, "p04")).size shouldBe 1
    // A horizon that moves again takes nothing more, also from the versions still in memory
    writer.commit(Seq(SetHorizon(writer.head)))
    writer.compact().get.state.workspaces(w).map(_.segment) shouldBe third.map(_.segment)
    follower.head
    follower.followRootIfDue(0L, Long.MaxValue) shouldBe true
    unloaded(follower) shouldBe Seq("p00", "p06", "p09")
    follower.latest.entries(w).toSeq shouldBe writer.latest.entries(w).toSeq
    LogCatalog.open(storage).latest.entries(w).toSeq shouldBe writer.latest.entries(w).toSeq
  }

  test("should open every chunk at once with lstore_lazy_workspace_chunks off") {
    val (storage, _, w, _) = written()
    sys.props(wvlet.lang.engine.plan.OptimizerOptions.PropertyName) = "lstore_lazy_workspace_chunks"
    try
      val opened = LogCatalog.open(storage)
      unloaded(opened) shouldBe Nil
      reads(opened, w) shouldBe reads(LogCatalog.open(storage, maxRootSeq = 0), w)
    finally
      sys.props.remove(wvlet.lang.engine.plan.OptimizerOptions.PropertyName)
  }

end LazyWorkspaceChunksTest
