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

import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

import scala.util.Random

/** A process that only follows a database moves on to the roots that writers write */
class LogFollowRootsTest extends UniTest:
  private val day = 24L * 3600 * 1000

  private def add(storage: LogStorage, c: LogCatalog, t: LogId, i: Int): Unit =
    val path = s"data/${t}/${i}.parquet"
    storage.put(path, Array[Byte](1))
    c.commit(Seq(AddFiles(t, 1, Seq(DataFile(path, 1, 1, Nil)))))
      .isInstanceOf[CommitResult.Committed] shouldBe true

  private def paths(c: LogCatalog, t: LogId): Seq[String] =
    c.latest.files(t).map(_._2.file.path).sorted

  test("should read after an expiry pass of another process deleted the root it opened from") {
    val storage = MemoryLogStorage()
    val writer  = LogCatalog.create(storage)
    writer.commit(Seq(CreateTable("t", Seq(ColumnDef("id", "long")))))
    val t = writer.latest.tableId("t").get
    (0 until 5).foreach(add(storage, writer, t, _))
    writer.compact()
    val follower = LogCatalog.open(storage)
    val opened   = follower.root.get.seq
    // Changes the root's partition set, so that the next root has another
    writer.commit(Seq(RetireFiles(t, Seq(writer.latest.files(t).head._1))))
    (5 until 10).foreach(add(storage, writer, t, _))
    writer.compact()
    follower.head shouldBe writer.head
    val soon = System.currentTimeMillis()
    follower.followRootIfDue(Long.MaxValue, soon) shouldBe false
    follower.followRootIfDue(Long.MaxValue, soon + LogCatalog.RootLookupMillis) shouldBe true
    follower.root.map(_.seq) shouldBe writer.root.map(_.seq)
    val policy = Some(RetentionPolicy(days = 0, versions = 1, droppedDays = 0))
    val now    = System.currentTimeMillis() + 10 * day
    writer.expire(policy, now)
    writer.compact()
    writer.expire(policy, now + 10 * day)
    storage.read(LogStorage.rootPath(opened)) shouldBe None
    paths(follower, t) shouldBe paths(writer, t)
  }

  test("should keep only the rows after the writer's root in memory") {
    val storage = MemoryLogStorage()
    val writer  = LogCatalog.create(storage)
    writer.commit(Seq(CreateTable("t", Seq(ColumnDef("id", "long")))))
    val t        = writer.latest.tableId("t").get
    val follower = LogCatalog.open(storage)
    (0 until 100).foreach(add(storage, writer, t, _))
    writer.compact()
    (100 until 110).foreach(add(storage, writer, t, _))
    follower.head
    val tail = follower.inlineBytes
    follower.relations.partitions.entries.size shouldBe 110
    follower.followRootIfDue(tail) shouldBe false
    follower.followRootIfDue(tail - 1) shouldBe true
    follower.relations.partitions.entries.size shouldBe 10
    follower.relations.commits.entries.size shouldBe 10
    paths(follower, t) shouldBe paths(writer, t)
    // Nothing newer is left to adopt
    follower.followRootIfDue(0L) shouldBe false
  }

  test("should read every version as before after adopting roots at any time") {
    for seed <- 0 until 30 do
      val r       = Random(seed)
      val storage = MemoryLogStorage()
      val writer  = LogCatalog.create(storage)
      writer.commit(Seq(CreateTable("t", Seq(ColumnDef("id", "long")))))
      val t        = writer.latest.tableId("t").get
      val replayed = LogCatalog.open(storage)
      val follower = LogCatalog.open(storage)
      for i <- 0 until 60 do
        val live = writer.latest.files(t).map(_._1)
        r.nextInt(8) match
          case 0 | 1 if live.nonEmpty =>
            writer.commit(Seq(RetireFiles(t, Seq(live(r.nextInt(live.size))))))
          case 2 =>
            writer.compact()
          case 3 =>
            follower.head
          case 4 =>
            follower.followRootIfDue(0L, Long.MaxValue / 2)
          case _ =>
            add(storage, writer, t, i)
      follower.head
      follower.followRootIfDue(0L, Long.MaxValue)
      for seq <- t.seq to writer.head do
        follower.at(seq).files(t).map(_._1) shouldBe replayed.at(seq).files(t).map(_._1)
  }

end LogFollowRootsTest
